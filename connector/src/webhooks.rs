//! Bilimbi Connector.Webhooks: authenticate exact bytes, then record a receipt.
//! The sender has no login identity. Policy lives on our company connection;
//! Settings supplies owner-secret encryption, never a fabricated account scope.
use crate::{
    authorize, connections, people, require_mapping, require_writable, webhook_store, Connection,
    Connector, ConnectorError, Result, Status, NATIVE_PROVIDER_ID,
};
use bilibi_audit::{record_action, Attribution};
use bilibi_database::{Db, Error};
use bilibi_integration::webhooks::{
    Delivery, DeliveryError, Verified, WebhookFuture, WebhookHandler,
};
use bilibi_tenancy::Scope;
use hmac::{Hmac, KeyInit, Mac};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio_postgres::GenericClient;

pub const WEBHOOK_IDENTIFIER: &str = "people-native";
pub const WEBHOOK_SERVICE: &str = "people_connector/connector.native-webhook";
/// Standing capability of the receiving principal. The host seals that
/// principal; this handler rechecks the key inside the receipt transaction.
pub const WEBHOOK_INGEST: &str = "people-connector.webhook.ingest";
const SECRET_OWNER: &str = "people_connector/connector.webhook";
const WEBHOOK_EVENT: &str = "people-connector.webhook";

/// Fixed snake_case cause codes recorded on `people-connector.webhook` refusal
/// audit rows. Never carries headers, signatures, secrets or request bodies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RefusalReason {
    InvalidMethod,
    InvalidHeaders,
    InvalidSignature,
    InvalidVerification,
    InvalidPrincipal,
    TenantMismatch,
    TenantInactive,
    CompanyMismatch,
    CompanyNotFound,
    CompanyArchived,
    CompanyNotWritable,
    CapabilityDenied,
    ConnectionMissing,
    ConnectionChanged,
    UnsupportedProvider,
    ConnectionDisabled,
    WebhookDisabled,
    StaleTimestamp,
    SecretMissing,
    SecretUnavailable,
    InvalidBody,
    UnsupportedEvent,
    ReplayedNonce,
    BodyMismatch,
    ReceiptRefused,
}

impl RefusalReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::InvalidMethod => "invalid_method",
            Self::InvalidHeaders => "invalid_headers",
            Self::InvalidSignature => "invalid_signature",
            Self::InvalidVerification => "invalid_verification",
            Self::InvalidPrincipal => "invalid_principal",
            Self::TenantMismatch => "tenant_mismatch",
            Self::TenantInactive => "tenant_inactive",
            Self::CompanyMismatch => "company_mismatch",
            Self::CompanyNotFound => "company_not_found",
            Self::CompanyArchived => "company_archived",
            Self::CompanyNotWritable => "company_not_writable",
            Self::CapabilityDenied => "capability_denied",
            Self::ConnectionMissing => "connection_missing",
            Self::ConnectionChanged => "connection_changed",
            Self::UnsupportedProvider => "unsupported_provider",
            Self::ConnectionDisabled => "connection_disabled",
            Self::WebhookDisabled => "webhook_disabled",
            Self::StaleTimestamp => "stale_timestamp",
            Self::SecretMissing => "secret_missing",
            Self::SecretUnavailable => "secret_unavailable",
            Self::InvalidBody => "invalid_body",
            Self::UnsupportedEvent => "unsupported_event",
            Self::ReplayedNonce => "replayed_nonce",
            Self::BodyMismatch => "body_mismatch",
            Self::ReceiptRefused => "receipt_refused",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CheckError {
    Refused(RefusalReason),
    Retryable,
}

/// The connections page's policy and most recent first receipt. Never a secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WebhookSummary {
    pub enabled: bool,
    pub secret_stored: bool,
    pub max_skew_seconds: i32,
    #[serde(with = "crate::sync_types::optional_instant")]
    pub last_received_at: Option<Timestamp>,
}

/// Omitted fields keep their current values. An empty secret clears it;
/// clearing while intake remains enabled is refused. No Debug/Serialize.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookSettingsUpdate {
    pub enabled: Option<bool>,
    pub secret: Option<String>,
    pub max_skew_seconds: Option<i32>,
}

impl Connector {
    /// Follows status's Workforce read policy and exposes no secret value.
    pub async fn webhook_summary(
        &self,
        db: &Db,
        scope: &Scope,
        platform_company_id: i64,
    ) -> Result<WebhookSummary> {
        let client = db.get().await.map_err(Error::from)?;
        self.status_on(client, scope, platform_company_id).await?;
        let connection =
            connections::find(&**client, scope.tenant(), platform_company_id, false).await?;
        self.webhook_summary_on(&**client, connection.as_ref())
            .await
    }

    /// Manager-only policy write, authorized again inside the company lock.
    /// This deliberately uses our row, not company Settings overrides: inbound
    /// verification has no account Scope with which to resolve those overrides.
    pub async fn put_webhook_settings(
        &self,
        db: &mut Db,
        scope: &Scope,
        platform_company_id: i64,
        update: WebhookSettingsUpdate,
    ) -> Result<WebhookSummary> {
        let client = db.get_mut().await.map_err(Error::from)?;
        let company = authorize(&**client, scope, platform_company_id).await?;
        if update
            .max_skew_seconds
            .is_some_and(|v| !(1..=86400).contains(&v))
            || update
                .secret
                .as_deref()
                .is_some_and(|v| !v.is_empty() && !valid_secret(v))
        {
            return Err(ConnectorError::InvalidWebhookSettings);
        }
        let mut tx = self
            .begin(client, scope, "people-connector.put_webhook_settings")
            .await?;
        require_writable(&tx, scope, company).await?;
        let (connection, _) = self.connection_provider(tx.sql(), scope, company).await?;
        if connection.provider_id != NATIVE_PROVIDER_ID {
            return Err(ConnectorError::Unsupported);
        }
        let current =
            Status::from_workforce(people::company(&self.ports, &tx, scope, company).await?)?;
        require_mapping(&connection, &current)?;
        let before = webhook_store::policy(tx.sql(), &connection).await?;
        let enabled = update.enabled.unwrap_or(before.enabled);
        let secret = match update.secret.as_deref() {
            Some("") => None,
            Some(secret) => {
                // Match Settings::put: a syntactically valid but wrong
                // installation key must not overwrite existing ciphertext.
                if let Some(stored) = before.secret.as_ref() {
                    self.settings.open_owned(
                        SECRET_OWNER,
                        connection.tenant_id,
                        connection.id,
                        stored,
                    )?;
                }
                Some(self.settings.seal_owned(
                    SECRET_OWNER,
                    connection.tenant_id,
                    connection.id,
                    &json!(secret),
                )?)
            }
            None => before.secret.clone(),
        };
        if enabled && secret.is_none() {
            return Err(ConnectorError::WebhookSecretMissing);
        }
        let after = webhook_store::Policy {
            secret,
            enabled,
            max_skew_seconds: update.max_skew_seconds.unwrap_or(before.max_skew_seconds),
        };
        webhook_store::save_policy(&mut tx, &connection, before, after).await?;
        let summary = self.webhook_summary_on(tx.sql(), Some(&connection)).await?;
        tx.commit().await?;
        Ok(summary)
    }

    async fn webhook_summary_on(
        &self,
        client: &(impl GenericClient + Sync),
        connection: Option<&Connection>,
    ) -> Result<WebhookSummary> {
        let (policy, last_received_at) = match connection {
            Some(c) => (
                webhook_store::policy(client, c).await?,
                webhook_store::last_received(client, c).await?,
            ),
            None => (webhook_store::Policy::default(), None),
        };
        Ok(WebhookSummary {
            enabled: policy.enabled,
            secret_stored: policy.secret.is_some(),
            max_skew_seconds: policy.max_skew_seconds,
            last_received_at,
        })
    }

    /// No body parsing, mutations, directory reads or login account lookups.
    async fn verify_native(
        &self,
        client: &(impl GenericClient + Sync),
        connection: &Connection,
        fields: &Fields<'_>,
        body: &[u8],
    ) -> std::result::Result<(), CheckError> {
        if connection.provider_id != NATIVE_PROVIDER_ID {
            return Err(CheckError::Refused(RefusalReason::UnsupportedProvider));
        }
        if !connection.enabled {
            return Err(CheckError::Refused(RefusalReason::ConnectionDisabled));
        }
        let policy = webhook_store::policy(client, connection)
            .await
            .map_err(|error| from_connector(error, RefusalReason::ConnectionMissing))?;
        if !policy.enabled {
            return Err(CheckError::Refused(RefusalReason::WebhookDisabled));
        }
        if Timestamp::now().as_second().abs_diff(fields.timestamp) > policy.max_skew_seconds as u64
        {
            return Err(CheckError::Refused(RefusalReason::StaleTimestamp));
        }
        let ciphertext = policy
            .secret
            .as_ref()
            .ok_or(CheckError::Refused(RefusalReason::SecretMissing))?;
        let secret = self
            .settings
            .open_owned(
                SECRET_OWNER,
                connection.tenant_id,
                connection.id,
                ciphertext,
            )
            .map_err(|_| CheckError::Refused(RefusalReason::SecretUnavailable))?;
        let secret = secret
            .as_str()
            .filter(|s| valid_secret(s))
            .ok_or(CheckError::Refused(RefusalReason::SecretUnavailable))?;
        let signature = data_encoding::HEXLOWER
            .decode(fields.signature.as_bytes())
            .map_err(|_| CheckError::Refused(RefusalReason::InvalidSignature))?;
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
            .map_err(|_| CheckError::Refused(RefusalReason::SecretUnavailable))?;
        for line in [
            "people-native:v1",
            fields.tenant_text,
            fields.company_text,
            fields.timestamp_text,
            fields.nonce,
            fields.delivery,
        ] {
            mac.update(line.as_bytes());
            mac.update(b"\n");
        }
        mac.update(body);
        mac.verify_slice(&signature)
            .map_err(|_| CheckError::Refused(RefusalReason::InvalidSignature))
    }

    async fn verify_delivery(
        &self,
        db: &Db,
        delivery: &Delivery<'_>,
        tenant: i64,
    ) -> std::result::Result<Claim, (CheckError, Option<i64>)> {
        let fields =
            Fields::parse(delivery).map_err(|reason| (CheckError::Refused(reason), None))?;
        // Before any credential or connection lookup, and before the host
        // charges this tenant's verified budget.
        if tenant != fields.tenant {
            return Err((CheckError::Refused(RefusalReason::TenantMismatch), None));
        }
        let client = db.get().await.map_err(|_| (CheckError::Retryable, None))?;
        require_tenant(&**client, fields.tenant, false)
            .await
            .map_err(|error| (error, None))?;
        let company =
            bilibi_company::require_writable_in(&**client, fields.tenant, fields.company, false)
                .await
                .map_err(|error| {
                    let company = matches!(error, bilibi_company::WriteError::Archived)
                        .then_some(fields.company);
                    (from_write(error), company)
                })?;
        let connection = connections::find(&**client, fields.tenant, company, false)
            .await
            .map_err(|error| {
                (
                    from_connector(error, RefusalReason::ConnectionMissing),
                    Some(company),
                )
            })?
            .ok_or((
                CheckError::Refused(RefusalReason::ConnectionMissing),
                Some(company),
            ))?;
        self.verify_native(&**client, &connection, &fields, delivery.body)
            .await
            .map_err(|error| (error, Some(company)))?;
        Ok(Claim {
            tenant: fields.tenant,
            company,
            connection: connection.id,
        })
    }

    async fn handle_receipt(
        &self,
        db: &mut Db,
        scope: &Scope,
        claim: &Claim,
        fields: &Fields<'_>,
        body: &[u8],
    ) -> std::result::Result<(), CheckError> {
        let client = db.get_mut().await.map_err(|_| CheckError::Retryable)?;
        let mut tx = self
            .mutations
            .begin(
                client,
                scope.mutation_context("people-connector.webhook.receipt"),
            )
            .await
            .map_err(|error| from_db(error, RefusalReason::ReceiptRefused))?;
        let outcome = self
            .handle_receipt_tx(&mut tx, scope, claim, fields, body)
            .await;
        match outcome {
            Ok(()) => tx
                .commit()
                .await
                .map_err(|error| from_db(error, RefusalReason::ReceiptRefused)),
            Err(error) => {
                if tx.rollback().await.is_err() {
                    db.discard();
                }
                Err(error)
            }
        }
    }

    async fn handle_receipt_tx(
        &self,
        tx: &mut bilibi_database::MutationTransaction<'_>,
        scope: &Scope,
        claim: &Claim,
        fields: &Fields<'_>,
        body: &[u8],
    ) -> std::result::Result<(), CheckError> {
        bilibi_authz::authorize_key(tx.sql(), scope, WEBHOOK_INGEST)
            .await
            .map_err(|error| from_db(error, RefusalReason::CapabilityDenied))?;
        require_tenant(tx.sql(), fields.tenant, true).await?;
        bilibi_company::require_writable_in(tx.sql(), fields.tenant, fields.company, true)
            .await
            .map_err(from_write)?;
        let connection = connections::find(tx.sql(), fields.tenant, fields.company, true)
            .await
            .map_err(|error| from_connector(error, RefusalReason::ConnectionMissing))?
            .ok_or(CheckError::Refused(RefusalReason::ConnectionMissing))?;
        if connection.id != claim.connection {
            return Err(CheckError::Refused(RefusalReason::ConnectionChanged));
        }
        // Verify again only after obtaining the same locks as policy writes.
        // Rotation, disable, removal and stale timestamps all refuse here.
        self.verify_native(tx.sql(), &connection, fields, body)
            .await?;
        let payload: Value = serde_json::from_slice(body)
            .map_err(|_| CheckError::Refused(RefusalReason::InvalidBody))?;
        if payload != json!({"event":"directory.changed"}) {
            return Err(CheckError::Refused(RefusalReason::UnsupportedEvent));
        }
        let nonce_hash = digest(fields.nonce.as_bytes());
        let delivery_hash = digest(fields.delivery.as_bytes());
        let body_hash = digest(body);
        if webhook_store::nonce_used(tx.sql(), &connection, &nonce_hash)
            .await
            .map_err(|error| from_connector(error, RefusalReason::ReceiptRefused))?
        {
            return Err(CheckError::Refused(RefusalReason::ReplayedNonce));
        }
        let existing = webhook_store::delivery_body(tx.sql(), &connection, &delivery_hash)
            .await
            .map_err(|error| from_connector(error, RefusalReason::ReceiptRefused))?;
        if existing.as_ref().is_some_and(|hash| hash != &body_hash) {
            return Err(CheckError::Refused(RefusalReason::BodyMismatch));
        }
        let first = existing.is_none();
        webhook_store::receive(tx, &connection, nonce_hash, delivery_hash, body_hash, first)
            .await
            .map_err(|error| from_connector(error, RefusalReason::ReceiptRefused))?;
        let who = Attribution::from_context(tx.context())
            .map_err(|error| from_db(error, RefusalReason::ReceiptRefused))?;
        record_action(
            tx.sql(),
            &who,
            None,
            WEBHOOK_EVENT,
            json!({
                "result": "succeeded",
                "outcome": if first { "received" } else { "duplicate" },
                "platform_company_id": fields.company,
            }),
            false,
        )
        .await
        .map_err(|error| from_db(error, RefusalReason::ReceiptRefused))?;
        Ok(())
    }
}

/// Records a refused delivery on the caller's connection outside any rolled-back
/// transaction, with only fixed reason codes and optional confirmed company ID.
async fn record_refusal(
    db: &Db,
    who: &Attribution,
    platform_company_id: Option<i64>,
    reason: RefusalReason,
) {
    let mut payload = json!({
        "result": "refused",
        "reason": reason.as_str(),
    });
    if let Some(company) = platform_company_id {
        payload["platform_company_id"] = json!(company);
    }
    let written = async {
        let client = db.get().await.map_err(|error| error.to_string())?;
        record_action(&**client, who, None, WEBHOOK_EVENT, payload, false)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    if let Err(error) = written {
        bilibi_module_registry::server_log!(
            Warning,
            "warning: a {WEBHOOK_EVENT} refusal ({}) was not recorded: {error}",
            reason.as_str()
        );
    }
}

fn valid_secret(secret: &str) -> bool {
    (32..=4096).contains(&secret.len()) && !secret.trim().is_empty()
}

struct Claim {
    tenant: i64,
    company: i64,
    connection: i64,
}

impl WebhookHandler for Connector {
    fn verify<'a>(
        &'a self,
        db: &'a Db,
        delivery: &'a Delivery<'a>,
        tenant: i64,
    ) -> WebhookFuture<'a, Verified> {
        Box::pin(async move {
            match self.verify_delivery(db, delivery, tenant).await {
                Ok(claim) => Ok(Box::new(claim) as Verified),
                Err((CheckError::Retryable, _)) => Err(DeliveryError::Retryable),
                Err((CheckError::Refused(reason), company)) => {
                    if let Ok(mut who) = Attribution::system(Some(WEBHOOK_IDENTIFIER)) {
                        who.tenant = Some(tenant);
                        record_refusal(db, &who, company, reason).await;
                    }
                    Err(DeliveryError::Refused)
                }
            }
        })
    }

    fn handle<'a>(
        &'a self,
        db: &'a mut Db,
        scope: &'a Scope,
        delivery: &'a Delivery<'a>,
        verified: Verified,
    ) -> WebhookFuture<'a, ()> {
        Box::pin(async move {
            let who = Attribution::from_scope(scope);
            let claim = match verified.downcast::<Claim>() {
                Ok(claim) => claim,
                Err(_) => {
                    record_refusal(db, &who, None, RefusalReason::InvalidVerification).await;
                    return Err(DeliveryError::Refused);
                }
            };
            let verified_company = (scope.tenant() == claim.tenant).then_some(claim.company);
            let fields = match Fields::parse(delivery) {
                Ok(fields) => fields,
                Err(reason) => {
                    record_refusal(db, &who, verified_company, reason).await;
                    return Err(DeliveryError::Refused);
                }
            };
            // The host seals `people-native` in the public site's tenant.
            // The signature's tenant must be that tenant; a user scope cannot
            // record a machine receipt.
            if scope.principal() != Some(WEBHOOK_IDENTIFIER) {
                record_refusal(db, &who, verified_company, RefusalReason::InvalidPrincipal).await;
                return Err(DeliveryError::Refused);
            }
            if fields.tenant != claim.tenant || scope.tenant() != fields.tenant {
                record_refusal(db, &who, verified_company, RefusalReason::TenantMismatch).await;
                return Err(DeliveryError::Refused);
            }
            if fields.company != claim.company {
                record_refusal(db, &who, verified_company, RefusalReason::CompanyMismatch).await;
                return Err(DeliveryError::Refused);
            }
            let company = fields.company;
            match self
                .handle_receipt(db, scope, &claim, &fields, delivery.body)
                .await
            {
                Ok(()) => Ok(()),
                Err(CheckError::Retryable) => Err(DeliveryError::Retryable),
                Err(CheckError::Refused(reason)) => {
                    record_refusal(db, &who, Some(company), reason).await;
                    Err(DeliveryError::Refused)
                }
            }
        })
    }
}

fn from_db(error: Error, fallback: RefusalReason) -> CheckError {
    match error {
        Error::Database(_)
        | Error::Pool(_)
        | Error::Busy
        | Error::Internal
        | Error::UnrecoveredTransaction(_) => CheckError::Retryable,
        _ => CheckError::Refused(fallback),
    }
}

fn from_connector(error: crate::ConnectorError, fallback: RefusalReason) -> CheckError {
    match error {
        crate::ConnectorError::Failed(error) => from_db(error, fallback),
        crate::ConnectorError::Disconnected => {
            CheckError::Refused(RefusalReason::ConnectionMissing)
        }
        _ => CheckError::Refused(fallback),
    }
}

fn from_write(error: bilibi_company::WriteError) -> CheckError {
    match error {
        bilibi_company::WriteError::NotFound => CheckError::Refused(RefusalReason::CompanyNotFound),
        bilibi_company::WriteError::Archived => CheckError::Refused(RefusalReason::CompanyArchived),
        bilibi_company::WriteError::Access(error) => {
            from_db(error, RefusalReason::CompanyNotWritable)
        }
        _ => CheckError::Refused(RefusalReason::CompanyNotWritable),
    }
}

/// A narrowly bounded tenant liveness read at the machine boundary. There is
/// deliberately no login Scope, account impersonation or tenant authority
/// inferred from a header: the HMAC subsequently authenticates every field.
async fn require_tenant(
    client: &(impl GenericClient + Sync),
    tenant: i64,
    lock: bool,
) -> std::result::Result<(), CheckError> {
    let query = if lock {
        "SELECT id FROM tenants WHERE id=$1 AND status='active' AND deleted_at IS NULL FOR SHARE"
    } else {
        "SELECT id FROM tenants WHERE id=$1 AND status='active' AND deleted_at IS NULL"
    };
    client
        .query_opt(query, &[&tenant])
        .await
        .map_err(|_| CheckError::Retryable)?
        .ok_or(CheckError::Refused(RefusalReason::TenantInactive))?;
    Ok(())
}

struct Fields<'a> {
    tenant_text: &'a str,
    company_text: &'a str,
    timestamp_text: &'a str,
    tenant: i64,
    company: i64,
    timestamp: i64,
    nonce: &'a str,
    delivery: &'a str,
    signature: &'a str,
}
impl<'a> Fields<'a> {
    fn parse(request: &'a Delivery<'_>) -> std::result::Result<Self, RefusalReason> {
        if request.method != "POST" {
            return Err(RefusalReason::InvalidMethod);
        }
        let tenant_text = request
            .header_str("x-people-tenant")
            .ok_or(RefusalReason::InvalidHeaders)?;
        let company_text = request
            .header_str("x-people-company")
            .ok_or(RefusalReason::InvalidHeaders)?;
        let timestamp_text = request
            .header_str("x-people-timestamp")
            .ok_or(RefusalReason::InvalidHeaders)?;
        let nonce = request
            .header_str("x-people-nonce")
            .filter(|v| valid_key(v))
            .ok_or(RefusalReason::InvalidHeaders)?;
        let delivery = request
            .header_str("x-people-delivery")
            .filter(|v| valid_key(v))
            .ok_or(RefusalReason::InvalidHeaders)?;
        let signature = request
            .header_str("x-people-signature")
            .ok_or(RefusalReason::InvalidHeaders)?;
        if signature.len() != 64
            || !signature
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(RefusalReason::InvalidSignature);
        }
        Ok(Self {
            tenant: positive_integer(tenant_text)?,
            company: positive_integer(company_text)?,
            timestamp: positive_integer(timestamp_text)?,
            tenant_text,
            company_text,
            timestamp_text,
            nonce,
            delivery,
            signature,
        })
    }
}
fn positive_integer(text: &str) -> std::result::Result<i64, RefusalReason> {
    if !(1..=18).contains(&text.len())
        || text.starts_with('0')
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(RefusalReason::InvalidHeaders);
    }
    text.parse().map_err(|_| RefusalReason::InvalidHeaders)
}
fn valid_key(text: &str) -> bool {
    (1..=100).contains(&text.len())
        && text.as_bytes()[0].is_ascii_alphanumeric()
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}
fn digest(bytes: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(&Sha256::digest(bytes))
}
