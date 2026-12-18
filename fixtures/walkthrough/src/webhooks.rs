//! Bilimbi Connector.Webhooks runtime scenarios, not a product adapter or unit tests.
use bilibi_authz::grants::Grants;
use bilibi_authz::{SystemAuthentication, SystemScope};
use bilibi_base::integration::webhooks::{Delivery, WebhookService};
use bilibi_database::{Db, Error};
use bilibi_module_registry::{
    Catalog, Consumer, Contribution, Layer, Module, Provenance, Services,
};
use bilibi_people_connector_connector::*;
use bilibi_ports::{
    Port, PortClient, PortFuture, PortProvider, Ports, PORTS, RECORD_FACTS, TAX_CODES, WRITE_PORTS,
};
use bilibi_tenancy::Authentication;
use hmac::{Hmac, KeyInit, Mac};
use jiff::Timestamp;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    sync::{
        atomic::{AtomicI64, AtomicUsize, Ordering},
        Arc,
    },
};

type Outcome<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
const BODY: &[u8] = br#"{"event":"directory.changed"}"#;
static PORT_CALLS: AtomicUsize = AtomicUsize::new(0);
static MAPPING: AtomicI64 = AtomicI64::new(1000);
struct CompanyPort;
impl PortProvider for CompanyPort {
    fn call<'a>(
        &'a self,
        client: PortClient<'a>,
        scope: &'a bilibi_tenancy::Scope,
        body: Value,
    ) -> PortFuture<'a> {
        Box::pin(async move {
            PORT_CALLS.fetch_add(1, Ordering::SeqCst);
            let company = body["company_id"].as_i64().ok_or(Error::Invalid)?;
            bilibi_ports::on_client!(client, |c| bilibi_company::authorize_work_target(
                c, scope, company, VIEW
            )
            .await)?;
            Ok(
                json!({"value":{"reference":{"source_id":"people/native","type":"company","stable_id":company.to_string()},
                "platform_company_id":company,"workforce_company_id":company+MAPPING.load(Ordering::SeqCst),"name":"Workforce company","code":"WORKFORCE"},"freshness":"current"}),
            )
        })
    }
}
static COMPANY_PORT: Contribution = Contribution::new(
    PORTS,
    DIRECTORY_PORT,
    Provenance {
        module: "people/workforce",
        source: file!(),
        line: line!(),
    },
    &Port {
        provider: &CompanyPort,
    },
);

#[derive(Clone)]
struct Request {
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
    method: &'static str,
}
impl Request {
    fn new(secret: &str) -> Self {
        let mut request = Self {
            headers: vec![
                ("x-people-tenant".into(), b"1".to_vec()),
                ("x-people-company".into(), b"1".to_vec()),
                (
                    "x-people-timestamp".into(),
                    Timestamp::now().as_second().to_string().into_bytes(),
                ),
                (
                    "x-people-nonce".into(),
                    uuid::Uuid::new_v4().to_string().into_bytes(),
                ),
                (
                    "x-people-delivery".into(),
                    uuid::Uuid::new_v4().to_string().into_bytes(),
                ),
                ("x-people-signature".into(), vec![]),
            ],
            body: BODY.to_vec(),
            method: "POST",
        };
        request.sign(secret);
        request
    }
    fn set(&mut self, name: &str, value: &[u8]) {
        self.headers
            .iter_mut()
            .find(|h| h.0 == name)
            .expect("fixture header")
            .1 = value.to_vec();
    }
    fn value(&self, name: &str) -> &[u8] {
        &self
            .headers
            .iter()
            .find(|h| h.0 == name)
            .expect("fixture header")
            .1
    }
    fn sign(&mut self, secret: &str) {
        let mut bytes = b"people-native:v1\n".to_vec();
        for name in [
            "x-people-tenant",
            "x-people-company",
            "x-people-timestamp",
            "x-people-nonce",
            "x-people-delivery",
        ] {
            bytes.extend_from_slice(self.value(name));
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(&self.body);
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC key");
        mac.update(&bytes);
        self.set(
            "x-people-signature",
            data_encoding::HEXLOWER
                .encode(&mac.finalize().into_bytes())
                .as_bytes(),
        );
    }
    fn signed_tenant(&self) -> Option<i64> {
        let bytes = &self.headers.iter().find(|h| h.0 == "x-people-tenant")?.1;
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }
    fn delivery(&self) -> Delivery<'_> {
        Delivery {
            method: self.method,
            headers: &self.headers,
            body: &self.body,
            remote_ip: None,
        }
    }
    async fn accepted(
        &self,
        db: &mut bilibi_database::Db,
        handler: &WebhookService,
        auth: &Authentication,
    ) -> bool {
        let Some(tenant) = self.signed_tenant() else {
            return false;
        };
        let delivery = self.delivery();
        match handler.0.verify(db, &delivery, tenant).await {
            Ok(proof) => {
                let Ok(scope) = receiver_scope(db, auth, tenant).await else {
                    return false;
                };
                handler.0.handle(db, &scope, &delivery, proof).await.is_ok()
            }
            Err(_) => false,
        }
    }
    fn retry(&self, secret: &str) -> Self {
        let mut request = Self::new(secret);
        request.set("x-people-delivery", self.value("x-people-delivery"));
        request.body = self.body.clone();
        request.sign(secret);
        request
    }
    fn http(&self, port: u16, host: &str) -> Outcome<u16> {
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
        let mut wire = format!("POST /webhooks/people-native HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n", self.body.len()).into_bytes();
        for (name, value) in &self.headers {
            wire.extend_from_slice(name.as_bytes());
            wire.extend_from_slice(b": ");
            wire.extend_from_slice(value);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(&self.body);
        stream.write_all(&wire)?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok(response
            .split_whitespace()
            .nth(1)
            .ok_or("missing HTTP status")?
            .parse()?)
    }
}
fn expect(condition: bool, label: &str) -> Outcome {
    if !condition {
        return Err(std::io::Error::other(label).into());
    }
    println!("proved: {label}");
    Ok(())
}
async fn counts(db: &Db) -> Outcome<(i64, i64)> {
    let client = db.get().await?;
    let row=client.query_one("SELECT (SELECT count(*) FROM people_connector_webhook_nonces),(SELECT count(*) FROM people_connector_webhook_deliveries)",&[]).await?;
    Ok((row.get(0), row.get(1)))
}
async fn latest_webhook_action(
    client: &tokio_postgres::Client,
    tenant: i64,
) -> Outcome<(String, i64, Option<String>, Value)> {
    let row = client
        .query_one(
            "SELECT actor_type,actor_id,system_principal,payload FROM base_audit_actions WHERE tenant_id=$1 AND event='people-connector.webhook' ORDER BY id DESC LIMIT 1",
            &[&tenant],
        )
        .await?;
    Ok((row.get(0), row.get(1), row.get(2), row.get(3)))
}
async fn expect_refusal_reason(
    client: &tokio_postgres::Client,
    tenant: i64,
    reason: &str,
    company: Option<i64>,
    label: &str,
) -> Outcome {
    let (actor_type, actor_id, principal, payload) = latest_webhook_action(client, tenant).await?;
    let expected = match company {
        Some(company) => json!({
            "result": "refused",
            "reason": reason,
            "platform_company_id": company,
        }),
        None => json!({
            "result": "refused",
            "reason": reason,
        }),
    };
    expect(
        actor_type == "system"
            && actor_id == 0
            && principal.as_deref() == Some(WEBHOOK_IDENTIFIER)
            && payload == expected,
        label,
    )
}
pub(crate) async fn receiver_scope(
    db: &Db,
    auth: &Authentication,
    tenant: i64,
) -> Outcome<bilibi_tenancy::Scope> {
    let client = db.get().await?;
    let system = SystemScope::rehydrate(&**client, tenant, Some(WEBHOOK_IDENTIFIER)).await?;
    Ok(auth.for_system(&**client, &system).await?)
}
fn digest(bytes: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(&Sha256::digest(bytes))
}

pub async fn run(url: &str) -> Outcome {
    bilibi_base::link();
    bilibi_core::link();
    bilibi_domains::link();
    bilibi_extensions::link();
    let pool = bilibi_database_pool::pool(url)?;
    let mut unit = pool.open();
    let db = &mut unit;
    let modules = bilibi_module_registry::discover()?;
    bilibi_web::verify_composition(db).await?;
    bilibi_database::migrate(db, &modules).await?;
    bilibi_walkthrough_fixture::install(db).await?;
    let mut services = Services::default();
    services.provide(
        "bootstrap.independent",
        std::sync::Arc::new(pool.independent()),
    )?;
    services.provide(
        "bootstrap.background",
        std::sync::Arc::new(pool.background()),
    )?;
    services.provide("bootstrap.composition", Arc::new(bilibi_web::composition()))?;
    services.install(&modules)?;
    services
        .get::<bilibi_base::step_up::StepUp>(bilibi_base::step_up::SERVICE)?
        .set_enforced(false);
    let grants = services.get::<Grants>("base/authz.grants")?;
    grants.reconcile(db).await?;
    let auth = services.get::<Authentication>("base/tenancy.authentication")?;
    let client = bilibi_walkthrough_fixture::checking().await?;
    let admin = auth
        .authenticate(&**client, 1, 4, "webhook-proof".into())
        .await?;
    let manager = auth
        .authenticate(&**client, 1, 1, "webhook-proof".into())
        .await?;
    let viewer = auth
        .authenticate(&**client, 1, 2, "webhook-proof".into())
        .await?;
    let contractor = auth
        .authenticate(&**client, 1, 7, "webhook-proof".into())
        .await?;
    for key in [VIEW, MANAGE] {
        grants
            .set_direct(
                db,
                &admin,
                1,
                key,
                Some(bilibi_authz::grants::Direct::Allow(
                    bilibi_authz::Reach::All,
                )),
            )
            .await?;
    }
    grants
        .set_direct(
            db,
            &admin,
            2,
            VIEW,
            Some(bilibi_authz::grants::Direct::Allow(
                bilibi_authz::Reach::All,
            )),
        )
        .await?;
    grants
        .set_direct(
            db,
            &admin,
            7,
            MANAGE,
            Some(bilibi_authz::grants::Direct::Allow(
                bilibi_authz::Reach::All,
            )),
        )
        .await?;
    // The operator fixture has a current company port with deliberately unequal
    // company axes. The registered production handler has no such dependency.
    let workforce = Module {
        id: "people/workforce",
        layer: Layer::Domains,
        dependencies: &["base/ports"],
        migrations: &[],
        services: &[],
    };
    let mut deployment: Vec<&Module> = modules
        .iter()
        .copied()
        .filter(|m| m.id != "people/workforce")
        .collect();
    deployment.push(&workforce);
    let consumers: Vec<&Consumer> = inventory::iter::<Consumer>
        .into_iter()
        .filter(|c| [ADAPTERS, PORTS, WRITE_PORTS, RECORD_FACTS, TAX_CODES].contains(&c.id))
        .collect();
    let catalog = Catalog::build(&deployment, consumers, vec![&COMPANY_PORT])?;
    let ports = Arc::new(Ports::from_catalog(&catalog, &deployment)?);
    let foreign = Provider::new(
        "fixture.other",
        "Other fixture provider",
        "1.0.0",
        vec![Capability::new("company_directory", Direction::Read)?],
        Credential::None,
    )?;
    let registry = Providers::installed().register(foreign)?;
    let connector =
        Connector::from_catalog(&services, &catalog, &deployment, registry, ports.clone())?;
    let handler = services.get::<WebhookService>(WEBHOOK_SERVICE)?;
    expect(
        connector
            .webhook_summary(db, &manager, 1)
            .await?
            .max_skew_seconds
            == 300,
        "disconnected summary has default clock allowance",
    )?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    expect(
        matches!(
            connector
                .put_webhook_settings(db, &viewer, 1, WebhookSettingsUpdate::default())
                .await,
            Err(ConnectorError::Unauthorized)
        ),
        "viewer cannot change webhook policy",
    )?;
    expect(
        matches!(
            connector
                .put_webhook_settings(db, &contractor, 1, WebhookSettingsUpdate::default())
                .await,
            Err(ConnectorError::Unauthorized)
        ),
        "same-tenant sibling requires company reach",
    )?;
    expect(
        matches!(
            connector
                .put_webhook_settings(db, &manager, 100, WebhookSettingsUpdate::default())
                .await,
            Err(ConnectorError::NotFound)
        ),
        "other tenant's company is refused",
    )?;
    expect(
        matches!(
            connector
                .put_webhook_settings(
                    db,
                    &manager,
                    1,
                    WebhookSettingsUpdate {
                        enabled: Some(true),
                        ..Default::default()
                    }
                )
                .await,
            Err(ConnectorError::WebhookSecretMissing)
        ),
        "intake cannot be enabled without a secret",
    )?;
    for value in [0, 86401] {
        expect(
            matches!(
                connector
                    .put_webhook_settings(
                        db,
                        &manager,
                        1,
                        WebhookSettingsUpdate {
                            max_skew_seconds: Some(value),
                            ..Default::default()
                        }
                    )
                    .await,
                Err(ConnectorError::InvalidWebhookSettings)
            ),
            "out-of-range clock allowance is refused",
        )?;
    }
    for secret in ["x".repeat(31), "x".repeat(4097), " ".repeat(32)] {
        expect(
            matches!(
                connector
                    .put_webhook_settings(
                        db,
                        &manager,
                        1,
                        WebhookSettingsUpdate {
                            secret: Some(secret),
                            ..Default::default()
                        }
                    )
                    .await,
                Err(ConnectorError::InvalidWebhookSettings)
            ),
            "invalid signing secret is refused",
        )?;
    }
    let secret = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let replacement = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let policy = connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await?;
    expect(
        policy.enabled && policy.secret_stored && policy.last_received_at.is_none(),
        "manager stores encrypted policy without revealing it",
    )?;
    let stored:Value=client.query_one("SELECT webhook_secret FROM people_connector_connections WHERE tenant_id=1 AND platform_company_id=1",&[]).await?.get(0);
    expect(
        stored.get("ciphertext").is_some() && !stored.to_string().contains(&secret),
        "the connection stores an encrypted envelope",
    )?;
    expect(
        matches!(
            connector
                .put_webhook_settings(
                    db,
                    &manager,
                    1,
                    WebhookSettingsUpdate {
                        secret: Some(String::new()),
                        ..Default::default()
                    }
                )
                .await,
            Err(ConnectorError::WebhookSecretMissing)
        ),
        "clearing a secret while intake is enabled is refused",
    )?;
    let wrong_key = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    for key in [None, Some(wrong_key)] {
        let mut controlled_services = Services::default();
        controlled_services.provide(
            "base/artifacts.store",
            services.get::<bilibi_base::artifacts::Artifacts>("base/artifacts.store")?,
        )?;
        controlled_services.provide(
            "base/database.mutations",
            services.get::<bilibi_database::MutationBoundary>("base/database.mutations")?,
        )?;
        controlled_services.provide(
            "base/settings.store",
            Arc::new(bilibi_base::settings::Settings::new(
                bilibi_base::settings::Definitions::from_catalog(services.catalog()?)?,
                bilibi_base::settings::Encryption::from_hex(key.as_deref()),
                services.get::<bilibi_tenancy::PartyProofs>("base/tenancy.parties")?,
            )),
        )?;
        let controlled = Arc::new(Connector::from_catalog(
            &controlled_services,
            &catalog,
            &deployment,
            Providers::installed(),
            ports.clone(),
        )?);
        expect(
            controlled
                .webhook_summary(db, &manager, 1)
                .await?
                .secret_stored,
            "summary remains masked with a missing or wrong installation key",
        )?;
        let before:Value=client.query_one("SELECT webhook_secret FROM people_connector_connections WHERE tenant_id=1 AND platform_company_id=1",&[]).await?.get(0);
        expect(
            controlled
                .put_webhook_settings(
                    db,
                    &manager,
                    1,
                    WebhookSettingsUpdate {
                        secret: Some(replacement.clone()),
                        ..Default::default()
                    },
                )
                .await
                .is_err(),
            "missing or wrong installation key cannot overwrite a signing secret",
        )?;
        let after:Value=client.query_one("SELECT webhook_secret FROM people_connector_connections WHERE tenant_id=1 AND platform_company_id=1",&[]).await?.get(0);
        expect(
            before == after,
            "failed secret rotation preserves the original ciphertext",
        )?;
        expect(
            !Request::new(&secret)
                .accepted(db, &WebhookService(controlled.clone()), &auth)
                .await,
            "missing or wrong installation key refuses machine verification",
        )?;
        expect_refusal_reason(
            &client,
            1,
            "secret_unavailable",
            Some(1),
            "missing or wrong installation key records secret_unavailable refusal",
        )
        .await?;
        let cleared = controlled
            .put_webhook_settings(
                db,
                &manager,
                1,
                WebhookSettingsUpdate {
                    secret: Some(String::new()),
                    enabled: Some(false),
                    ..Default::default()
                },
            )
            .await?;
        expect(
            !cleared.secret_stored && !cleared.enabled,
            "ciphertext can be cleared with intake disabled without decrypting it",
        )?;
        connector
            .put_webhook_settings(
                db,
                &manager,
                1,
                WebhookSettingsUpdate {
                    secret: Some(secret.clone()),
                    enabled: Some(true),
                    ..Default::default()
                },
            )
            .await?;
    }
    let port_calls = PORT_CALLS.load(Ordering::SeqCst);

    let foreign = Request::new(&secret);
    let raw = foreign.delivery();
    let before = counts(db).await?;
    let signed = foreign.signed_tenant().ok_or("fixture tenant")?;
    expect(
        handler.0.verify(db, &raw, signed + 1).await.is_err() && counts(db).await? == before,
        "a hostname tenant other than the signed tenant refuses before admission",
    )?;
    expect_refusal_reason(
        &client,
        signed + 1,
        "tenant_mismatch",
        None,
        "mismatched hostname tenant records tenant_mismatch under the hostname tenant without company header",
    )
    .await?;

    let mut missing_company = Request::new(&secret);
    missing_company.set("x-people-company", b"99999");
    missing_company.sign(&secret);
    expect(
        !missing_company.accepted(db, &handler, &auth).await,
        "unknown company refuses machine verification",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "company_not_found",
        None,
        "unknown company records company_not_found without echoing untrusted company header",
    )
    .await?;

    let request = Request::new(&secret);
    expect(
        request.accepted(db, &handler, &auth).await,
        "first signed directory notification is received",
    )?;
    expect(
        counts(db).await? == (1, 1),
        "first receipt atomically stores one nonce and delivery",
    )?;
    expect(
        !request.accepted(db, &handler, &auth).await,
        "used nonce always refuses",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "replayed_nonce",
        Some(1),
        "replayed nonce persists replayed_nonce refusal outside rolled-back transaction",
    )
    .await?;
    let retry = request.retry(&secret);
    expect(
        retry.accepted(db, &handler, &auth).await && counts(db).await? == (2, 1),
        "new nonce and identical delivery bytes acknowledge a duplicate",
    )?;
    let mut conflict = request.retry(&secret);
    conflict.body = b"{ \"event\": \"directory.changed\" }".to_vec();
    conflict.sign(&secret);
    expect(
        !conflict.accepted(db, &handler, &auth).await && counts(db).await? == (2, 1),
        "different raw whitespace for a delivery refuses without consuming its nonce",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "body_mismatch",
        Some(1),
        "conflicting delivery bytes persist body_mismatch refusal outside rolled-back transaction",
    )
    .await?;
    conflict.body = BODY.to_vec();
    conflict.sign(&secret);
    expect(
        conflict.accepted(db, &handler, &auth).await,
        "the refused conflict's nonce is still usable with the original bytes",
    )?;

    let mut boundary_keys = Request::new(&secret);
    boundary_keys.set("x-people-nonce", b"A");
    boundary_keys.set(
        "x-people-delivery",
        format!("A0._:-{}", "x".repeat(94)).as_bytes(),
    );
    boundary_keys.sign(&secret);
    expect(
        boundary_keys.accepted(db, &handler, &auth).await,
        "one-character and 100-character keys accept every permitted punctuation",
    )?;
    let baseline = counts(db).await?;
    for index in 0..6 {
        let mut missing = Request::new(&secret);
        missing.headers.remove(index);
        expect(
            !missing.accepted(db, &handler, &auth).await,
            "each signing header is required",
        )?;
        let mut duplicate = Request::new(&secret);
        let mut extra = duplicate.headers[index].clone();
        extra.0 = extra.0.to_uppercase();
        duplicate.headers.push(extra);
        expect(
            !duplicate.accepted(db, &handler, &auth).await,
            "each differently cased duplicate signing header refuses",
        )?;
    }
    for name in ["x-people-tenant", "x-people-company", "x-people-timestamp"] {
        for value in [
            "0",
            "01",
            "+1",
            "-1",
            " 1",
            "1 ",
            "1\n",
            "1000000000000000000",
            "١",
        ] {
            let mut invalid = Request::new(&secret);
            invalid.set(name, value.as_bytes());
            invalid.sign(&secret);
            expect(
                !invalid.accepted(db, &handler, &auth).await,
                "numeric headers enforce positive ASCII decimals of at most 18 digits",
            )?;
        }
    }
    for name in ["x-people-nonce", "x-people-delivery"] {
        for value in [
            String::new(),
            "-first".into(),
            "bad space".into(),
            "é".into(),
            "x".repeat(101),
        ] {
            let mut invalid = Request::new(&secret);
            invalid.set(name, value.as_bytes());
            invalid.sign(&secret);
            expect(
                !invalid.accepted(db, &handler, &auth).await,
                "nonce and delivery key shapes are enforced",
            )?;
        }
    }
    for timestamp in [
        Timestamp::now().as_second() - 600,
        Timestamp::now().as_second() + 600,
        999999999999999999,
    ] {
        let mut stale = Request::new(&secret);
        stale.set("x-people-timestamp", timestamp.to_string().as_bytes());
        stale.sign(&secret);
        expect(
            !stale.accepted(db, &handler, &auth).await,
            "past, future and 18-digit out-of-window timestamps refuse",
        )?;
        expect_refusal_reason(
            &client,
            1,
            "stale_timestamp",
            Some(1),
            "out-of-window timestamp records stale_timestamp refusal",
        )
        .await?;
    }
    for signature in [
        "a".repeat(63),
        "a".repeat(65),
        "A".repeat(64),
        "g".repeat(64),
        "0".repeat(64),
    ] {
        let mut invalid = Request::new(&secret);
        invalid.set("x-people-signature", signature.as_bytes());
        expect(
            !invalid.accepted(db, &handler, &auth).await,
            "signature shape and full HMAC tag are enforced",
        )?;
        let expected_company = (signature == "0".repeat(64)).then_some(1);
        expect_refusal_reason(
            &client,
            1,
            "invalid_signature",
            expected_company,
            "bad signature records invalid_signature refusal",
        )
        .await?;
    }
    let mut get = Request::new(&secret);
    get.method = "GET";
    expect(
        !get.accepted(db, &handler, &auth).await,
        "non-POST method refuses",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "invalid_method",
        None,
        "non-POST method records invalid_method refusal",
    )
    .await?;
    let mut invalid_utf8 = Request::new(&secret);
    invalid_utf8.set("x-people-nonce", &[255]);
    invalid_utf8.sign(&secret);
    expect(
        !invalid_utf8.accepted(db, &handler, &auth).await,
        "invalid UTF-8 header refuses",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "invalid_headers",
        None,
        "invalid UTF-8 header records invalid_headers refusal",
    )
    .await?;
    let mut tampered = Request::new(&secret);
    tampered.body.push(b'\n');
    expect(
        !tampered.accepted(db, &handler, &auth).await,
        "body bytes cannot be changed after signing",
    )?;
    for field in [
        "x-people-tenant",
        "x-people-company",
        "x-people-timestamp",
        "x-people-nonce",
        "x-people-delivery",
    ] {
        let mut tampered = Request::new(&secret);
        let value = if field.contains("timestamp") {
            Timestamp::now().as_second().saturating_add(1).to_string()
        } else {
            "2".into()
        };
        tampered.set(field, value.as_bytes());
        expect(
            !tampered.accepted(db, &handler, &auth).await,
            "routing and attempt fields cannot be changed after signing",
        )?;
    }
    for (body, expected_reason) in [
        (b"not json".as_slice(), "invalid_body"),
        (b"[]", "unsupported_event"),
        (b"{}", "unsupported_event"),
        (br#"{"event":"other"}"#, "unsupported_event"),
        (
            br#"{"event":"directory.changed","extra":true}"#,
            "unsupported_event",
        ),
    ] {
        let mut invalid = Request::new(&secret);
        invalid.body = body.to_vec();
        invalid.sign(&secret);
        let raw = invalid.delivery();
        expect(
            handler
                .0
                .verify(db, &raw, invalid.signed_tenant().ok_or("fixture tenant")?)
                .await
                .is_ok(),
            "signature verification happens before JSON decoding",
        )?;
        expect(
            !invalid.accepted(db, &handler, &auth).await,
            "signed unsupported body refuses in handling",
        )?;
        expect_refusal_reason(
            &client,
            1,
            expected_reason,
            Some(1),
            "signed invalid or unsupported body persists exact refusal reason",
        )
        .await?;
    }
    expect(
        counts(db).await? == baseline,
        "refused requests leave no nonce or delivery rows",
    )?;
    expect(
        PORT_CALLS.load(Ordering::SeqCst) == port_calls,
        "machine verification and handling never read the People directory",
    )?;

    // Verify first, then change policy through the authorized facade. Handle
    // must re-read it under its lock, not trust the earlier proof.
    let rotation = Request::new(&secret);
    let raw = rotation.delivery();
    let proof = handler
        .0
        .verify(db, &raw, rotation.signed_tenant().ok_or("fixture tenant")?)
        .await
        .map_err(|_| "verification failed")?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(replacement.clone()),
                ..Default::default()
            },
        )
        .await?;
    expect(
        handler
            .0
            .handle(db, &receiver_scope(db, &auth, 1).await?, &raw, proof)
            .await
            .is_err(),
        "secret rotation between callbacks refuses the old signature",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "invalid_signature",
        Some(1),
        "secret rotation between callbacks persists invalid_signature refusal",
    )
    .await?;
    let disabled = Request::new(&replacement);
    let raw = disabled.delivery();
    let proof = handler
        .0
        .verify(db, &raw, disabled.signed_tenant().ok_or("fixture tenant")?)
        .await
        .map_err(|_| "verification failed")?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await?;
    expect(
        handler
            .0
            .handle(db, &receiver_scope(db, &auth, 1).await?, &raw, proof)
            .await
            .is_err(),
        "disabling intake between callbacks refuses handling",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "webhook_disabled",
        Some(1),
        "disabling intake between callbacks persists webhook_disabled refusal",
    )
    .await?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await?;
    expect(
        !request.accepted(db, &handler, &auth).await,
        "nonce history survives secret rotation",
    )?;

    let parallel = Request::new(&secret);
    let first = parallel.clone();
    let first_handler = WebhookService(handler.0.clone());
    let second_handler = WebhookService(handler.0.clone());
    let auth_a = auth.clone();
    let auth_b = auth.clone();
    let (a, b) = bilibi_walkthrough_fixture::race(
        &pool,
        |mut work| async move { first.accepted(&mut work, &first_handler, &auth_a).await },
        |mut work| async move { parallel.accepted(&mut work, &second_handler, &auth_b).await },
    )
    .await?;
    expect(
        a != b,
        "concurrent requests with the same nonce serialize and only one succeeds",
    )?;
    let parallel = Request::new(&secret);
    let retry = parallel.retry(&secret);
    let before = counts(db).await?;
    let first_handler = WebhookService(handler.0.clone());
    let second_handler = WebhookService(handler.0.clone());
    let auth_a = auth.clone();
    let auth_b = auth.clone();
    let (a, b) = bilibi_walkthrough_fixture::race(
        &pool,
        |mut work| async move { parallel.accepted(&mut work, &first_handler, &auth_a).await },
        |mut work| async move { retry.accepted(&mut work, &second_handler, &auth_b).await },
    )
    .await?;
    expect(
        a && b && counts(db).await? == (before.0 + 2, before.1 + 1),
        "concurrent delivery retries store one receipt and two nonces",
    )?;

    // Simulate a scoped action failure after receipt SQL and mutation capture.
    let rollback = Request::new(&secret);
    let before = counts(db).await?;
    client.batch_execute("CREATE FUNCTION kc3_refuse_action() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event='people-connector.webhook' THEN RAISE EXCEPTION 'receipt audit unavailable'; END IF; RETURN NEW; END $$; CREATE TRIGGER kc3_refuse_action BEFORE INSERT ON base_audit_actions FOR EACH ROW EXECUTE FUNCTION kc3_refuse_action()").await?;
    expect(
        !rollback.accepted(db, &handler, &auth).await && counts(db).await? == before,
        "audit failure rolls back the nonce and receipt",
    )?;
    client.batch_execute("DROP TRIGGER kc3_refuse_action ON base_audit_actions; DROP FUNCTION kc3_refuse_action()").await?;
    expect(
        rollback.accepted(db, &handler, &auth).await,
        "retry succeeds after audit recovers with no spent nonce",
    )?;
    let nonce_hash = digest(rollback.value("x-people-nonce"));
    let row=client.query_one("SELECT count(*) FROM people_connector_webhook_nonces WHERE tenant_id=1 AND nonce_hash=$1",&[&nonce_hash]).await?;
    expect(
        row.get::<_, i64>(0) == 1,
        "retry stores exactly one hashed nonce",
    )?;

    let actions=client.query("SELECT actor_type,actor_id,system_principal,payload FROM base_audit_actions WHERE tenant_id=1 AND event='people-connector.webhook'",&[]).await?;
    let succeeded: Vec<_> = actions
        .iter()
        .filter(|r| r.get::<_, Value>(3)["result"] == "succeeded")
        .collect();
    let refused: Vec<_> = actions
        .iter()
        .filter(|r| r.get::<_, Value>(3)["result"] == "refused")
        .collect();
    expect(
        !succeeded.is_empty()
            && succeeded.iter().all(|r| {
                r.get::<_, String>(0) == "system"
                    && r.get::<_, i64>(1) == 0
                    && r.get::<_, Option<String>>(2).as_deref() == Some(WEBHOOK_IDENTIFIER)
                    && r.get::<_, Value>(3)["platform_company_id"] == 1
            }),
        "receipt actions use the company and the people-native principal",
    )?;
    expect(
        !refused.is_empty()
            && refused.iter().all(|r| {
                let payload = r.get::<_, Value>(3);
                let allowed_keys = payload.as_object().is_some_and(|map| {
                    map.keys()
                        .all(|k| matches!(k.as_str(), "result" | "reason" | "platform_company_id"))
                });
                r.get::<_, String>(0) == "system"
                    && r.get::<_, i64>(1) == 0
                    && r.get::<_, Option<String>>(2).as_deref() == Some(WEBHOOK_IDENTIFIER)
                    && allowed_keys
                    && payload["reason"].as_str().is_some_and(|s| !s.is_empty())
            }),
        "refused webhook actions record only fixed cause codes and confirmed company IDs",
    )?;
    expect(
        succeeded
            .iter()
            .any(|r| r.get::<_, Value>(3)["outcome"] == "duplicate")
            && succeeded
                .iter()
                .any(|r| r.get::<_, Value>(3)["outcome"] == "received"),
        "scoped audit distinguishes received and duplicate",
    )?;
    let leaked_headers: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM base_audit_actions WHERE event='people-connector.webhook' AND (payload::text LIKE '%' || $1 || '%' OR payload::text LIKE '%' || $2 || '%' OR payload::text LIKE '%' || $3 || '%' OR payload::text LIKE '%directory.changed%' OR payload::text LIKE '%not json%'))",
            &[
                &std::str::from_utf8(request.value("x-people-nonce"))?,
                &std::str::from_utf8(request.value("x-people-delivery"))?,
                &std::str::from_utf8(request.value("x-people-signature"))?,
            ],
        )
        .await?
        .get(0);
    expect(
        !leaked_headers,
        "webhook audit rows contain no nonce, delivery key, signature or request body",
    )?;
    let leaked:bool=client.query_one("SELECT EXISTS(SELECT 1 FROM base_audit_mutations WHERE old_values::text LIKE '%' || $1 || '%' OR new_values::text LIKE '%' || $1 || '%') OR EXISTS(SELECT 1 FROM base_audit_actions WHERE payload::text LIKE '%' || $1 || '%')",&[&secret]).await?.get(0);
    expect(!leaked, "audit contains no signing secret")?;
    let captured=client.query("SELECT new_values FROM base_audit_mutations WHERE auditable_type='people_connector_connection' AND new_values ? 'webhook_secret'",&[]).await?;
    expect(
        !captured.is_empty()
            && captured
                .iter()
                .all(|r| r.get::<_, Value>(0)["webhook_secret"] == "[redacted]"),
        "owner audit redaction also hides ciphertext",
    )?;
    expect(
        client
            .query_one(
                "SELECT count(*) FROM base_settings WHERE key LIKE 'people-connector.webhook.%'",
                &[],
            )
            .await?
            .get::<_, i64>(0)
            == 0,
        "webhook policy does not use login-scoped Settings overrides",
    )?;

    // Both setting bounds work through the facade and the registered handler.
    for (size, skew) in [(32, 1), (4096, 86400)] {
        let bounded = secret.repeat(64)[..size].to_owned();
        connector
            .put_webhook_settings(
                db,
                &manager,
                1,
                WebhookSettingsUpdate {
                    secret: Some(bounded.clone()),
                    max_skew_seconds: Some(skew),
                    ..Default::default()
                },
            )
            .await?;
        expect(
            Request::new(&bounded).accepted(db, &handler, &auth).await,
            "minimum and maximum secret/skew settings accept a signed notification",
        )?;
    }
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                max_skew_seconds: Some(300),
                ..Default::default()
            },
        )
        .await?;

    // Connection lifecycle must clear policy without erasing replay history.
    connector
        .configure_connection(db, &manager, 1, "fixture.other")
        .await?;
    expect(
        !Request::new(&secret).accepted(db, &handler, &auth).await,
        "foreign provider refuses native webhook delivery",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "unsupported_provider",
        Some(1),
        "foreign provider records unsupported_provider refusal",
    )
    .await?;
    let summary = connector.webhook_summary(db, &manager, 1).await?;
    expect(
        !summary.enabled && !summary.secret_stored && summary.max_skew_seconds == 300,
        "provider change clears all webhook policy values",
    )?;
    expect(
        matches!(
            connector
                .put_webhook_settings(db, &manager, 1, WebhookSettingsUpdate::default())
                .await,
            Err(ConnectorError::Unsupported)
        ),
        "foreign provider cannot configure native intake",
    )?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await?;
    MAPPING.store(2000, Ordering::SeqCst);
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    let summary = connector.webhook_summary(db, &manager, 1).await?;
    expect(
        !summary.enabled && !summary.secret_stored,
        "mapping change clears signing policy",
    )?;
    expect(
        !Request::new(&secret).accepted(db, &handler, &auth).await,
        "disabled connection refuses webhook delivery",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "connection_disabled",
        Some(1),
        "disabled connection records connection_disabled refusal",
    )
    .await?;
    connector.remove_connection(db, &manager, 1).await?;
    expect(
        counts(db).await? == (0, 0),
        "removing a connection captures and clears all replay history",
    )?;
    expect(
        !Request::new(&secret).accepted(db, &handler, &auth).await,
        "removed connection refuses webhook delivery",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "connection_missing",
        Some(1),
        "removed connection records connection_missing refusal",
    )
    .await?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    expect(
        !Request::new(&secret).accepted(db, &handler, &auth).await,
        "recreated connection requires a new configured policy",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "webhook_disabled",
        Some(1),
        "recreated connection without enabled intake records webhook_disabled refusal",
    )
    .await?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await?;

    let mut inactive_tenant = Request::new(&secret);
    inactive_tenant.set("x-people-tenant", b"99999");
    inactive_tenant.sign(&secret);
    let raw = inactive_tenant.delivery();
    expect(
        handler.0.verify(db, &raw, 99999).await.is_err(),
        "inactive or missing tenant refuses machine verification",
    )?;
    expect_refusal_reason(
        &client,
        99999,
        "tenant_inactive",
        None,
        "inactive tenant records tenant_inactive refusal",
    )
    .await?;

    let handle_guard = Request::new(&secret);
    let raw = handle_guard.delivery();
    let scope = receiver_scope(db, &auth, 1).await?;
    expect(
        handler
            .0
            .handle(db, &scope, &raw, Box::new(()))
            .await
            .is_err(),
        "wrong verification proof refuses in handling",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "invalid_verification",
        None,
        "wrong verification proof records invalid_verification refusal",
    )
    .await?;
    let proof = handler
        .0
        .verify(db, &raw, 1)
        .await
        .map_err(|_| "verification failed")?;
    expect(
        handler.0.handle(db, &manager, &raw, proof).await.is_err(),
        "user scope cannot record a machine receipt",
    )?;
    let (actor_type, actor_id, principal, payload) = latest_webhook_action(&client, 1).await?;
    expect(
        actor_type == "user"
            && actor_id == 1
            && principal.is_none()
            && payload
                == json!({"result": "refused", "reason": "invalid_principal", "platform_company_id": 1}),
        "non-webhook principal records invalid_principal refusal",
    )?;
    let proof = handler
        .0
        .verify(db, &raw, 1)
        .await
        .map_err(|_| "verification failed")?;
    let mut swapped_company = handle_guard.clone();
    swapped_company.set("x-people-company", b"2");
    let swapped_raw = swapped_company.delivery();
    expect(
        handler
            .0
            .handle(db, &scope, &swapped_raw, proof)
            .await
            .is_err(),
        "swapped company between verify and handle refuses",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "company_mismatch",
        Some(1),
        "swapped company between verify and handle records company_mismatch refusal",
    )
    .await?;
    let proof = handler
        .0
        .verify(db, &raw, 1)
        .await
        .map_err(|_| "verification failed")?;
    connector.remove_connection(db, &manager, 1).await?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    connector
        .put_webhook_settings(
            db,
            &manager,
            1,
            WebhookSettingsUpdate {
                secret: Some(secret.clone()),
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await?;
    expect(
        handler.0.handle(db, &scope, &raw, proof).await.is_err(),
        "recreated connection between verify and handle refuses",
    )?;
    expect_refusal_reason(
        &client,
        1,
        "connection_changed",
        Some(1),
        "recreated connection between verify and handle persists connection_changed refusal",
    )
    .await?;

    if let Ok(port) = std::env::var("WEBHOOK_PROOF_PORT") {
        let port = port.parse()?;
        let host = std::env::var("WEBHOOK_PROOF_HOST")?;
        let mutations: Arc<bilibi_database::MutationBoundary> =
            services.get("base/database.mutations")?;
        services
            .get::<bilibi_base::public::Public>(bilibi_base::public::SERVICE)?
            .bind_hostname(db, mutations.as_ref(), 1, &host, true)
            .await?
            .map_err(|_| std::io::Error::other("public hostname refused"))?;
        let request = Request::new(&secret);
        expect(
            request.http(port, &host)? == 202,
            "running host accepts a signed machine delivery",
        )?;
        expect(
            request.http(port, &host)? == 403,
            "running host refuses a spent nonce",
        )?;
        expect(
            request.retry(&secret).http(port, &host)? == 202,
            "running host acknowledges a signed retry",
        )?;
        let mut tampered = Request::new(&secret);
        tampered.body.push(b' ');
        expect(
            tampered.http(port, &host)? == 403,
            "running host refuses tampered raw bytes",
        )?;
        let mut conflict = request.retry(&secret);
        conflict.body.push(b' ');
        conflict.sign(&secret);
        expect(
            conflict.http(port, &host)? == 403,
            "running host refuses different bytes for a delivery key",
        )?;
        let after_commit = Request::new(&secret);
        let before = counts(db).await?;
        client.batch_execute("CREATE FUNCTION kc3_refuse_host_action() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event='webhook.delivery' THEN RAISE EXCEPTION 'host audit unavailable'; END IF; RETURN NEW; END $$; CREATE TRIGGER kc3_refuse_host_action BEFORE INSERT ON base_audit_actions FOR EACH ROW EXECUTE FUNCTION kc3_refuse_host_action()").await?;
        let status = after_commit.http(port, &host)?;
        client.batch_execute("DROP TRIGGER kc3_refuse_host_action ON base_audit_actions; DROP FUNCTION kc3_refuse_host_action()").await?;
        expect(
            status == 202 && counts(db).await? == (before.0 + 1, before.1 + 1),
            "host audit failure still answers 202 after the module receipt commits",
        )?;
        expect(
            after_commit.retry(&secret).http(port, &host)? == 202
                && counts(db).await? == (before.0 + 2, before.1 + 1),
            "a fresh-nonce retry deduplicates work committed before host audit failed",
        )?;
    }
    expect(
        connector
            .webhook_summary(db, &manager, 1)
            .await?
            .last_received_at
            .is_some()
            == std::env::var("WEBHOOK_PROOF_PORT").is_ok(),
        "summary reports the last first receipt",
    )?;
    println!("KC3 webhook walkthrough complete");
    Ok(())
}
