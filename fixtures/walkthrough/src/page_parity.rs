//! Browser/AI parity and permission refusal proofs for all migrated
//! `people_connector/connector` page writes.
use bilibi_agent::{
    code_challenge, AgentAccess, AgentClaims, AuthorizeParams, ClientRegistration, CodeExchange,
    OAuthError,
};
use bilibi_agent_api::{
    page::{inventory, PageContracts},
    plans::{CommitReview, PlanAuthority, PlanIdentity, PlannedOperation, Plans},
    Registry,
};
use bilibi_authz::grants::{Direct, Grants};
use bilibi_database::{page_write, Error, MutationBoundary};
use bilibi_database_pool::pool;
use bilibi_module_registry::{
    contributions::{PageWrites, Pending, HOST_WRITES, PAGE_WRITES},
    Catalog, Services,
};
use bilibi_people_connector_connector::{ConnectionState, Connector, MANAGE, SERVICE, VIEW};
use bilibi_tenancy::{Authentication, ProofFuture, Scope};
use bilibi_ui::page::{LiveBody, LiveInput, LiveRequest, LiveState, PageRequest, PageService};
use bilibi_user::UserService;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use tokio_postgres::Transaction;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const CONNECTIONS_PAGE: &str = "people_connector/connector.connections_pages";
const OPERATIONS_PAGE: &str = "people_connector/connector.operations_pages";
const FILES_PAGE: &str = "people_connector/connector.files_pages";
const BACKUPS_PAGE: &str = "people_connector/connector.backups_pages";

const RESOURCE: &str = "https://bilibi.localhost/mcp";
const CALLBACK: &str = "https://chatgpt.com/connector_platform_oauth_redirect";

struct AgentAuthority<'a> {
    access: &'a AgentAccess,
    claims: AgentClaims,
}

impl PlanAuthority for AgentAuthority<'_> {
    fn verify<'a>(&'a self, tx: &'a Transaction<'_>) -> ProofFuture<'a, PlanIdentity> {
        Box::pin(async move {
            let scope = self
                .access
                .prove(tx, &self.claims, true, "connector-page-parity", None)
                .await
                .map_err(|error| match error {
                    OAuthError::Other(error) => error,
                    _ => Error::Unauthorized,
                })?;
            Ok(PlanIdentity {
                scope,
                credential_binding: format!("agent-connection:{}", self.claims.connection),
            })
        })
    }
}

fn require(ok: bool, label: &str) -> Result<()> {
    if !ok {
        return Err(format!("FAIL {label}").into());
    }
    println!("ok   {label}");
    Ok(())
}

async fn mount(
    db: &mut bilibi_database::Db,
    services: &Services,
    scope: &Scope,
    service: &str,
    operation: &'static str,
    company: &str,
) -> Result<Box<dyn LiveState<Scope, Error>>> {
    let page = services.get::<PageService<Scope, Error>>(service)?;
    Ok(page
        .0
        .mount(PageRequest {
            db,
            operation,
            scope: Some(scope),
            path: &HashMap::new(),
            query: &HashMap::from([("company_id".into(), company.into())]),
            body: &[],
            framed: false,
        })
        .await?
        .ok_or("live page missing")?)
}

async fn event(
    db: &mut bilibi_database::Db,
    page: &mut dyn LiveState<Scope, Error>,
    scope: &Scope,
    credential: &str,
    payload: Value,
) -> Result<LiveBody> {
    let mut flat = serde_json::Map::new();
    for (key, value) in payload.as_object().ok_or("event object missing")? {
        if let Some(fields) = value.as_object() {
            for (field, value) in fields {
                flat.insert(format!("{key}[{field}]"), value.clone());
            }
        } else {
            flat.insert(key.clone(), value.clone());
        }
    }
    let payload = Value::Object(flat);
    Ok(page
        .update(LiveRequest {
            db,
            scope,
            credential,
            input: LiveInput::Event(&payload),
        })
        .await?)
}

async fn agent_grant<'a>(
    db: &mut bilibi_database::Db,
    access: &'a AgentAccess,
    browser: &Scope,
    client_id: &str,
) -> Result<AgentAuthority<'a>> {
    let verifier = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let params = AuthorizeParams {
        client_id: client_id.into(),
        redirect_uri: CALLBACK.into(),
        response_type: "code".into(),
        resource: RESOURCE.into(),
        scope: None,
        code_challenge: code_challenge(&verifier),
        code_challenge_method: "S256".into(),
        state: None,
    };
    let code = access
        .authorize(db, browser, &params, RESOURCE)
        .await
        .map_err(|e| format!("oauth authorize failed: {e}"))?;
    let tokens = access
        .exchange_code(
            db,
            &CodeExchange {
                code,
                client_id: client_id.into(),
                redirect_uri: CALLBACK.into(),
                code_verifier: verifier,
                resource: RESOURCE.into(),
            },
            RESOURCE,
        )
        .await
        .map_err(|e| format!("oauth exchange failed: {e}"))?;
    let claims = access
        .authenticate(db, &tokens.access_token, Some(RESOURCE))
        .await
        .map_err(|e| format!("oauth authenticate failed: {e}"))?;
    Ok(AgentAuthority { access, claims })
}

async fn agent_commit(
    db: &mut bilibi_database::Db,
    plans: &Plans,
    authority: &AgentAuthority<'_>,
    key: &str,
    input: Value,
) -> std::result::Result<Value, bilibi_agent_api::Error> {
    let scope = authority
        .access
        .seal(db, &authority.claims, key, None)
        .await
        .map_err(|_| bilibi_agent_api::Error::Backend(Error::Unauthorized))?;
    plans
        .commit_with_review(
            db,
            &scope,
            authority,
            &[PlannedOperation {
                key: key.into(),
                input,
            }],
            CommitReview::Standard,
        )
        .await
}

async fn audit_count(db: &bilibi_database::Db, event: &str) -> Result<i64> {
    let count: i64 = db
        .get()
        .await?
        .query_one(
            "SELECT count(*) FROM base_audit_actions WHERE tenant_id = 1 AND event = $1",
            &[&event],
        )
        .await?
        .get(0);
    Ok(count)
}

fn sync_key(html: &str) -> Result<String> {
    let part = html
        .split("id=\"people-connections-synchronise\"")
        .nth(1)
        .ok_or("sync button missing")?;
    let key = part
        .split("value=\"")
        .nth(1)
        .ok_or("page key missing")?
        .split('"')
        .next()
        .ok_or("page key missing")?;
    Ok(key.into())
}

fn agent_refused(error: &bilibi_agent_api::Error, key: &str) -> bool {
    match error {
        bilibi_agent_api::Error::Forbidden
        | bilibi_agent_api::Error::Backend(Error::Forbidden | Error::Unauthorized) => true,
        bilibi_agent_api::Error::PlanRejected(results) => {
            results[0]["key"] == key && results[0]["error"]["code"] == "missing_capability"
        }
        _ => false,
    }
}

fn check_inventory(catalog: &Catalog) -> Result<()> {
    println!("-- the browser action inventory");
    let rows = inventory(catalog)?;
    require(
        !rows
            .iter()
            .any(|row| row.starts_with("people_connector/") && row.contains("\t*\t")),
        "no people_connector inventory row is a wildcard",
    )?;
    for consumer in [PAGE_WRITES, HOST_WRITES] {
        for entry in catalog.entries::<PageWrites>(consumer)? {
            let writes = entry.get::<PageWrites>()?;
            if !writes.service.starts_with("people_connector/") {
                continue;
            }
            let has_legacy = writes
                .pending
                .entries()
                .iter()
                .any(|p| matches!(p, Pending::Events { .. } | Pending::Every { .. }));
            require(
                !has_legacy,
                &format!(
                    "{} keeps no legacy Pending::Events or Pending::Every",
                    writes.service
                ),
            )?;
        }
    }
    let expected = [
        (
            CONNECTIONS_PAGE,
            "configure",
            "operation\tpeople_connector.connector.connection.configure",
        ),
        (
            CONNECTIONS_PAGE,
            "set_enabled",
            "operation\tpeople_connector.connector.connection.set_enabled",
        ),
        (
            CONNECTIONS_PAGE,
            "remove",
            "operation\tpeople_connector.connector.connection.remove",
        ),
        (
            CONNECTIONS_PAGE,
            "resolve_issue",
            "operation\tpeople_connector.connector.issue.resolve",
        ),
        (
            CONNECTIONS_PAGE,
            "save_policy",
            "operation\tpeople_connector.connector.sync_policy.save",
        ),
        (CONNECTIONS_PAGE, "save_credential", "human-only\t"),
        (CONNECTIONS_PAGE, "save_webhook", "human-only\t"),
        (CONNECTIONS_PAGE, "synchronise", "temporary\t"),
        (
            OPERATIONS_PAGE,
            "run_doctor",
            "operation\tpeople_connector.connector.doctor.run",
        ),
        (
            OPERATIONS_PAGE,
            "save_policy",
            "operation\tpeople_connector.connector.retention_policy.save",
        ),
        (OPERATIONS_PAGE, "purge", "temporary\t"),
        (
            FILES_PAGE,
            "save_policy",
            "operation\tpeople_connector.connector.file_policy.save",
        ),
        (FILES_PAGE, "import", "temporary\t"),
        (FILES_PAGE, "export", "temporary\t"),
        (FILES_PAGE, "purge", "temporary\t"),
        (
            BACKUPS_PAGE,
            "save_policy",
            "operation\tpeople_connector.connector.backup_policy.save",
        ),
        (BACKUPS_PAGE, "backup", "temporary\t"),
        (BACKUPS_PAGE, "preview", "temporary\t"),
        (BACKUPS_PAGE, "restore", "temporary\t"),
        (BACKUPS_PAGE, "recover", "temporary\t"),
        (BACKUPS_PAGE, "purge", "temporary\t"),
        (BACKUPS_PAGE, "retry_purge", "temporary\t"),
    ];
    for (service, event, needle) in expected {
        let prefix = format!("{service}\t{event}\t{needle}");
        require(
            rows.iter().any(|row| row.starts_with(&prefix)),
            &format!("{service} {event} is classified as {needle}"),
        )?;
    }
    Ok(())
}

pub(super) async fn run(url: &str) -> Result<()> {
    bilibi_base::link();
    bilibi_core::link();
    bilibi_domains::link();
    bilibi_extensions::link();
    let pool = pool(url)?;
    let mut unit = pool.open();
    let db = &mut unit;
    let modules = bilibi_module_registry::discover()?;
    let catalog = Catalog::discover(&modules)?;
    bilibi_database::migrate(db, &modules).await?;
    bilibi_walkthrough_fixture::install(db).await?;
    bilibi_walkthrough_fixture::set_instance_role(db, "development").await?;

    let mut services = Services::default();
    services.provide("bootstrap.independent", Arc::new(pool.independent()))?;
    services.provide("bootstrap.background", Arc::new(pool.background()))?;
    services.provide("bootstrap.composition", Arc::new(bilibi_web::composition()))?;
    services.install(&modules)?;
    services
        .get::<bilibi_base::step_up::StepUp>(bilibi_base::step_up::SERVICE)?
        .set_enforced(false);

    // Re-running the connector service factory in the same OS process rebinds FACADE cleanly.
    let connector_service = modules
        .iter()
        .find(|m| m.id == "people_connector/connector")
        .and_then(|m| m.services.iter().find(|s| s.id == SERVICE))
        .ok_or("connector service missing")?;
    require(
        (connector_service.factory)(&services).is_ok(),
        "re-running people_connector/connector service factory rebinds FACADE cleanly",
    )?;

    check_inventory(&catalog)?;

    let grants = services.get::<Grants>("base/authz.grants")?;
    grants.reconcile(db).await?;
    let auth = services.get::<Authentication>("base/tenancy.authentication")?;
    let admin = {
        let client = bilibi_walkthrough_fixture::checking().await?;
        auth.authenticate(&**client, 1, 4, "page-parity".into())
            .await?
    };
    for key in [VIEW, MANAGE] {
        grants
            .set_direct(
                db,
                &admin,
                1,
                key,
                Some(Direct::Allow(bilibi_authz::Reach::All)),
            )
            .await?;
    }

    let users = services.get::<UserService>("core/user.accounts")?;
    let login = users
        .login(
            db,
            "manager@example.test",
            bilibi_walkthrough_fixture::PASSWORD,
        )
        .await
        .map_err(|_| "manager login refused")?;
    let token = login.token;
    let manager = {
        let client = db.get().await?;
        users.sessions.check(&**client, &token).await?
    };

    let access = services.get::<AgentAccess>("core/agent.grants")?;
    let plans = services.get::<Plans>("base/agent_api.plans")?;
    let registry = services.get::<Registry>("base/agent_api.registry")?;
    let page_contracts = services.get::<PageContracts>(bilibi_agent_api::page::SERVICE)?;
    let connector = services.get::<Connector>(SERVICE)?;
    let boundary = services.get::<MutationBoundary>("base/database.mutations")?;

    let oauth = access
        .register_client(
            db,
            &ClientRegistration {
                client_name: Some("People connector parity walkthrough".into()),
                redirect_uris: vec![CALLBACK.into()],
                token_endpoint_auth_method: None,
                grant_types: None,
                response_types: None,
                scope: None,
            },
        )
        .await
        .map_err(|e| format!("register_client failed: {e}"))?;
    let client_id = oauth["client_id"].as_str().ok_or("missing client_id")?;
    let agent = agent_grant(db, &access, &manager, client_id).await?;

    // Human-only events are never registered as AI Connect operations.
    {
        let client = db.get().await?;
        require(
            registry
                .describe(
                    &**client,
                    &manager,
                    "people_connector.connector.credential.save",
                )
                .await
                .is_err()
                && registry
                    .describe(
                        &**client,
                        &manager,
                        "people_connector.connector.webhook.save",
                    )
                    .await
                    .is_err(),
            "human-only credential and webhook events are not AI Connect operations",
        )?;
    }

    println!("-- browser and AI Connect parity");
    let mut conn_page = mount(
        db,
        &services,
        &manager,
        CONNECTIONS_PAGE,
        "connections",
        "1",
    )
    .await?;
    let mut ops_page = mount(db, &services, &manager, OPERATIONS_PAGE, "operations", "1").await?;
    let mut files_page = mount(db, &services, &manager, FILES_PAGE, "files", "1").await?;
    let mut backups_page = mount(db, &services, &manager, BACKUPS_PAGE, "backups", "1").await?;

    // 1. configure
    let before = audit_count(db, "people_connector.connector.connection.configure").await?;
    let body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "configure", "provider_id": "people.native"}),
    )
    .await?;
    require(
        body.html.contains("Connection saved.")
            && connector.status(db, &manager, 1).await?.state == ConnectionState::Disabled
            && audit_count(db, "people_connector.connector.connection.configure").await?
                == before + 1,
        "browser configure calls people_connector.connector.connection.configure",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.configure",
        json!({"company_id": 1, "provider_id": "people.native"}),
    )
    .await
    .map_err(|e| format!("agent configure failed: {e}"))?;
    require(
        connector
            .status(db, &manager, 1)
            .await?
            .provider_id
            .as_deref()
            == Some("people.native")
            && audit_count(db, "people_connector.connector.connection.configure").await?
                == before + 2,
        "AI Connect configure matches browser and records same audit",
    )?;

    // 2. set_enabled
    let before = audit_count(db, "people_connector.connector.connection.set_enabled").await?;
    let enabled_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "set_enabled", "enabled": "true"}),
    )
    .await?;
    require(
        enabled_body.html.contains("Connection enabled.")
            && connector.status(db, &manager, 1).await?.state == ConnectionState::Enabled
            && audit_count(db, "people_connector.connector.connection.set_enabled").await?
                == before + 1,
        "browser set_enabled calls people_connector.connector.connection.set_enabled",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.set_enabled",
        json!({"company_id": 1, "enabled": false}),
    )
    .await
    .map_err(|e| format!("agent set_enabled(false) failed: {e}"))?;
    require(
        connector.status(db, &manager, 1).await?.state == ConnectionState::Disabled
            && audit_count(db, "people_connector.connector.connection.set_enabled").await?
                == before + 2,
        "AI Connect set_enabled matches browser and records same audit",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.set_enabled",
        json!({"company_id": 1, "enabled": true}),
    )
    .await
    .map_err(|e| format!("agent set_enabled(true) failed: {e}"))?;

    // 3. save_policy (sync_policy)
    let before = audit_count(db, "people_connector.connector.sync_policy.save").await?;
    let sync_pol_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "policy": {"page_limit": "125", "max_age_minutes": "120", "run_timeout_minutes": "10"}}),
    )
    .await?;
    require(
        sync_pol_body.html.contains("Synchronisation policy saved.")
            && connector
                .sync_summary(db, &manager, 1)
                .await?
                .policy
                .page_limit
                == 125
            && audit_count(db, "people_connector.connector.sync_policy.save").await? == before + 1,
        "browser sync save_policy calls people_connector.connector.sync_policy.save",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.sync_policy.save",
        json!({"company_id": 1, "page_limit": 200}),
    )
    .await
    .map_err(|e| format!("agent save_sync_policy failed: {e}"))?;
    let sync_pol = connector.sync_summary(db, &manager, 1).await?.policy;
    require(
        sync_pol.page_limit == 200
            && sync_pol.max_age_minutes == 120
            && audit_count(db, "people_connector.connector.sync_policy.save").await? == before + 2,
        "AI Connect sync_policy.save matches browser and records same audit",
    )?;

    // 4. synchronise (Pending::Temporary) + resolve_issue (shared contract)
    let synced_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "synchronise", "key": sync_key(&enabled_body.html)?}),
    )
    .await?;
    require(
        synced_body.html.contains("Synchronisation: succeeded."),
        "temporary synchronise browser event still runs",
    )?;
    let issues = connector.sync_summary(db, &manager, 1).await?.open_issues;
    require(!issues.is_empty(), "fixture sync produced an open issue")?;
    let issue_id = issues[0].id;
    let before = audit_count(db, "people_connector.connector.issue.resolve").await?;
    let resolved_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "resolve_issue", "id": issue_id.to_string()}),
    )
    .await?;
    require(
        resolved_body.html.contains("Issue marked resolved.")
            && connector
                .sync_summary(db, &manager, 1)
                .await?
                .open_issues
                .is_empty()
            && audit_count(db, "people_connector.connector.issue.resolve").await? == before + 1,
        "browser resolve_issue calls people_connector.connector.issue.resolve",
    )?;
    // Reopen a fresh issue via full sync and resolve via AI Connect.
    let key2 = sync_key(&resolved_body.html)?;
    event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "synchronise", "key": key2, "full": "true"}),
    )
    .await?;
    let issue_id2 = connector.sync_summary(db, &manager, 1).await?.open_issues[0].id;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.issue.resolve",
        json!({"company_id": 1, "issue_id": issue_id2}),
    )
    .await
    .map_err(|e| format!("agent resolve_issue failed: {e}"))?;
    require(
        connector
            .sync_summary(db, &manager, 1)
            .await?
            .open_issues
            .is_empty()
            && audit_count(db, "people_connector.connector.issue.resolve").await? == before + 2,
        "AI Connect issue.resolve matches browser and records same audit",
    )?;

    // 5. operations: run_doctor & save_policy
    let before = audit_count(db, "people_connector.connector.doctor.run").await?;
    let doc_body = event(
        db,
        ops_page.as_mut(),
        &manager,
        &token,
        json!({"type": "run_doctor"}),
    )
    .await?;
    require(
        doc_body.html.contains("Health check recorded.")
            && audit_count(db, "people_connector.connector.doctor.run").await? == before + 1,
        "browser run_doctor calls people_connector.connector.doctor.run",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.doctor.run",
        json!({"company_id": 1}),
    )
    .await
    .map_err(|e| format!("agent run_doctor failed: {e}"))?;
    require(
        audit_count(db, "people_connector.connector.doctor.run").await? == before + 2,
        "AI Connect doctor.run matches browser and records same audit",
    )?;

    let before = audit_count(db, "people_connector.connector.retention_policy.save").await?;
    event(
        db,
        ops_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "id": "1", "field": "sync_days", "value": "45"}),
    )
    .await?;
    require(
        connector.retention_policy(db, &manager, 1).await?.sync_days == Some(45)
            && audit_count(db, "people_connector.connector.retention_policy.save").await?
                == before + 1,
        "browser retention save_policy calls people_connector.connector.retention_policy.save",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.retention_policy.save",
        json!({"company_id": 1, "sync_days": null, "batch_size": 50}),
    )
    .await
    .map_err(|e| format!("agent retention_policy.save failed: {e}"))?;
    let ret = connector.retention_policy(db, &manager, 1).await?;
    require(
        ret.sync_days.is_none()
            && ret.batch_size == 50
            && audit_count(db, "people_connector.connector.retention_policy.save").await?
                == before + 2,
        "AI Connect retention_policy.save matches browser and records same audit",
    )?;

    // 6. files: save_policy
    let before = audit_count(db, "people_connector.connector.file_policy.save").await?;
    let fp_body = event(
        db,
        files_page.as_mut(),
        &manager,
        &token,
        json!({
            "type": "save_policy",
            "policy": {
                "enabled": "true",
                "json_enabled": "true",
                "max_bytes": "2048",
                "max_records": "200",
                "stale_minutes": "20"
            }
        }),
    )
    .await?;
    require(
        fp_body.html.contains("File policy saved.")
            && connector
                .file_summary(db, &manager, 1)
                .await?
                .policy
                .max_bytes
                == 2048
            && audit_count(db, "people_connector.connector.file_policy.save").await? == before + 1,
        "browser file save_policy calls people_connector.connector.file_policy.save",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.file_policy.save",
        json!({
            "company_id": 1,
            "enabled": true,
            "json_enabled": true,
            "max_bytes": 4096,
            "max_records": 300,
            "stale_minutes": 25
        }),
    )
    .await
    .map_err(|e| format!("agent file_policy.save failed: {e}"))?;
    require(
        connector
            .file_summary(db, &manager, 1)
            .await?
            .policy
            .max_bytes
            == 4096
            && audit_count(db, "people_connector.connector.file_policy.save").await? == before + 2,
        "AI Connect file_policy.save matches browser and records same audit",
    )?;

    // 7. backups: save_policy
    let before = audit_count(db, "people_connector.connector.backup_policy.save").await?;
    event(
        db,
        backups_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "id": "1", "field": "retention_days", "value": "60"}),
    )
    .await?;
    require(
        connector
            .backups()
            .summary(db, &manager, 1)
            .await?
            .policy
            .retention_days
            == 60
            && audit_count(db, "people_connector.connector.backup_policy.save").await?
                == before + 1,
        "browser backup save_policy calls people_connector.connector.backup_policy.save",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.backup_policy.save",
        json!({"company_id": 1, "retention_days": 45, "preview_minutes": 15}),
    )
    .await
    .map_err(|e| format!("agent backup_policy.save failed: {e}"))?;
    let bp = connector.backups().summary(db, &manager, 1).await?.policy;
    require(
        bp.retention_days == 45
            && bp.preview_minutes == 15
            && audit_count(db, "people_connector.connector.backup_policy.save").await?
                == before + 2,
        "AI Connect backup_policy.save matches browser and records same audit",
    )?;

    // 8. schema/validation error mapping and authorize-before-validate guards
    let empty_batch = event(
        db,
        ops_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "id": "1", "field": "batch_size", "value": ""}),
    )
    .await?;
    let empty_retry = event(
        db,
        ops_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "id": "1", "field": "retry_minutes", "value": ""}),
    )
    .await?;
    let retention_msg = "Enter a whole number within the stated range, or clear a retention period to keep records.";
    require(
        empty_batch.html.contains(retention_msg)
            && empty_retry.html.contains(retention_msg)
            && !empty_batch.html.contains("Record kept because the operation failed")
            && !empty_retry.html.contains("Record kept because the operation failed"),
        "empty non-nullable retention fields render InvalidRetentionPolicy instead of generic failure",
    )?;

    let long_provider = "x".repeat(120);
    let long_provider_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "configure", "provider_id": long_provider}),
    )
    .await?;
    require(
        long_provider_body
            .html
            .contains("That provider is not installed. Choose another.")
            && !long_provider_body
                .html
                .contains("Workforce identity is unavailable"),
        "over-100-byte provider_id renders Unsupported instead of workforce failure",
    )?;

    // Cross-tenant company with out-of-range retention field must fail authorize (NotFound), not InvalidInput.
    let cross_tenant_preview = plans
        .preview(
            db,
            &agent,
            &[PlannedOperation {
                key: "people_connector.connector.retention_policy.save".into(),
                input: json!({"company_id": 100, "batch_size": 0}),
            }],
        )
        .await?;
    let cross_tenant_commit = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.retention_policy.save",
        json!({"company_id": 100, "batch_size": 0}),
    )
    .await;
    let is_not_found = |e: &bilibi_agent_api::Error| match e {
        bilibi_agent_api::Error::NotFound | bilibi_agent_api::Error::Backend(Error::NotFound) => {
            true
        }
        bilibi_agent_api::Error::PlanRejected(results) => {
            results[0]["error"]["code"] == "not_found"
        }
        _ => false,
    };
    require(
        cross_tenant_preview["valid"] == false
            && cross_tenant_preview["results"][0]["error"]["code"] == "not_found"
            && cross_tenant_commit.as_ref().is_err_and(is_not_found),
        "retention_policy.save checks company authorization before validating out-of-range fields (cross-tenant)",
    )?;

    grants
        .set_direct(db, &admin, 1, MANAGE, Some(Direct::Deny))
        .await?;
    let preview_unauth = plans
        .preview(
            db,
            &agent,
            &[PlannedOperation {
                key: "people_connector.connector.retention_policy.save".into(),
                input: json!({"company_id": 1, "batch_size": 0}),
            }],
        )
        .await?;
    let commit_unauth = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.retention_policy.save",
        json!({"company_id": 1, "batch_size": 0}),
    )
    .await;
    grants
        .set_direct(
            db,
            &admin,
            1,
            MANAGE,
            Some(Direct::Allow(bilibi_authz::Reach::All)),
        )
        .await?;
    require(
        preview_unauth["valid"] == false
            && preview_unauth["results"][0]["error"]["code"] == "missing_capability"
            && commit_unauth.as_ref().is_err_and(|e| {
                agent_refused(e, "people_connector.connector.retention_policy.save")
            }),
        "retention_policy.save refuses revoked capability before validating out-of-range fields",
    )?;

    // 9. permit enforcement: contracted events refuse uncontracted facade writes
    println!("-- the permits refuse uncontracted writes");
    let mut forged_failed = true;
    for (service, name) in [
        (CONNECTIONS_PAGE, "configure"),
        (OPERATIONS_PAGE, "run_doctor"),
    ] {
        let permit = page_contracts.permit(service, name);
        let client = db.get_mut().await?;
        let attempt = page_write::during(
            page_write::Event {
                service,
                name: name.into(),
                permit,
            },
            boundary.begin(
                client,
                manager.mutation_context("people-connector.forged_facade"),
            ),
        )
        .await;
        forged_failed &= matches!(attempt, Err(Error::Internal));
    }
    require(
        forged_failed,
        "under configure and run_doctor permits an uncontracted facade write is refused",
    )?;

    // 9. permission refusal without a write
    println!("-- permission refusal without a write");
    let before_sync = connector.sync_summary(db, &manager, 1).await?.policy;
    let before_ret = connector.retention_policy(db, &manager, 1).await?;
    let before_file = connector.file_summary(db, &manager, 1).await?.policy;
    let before_backup = connector.backups().summary(db, &manager, 1).await?.policy;
    let before_audits = (
        audit_count(db, "people_connector.connector.sync_policy.save").await?,
        audit_count(db, "people_connector.connector.doctor.run").await?,
        audit_count(db, "people_connector.connector.file_policy.save").await?,
        audit_count(db, "people_connector.connector.backup_policy.save").await?,
        audit_count(db, "people_connector.connector.connection.remove").await?,
    );
    grants
        .set_direct(db, &admin, 1, MANAGE, Some(Direct::Deny))
        .await?;

    let b_sync = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "policy": {"page_limit": "99", "max_age_minutes": "60", "run_timeout_minutes": "5"}}),
    )
    .await?;
    let a_sync = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.sync_policy.save",
        json!({"company_id": 1, "page_limit": 99}),
    )
    .await;
    let b_doc = event(
        db,
        ops_page.as_mut(),
        &manager,
        &token,
        json!({"type": "run_doctor"}),
    )
    .await?;
    let a_doc = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.doctor.run",
        json!({"company_id": 1}),
    )
    .await;
    let b_file = event(
        db,
        files_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "policy": {"enabled": "false", "json_enabled": "false", "max_bytes": "1024", "max_records": "10", "stale_minutes": "5"}}),
    )
    .await?;
    let a_file = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.file_policy.save",
        json!({"company_id": 1, "enabled": false, "json_enabled": false, "max_bytes": 1024, "max_records": 10, "stale_minutes": 5}),
    )
    .await;
    let b_backup = event(
        db,
        backups_page.as_mut(),
        &manager,
        &token,
        json!({"type": "save_policy", "id": "1", "field": "retention_days", "value": "99"}),
    )
    .await?;
    let a_backup = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.backup_policy.save",
        json!({"company_id": 1, "retention_days": 99}),
    )
    .await;
    let a_remove = agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.remove",
        json!({"company_id": 1}),
    )
    .await;

    grants
        .set_direct(
            db,
            &admin,
            1,
            MANAGE,
            Some(Direct::Allow(bilibi_authz::Reach::All)),
        )
        .await?;

    let after_audits = (
        audit_count(db, "people_connector.connector.sync_policy.save").await?,
        audit_count(db, "people_connector.connector.doctor.run").await?,
        audit_count(db, "people_connector.connector.file_policy.save").await?,
        audit_count(db, "people_connector.connector.backup_policy.save").await?,
        audit_count(db, "people_connector.connector.connection.remove").await?,
    );
    require(
        b_sync.html.contains("You cannot change connections")
            && b_doc.html.contains("must have permission")
            && b_file.html.contains("You cannot change connections")
            && b_backup.html.contains("management permission is required")
            && a_sync
                .as_ref()
                .is_err_and(|e| agent_refused(e, "people_connector.connector.sync_policy.save"))
            && a_doc
                .as_ref()
                .is_err_and(|e| agent_refused(e, "people_connector.connector.doctor.run"))
            && a_file
                .as_ref()
                .is_err_and(|e| agent_refused(e, "people_connector.connector.file_policy.save"))
            && a_backup
                .as_ref()
                .is_err_and(|e| agent_refused(e, "people_connector.connector.backup_policy.save"))
            && a_remove
                .as_ref()
                .is_err_and(|e| agent_refused(e, "people_connector.connector.connection.remove"))
            && connector.sync_summary(db, &manager, 1).await?.policy == before_sync
            && connector.retention_policy(db, &manager, 1).await? == before_ret
            && connector.file_summary(db, &manager, 1).await?.policy == before_file
            && connector
                .backups()
                .summary(db, &manager, 1)
                .await?
                .policy
                .retention_days
                == before_backup.retention_days
            && connector.status(db, &manager, 1).await?.state == ConnectionState::Enabled
            && after_audits == before_audits,
        "revoked capability refuses both browser and AI Connect writes with no mutation",
    )?;

    // 10. remove (browser ConfirmDialog + AI Connect)
    let before = audit_count(db, "people_connector.connector.connection.remove").await?;
    event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "request_remove"}),
    )
    .await?;
    let removed_body = event(
        db,
        conn_page.as_mut(),
        &manager,
        &token,
        json!({"type": "remove"}),
    )
    .await?;
    require(
        removed_body.html.contains("Connection removed.")
            && connector.status(db, &manager, 1).await?.state == ConnectionState::Disconnected
            && audit_count(db, "people_connector.connector.connection.remove").await? == before + 1,
        "browser confirmed remove calls people_connector.connector.connection.remove",
    )?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.configure",
        json!({"company_id": 1, "provider_id": "people.native"}),
    )
    .await
    .map_err(|e| format!("agent reconfigure before remove failed: {e}"))?;
    agent_commit(
        db,
        &plans,
        &agent,
        "people_connector.connector.connection.remove",
        json!({"company_id": 1}),
    )
    .await
    .map_err(|e| format!("agent remove failed: {e}"))?;
    require(
        connector.status(db, &manager, 1).await?.state == ConnectionState::Disconnected
            && audit_count(db, "people_connector.connector.connection.remove").await? == before + 2,
        "AI Connect connection.remove matches browser and records same audit",
    )?;

    users.logout(db, &token, &manager.csrf).await?;
    println!("all people_connector page-write parity checks passed");
    Ok(())
}
