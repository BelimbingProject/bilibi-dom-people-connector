//! KU1: company-target and refusal checks through the installed live page services.
//! Run after People's workforce-settings setup and the Connector's mounted sweep.
use bilibi_authz::grants::Grants;
use bilibi_database::Error;
use bilibi_database_pool::pool;
use bilibi_module_registry::Services;
use bilibi_people_connector_connector::{Connector, MANAGE, SERVICE};
use bilibi_tenancy::{Authentication, Scope};
use bilibi_ui::page::{LiveBody, LiveInput, LiveRequest, LiveState, PageRequest, PageService};
use bilibi_user::UserService;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn prove(condition: bool, label: &str) -> Result<()> {
    if !condition {
        return Err(format!("KU1 FAILED: {label}").into());
    }
    println!("KU1 proved: {label}");
    Ok(())
}
async fn mount(
    db: &mut bilibi_database::Db,
    services: &Services,
    scope: &Scope,
    operation: &'static str,
    company: &str,
) -> Result<Box<dyn LiveState<Scope, Error>>> {
    let page = services.get::<PageService<Scope, Error>>(&format!(
        "people_connector/connector.{operation}_pages"
    ))?;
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
    Ok(page
        .update(LiveRequest {
            db,
            scope,
            credential,
            input: LiveInput::Event(&payload),
        })
        .await?)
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
    let client = db.get().await?;
    let auth = services.get::<Authentication>("base/tenancy.authentication")?;
    let admin = auth
        .authenticate(&**client, 1, 4, "KU1 proof".into())
        .await?;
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
    let grants = services.get::<Grants>("base/authz.grants")?;
    let connector = services.get::<Connector>(SERVICE)?;

    // Explicit unavailable selections cannot become writes on a default company.
    for operation in ["connections", "files", "operations", "backups"] {
        for company in ["", "invalid", "100", "999999"] {
            let mut page = mount(db, &services, &manager, operation, company).await?;
            let result = event(
                db,
                page.as_mut(),
                &manager,
                &token,
                json!({"type":"clear-flash"}),
            )
            .await?;
            prove(
                result.query.get("company_id").is_some_and(String::is_empty)
                    && result.html.contains("value=\"\" selected")
                    && !result.html.contains("id=\"people-files-export\"")
                    && !result.html.contains("id=\"people-backups-create\""),
                &format!("{operation} keeps an explicit unavailable company unselected"),
            )?;
            let reloaded = page
                .update(LiveRequest {
                    db,
                    scope: &manager,
                    credential: &token,
                    input: LiveInput::Params(&result.query),
                })
                .await?;
            prove(
                reloaded
                    .query
                    .get("company_id")
                    .is_some_and(String::is_empty),
                &format!("{operation} preserves the unavailable selection on reload"),
            )?;
        }
    }
    let mut files = mount(db, &services, &manager, "files", "100").await?;
    let before = connector.file_summary(db, &manager, 1).await?.records.len();
    let result = event(
        db,
        files.as_mut(),
        &manager,
        &token,
        json!({"type":"export"}),
    )
    .await?;
    prove(
        result
            .html
            .contains("No company is available for file exchange.")
            && connector.file_summary(db, &manager, 1).await?.records.len() == before,
        "unavailable file company cannot export for the default company",
    )?;
    let mut backups = mount(db, &services, &manager, "backups", "1").await?;
    let initial = event(
        db,
        backups.as_mut(),
        &manager,
        &token,
        json!({"type":"clear-flash"}),
    )
    .await?;
    prove(
        initial.html.contains("data-id=\"1\""),
        "backup editors carry the selected company",
    )?;
    let first = connector.backups().summary(db, &manager, 1).await?.policy;
    let second = connector.backups().summary(db, &manager, 2).await?.policy;
    event(
        db,
        backups.as_mut(),
        &manager,
        &token,
        json!({"type":"select_company","company_id":"2"}),
    )
    .await?;
    let delayed = event(
        db,
        backups.as_mut(),
        &manager,
        &token,
        json!({"type":"save_policy","id":"1","field":"preview_minutes","value":"59"}),
    )
    .await?;
    prove(
        delayed.html.contains("Select a company you may manage."),
        "delayed backup draft refuses after company switch",
    )?;
    for (company, before) in [(1, first), (2, second)] {
        let after = connector
            .backups()
            .summary(db, &manager, company)
            .await?
            .policy;
        prove(
            after.preview_minutes == before.preview_minutes
                && after.retention_days == before.retention_days,
            "delayed backup edit preserves both companies",
        )?;
    }
    event(
        db,
        backups.as_mut(),
        &manager,
        &token,
        json!({"type":"save_policy","id":"2","field":"preview_minutes","value":"59"}),
    )
    .await?;
    prove(
        connector
            .backups()
            .summary(db, &manager, 2)
            .await?
            .policy
            .preview_minutes
            == 59,
        "current-company backup inline edit still saves",
    )?;
    event(
        db,
        backups.as_mut(),
        &manager,
        &token,
        json!({"type":"save_policy","id":"2","field":"preview_minutes","value":"61"}),
    )
    .await?;
    prove(
        connector
            .backups()
            .summary(db, &manager, 2)
            .await?
            .policy
            .preview_minutes
            == 59,
        "invalid backup policy is refused without mutation",
    )?;
    connector
        .backups()
        .configure(db, &manager, 2, second.into())
        .await?;

    // Events recheck a grant revoked after mount and stay live with a visible refusal.
    for (operation, payload, refusal) in [
        (
            "connections",
            json!({"type":"set_enabled","enabled":"false"}),
            "You do not have permission to change connections for this company. Ask your administrator if you need access.",
        ),
        (
            "files",
            json!({"type":"export"}),
            "You do not have permission to change connections for this company. Ask your administrator if you need access.",
        ),
        (
            "operations",
            json!({"type":"run_doctor"}),
            "You do not have permission to manage People connections for this company. Ask your administrator if you need access.",
        ),
        (
            "backups",
            json!({"type":"backup"}),
            "You do not have permission to manage connection backups for this company. Ask your administrator if you need access.",
        ),
    ] {
        let mut page = mount(db, &services, &manager, operation, "1").await?;
        grants
            .set_direct(
                db,
                &admin,
                1,
                MANAGE,
                Some(bilibi_authz::grants::Direct::Deny),
            )
            .await?;
        let result = event(db, page.as_mut(), &manager, &token, payload).await;
        grants
            .set_direct(
                db,
                &admin,
                1,
                MANAGE,
                Some(bilibi_authz::grants::Direct::Allow(
                    bilibi_authz::Reach::All,
                )),
            )
            .await?;
        prove(
            result?.html.contains(refusal),
            &format!("{operation} refuses a revoked manager without a fatal live error"),
        )?;
    }
    users.logout(db, &token, &manager.csrf).await?;
    Ok(())
}
