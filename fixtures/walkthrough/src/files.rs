//! KC4 disposable-database proof of Bilimbi Connector.FileExchange. No product registrations.
use bilibi_authz::grants::Grants;
use bilibi_database::{Error, MutationBoundary};
use bilibi_module_registry::{
    Catalog, Consumer, Contribution, Layer, Module, Provenance, Services,
};
use bilibi_people_connector_connector::*;
use bilibi_ports::{
    Port, PortClient, PortFuture, PortProvider, Ports, PORTS, RECORD_FACTS, TAX_CODES, WRITE_PORTS,
};
use bilibi_tenancy::{Authentication, Scope};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
static REMAPPED: AtomicBool = AtomicBool::new(false);
/// Fixture-only company port with deliberately different platform/workforce identities.
pub struct FileCompanyPort;
impl PortProvider for FileCompanyPort {
    fn call<'a>(&'a self, client: PortClient<'a>, scope: &'a Scope, body: Value) -> PortFuture<'a> {
        Box::pin(async move {
            let company = body["company_id"].as_i64().ok_or(Error::Invalid)?;
            bilibi_ports::on_client!(client, |sql| {
                bilibi_company::authorize_work_target(sql, scope, company, VIEW).await
            })?;
            Ok(
                json!({"value":{"reference":{"source_id":"people/native","type":"company","stable_id":company.to_string()},"platform_company_id":company,"workforce_company_id":company+if REMAPPED.load(Ordering::SeqCst){2000}else{1000},"name":"Fixture workforce company","code":"FIXTURE"},"freshness":"current"}),
            )
        })
    }
}
static PORT: Contribution = Contribution::new(
    PORTS,
    DIRECTORY_PORT,
    Provenance {
        module: "people/workforce",
        source: file!(),
        line: line!(),
    },
    &Port {
        provider: &FileCompanyPort,
    },
);
struct Directory;
impl ReadPort for Directory {
    fn read<'a>(
        &'a self,
        _context: PortContext<'a>,
        auth: &'a PortAuthorization<'a>,
        _request: &'a PortRequest,
    ) -> ReadFuture<'a> {
        Box::pin(async move {
            let at = jiff::Timestamp::now();
            let kinds = if auth.capability == "organization_directory" {
                vec!["position"]
            } else {
                vec!["company", "employee"]
            };
            let entries=kinds.into_iter().map(|kind|{let mut value=json!({"kind":kind,"source_id":"people/native","stable_id":kind,"workforce_company_id":1001,"name":"Fixture directory fact","code":"FIXTURE","email":null,"supervisor_stable_id":null,"observed_at":at.to_string(),"active":true});if kind=="position"{value["parent_stable_id"]=Value::Null;value["version"]=json!(1);value["vacant"]=json!(true);value["assignments_incomplete"]=json!(false);value["assignments"]=json!([]);}value}).collect();
            Ok(Page {
                entries,
                next_cursor: None,
                resume_cursor: Some("files-fixture".into()),
                as_of: at,
                freshness: Freshness::Current,
                snapshot: true,
            })
        })
    }
}
static ADAPTER: Contribution = Contribution::new(
    ADAPTERS,
    NATIVE_PROVIDER_ID,
    Provenance {
        module: MODULE,
        source: file!(),
        line: line!(),
    },
    &Adapter {
        provider_id: NATIVE_PROVIDER_ID,
        port: &Directory,
    },
);
fn require(ok: bool, message: &str) -> Result<()> {
    if !ok {
        return Err(format!("FAIL {message}").into());
    }
    println!("PASS {message}");
    Ok(())
}
fn wire(records: Value) -> Value {
    json!({"format":"people-directory-v1","tenant_id":1,"platform_company_id":1,"workforce_source_id":"people/native","workforce_company_id":1001,"records":records})
}
async fn import(
    db: &mut bilibi_database::Db,
    c: &Connector,
    s: &Scope,
    file: &Value,
) -> Result<FileExchange> {
    Ok(c.import_file(db, s, 1, &serde_json::to_vec(file)?).await?)
}
/// Run only against the task's disposable database and private evidence directory.
pub async fn file_walkthrough() -> Result<()> {
    let url = std::env::var("DATABASE_URL")?;
    let root = std::env::var("BILIBI_FILES_PROOF_ROOT")?;
    bilibi_base::link();
    bilibi_core::link();
    bilibi_domains::link();
    bilibi_extensions::link();
    let pool = bilibi_database_pool::pool(&url)?;
    let mut unit = pool.open();
    let db = &mut unit;
    let modules = bilibi_module_registry::discover()?;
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
    let auth = services.get::<Authentication>("base/tenancy.authentication")?;
    let mut client = bilibi_walkthrough_fixture::checking().await?;
    let admin = auth
        .authenticate(&**client, 1, 4, "files-fixture".into())
        .await?;
    let manager = auth
        .authenticate(&**client, 1, 1, "files-fixture".into())
        .await?;
    let viewer = auth
        .authenticate(&**client, 1, 2, "files-fixture".into())
        .await?;
    let grants = services.get::<Grants>("base/authz.grants")?;
    grants.reconcile(db).await?;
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
    std::fs::create_dir_all(&root)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    }
    // Fixture-only operator registration; production administration uses its owner.
    client.execute("INSERT INTO platform_operator(singleton,tenant_id) VALUES(true,1) ON CONFLICT DO NOTHING",&[]).await?;
    let settings = services.get::<bilibi_base::settings::Settings>("base/settings.store")?;
    let boundary = services.get::<MutationBoundary>("base/database.mutations")?;
    let mut tx = boundary
        .begin(&mut client, admin.mutation_context("files.fixture.storage"))
        .await?;
    for (key, value) in [
        ("artifacts.storage_root", json!(root)),
        ("artifacts.retention_days", json!(1)),
    ] {
        settings
            .put(
                &mut tx,
                &admin,
                bilibi_base::settings::Target::Global,
                key,
                value,
            )
            .await?;
    }
    tx.commit().await?;
    let fixture_workforce = Module {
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
    deployment.push(&fixture_workforce);
    let consumers: Vec<&Consumer> = inventory::iter::<Consumer>
        .into_iter()
        .filter(|c| [ADAPTERS, PORTS, WRITE_PORTS, RECORD_FACTS, TAX_CODES].contains(&c.id))
        .collect();
    let catalog = Catalog::build(&deployment, consumers, vec![&PORT, &ADAPTER])?;
    let ports = Arc::new(Ports::from_catalog(&catalog, &deployment)?);
    let provider = Provider::new(
        NATIVE_PROVIDER_ID,
        "People (this installation)",
        "1.0.0",
        [
            "company_directory",
            "employee_directory",
            "organization_directory",
        ]
        .into_iter()
        .map(|key| Capability::new(key, Direction::Read).unwrap())
        .collect(),
        Credential::None,
    )?;
    let connector = Connector::from_catalog(
        &services,
        &catalog,
        &deployment,
        Registry::new().register(provider)?,
        ports,
    )?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    let policy = FilePolicy {
        enabled: true,
        json_enabled: true,
        max_bytes: 1_048_576,
        max_records: 1000,
        stale_minutes: 1,
    };
    require(
        matches!(
            connector.put_file_policy(db, &viewer, 1, policy).await,
            Err(ConnectorError::Unauthorized)
        ),
        "viewer cannot configure file exchange",
    )?;
    connector.put_file_policy(db, &manager, 1, policy).await?;
    require(
        connector.export_file(db, &manager, 1).await.is_err(),
        "export requires current directory",
    )?;
    connector
        .synchronise(db, &manager, 1, "files-bootstrap", SyncOptions::default())
        .await?;
    let exported = connector.export_file(db, &manager, 1).await?;
    let bytes = connector
        .download_file(db, &manager, 1, &exported.receipt.id)
        .await?
        .bytes;
    std::fs::write(format!("{root}/../directory-v2.json"), &bytes)?;
    let file: Value = serde_json::from_slice(&bytes)?;
    require(
        file["format"] == "people-directory-v2"
            && file["records"].as_array().is_some_and(|r| r.len() == 3),
        "export chooses v2 with positions and exact envelope",
    )?;
    // Fixture-only projection shape switch proves the immutable v1 export branch.
    client.execute("UPDATE people_connector_workforce_records SET active=false WHERE tenant_id=1 AND kind='position'", &[]).await?;
    let v1_export = connector.export_file(db, &manager, 1).await?;
    let v1_bytes = connector
        .download_file(db, &manager, 1, &v1_export.receipt.id)
        .await?
        .bytes;
    let v1_file: Value = serde_json::from_slice(&v1_bytes)?;
    require(
        v1_file["format"] == "people-directory-v1"
            && v1_file["records"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| r.as_object().unwrap().len() == 10),
        "export without positions chooses v1 and omits every organisation field",
    )?;
    client.execute("UPDATE people_connector_workforce_records SET active=true WHERE tenant_id=1 AND kind='position'", &[]).await?;
    let replay = connector.export_file(db, &manager, 1).await?;
    require(
        replay.replayed && replay.receipt.id == exported.receipt.id,
        "identical export replays receipt without another artifact",
    )?;
    let imported = connector.import_file(db, &manager, 1, &bytes).await?;
    require(
        imported.receipt.id != exported.receipt.id,
        "same bytes in another direction get a separate receipt",
    )?;
    require(
        connector
            .import_file(db, &manager, 1, &bytes)
            .await?
            .replayed,
        "identical import replays",
    )?;
    // Bilimbi v2 permits omitted nullable organisation fields and defaults assignments to [].
    let mut optional = file.clone();
    let position = optional["records"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|r| r["kind"] == "position")
        .unwrap();
    for key in ["parent_stable_id", "version", "assignments"] {
        position.as_object_mut().unwrap().remove(key);
    }
    require(
        !import(db, &connector, &manager, &optional).await?.replayed,
        "v2 position accepts omitted parent, version and assignments",
    )?;
    for key in ["vacant", "assignments_incomplete"] {
        let mut invalid = optional.clone();
        invalid["records"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|r| r["kind"] == "position")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(key);
        require(
            import(db, &connector, &manager, &invalid).await.is_err(),
            &format!("v2 position still requires boolean {key}"),
        )?;
    }
    for (assignment, label) in [
        (
            json!({"source_id":"people/native","stable_id":"assignment","employee_stable_id":"employee","kind":"substantive","extra":true}),
            "extra assignment field refused",
        ),
        (
            json!({"source_id":"people/native","stable_id":"assignment","kind":"substantive"}),
            "missing assignment field refused",
        ),
    ] {
        let mut invalid = optional.clone();
        invalid["records"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|r| r["kind"] == "position")
            .unwrap()["assignments"] = json!([assignment]);
        require(
            import(db, &connector, &manager, &invalid).await.is_err(),
            label,
        )?;
    }
    let mut invalid = optional.clone();
    invalid["records"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|r| r["kind"] == "position")
        .unwrap()["version"] = json!(0);
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "v2 position refuses a nonpositive version",
    )?;
    let cp_before = connector
        .sync_summary(db, &manager, 1)
        .await?
        .checkpoint_version;
    let empty = wire(json!([]));
    let v1 = import(db, &connector, &manager, &empty).await?;
    require(
        !v1.replayed
            && connector
                .sync_summary(db, &manager, 1)
                .await?
                .checkpoint_version
                == cp_before,
        "v1 import retained without advancing checkpoint",
    )?;
    let mut invalid = empty.clone();
    invalid["extra"] = json!(true);
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "extra envelope field refused",
    )?;
    invalid = empty.clone();
    invalid["workforce_company_id"] = json!(1);
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "platform and workforce company identities cannot be substituted",
    )?;
    invalid = file.clone();
    invalid["format"] = json!("people-directory-v1");
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "v1 positions refused",
    )?;
    invalid = file.clone();
    invalid["records"][0]["extra"] = json!(true);
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "extra record field refused",
    )?;
    invalid = file.clone();
    let duplicate = invalid["records"][0].clone();
    invalid["records"].as_array_mut().unwrap().push(duplicate);
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "duplicate kind and stable ID refused",
    )?;
    invalid = file.clone();
    invalid["records"][0]["active"] = json!("true");
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "record field type refused",
    )?;
    let duplicate = String::from_utf8(bytes.clone())?.replacen(
        "\"format\":",
        "\"format\":\"people-directory-v2\",\"format\":",
        1,
    );
    require(
        connector
            .import_file(db, &manager, 1, duplicate.as_bytes())
            .await
            .is_err(),
        "duplicate JSON object keys refused",
    )?;
    require(
        connector
            .download_file(db, &viewer, 1, &imported.receipt.id)
            .await
            .is_err(),
        "read rechecks manager capability",
    )?;
    require(
        connector
            .download_file(db, &manager, 2, &imported.receipt.id)
            .await
            .is_err(),
        "cross-company download refused",
    )?;
    connector
        .put_file_policy(
            db,
            &manager,
            1,
            FilePolicy {
                max_bytes: 1,
                ..policy
            },
        )
        .await?;
    require(
        connector
            .import_file(db, &manager, 1, &bytes)
            .await
            .is_err(),
        "byte policy enforced before storage",
    )?;
    connector.put_file_policy(db, &manager, 1, policy).await?;
    connector
        .put_file_policy(
            db,
            &manager,
            1,
            FilePolicy {
                max_records: 1,
                ..policy
            },
        )
        .await?;
    require(
        connector.export_file(db, &manager, 1).await.is_err(),
        "record policy bounds export",
    )?;
    connector.put_file_policy(db, &manager, 1, policy).await?;
    client.execute("UPDATE people_connector_sync_checkpoints SET as_of_at=clock_timestamp()-interval '2 days' WHERE tenant_id=1",&[]).await?;
    require(
        matches!(
            connector.export_file(db, &manager, 1).await,
            Err(ConnectorError::DirectoryUnavailable)
        ),
        "stale directory cannot export",
    )?;
    client.execute("UPDATE people_connector_sync_checkpoints SET as_of_at=clock_timestamp() WHERE tenant_id=1",&[]).await?;
    invalid = file.clone();
    invalid["format"] = json!("unsupported-directory-format");
    require(
        import(db, &connector, &manager, &invalid).await.is_err(),
        "unsupported format refused",
    )?;
    let mut trailing = bytes.clone();
    trailing.extend_from_slice(b"{}");
    require(
        connector
            .import_file(db, &manager, 1, &trailing)
            .await
            .is_err(),
        "trailing JSON refused",
    )?;
    connector
        .put_file_policy(
            db,
            &manager,
            1,
            FilePolicy {
                json_enabled: false,
                ..policy
            },
        )
        .await?;
    require(
        matches!(
            connector.import_file(db, &manager, 1, &bytes).await,
            Err(ConnectorError::FileExchangeDisabled)
        ),
        "disabled directory format refuses imports",
    )?;
    connector.put_file_policy(db, &manager, 1, policy).await?;
    let mut storage_bytes = serde_json::to_vec(&empty)?;
    storage_bytes.extend_from_slice(b"\n\n");
    let mut tx = boundary
        .begin(
            &mut client,
            admin.mutation_context("files.fixture.storage_outage"),
        )
        .await?;
    settings
        .put(
            &mut tx,
            &admin,
            bilibi_base::settings::Target::Global,
            "artifacts.storage_root",
            json!(format!("{root}/missing")),
        )
        .await?;
    tx.commit().await?;
    require(
        connector
            .import_file(db, &manager, 1, &storage_bytes)
            .await
            .is_err(),
        "private storage outage refuses publication",
    )?;
    let failed_id = connector
        .file_summary(db, &manager, 1)
        .await?
        .records
        .into_iter()
        .find(|r| r.state == "failed")
        .ok_or("missing failed storage receipt")?
        .id;
    let mut tx = boundary
        .begin(
            &mut client,
            admin.mutation_context("files.fixture.storage_restored"),
        )
        .await?;
    settings
        .put(
            &mut tx,
            &admin,
            bilibi_base::settings::Target::Global,
            "artifacts.storage_root",
            json!(root),
        )
        .await?;
    tx.commit().await?;
    require(
        connector
            .import_file(db, &manager, 1, &storage_bytes)
            .await?
            .receipt
            .id
            == failed_id,
        "restored storage retries the original failed receipt",
    )?;
    // Disposable fixture clock and lifecycle injection; product writes always use the boundary.
    client.execute("UPDATE people_connector_file_exchanges SET expires_at=clock_timestamp()-interval '1 second' WHERE tenant_id=1 AND id=$1::text::uuid",&[&imported.receipt.id]).await?;
    require(
        connector
            .download_file(db, &manager, 1, &imported.receipt.id)
            .await
            .is_err(),
        "expired receipt cannot download",
    )?;
    require(
        connector
            .import_file(db, &manager, 1, &bytes)
            .await?
            .receipt
            .id
            != imported.receipt.id,
        "expired replay creates a fresh receipt",
    )?;
    let abandoned = wire(json!([]));
    let abandoned_bytes = serde_json::to_vec_pretty(&abandoned)?;
    let abandoned_receipt = connector
        .import_file(db, &manager, 1, &abandoned_bytes)
        .await?;
    client.execute("UPDATE people_connector_file_exchanges SET state='pending',artifact_id=NULL,expires_at=NULL,updated_at=clock_timestamp()-interval '2 minutes' WHERE tenant_id=1 AND id=$1::text::uuid",&[&abandoned_receipt.receipt.id]).await?;
    let next = connector
        .import_file(db, &manager, 1, &abandoned_bytes)
        .await?;
    require(
        next.receipt.id != abandoned_receipt.receipt.id,
        "abandoned receipt superseded",
    )?;
    client.execute("UPDATE people_connector_file_exchanges SET state='pending',artifact_id=NULL,expires_at=NULL WHERE tenant_id=1 AND id=$1::text::uuid",&[&next.receipt.id]).await?;
    require(
        matches!(
            connector
                .import_file(db, &manager, 1, &abandoned_bytes)
                .await,
            Err(ConnectorError::FileExchangeInProgress)
        ),
        "active pending replay refused",
    )?;
    client.execute("UPDATE people_connector_file_exchanges SET state='failed' WHERE tenant_id=1 AND id=$1::text::uuid",&[&next.receipt.id]).await?;
    require(
        connector
            .import_file(db, &manager, 1, &abandoned_bytes)
            .await?
            .receipt
            .id
            == next.receipt.id,
        "failed storage retries same receipt",
    )?;
    REMAPPED.store(true, Ordering::SeqCst);
    require(
        connector
            .download_file(db, &manager, 1, &v1.receipt.id)
            .await
            .is_err(),
        "mapping change closes historical downloads",
    )?;
    REMAPPED.store(false, Ordering::SeqCst);
    connector.set_enabled(db, &manager, 1, false).await?;
    require(
        connector
            .download_file(db, &manager, 1, &v1.receipt.id)
            .await
            .is_err(),
        "disabled connection cannot download",
    )?;
    connector.set_enabled(db, &manager, 1, true).await?;
    // Expire Base-owned bytes on the disposable database to exercise its real purge.
    client.execute("UPDATE base_artifacts SET expires_at=created_at+interval '1 microsecond' WHERE tenant_id=1 AND company_id=1 AND owner_id=$1",&[&MODULE]).await?;
    connector.remove_connection(db, &manager, 1).await?;
    let purged = connector.purge_expired_files(db, &manager, 1).await?;
    require(
        purged.failed.is_empty() && !purged.purged.is_empty(),
        "expired bytes purged after disconnect while receipts remain",
    )?;
    connector
        .configure_connection(db, &manager, 1, NATIVE_PROVIDER_ID)
        .await?;
    connector.set_enabled(db, &manager, 1, true).await?;
    require(
        connector
            .download_file(db, &manager, 1, &v1.receipt.id)
            .await
            .is_err(),
        "recreated connection cannot reopen prior receipts",
    )?;
    let summary = connector.file_summary(db, &manager, 1).await?;
    require(
        !summary.records.is_empty(),
        "receipt history survives connection removal and cleanup",
    )?;
    let stale_actions:i64=client.query_one("SELECT count(*) FROM base_audit_actions WHERE tenant_id=1 AND event='people-connector.files.stale'",&[]).await?.get(0);
    require(
        stale_actions > 0,
        "abandonment writes the fixed stale audit action",
    )?;
    // Leave one ready directory document for browser download/upload interaction.
    connector
        .synchronise(
            db,
            &manager,
            1,
            "files-browser-bootstrap",
            SyncOptions::default(),
        )
        .await?;
    connector.export_file(db, &manager, 1).await?;
    println!("File exchange proof complete; fixture database ready for the Files page.");
    Ok(())
}
