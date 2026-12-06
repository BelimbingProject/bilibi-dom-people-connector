//! Disposable browser/AI parity walkthrough for migrated page writes.
use bilibi_database::Error;
use bilibi_module_registry::{Contribution, Layer, Module, Provenance};
use bilibi_people_connector_connector::{DIRECTORY_PORT, VIEW};
use bilibi_ports::{Port, PortClient, PortFuture, PortProvider, PORTS};
use bilibi_tenancy::Scope;
use jiff::Timestamp;
use serde_json::{json, Value};

struct ParityDirectoryPort;

fn reference(kind: &str, id: &str) -> Value {
    json!({"source_id":"people/native", "type":kind, "stable_id":id})
}

impl PortProvider for ParityDirectoryPort {
    fn call<'a>(&'a self, client: PortClient<'a>, scope: &'a Scope, body: Value) -> PortFuture<'a> {
        Box::pin(async move {
            let id = body["company_id"].as_i64().ok_or(Error::Invalid)?;
            bilibi_ports::on_client!(client, |c| {
                bilibi_company::authorize_work_target(c, scope, id, VIEW).await
            })?;
            let now = Timestamp::now().to_string();
            let identity = json!({"platform_company_id": id, "workforce_company_id": id + 1000});
            match body["read"].as_str() {
                Some("company") => {
                    let mut company = identity;
                    company["reference"] = reference("company", "native-company");
                    company["name"] = json!("Fixture workforce");
                    company["code"] = json!("KA1");
                    Ok(json!({"value": company, "freshness": "current"}))
                }
                Some("employees") => {
                    let mut valid = identity.clone();
                    valid["reference"] = reference("employee", "10");
                    valid["company_reference"] = reference("company", "native-company");
                    valid["employee_number"] = json!("E-10");
                    valid["display_name"] = json!("Fixture employee");
                    valid["email"] = json!("employee@example.test");
                    valid["supervisor_reference"] = Value::Null;
                    let mut invalid = identity;
                    invalid["reference"] = reference("employee", "11");
                    invalid["company_reference"] = reference("company", "native-company");
                    invalid["employee_number"] = json!("E-11");
                    invalid["display_name"] = json!("");
                    invalid["email"] = Value::Null;
                    invalid["supervisor_reference"] = Value::Null;
                    Ok(json!({
                        "employees": [valid, invalid],
                        "freshness": "current",
                        "snapshot": true,
                        "watermark": now,
                        "next_cursor": null
                    }))
                }
                Some("positions") => {
                    let mut pos = identity;
                    pos["reference"] = reference("position", "10");
                    pos["company_reference"] = reference("company", "native-company");
                    pos["code"] = json!("POS-10");
                    pos["title"] = json!("Fixture position");
                    pos["parent_reference"] = Value::Null;
                    pos["version"] = json!(1);
                    pos["vacant"] = json!(true);
                    pos["assignments_incomplete"] = json!(false);
                    pos["assignments"] = json!([]);
                    Ok(json!({
                        "positions": [pos],
                        "freshness": "current",
                        "snapshot": true,
                        "watermark": now,
                        "next_cursor": null
                    }))
                }
                _ => Err(Error::Invalid),
            }
        })
    }
}

inventory::submit! {Module{id:"people/workforce",layer:Layer::Domains,dependencies:&["base/ports"],migrations:&[],services:&[]}}
inventory::submit! {Contribution::new(PORTS,DIRECTORY_PORT,Provenance{module:"people/workforce",source:file!(),line:line!()},&Port{provider:&ParityDirectoryPort})}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    bilibi_people_connector_walkthrough::page_parity(&std::env::var("DATABASE_URL")?).await
}
