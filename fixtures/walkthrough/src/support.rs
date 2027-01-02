//! Shared assertions and page events for the connector walkthrough proofs.
use bilibi_database::Error;
use bilibi_tenancy::Scope;
use bilibi_ui::page::{LiveBody, LiveInput, LiveRequest, LiveState};
use serde_json::Value;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) fn require(ok: bool, message: &str) -> Result<()> {
    if !ok {
        return Err(format!("FAIL {message}").into());
    }
    println!("PASS {message}");
    Ok(())
}

pub(crate) async fn event(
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

pub(crate) fn sync_key(html: &str) -> Result<String> {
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
