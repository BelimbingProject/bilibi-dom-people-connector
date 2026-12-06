//! Reviewed operation contracts for Connector writes shared between browser
//! pages (`PageContracts`) and AI Connect (`/api/v1`, `/mcp`).
mod connections;
mod policies;

use crate::{Connector, ConnectorError, Freshness};
use bilibi_agent_api::{
    page::{Call, PageContracts},
    Channels, Definitions, Handler, Operation, OperationClient, DEFINITIONS,
};
use bilibi_database::{Db, Error};
use bilibi_module_registry::{Contribution, Provenance};
use bilibi_ports::PortClient;
use bilibi_tenancy::Scope;
use jiff::Timestamp;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

pub(crate) const CONFIGURE: &str = "people_connector.connector.connection.configure";
pub(crate) const SET_ENABLED: &str = "people_connector.connector.connection.set_enabled";
pub(crate) const REMOVE: &str = "people_connector.connector.connection.remove";
pub(crate) const RESOLVE_ISSUE: &str = "people_connector.connector.issue.resolve";
pub(crate) const SAVE_SYNC_POLICY: &str = "people_connector.connector.sync_policy.save";
pub(crate) const RUN_DOCTOR: &str = "people_connector.connector.doctor.run";
pub(crate) const SAVE_RETENTION_POLICY: &str = "people_connector.connector.retention_policy.save";
pub(crate) const SAVE_FILE_POLICY: &str = "people_connector.connector.file_policy.save";
pub(crate) const SAVE_BACKUP_POLICY: &str = "people_connector.connector.backup_policy.save";

static FACADE: RwLock<Option<Arc<Connector>>> = RwLock::new(None);

pub(crate) fn bind(facade: Arc<Connector>) -> bilibi_module_registry::Result<()> {
    let mut slot = FACADE.write().map_err(|_| {
        bilibi_module_registry::RegistryError::Service(
            "Connector operation binding lock poisoned".into(),
        )
    })?;
    *slot = Some(facade);
    Ok(())
}

pub(super) fn facade() -> bilibi_agent_api::Result<Arc<Connector>> {
    FACADE
        .read()
        .map_err(|_| bilibi_agent_api::Error::Backend(Error::Internal))?
        .as_ref()
        .cloned()
        .ok_or(bilibi_agent_api::Error::Backend(Error::Internal))
}

pub(super) async fn port_client<'a>(
    client: &'a dyn OperationClient,
) -> bilibi_agent_api::Result<PortClient<'a>> {
    match client.transaction() {
        Some(tx) => Ok(PortClient::from(tx)),
        None => Ok(PortClient::from(client.sql_client().await?)),
    }
}

pub(super) fn parse<T: serde::de::DeserializeOwned>(value: &Value) -> bilibi_agent_api::Result<T> {
    serde_json::from_value(value.clone()).map_err(|_| {
        bilibi_agent_api::Error::InvalidInput(BTreeMap::from([(
            "connector".into(),
            vec!["is invalid".into()],
        )]))
    })
}

pub(super) fn refusal(error: ConnectorError) -> bilibi_agent_api::Error {
    match error {
        ConnectorError::Unauthorized => bilibi_agent_api::Error::Forbidden,
        ConnectorError::NotFound => bilibi_agent_api::Error::NotFound,
        ConnectorError::Conflict => bilibi_agent_api::Error::Backend(Error::Conflict),
        ConnectorError::Failed(error) => error.into(),
        ConnectorError::InvalidPolicy(field) => bilibi_agent_api::Error::InvalidInput(
            BTreeMap::from([(field.into(), vec![error.to_string()])]),
        ),
        ConnectorError::CompanyArchived => {
            bilibi_agent_api::Error::InvalidInput(BTreeMap::from([(
                "company_id".into(),
                vec![error.to_string()],
            )]))
        }
        ConnectorError::InvalidRetentionPolicy
        | ConnectorError::InvalidFilePolicy
        | ConnectorError::InvalidBackupPolicy => bilibi_agent_api::Error::InvalidInput(
            BTreeMap::from([("policy".into(), vec![error.to_string()])]),
        ),
        ConnectorError::AuditUnavailable => bilibi_agent_api::Error::InvalidInput(BTreeMap::from(
            [("audit".into(), vec![error.to_string()])],
        )),
        other => bilibi_agent_api::Error::InvalidInput(BTreeMap::from([(
            "connector".into(),
            vec![other.to_string()],
        )])),
    }
}

pub(crate) fn page_error(
    error: bilibi_agent_api::Error,
) -> bilibi_database::Result<crate::Result<Value>> {
    match error {
        bilibi_agent_api::Error::Backend(
            err @ (Error::Unauthorized | Error::StepUpRequired { .. }),
        ) => Err(err),
        bilibi_agent_api::Error::Forbidden | bilibi_agent_api::Error::Backend(Error::Forbidden) => {
            Ok(Err(ConnectorError::Unauthorized))
        }
        bilibi_agent_api::Error::NotFound | bilibi_agent_api::Error::Backend(Error::NotFound) => {
            Ok(Err(ConnectorError::NotFound))
        }
        bilibi_agent_api::Error::Backend(Error::Conflict) => Ok(Err(ConnectorError::Conflict)),
        bilibi_agent_api::Error::Backend(err) => Ok(Err(ConnectorError::Failed(err))),
        bilibi_agent_api::Error::InvalidInput(fields) => {
            let candidates = [
                ConnectorError::CompanyArchived,
                ConnectorError::PeopleUnavailable,
                ConnectorError::MappingChanged,
                ConnectorError::Unsupported,
                ConnectorError::Disconnected,
                ConnectorError::CredentialNotRequired,
                ConnectorError::CredentialMissing,
                ConnectorError::WorkforceCompanyTaken,
                ConnectorError::AuditUnavailable,
                ConnectorError::InvalidPolicy("values"),
                ConnectorError::InvalidRetentionPolicy,
                ConnectorError::InvalidFilePolicy,
                ConnectorError::InvalidBackupPolicy,
                ConnectorError::NotCurrent(Freshness::Stale(Timestamp::UNIX_EPOCH)),
                ConnectorError::NotCurrent(Freshness::Unavailable(String::new())),
            ];
            for candidate in candidates {
                let text = candidate.to_string();
                if fields.values().flatten().any(|msg| *msg == text) {
                    return Ok(Err(candidate));
                }
            }
            Ok(Err(ConnectorError::Failed(Error::Invalid)))
        }
        _ => Ok(Err(ConnectorError::Failed(Error::Internal))),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn submit(
    contracts: &PageContracts,
    db: &mut Db,
    scope: &Scope,
    credential: &str,
    service: &'static str,
    event: &'static str,
    contract: &'static str,
    input: Value,
) -> bilibi_database::Result<crate::Result<Value>> {
    match contracts
        .submit(
            db,
            &Call {
                scope,
                credential,
                service,
                event,
                contract,
            },
            input,
        )
        .await
    {
        Ok(envelope) => Ok(Ok(envelope["result"].clone())),
        Err(error) => page_error(error),
    }
}

fn company_only_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"}
        }
    })
}

fn configure_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id", "provider_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "provider_id": {"type": "string", "title": "Provider"}
        }
    })
}

fn set_enabled_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id", "enabled"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "enabled": {"type": "boolean", "title": "Enabled"}
        }
    })
}

fn resolve_issue_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id", "issue_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "issue_id": {"type": "integer", "minimum": 1, "title": "Issue ID"}
        }
    })
}

fn sync_policy_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "page_limit": {"type": "integer", "title": "Page size", "description": "1–1,000 records per page"},
            "max_age_minutes": {"type": "integer", "title": "Maximum age (minutes)", "description": "5–43,200 minutes"},
            "run_timeout_minutes": {"type": "integer", "title": "Run timeout (minutes)", "description": "1–1,440 minutes"}
        }
    })
}

fn retention_policy_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "sync_days": {"type": "integer", "nullable": true, "title": "Sync runs (days)", "description": "1–3,650 days or null to keep"},
            "webhook_days": {"type": "integer", "nullable": true, "title": "Webhook deliveries (days)", "description": "1–3,650 days or null to keep"},
            "file_days": {"type": "integer", "nullable": true, "title": "File receipts (days)", "description": "1–3,650 days or null to keep"},
            "batch_size": {"type": "integer", "title": "Batch size per record type", "description": "1–1,000"},
            "retry_minutes": {"type": "integer", "title": "Retry delay (minutes)", "description": "1–1,440"}
        }
    })
}

fn file_policy_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id", "enabled", "json_enabled", "max_bytes", "max_records", "stale_minutes"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "enabled": {"type": "boolean", "title": "File exchange enabled"},
            "json_enabled": {"type": "boolean", "title": "Directory JSON format enabled"},
            "max_bytes": {"type": "integer", "title": "Maximum file bytes", "description": "1–10,485,760 bytes"},
            "max_records": {"type": "integer", "title": "Maximum directory records", "description": "1–100,000 records"},
            "stale_minutes": {"type": "integer", "title": "Abandon in-progress exchanges after (minutes)", "description": "1–1,440 minutes"}
        }
    })
}

fn backup_policy_schema() -> Value {
    json!({
        "type": "object",
        "required": ["company_id"],
        "properties": {
            "company_id": {"type": "integer", "minimum": 1, "title": "Company"},
            "retention_days": {"type": "integer", "title": "Backup retention (days)", "description": "1–3,650 days"},
            "preview_minutes": {"type": "integer", "title": "Backup preview validity (minutes)", "description": "1–60 minutes"}
        }
    })
}

fn output_schema() -> Value {
    json!({"type": "object"})
}

inventory::submit! {
    Contribution::new(DEFINITIONS, "people_connector/connector.agent", Provenance { module: crate::MODULE, source: file!(), line: line!() }, &Definitions {
        operations: &[
            Operation {
                key: CONFIGURE,
                title: "Configure People connection",
                summary: "Choose the workforce directory provider for a company and record its platform and workforce mapping.",
                keywords: &["people", "connector", "connection", "provider", "configure"],
                capability: crate::MANAGE,
                input: configure_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&connections::ConfigureConnection),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: SET_ENABLED,
                title: "Enable or disable People connection",
                summary: "Enable or disable directory synchronisation for a configured company connection.",
                keywords: &["people", "connector", "connection", "enable", "disable"],
                capability: crate::MANAGE,
                input: set_enabled_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&connections::SetEnabled),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: REMOVE,
                title: "Remove People connection",
                summary: "Disconnect a company from its workforce directory provider and discard its connection state and credentials.",
                keywords: &["people", "connector", "connection", "remove", "disconnect"],
                capability: crate::MANAGE,
                input: company_only_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&connections::RemoveConnection),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: RESOLVE_ISSUE,
                title: "Resolve reconciliation issue",
                summary: "Mark an open People connector reconciliation issue resolved for a company.",
                keywords: &["people", "connector", "issue", "resolve", "reconciliation"],
                capability: crate::MANAGE,
                input: resolve_issue_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&connections::ResolveIssue),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: SAVE_SYNC_POLICY,
                title: "Save synchronisation policy",
                summary: "Update a company's People connector page size, maximum freshness age and run timeout.",
                keywords: &["people", "connector", "sync", "policy", "settings"],
                capability: crate::MANAGE,
                input: sync_policy_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&policies::SaveSyncPolicy),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: RUN_DOCTOR,
                title: "Run connection health check",
                summary: "Inspect and audit a company's People connection configuration, sync history, webhook and file storage readiness.",
                keywords: &["people", "connector", "doctor", "health", "check"],
                capability: crate::MANAGE,
                input: company_only_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&policies::RunDoctor),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: SAVE_RETENTION_POLICY,
                title: "Save retention policy",
                summary: "Update a company's People connector retention periods, batch size and retry delay.",
                keywords: &["people", "connector", "retention", "policy", "operations"],
                capability: crate::MANAGE,
                input: retention_policy_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&policies::SaveRetentionPolicy),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: SAVE_FILE_POLICY,
                title: "Save file exchange policy",
                summary: "Update a company's People connector directory file exchange switches, byte/record limits and stale timeout.",
                keywords: &["people", "connector", "files", "policy", "exchange"],
                capability: crate::MANAGE,
                input: file_policy_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&policies::SaveFilePolicy),
                channels: Channels::Every,
                step_up: &[],
            },
            Operation {
                key: SAVE_BACKUP_POLICY,
                title: "Save backup policy",
                summary: "Update a company's People connector backup retention days and restore preview validity.",
                keywords: &["people", "connector", "backup", "policy", "retention"],
                capability: crate::MANAGE,
                input: backup_policy_schema,
                output: output_schema,
                handler: Handler::SafeWrite(&policies::SaveBackupPolicy),
                channels: Channels::Every,
                step_up: &[],
            },
        ],
        guides: &[],
    })
}
