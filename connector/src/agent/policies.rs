//! Policy and health-check operation handlers.
use super::{facade, parse, port_client, refusal};
use crate::{
    authorize, backup::validate_backup_policy, check_writable, people,
    retention::validate_retention_changes, sync::validate_sync_policy, BackupPolicyUpdate,
    ConnectorError, FilePolicy, Status, SyncPolicyUpdate, MODULE,
};
use bilibi_agent_api::{OperationClient, OperationFuture, WriteHandler};
use bilibi_database::{Error, MutationTransaction};
use bilibi_tenancy::Scope;
use serde::Deserialize;
use serde_json::{json, Map, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompanyOnlyInput {
    company_id: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncPolicyInput {
    company_id: i64,
    #[serde(default)]
    page_limit: Option<i64>,
    #[serde(default)]
    max_age_minutes: Option<i64>,
    #[serde(default)]
    run_timeout_minutes: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FilePolicyInput {
    company_id: i64,
    enabled: bool,
    json_enabled: bool,
    max_bytes: i64,
    max_records: i64,
    stale_minutes: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupPolicyInput {
    company_id: i64,
    #[serde(default)]
    retention_days: Option<i64>,
    #[serde(default)]
    preview_minutes: Option<i64>,
}

pub(super) struct SaveSyncPolicy;
impl WriteHandler for SaveSyncPolicy {
    fn owner(&self) -> &'static str {
        MODULE
    }
    fn requires_work_company(&self) -> bool {
        false
    }
    fn audit_as_operation(&self) -> bool {
        true
    }
    fn requires_single_owner_plan(&self) -> bool {
        true
    }
    fn preview<'a>(
        &'a self,
        client: &'a dyn OperationClient,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<SyncPolicyInput>(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            let company_id = authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            let update = SyncPolicyUpdate {
                page_limit: input.page_limit,
                max_age_minutes: input.max_age_minutes,
                run_timeout_minutes: input.run_timeout_minutes,
            };
            validate_sync_policy(update).map_err(refusal)?;
            check_writable(sql, scope, company_id, false)
                .await
                .map_err(refusal)?;
            let pc = port_client(client).await?;
            Status::from_workforce(
                people::company(&facade.ports, pc, scope, company_id)
                    .await
                    .map_err(refusal)?,
            )
            .map_err(refusal)?;
            let existing = facade
                .sync_policy(sql, scope, company_id)
                .await
                .map_err(refusal)?;
            Ok(json!({
                "company_id": company_id,
                "page_limit": update.page_limit.unwrap_or(existing.page_limit),
                "max_age_minutes": update.max_age_minutes.unwrap_or(existing.max_age_minutes),
                "run_timeout_minutes": update.run_timeout_minutes.unwrap_or(existing.run_timeout_minutes),
            })
            .into())
        })
    }
    fn commit<'a>(
        &'a self,
        tx: &'a mut MutationTransaction<'_>,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<SyncPolicyInput>(value)?;
            let update = SyncPolicyUpdate {
                page_limit: input.page_limit,
                max_age_minutes: input.max_age_minutes,
                run_timeout_minutes: input.run_timeout_minutes,
            };
            let policy = facade()?
                .put_sync_policy_in(tx, scope, input.company_id, update)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(policy)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

pub(super) struct RunDoctor;
impl WriteHandler for RunDoctor {
    fn owner(&self) -> &'static str {
        MODULE
    }
    fn requires_work_company(&self) -> bool {
        false
    }
    fn audit_as_operation(&self) -> bool {
        true
    }
    fn requires_single_owner_plan(&self) -> bool {
        true
    }
    fn preview<'a>(
        &'a self,
        client: &'a dyn OperationClient,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<CompanyOnlyInput>(value)?;
            let sql = client.sql_client().await?;
            let company_id = authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            check_writable(sql, scope, company_id, false)
                .await
                .map_err(refusal)?;
            Ok(json!({
                "company_id": company_id,
                "action": "run_doctor",
            })
            .into())
        })
    }
    fn commit<'a>(
        &'a self,
        tx: &'a mut MutationTransaction<'_>,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<CompanyOnlyInput>(value)?;
            let report = facade()?
                .run_doctor_in(tx, scope, input.company_id)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(report)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

fn retention_changes(value: &Value) -> bilibi_agent_api::Result<(i64, Map<String, Value>)> {
    let mut map = value
        .as_object()
        .cloned()
        .ok_or_else(|| refusal(ConnectorError::InvalidRetentionPolicy))?;
    let company_id = map
        .remove("company_id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| refusal(ConnectorError::InvalidRetentionPolicy))?;
    Ok((company_id, map))
}

pub(super) struct SaveRetentionPolicy;
impl WriteHandler for SaveRetentionPolicy {
    fn owner(&self) -> &'static str {
        MODULE
    }
    fn requires_work_company(&self) -> bool {
        false
    }
    fn audit_as_operation(&self) -> bool {
        true
    }
    fn requires_single_owner_plan(&self) -> bool {
        true
    }
    fn preview<'a>(
        &'a self,
        client: &'a dyn OperationClient,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let (company, changes) = retention_changes(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            let company = authorize(sql, scope, company).await.map_err(refusal)?;
            validate_retention_changes(&changes).map_err(refusal)?;
            check_writable(sql, scope, company, false)
                .await
                .map_err(refusal)?;
            let existing = facade
                .retention_values(sql, scope, company)
                .await
                .map_err(refusal)?;
            let mut merged = serde_json::to_value(existing)
                .map_err(|_| Error::Internal)?
                .as_object()
                .cloned()
                .ok_or(Error::Internal)?;
            for (k, v) in changes {
                merged.insert(k, v);
            }
            merged.insert("company_id".into(), json!(company));
            Ok(Value::Object(merged).into())
        })
    }
    fn commit<'a>(
        &'a self,
        tx: &'a mut MutationTransaction<'_>,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let (company, changes) = retention_changes(value)?;
            let policy = facade()?
                .put_retention_policy_in(tx, scope, company, &changes)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(policy)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

pub(super) struct SaveFilePolicy;
impl WriteHandler for SaveFilePolicy {
    fn owner(&self) -> &'static str {
        MODULE
    }
    fn requires_work_company(&self) -> bool {
        false
    }
    fn audit_as_operation(&self) -> bool {
        true
    }
    fn requires_single_owner_plan(&self) -> bool {
        true
    }
    fn preview<'a>(
        &'a self,
        client: &'a dyn OperationClient,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<FilePolicyInput>(value)?;
            let policy = FilePolicy {
                enabled: input.enabled,
                json_enabled: input.json_enabled,
                max_bytes: input.max_bytes,
                max_records: input.max_records,
                stale_minutes: input.stale_minutes,
            };
            let sql = client.sql_client().await?;
            authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            if !policy.valid() {
                return Err(refusal(ConnectorError::InvalidFilePolicy));
            }
            check_writable(sql, scope, input.company_id, false)
                .await
                .map_err(refusal)?;
            Ok(json!({
                "company_id": input.company_id,
                "enabled": policy.enabled,
                "json_enabled": policy.json_enabled,
                "max_bytes": policy.max_bytes,
                "max_records": policy.max_records,
                "stale_minutes": policy.stale_minutes,
            })
            .into())
        })
    }
    fn commit<'a>(
        &'a self,
        tx: &'a mut MutationTransaction<'_>,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<FilePolicyInput>(value)?;
            let policy = FilePolicy {
                enabled: input.enabled,
                json_enabled: input.json_enabled,
                max_bytes: input.max_bytes,
                max_records: input.max_records,
                stale_minutes: input.stale_minutes,
            };
            let saved = facade()?
                .put_file_policy_in(tx, scope, input.company_id, policy)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(saved)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

pub(super) struct SaveBackupPolicy;
impl WriteHandler for SaveBackupPolicy {
    fn owner(&self) -> &'static str {
        MODULE
    }
    fn requires_work_company(&self) -> bool {
        false
    }
    fn audit_as_operation(&self) -> bool {
        true
    }
    fn requires_single_owner_plan(&self) -> bool {
        true
    }
    fn preview<'a>(
        &'a self,
        client: &'a dyn OperationClient,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<BackupPolicyInput>(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            let update = BackupPolicyUpdate {
                retention_days: input.retention_days,
                preview_minutes: input.preview_minutes,
            };
            validate_backup_policy(update).map_err(refusal)?;
            check_writable(sql, scope, input.company_id, false)
                .await
                .map_err(refusal)?;
            let existing = facade
                .backups()
                .policy(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            Ok(json!({
                "company_id": input.company_id,
                "retention_days": update.retention_days.unwrap_or(existing.retention_days),
                "preview_minutes": update.preview_minutes.unwrap_or(existing.preview_minutes),
            })
            .into())
        })
    }
    fn commit<'a>(
        &'a self,
        tx: &'a mut MutationTransaction<'_>,
        scope: &'a Scope,
        value: &'a Value,
    ) -> OperationFuture<'a> {
        Box::pin(async move {
            let input = parse::<BackupPolicyInput>(value)?;
            let update = BackupPolicyUpdate {
                retention_days: input.retention_days,
                preview_minutes: input.preview_minutes,
            };
            let policy = facade()?
                .backups()
                .configure_in(tx, scope, input.company_id, update)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(policy)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}
