//! Connection lifecycle and reconciliation-issue operation handlers.
use super::{facade, parse, port_client, refusal};
use crate::{
    authorize, check_writable, connections, people, require_mapping, ConnectorError, Credential,
    Status, MODULE,
};
use bilibi_agent_api::{OperationClient, OperationFuture, WriteHandler};
use bilibi_database::{Error, MutationTransaction};
use bilibi_tenancy::Scope;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompanyOnlyInput {
    company_id: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigureInput {
    company_id: i64,
    provider_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetEnabledInput {
    company_id: i64,
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveIssueInput {
    company_id: i64,
    issue_id: i64,
}

pub(super) struct ConfigureConnection;
impl WriteHandler for ConfigureConnection {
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
            let input = parse::<ConfigureInput>(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            let company_id = authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            let provider = facade
                .registry
                .fetch(&input.provider_id)
                .map_err(ConnectorError::from)
                .map_err(refusal)?;
            check_writable(sql, scope, company_id, false)
                .await
                .map_err(refusal)?;
            let pc = port_client(client).await?;
            let current = Status::from_workforce(
                people::company(&facade.ports, pc, scope, company_id)
                    .await
                    .map_err(refusal)?,
            )
            .map_err(refusal)?;
            if connections::workforce_company_taken(
                sql,
                scope.tenant(),
                company_id,
                &current.workforce_source_id,
                current.workforce_company_id,
            )
            .await
            .map_err(refusal)?
            {
                return Err(refusal(ConnectorError::WorkforceCompanyTaken));
            }
            let existing = connections::find(sql, scope.tenant(), company_id, false)
                .await
                .map_err(refusal)?;
            let provider_changed = existing
                .as_ref()
                .is_some_and(|c| c.provider_id != provider.id);
            let remapped = existing.as_ref().is_some_and(|c| {
                c.workforce_source_id != current.workforce_source_id
                    || c.workforce_company_id != current.workforce_company_id
            });
            let enabled = existing
                .as_ref()
                .is_some_and(|c| c.enabled && !provider_changed && !remapped);
            Ok(json!({
                "company_id": company_id,
                "provider_id": provider.id,
                "workforce_source_id": current.workforce_source_id,
                "workforce_company_id": current.workforce_company_id,
                "clears_credential": provider_changed,
                "enabled": enabled,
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
            let input = parse::<ConfigureInput>(value)?;
            let status = facade()?
                .configure_connection_in(tx, scope, input.company_id, &input.provider_id)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(status)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

pub(super) struct SetEnabled;
impl WriteHandler for SetEnabled {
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
            let input = parse::<SetEnabledInput>(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            let company_id = authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            check_writable(sql, scope, company_id, false)
                .await
                .map_err(refusal)?;
            let pc = port_client(client).await?;
            let current = Status::from_workforce(
                people::company(&facade.ports, pc, scope, company_id)
                    .await
                    .map_err(refusal)?,
            )
            .map_err(refusal)?;
            let connection = connections::find(sql, scope.tenant(), company_id, false)
                .await
                .map_err(refusal)?
                .ok_or_else(|| refusal(ConnectorError::Disconnected))?;
            let provider = facade
                .registry
                .fetch(&connection.provider_id)
                .map_err(ConnectorError::from)
                .map_err(refusal)?;
            require_mapping(&connection, &current).map_err(refusal)?;
            if input.enabled
                && provider.credential == Credential::Secret
                && !facade
                    .credential_stored(sql, scope, company_id)
                    .await
                    .map_err(refusal)?
            {
                return Err(refusal(ConnectorError::CredentialMissing));
            }
            Ok(json!({
                "company_id": company_id,
                "provider_id": connection.provider_id,
                "currently_enabled": connection.enabled,
                "enabled": input.enabled,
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
            let input = parse::<SetEnabledInput>(value)?;
            let status = facade()?
                .set_enabled_in(tx, scope, input.company_id, input.enabled)
                .await
                .map_err(refusal)?;
            Ok(serde_json::to_value(status)
                .map_err(|_| Error::Internal)?
                .into())
        })
    }
}

pub(super) struct RemoveConnection;
impl WriteHandler for RemoveConnection {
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
            let connection = connections::find(sql, scope.tenant(), company_id, false)
                .await
                .map_err(refusal)?
                .ok_or_else(|| refusal(ConnectorError::Disconnected))?;
            Ok(json!({
                "company_id": company_id,
                "provider_id": connection.provider_id,
                "workforce_source_id": connection.workforce_source_id,
                "workforce_company_id": connection.workforce_company_id,
                "removes_connection": true,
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
            facade()?
                .remove_connection_in(tx, scope, input.company_id)
                .await
                .map_err(refusal)?;
            Ok(json!({"company_id": input.company_id, "removed": true}).into())
        })
    }
}

pub(super) struct ResolveIssue;
impl WriteHandler for ResolveIssue {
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
            let input = parse::<ResolveIssueInput>(value)?;
            let facade = facade()?;
            let sql = client.sql_client().await?;
            let company_id = authorize(sql, scope, input.company_id)
                .await
                .map_err(refusal)?;
            check_writable(sql, scope, company_id, false)
                .await
                .map_err(refusal)?;
            let pc = port_client(client).await?;
            let current = Status::from_workforce(
                people::company(&facade.ports, pc, scope, company_id)
                    .await
                    .map_err(refusal)?,
            )
            .map_err(refusal)?;
            let connection = connections::find(sql, scope.tenant(), company_id, false)
                .await
                .map_err(refusal)?
                .ok_or_else(|| refusal(ConnectorError::Disconnected))?;
            facade
                .registry
                .fetch(&connection.provider_id)
                .map_err(ConnectorError::from)
                .map_err(refusal)?;
            require_mapping(&connection, &current).map_err(refusal)?;
            let row = sql
                .query_opt(
                    "SELECT to_jsonb(i) FROM people_connector_reconciliation_issues i WHERE tenant_id=$1 AND connection_id=$2 AND id=$3 AND status='open'",
                    &[&connection.tenant_id, &connection.id, &input.issue_id],
                )
                .await
                .map_err(Error::from)?
                .ok_or_else(|| refusal(ConnectorError::NotFound))?;
            let issue: Value = row.get(0);
            Ok(json!({
                "company_id": company_id,
                "issue_id": input.issue_id,
                "kind": issue["kind"],
                "status": "resolved",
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
            let input = parse::<ResolveIssueInput>(value)?;
            facade()?
                .resolve_issue_in(tx, scope, input.company_id, input.issue_id)
                .await
                .map_err(refusal)?;
            Ok(json!({
                "company_id": input.company_id,
                "issue_id": input.issue_id,
                "resolved": true,
            })
            .into())
        })
    }
}
