//! Bilimbi Connector.Web.BackupsLive. Preview and confirmation remain on the server.
use crate::{BackupPreview, BackupSummary, Connector, ConnectorError, MANAGE};
use askama::Template;
use bilibi_agent_api::page::PageContracts;
use bilibi_database::{Db, Error, Result};
use bilibi_datetime::{DisplayContext, DisplayPolicy, Format, Precision};
use bilibi_module_registry::{
    contributions::{Access, Method, PageWrites, Pending, Route, PAGE_WRITES, ROUTES},
    Contribution, Provenance, Services,
};
use bilibi_tenancy::{NamedOrganisation, OrganisationDirectory, Scope};
use bilibi_ui::{
    page::{
        LiveBody, LiveFuture, LiveInput, LiveRequest, LiveState, MountFuture, Page, PageBody,
        PageFuture, PageRequest, PageService,
    },
    params, ActionLink, BuiltinColumn, Button, Card, Cell, Choice, CommitStates, CommitStatus,
    ConfirmDialog, EmptyState, Fact, Facts, Field, FlashMap, FlexRow, FlexTable, Form, Html,
    InlineEdit, InlineField, InputKind, Instant, ListColumns, ListSpec, ListState, SectionHeading,
    StatusKind, TableEmpty,
};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};
pub(crate) const PAGE_ID: &str = "people_connector/connector.backups_pages";
const PATH: &str = "/integrations/people/backups";
macro_rules! provenance {
    () => {
        Provenance {
            module: crate::MODULE,
            source: file!(),
            line: line!(),
        }
    };
}
inventory::submit! {Contribution::new(ROUTES,"people_connector/connector.backups",provenance!(),&Route{ company_scope: bilibi_module_registry::contributions::CompanyScope::Tenant,method:Method::Get,path:PATH,service:PAGE_ID,operation:"backups",access:Access::Capability(MANAGE),framed:true})}
inventory::submit! {Contribution::new(PAGE_WRITES,PAGE_ID,provenance!(),&PageWrites{
    service:PAGE_ID,
    contracts:&[
        ("save_policy", crate::agent::SAVE_BACKUP_POLICY),
    ],
    pending:Pending::Temporary{
        events:&["backup","preview","restore","recover","purge","retry_purge"],
        reason:"Backup snapshots, artifact reads or cleanup, and multi-transaction recovery run outside a single contract transaction.",
        issue:"https://github.com/BelimbingProject/bilibi/issues/1011",
    },
})}
pub(crate) fn pages_service(
    services: &Services,
) -> bilibi_module_registry::Result<Arc<dyn std::any::Any + Send + Sync>> {
    Ok(Arc::new(PageService(Arc::new(Pages::new(services)?))))
}
#[derive(Clone)]
struct Pages {
    connector: Arc<Connector>,
    contracts: Arc<PageContracts>,
    display: Arc<DisplayPolicy>,
    locales: Arc<bilibi_locale::Locales>,
}
impl Pages {
    fn new(services: &Services) -> bilibi_module_registry::Result<Self> {
        Ok(Self {
            connector: services.get(crate::SERVICE)?,
            contracts: services.get(bilibi_agent_api::page::SERVICE)?,
            display: services.get("base/datetime.display")?,
            locales: services.get("base/locale.locales")?,
        })
    }
}
struct State {
    pages: Pages,
    company: Option<i64>,
    companies: Vec<NamedOrganisation>,
    summary: Option<BackupSummary>,
    preview: Option<BackupPreview>,
    confirming: bool,
    history: ListColumns,
    holds: ListColumns,
    changes: ListColumns,
    list: ListState,
    flash: Option<(String, StatusKind)>,
    display: DisplayContext,
    commits: CommitStates,
}
fn columns(id: &str, fields: &[(&str, &str)]) -> Result<ListColumns> {
    ListColumns::mount(
        id,
        fields
            .iter()
            .map(|(key, label)| BuiltinColumn::new(key, label))
            .collect(),
    )
    .map_err(|_| Error::Internal)
}
impl State {
    async fn new(
        db: &bilibi_database::Db,
        pages: Pages,
        scope: &Scope,
        query: &HashMap<String, String>,
    ) -> Result<Self> {
        let mut state = Self {
            pages,
            company: None,
            companies: vec![],
            summary: None,
            preview: None,
            confirming: false,
            history: columns(
                "people-backups-history",
                &[
                    ("inserted_at", "Created"),
                    ("expires_at", "Expires"),
                    ("state", "State"),
                ],
            )?,
            holds: columns(
                "people-backups-holds",
                &[
                    ("inserted_at", "Created"),
                    ("purge_attempts", "Attempts"),
                    ("purge_last_error", "Reason"),
                    ("purge_held_at", "Held"),
                ],
            )?,
            changes: columns(
                "people-backups-preview",
                &[
                    ("label", "Fact"),
                    ("before", "Current"),
                    ("after", "Backup"),
                ],
            )?,
            list: ListState::parse(
                query,
                ListSpec::default().shared().map_err(|_| Error::Internal)?,
            )
            .map_err(|_| Error::Invalid)?,
            flash: None,
            display: DisplayContext::anonymous(),
            commits: CommitStates::default(),
        };
        state.select(db, scope, query).await?;
        Ok(state)
    }
    async fn select(
        &mut self,
        db: &Db,
        scope: &Scope,
        query: &HashMap<String, String>,
    ) -> Result<()> {
        let client = db.get().await.map_err(Error::from)?;
        self.companies = bilibi_company::Directory
            .reachable(&**client, scope)
            .await?;
        self.companies.retain(|c| !c.archived);
        self.company = if query.contains_key("company_id") {
            params::positive_id(query.get("company_id").map(String::as_str))
                .filter(|id| self.companies.iter().any(|c| c.id.get() == *id))
        } else {
            self.companies.first().map(|c| c.id.get())
        };
        let locale = self
            .pages
            .locales
            .resolve(&**client, scope, None)
            .await?
            .locale;
        self.display = self
            .pages
            .display
            .display(
                &**client,
                scope,
                self.company
                    .and_then(|id| bilibi_party_ids::OrganisationId::new(id).ok()),
                locale,
            )
            .await?;
        self.preview = None;
        self.confirming = false;
        self.commits = CommitStates::default();
        self.refresh(db, scope).await;
        Ok(())
    }
    async fn refresh(&mut self, db: &bilibi_database::Db, scope: &Scope) {
        self.summary = match self.company {
            Some(company) => self
                .pages
                .connector
                .backups()
                .summary(db, scope, company)
                .await
                .ok(),
            None => None,
        };
    }
    fn outcome<T>(&mut self, result: crate::Result<T>, message: &str) {
        self.flash = Some(match result {
            Ok(_) => (message.into(), StatusKind::Success),
            Err(e) => (message_for(&e), StatusKind::Error),
        });
    }
    async fn event(
        &mut self,
        db: &mut Db,
        scope: &Scope,
        credential: &str,
        payload: &Value,
    ) -> Result<()> {
        let event = payload["type"].as_str().unwrap_or("");
        match event {
            "clear-flash" => {
                self.flash = None;
                return Ok(());
            }
            "history_grid" | "holds_grid" | "preview_grid" => {
                let columns = match event {
                    "history_grid" => &mut self.history,
                    "holds_grid" => &mut self.holds,
                    _ => &mut self.changes,
                };
                columns.handle(
                    &params::string_values_checked(payload, params::FIELD_LIMIT)
                        .map_err(bilibi_database::Error::refused)?,
                );
                return Ok(());
            }
            "select_company" => {
                self.select(
                    db,
                    scope,
                    &params::string_values_checked(payload, params::FIELD_LIMIT)
                        .map_err(bilibi_database::Error::refused)?,
                )
                .await?;
                return Ok(());
            }
            "cancel_restore" => {
                self.confirming = false;
                return Ok(());
            }
            _ => {}
        }
        if ![
            "save_policy",
            "backup",
            "preview",
            "request_restore",
            "restore",
            "recover",
            "purge",
            "retry_purge",
        ]
        .contains(&event)
        {
            return Ok(());
        }
        let Some(company) = self.company else {
            self.flash = Some(("Select a company you may manage.".into(), StatusKind::Error));
            return Ok(());
        };
        let client = db.get().await.map_err(Error::from)?;
        if crate::authorize(&**client, scope, company).await.is_err() {
            self.preview = None;
            self.confirming = false;
            self.flash = Some((
                bilibi_ui::forbidden("manage connection backups for this company"),
                StatusKind::Error,
            ));
            return Ok(());
        }
        let values = params::string_values_checked(payload, params::FIELD_LIMIT)
            .map_err(bilibi_database::Error::refused)?;
        match event {
            "save_policy" => {
                // Refuse an inline edit queued before the company chooser changed.
                // This ID fences the draft; the selected company remains the target.
                if values.get("id").and_then(|id| id.parse::<i64>().ok()) != Some(company) {
                    self.flash =
                        Some(("Select a company you may manage.".into(), StatusKind::Error));
                    return Ok(());
                }
                let field = values.get("field").map(String::as_str).unwrap_or("");
                let value = values.get("value").and_then(|v| v.parse::<i64>().ok());
                let input = match (field, value) {
                    ("retention_days", Some(n)) => {
                        Some(serde_json::json!({"company_id": company, "retention_days": n}))
                    }
                    ("preview_minutes", Some(n)) => {
                        Some(serde_json::json!({"company_id": company, "preview_minutes": n}))
                    }
                    _ => None,
                };
                let result = match input {
                    Some(input) => {
                        crate::agent::submit(
                            &self.pages.contracts.clone(),
                            db,
                            scope,
                            credential,
                            PAGE_ID,
                            "save_policy",
                            crate::agent::SAVE_BACKUP_POLICY,
                            input,
                        )
                        .await?
                    }
                    None => Err(ConnectorError::InvalidBackupPolicy),
                };
                self.commits.put(
                    field,
                    match result {
                        Ok(_) => CommitStatus::Saved,
                        Err(_) => CommitStatus::Error(
                            "Enter a whole number within the stated range.".into(),
                        ),
                    },
                );
            }
            "backup" => {
                let result = self
                    .pages
                    .connector
                    .backups()
                    .create(db, scope, company)
                    .await;
                self.outcome(result, "Backup stored privately.");
            }
            "preview" => {
                self.confirming = false;
                self.preview = None;
                if let Some(id) = values.get("id") {
                    match self
                        .pages
                        .connector
                        .backups()
                        .preview(db, scope, company, id)
                        .await
                    {
                        Ok(p) => {
                            self.preview = Some(p);
                            self.flash = None;
                        }
                        Err(e) => self.outcome::<()>(Err(e), ""),
                    }
                }
            }
            "request_restore" if self.preview.is_some() => {
                self.confirming = true;
                self.flash = None;
            }
            "restore" if self.confirming => {
                self.confirming = false;
                if let Some(p) = self.preview.take() {
                    let result = self
                        .pages
                        .connector
                        .backups()
                        .restore(db, scope, company, &p.id, &p.token, true)
                        .await;
                    self.outcome(result, "Backup restored, so re-enter secrets on People connections before enabling webhook intake.");
                }
            }
            "recover" => {
                if let Some(id) = values.get("id") {
                    let result = self
                        .pages
                        .connector
                        .backups()
                        .recover(db, scope, company, id)
                        .await;
                    match result {
                        Ok(run) if run.state == crate::RunState::Succeeded => {
                            self.outcome(Ok(run), "Recovery synchronisation completed.")
                        }
                        Ok(_) => {
                            self.flash = Some((
                                "Recovery failed, so check connection health and sync outcomes."
                                    .into(),
                                StatusKind::Error,
                            ))
                        }
                        Err(e) => self.outcome::<()>(Err(e), ""),
                    }
                }
            }
            "purge" => {
                let result = self
                    .pages
                    .connector
                    .backups()
                    .purge_expired(db, scope, company)
                    .await;
                match result {Ok(r) if !r.errors.is_empty()=>self.flash=Some(("Some backups could not be removed, so check private storage settings and retry.".into(),StatusKind::Error)),r=>self.outcome(r,"Expired backup cleanup completed.")}
            }
            "retry_purge" => {
                if let Some(id) = values.get("id") {
                    let result = self
                        .pages
                        .connector
                        .backups()
                        .retry_purge(db, scope, company, id)
                        .await;
                    self.outcome(result, "Held backup removed.");
                }
            }
            _ => {}
        }
        self.refresh(db, scope).await;
        Ok(())
    }
    fn instant(&self, value: Option<&str>) -> Cell {
        value
            .and_then(|v| v.parse().ok())
            .map(|t| {
                let d = self.display.render(t, Format::DateTime, Precision::Minute);
                Cell::instant(Instant::new(
                    &d.iso,
                    &d.text,
                    &d.company,
                    &d.utc,
                    d.mode.as_str(),
                ))
            })
            .unwrap_or_else(|| Cell::text("None"))
    }
    fn table(
        &self,
        id: &str,
        columns: &ListColumns,
        rows: Vec<FlexRow>,
        caption: &str,
        empty: &str,
        actions: bool,
    ) -> Result<Html> {
        let mut table = FlexTable::new(id, columns.flex_columns(), rows);
        table.framed = false;
        table.event = match id {
            "people-backups-history" => "history_grid",
            "people-backups-holds" => "holds_grid",
            _ => "preview_grid",
        };
        table.zoom = columns.zoom;
        table.suggestions = columns.flex_suggestions();
        table.caption = caption;
        table.actions = actions;
        table.empty = Some(TableEmpty::Content(Html::text(empty)));
        render(table)
    }
    fn render(&self) -> Result<String> {
        let mut field = Field::named("company_id")
            .id("people-backups-company")
            .label("Company")
            .kind(InputKind::Select)
            .value(self.company.map(|id| id.to_string()).unwrap_or_default());
        field.options = self
            .companies
            .iter()
            .map(|c| Choice::new(&c.name, c.id.get().to_string()))
            .collect();
        if self.company.is_none() {
            field
                .options
                .insert(0, bilibi_ui::Choice::new("Select a company", ""));
        }
        let selector = if self.companies.is_empty() {
            Html::EMPTY
        } else {
            render(Form {
                id: "people-backups-company-form",
                event: "select_company",
                change: true,
                body: render(field)?,
                ..Default::default()
            })?
        };
        let mut content = Html::EMPTY;
        if let Some(summary) = &self.summary {
            let mut facts = Vec::new();
            for (key, label, value, hint) in [
                (
                    "retention_days",
                    "Retention (days)",
                    summary.policy.retention_days,
                    "1–3650",
                ),
                (
                    "preview_minutes",
                    "Preview validity (minutes)",
                    summary.policy.preview_minutes,
                    "1–60",
                ),
            ] {
                let mut field = InlineField::new(
                    format!("people-backups-{key}"),
                    key,
                    label,
                    value.to_string(),
                )
                .hint(hint)
                .status(self.commits.get(key));
                field.save_event = "save_policy".into();
                field.id_value = self.company.unwrap().to_string();
                facts.push(Fact {
                    title: label,
                    value: render(InlineEdit { field })?,
                    ..Default::default()
                });
            }
            let mut body = render(Facts {
                id: "people-backups-policy",
                items: facts,
            })?;
            body.push(&Html::text("Backups exclude secrets, and retention is capped by file retention in System settings."));
            content.push(&render(Card {
                title: "Backup policy",
                body,
                ..Default::default()
            })?);
            let available = self.pages.connector.people_available();
            let mut actions = Html::EMPTY;
            if available {
                actions.push(&button(
                    "people-backups-create",
                    "backup",
                    "Back up connection",
                    "Backing up…",
                    None,
                )?);
            }
            actions.push(&button(
                "people-backups-purge",
                "purge",
                "Clean expired backups",
                "Cleaning…",
                None,
            )?);
            let mut body = render(SectionHeading {
                title: "Recent backups",
                actions,
                ..Default::default()
            })?;
            if !available {
                body.push(&render(EmptyState::missing(
                    "People is not installed",
                    "Install People to back up or restore a connection.",
                ))?);
            }
            let mut rows = Vec::new();
            for r in &summary.records {
                let mut row = FlexRow::new(&r.id)
                    .cell("inserted_at", self.instant(Some(&r.inserted_at)))
                    .cell("expires_at", self.instant(Some(&r.expires_at)))
                    .cell(
                        "state",
                        Cell::text(if r.restored_at.is_some() {
                            "Restored"
                        } else {
                            &r.state
                        }),
                    );
                if r.state == "ready" && available {
                    row.actions = if r.restored_at.is_some() {
                        button(
                            &format!("recover-{}", r.id),
                            "recover",
                            "Sync from checkpoint",
                            "Recovering…",
                            Some(&r.id),
                        )?
                    } else {
                        button(
                            &format!("preview-{}", r.id),
                            "preview",
                            "Preview restore",
                            "",
                            Some(&r.id),
                        )?
                    };
                }
                rows.push(row);
            }
            body.push(&self.table(
                "people-backups-history",
                &self.history,
                rows,
                "Recent connection backups",
                "No backups yet, so back up a configured native connection to begin.",
                true,
            )?);
            content.push(&render(Card {
                body,
                ..Default::default()
            })?);
            if !summary.holds.is_empty() {
                let mut rows = Vec::new();
                for r in &summary.holds {
                    let mut row = FlexRow::new(&r.id)
                        .cell("inserted_at", self.instant(Some(&r.inserted_at)))
                        .cell("purge_attempts", Cell::text(r.purge_attempts.to_string()))
                        .cell(
                            "purge_last_error",
                            Cell::text(r.purge_last_error.as_deref().unwrap_or("error")),
                        )
                        .cell("purge_held_at", self.instant(r.purge_held_at.as_deref()));
                    row.actions = button(
                        &format!("retry-purge-{}", r.id),
                        "retry_purge",
                        "Retry cleanup",
                        "Retrying…",
                        Some(&r.id),
                    )?;
                    rows.push(row);
                }
                let mut body = self.table(
                    "people-backups-holds",
                    &self.holds,
                    rows,
                    "Expired backups whose cleanup is held",
                    "No cleanup holds.",
                    true,
                )?;
                body.push(&Html::text("Cleanup stopped after repeated failures, so check file storage in System settings and retry."));
                content.push(&render(Card {
                    title: "Held cleanup",
                    body,
                    ..Default::default()
                })?);
            }
            if let Some(preview) = &self.preview {
                let rows = preview
                    .changes
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        FlexRow::new(i.to_string())
                            .cell("label", Cell::text(&c.label))
                            .cell(
                                "before",
                                if c.instant {
                                    self.instant(c.before.as_str())
                                } else {
                                    Cell::text(display(&c.before))
                                },
                            )
                            .cell(
                                "after",
                                if c.instant {
                                    self.instant(c.after.as_str())
                                } else {
                                    Cell::text(display(&c.after))
                                },
                            )
                    })
                    .collect();
                let mut body = Html::EMPTY;
                body.push(&self.table(
                    "people-backups-preview",
                    &self.changes,
                    rows,
                    "Changes on restore",
                    "No changes.",
                    false,
                )?);
                body.push(&Html::text("Replaces directory contents and the checkpoint cursor and advances the generation, keeping sync outcomes, reconciliation, audit history and webhook replay guards."));
                body.push(&button(
                    "people-backups-request-restore",
                    "request_restore",
                    "Restore backup",
                    "",
                    None,
                )?);
                content.push(&render(Card {
                    title: "Restore preview",
                    body,
                    ..Default::default()
                })?);
            }
        } else {
            let empty = if self.company.is_some() {
                EmptyState::forbidden("manage connection backups for this company")
            } else {
                EmptyState::missing("Backups unavailable", "Select an active company.")
            };
            content.push(&render(empty.id("people-backups-unavailable"))?);
        }
        let consequence = format!(
            "Connection state for {} will be replaced.",
            self.companies
                .iter()
                .find(|c| Some(c.id.get()) == self.company)
                .map(|c| c.name.as_str())
                .unwrap_or("this company")
        );
        let dialog = if self.confirming && self.preview.is_some() {
            render(ConfirmDialog {
                id: "people-backups-confirm",
                consequence: &consequence,
                detail: "Restores configuration, checkpoint and directory records from the backup, clears credentials and webhook secrets, and disables webhook intake.",
                confirm: "Restore",
                working: "Restoring…",
                confirm_event: "restore",
                cancel_event: "cancel_restore",
            })?
        } else {
            Html::EMPTY
        };
        let mut flash = FlashMap::default();
        if let Some((message, kind)) = &self.flash {
            match kind {
                StatusKind::Success => flash.success = message,
                StatusKind::Info => flash.info = message,
                _ => flash.error = message,
            }
        }
        View {
            actions: render(ActionLink {
                id: "people-backups-connections",
                icon: "manage",
                title: "People connections",
                href: "/integrations/people/connections",
                method: "",
                body: Html::text("People connections"),
            })?,
            selector,
            content,
            dialog,
            flash,
        }
        .render()
        .map_err(|_| Error::Internal)
    }
    fn query(&self) -> HashMap<String, String> {
        let mut q = self.list.to_params();
        q.insert(
            "company_id".into(),
            self.company.map(|id| id.to_string()).unwrap_or_default(),
        );
        q
    }
}
fn display(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "Enabled".into(),
        Value::Bool(false) => "Disabled".into(),
        Value::String(s) => s.clone(),
        v => v.to_string(),
    }
}
fn message_for(error: &ConnectorError) -> String {
    match error {
        ConnectorError::Disconnected => "Enable the native connection on People connections before recovery.".into(),
        ConnectorError::CheckpointMoved => "Another sync advanced the restored checkpoint, so use normal synchronisation on People connections.".into(),
        ConnectorError::SyncInProgress => "A sync is running, so wait until it finishes before backing up or restoring.".into(),
        ConnectorError::Unauthorized => bilibi_ui::forbidden("manage connection backups for this company"),
        ConnectorError::FileStorage(bilibi_artifacts::Error::Policy) => "Configure file storage in System settings.".into(),
        ConnectorError::MappingChanged | ConnectorError::Unsupported => ConnectorError::ConnectionUnavailable.to_string(),
        e @ (ConnectorError::PreviewChanged | ConnectorError::PreviewExpired | ConnectorError::ConnectionChanged | ConnectorError::ConnectionUnavailable | ConnectorError::BackupIntegrity | ConnectorError::BackupCleanupPending | ConnectorError::RestoreRequired | ConnectorError::PeopleUnavailable | ConnectorError::CompanyArchived) => e.to_string(),
        _ => ConnectorError::InvalidBackup.to_string(),
    }
}

fn render(template: impl Template) -> Result<Html> {
    Html::render(&template).map_err(|_| Error::Internal)
}
fn button(id: &str, event: &str, label: &str, working: &str, value: Option<&str>) -> Result<Html> {
    render(Button {
        id,
        event,
        working,
        class: "whitespace-nowrap",
        name: if value.is_some() { "id" } else { "" },
        value: value.unwrap_or(""),
        body: Html::text(label),
        ..Default::default()
    })
}
#[derive(Template)]
#[template(path = "backups.html")]
struct View<'a> {
    actions: Html,
    selector: Html,
    content: Html,
    dialog: Html,
    flash: FlashMap<'a>,
}
impl Page<Scope, Error> for Pages {
    fn title(&self, _: &str) -> Option<&'static str> {
        Some("People connection backups")
    }
    fn render<'a>(&'a self, request: PageRequest<'a, Scope>) -> PageFuture<'a, Error> {
        Box::pin(async move {
            let state = State::new(
                request.db,
                self.clone(),
                request.scope.ok_or(Error::Unauthorized)?,
                request.query,
            )
            .await?;
            Ok(PageBody {
                html: state.render()?,
                live: true,
                title: None,
            })
        })
    }
    fn mount<'a>(&'a self, request: PageRequest<'a, Scope>) -> MountFuture<'a, Scope, Error> {
        Box::pin(async move {
            Ok(Some(Box::new(
                State::new(
                    request.db,
                    self.clone(),
                    request.scope.ok_or(Error::Unauthorized)?,
                    request.query,
                )
                .await?,
            ) as Box<dyn LiveState<Scope, Error>>))
        })
    }
}
impl LiveState<Scope, Error> for State {
    fn update<'a>(&'a mut self, request: LiveRequest<'a, Scope>) -> LiveFuture<'a, Error> {
        Box::pin(async move {
            match request.input {
                LiveInput::Event(payload) => {
                    self.event(request.db, request.scope, request.credential, payload)
                        .await?
                }
                LiveInput::Params(query) => self.select(request.db, request.scope, query).await?,
                LiveInput::Refresh => self.refresh(request.db, request.scope).await,
            }
            Ok(LiveBody {
                html: self.render()?,
                query: self.query(),
                ..Default::default()
            })
        })
    }
}
