use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use turso_core::security::roles::RoleId;
use turso_pg_tz::FoundZone;

use crate::time_zone::{checked_setting, DEFAULT_TIME_ZONE};
use turso_core::{Connection, ConnectionHooks, IsolationLevel, SavepointMemo};
use turso_pg_parser::translator::IsolationLevelError;

use crate::functions::bool::parse_bool;
use crate::functions::pseudorandomfuncs::BackendPrng;
use crate::functions::session::Attribute;
use crate::typer::PgTyper;
use turso_core::dialect::PreparedExpression;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SettingScope {
    Session,
    Transaction,
}

#[derive(Default)]
pub(crate) struct PgSessionState {
    settings: Mutex<ConnectionSettings>,
    time_zone: Mutex<Option<(String, Arc<FoundZone>)>>,
    /// Each statement of `PREPARE`, with the start of the transaction of the `PREPARE`.
    prepared: Mutex<
        HashMap<
            String,
            (
                turso_pg_parser::prepared::PgPrepareStmt,
                turso_core::WallClockInstant,
            ),
        >,
    >,
    /// The text of the CREATE FUNCTION statement that the session translated
    /// last, with what the statement defines. The engine gives only the
    /// text back when it stores the function, and with this the frontend
    /// does not parse the text a second time.
    created_function: Mutex<Option<(String, crate::sql_functions::Definition)>>,
    /// The stack of domains whose CHECK constraints are being evaluated by input functions. It
    /// detects recursion.
    checked_domains: Mutex<Vec<turso_pg_catalog::Oid>>,
    domain_casts: Mutex<DomainCasts>,
    backend_pid: BackendPid,
    record_types: Mutex<RecordTypes>,
    prng: Mutex<BackendPrng>,
}

/// The PostgreSQL backend process ID, as `pg_backend_pid()` returns it. tursopg runs all sessions
/// in one process, so here it is a session number instead.
struct BackendPid(i32);

impl Default for BackendPid {
    fn default() -> Self {
        static SESSIONS: AtomicU32 = AtomicU32::new(0);
        let earlier_sessions = SESSIONS.fetch_add(1, Ordering::Relaxed);
        // Counts from 1 to i32::MAX, then wraps around to 1.
        Self((earlier_sessions % i32::MAX as u32) as i32 + 1)
    }
}

/// The session's cache of compiled CHECK constraints. It holds one compiled cast for each domain,
/// such as `$1::posint`. Running the cast runs the CHECK constraints.
#[derive(Default)]
struct DomainCasts {
    /// The typer that the schema had when the casts were compiled. Each change of the catalog makes
    /// a new typer, so the casts are out of date if the schema has a different one.
    typer: Option<Arc<PgTyper>>,
    by_domain: HashMap<turso_pg_catalog::Oid, PreparedExpression>,
}

/// The anonymous row types of a session: the record cache of `typcache.c`. The type modifier of
/// a value of the type `record` is the position of its row type in `by_typmod`.
#[derive(Default)]
struct RecordTypes {
    by_typmod: Vec<Arc<[Attribute]>>,
    typmods: HashMap<Arc<[Attribute]>, i32>,
}

impl PgSessionState {
    /// See [`crate::PgConnection::backend_pid`].
    pub(crate) fn backend_pid(&self) -> i32 {
        self.backend_pid.0
    }

    /// See [`crate::functions::session::SessionState::backend_prng`].
    pub(crate) fn prng(&self) -> &Mutex<BackendPrng> {
        &self.prng
    }

    /// Runs `check` with `domain` on the stack of domains being checked. None when it is already on
    /// the stack: the CHECK is recursive.
    pub(crate) fn check_domain<T>(
        &self,
        domain: turso_pg_catalog::Oid,
        check: impl FnOnce() -> T,
    ) -> Option<T> {
        let mut checked = self.checked_domains.lock().unwrap();
        if checked.contains(&domain) {
            return None;
        }
        checked.push(domain);
        drop(checked);
        let result = check();
        self.checked_domains.lock().unwrap().pop();
        Some(result)
    }

    /// Returns the compiled cast of `$1` to `domain`. If the cache has no valid cast, calls
    /// `compile` and caches the result.
    pub(crate) fn domain_cast(
        &self,
        connection: &Connection,
        domain: turso_pg_catalog::Oid,
        compile: impl FnOnce() -> turso_core::Result<PreparedExpression>,
    ) -> turso_core::Result<PreparedExpression> {
        let typer = connection.with_schema(turso_core::MAIN_DB_ID, |schema| {
            let state = crate::schema_state::schema_state(schema);
            state
                .expect("a domain is in the schema state")
                .typer()
                .clone()
        });
        let is_current = |casts: &DomainCasts| {
            let kept = casts.typer.as_ref();
            kept.is_some_and(|kept| Arc::ptr_eq(kept, &typer))
        };
        let casts = self.domain_casts.lock().unwrap();
        if let Some(cast) = casts.by_domain.get(&domain) {
            if is_current(&casts) && cast.matches_settings_of(connection) {
                return Ok(cast.clone());
            }
        }
        // The CHECK can contain a constant of another domain. Compiling that constant calls this
        // function again, which locks `domain_casts`.
        drop(casts);
        let cast = compile()?;
        let mut casts = self.domain_casts.lock().unwrap();
        if !is_current(&casts) {
            casts.by_domain.clear();
            casts.typer = Some(typer);
        }
        casts.by_domain.insert(domain, cast.clone());
        Ok(cast)
    }

    /// Keeps what the CREATE FUNCTION statement with the text `sql`
    /// defines, for [`Self::take_created_function`].
    pub(crate) fn keep_created_function(
        &self,
        sql: &str,
        definition: crate::sql_functions::Definition,
    ) {
        *self.created_function.lock().unwrap() = Some((sql.to_string(), definition));
    }

    /// What the CREATE FUNCTION statement with the text `sql` defines, when
    /// it is the statement that the session translated last.
    pub(crate) fn take_created_function(
        &self,
        sql: &str,
    ) -> Option<crate::sql_functions::Definition> {
        let mut created = self.created_function.lock().unwrap();
        match created.take() {
            Some((kept, definition)) if kept == sql => Some(definition),
            _ => None,
        }
    }

    /// `assign_record_type_typmod` of `typcache.c`: the type modifier of the anonymous row type
    /// with the columns `tupdesc`. Equal columns have the same type modifier.
    pub(crate) fn assign_record_type_typmod(&self, tupdesc: Vec<Attribute>) -> i32 {
        let mut types = self.record_types.lock().unwrap();
        if let Some(typmod) = types.typmods.get(tupdesc.as_slice()) {
            return *typmod;
        }
        let tupdesc: Arc<[Attribute]> = tupdesc.into();
        let typmod = i32::try_from(types.by_typmod.len()).expect("a session has few row types");
        types.by_typmod.push(tupdesc.clone());
        types.typmods.insert(tupdesc, typmod);
        typmod
    }

    /// The columns of the anonymous row type with the type modifier `typmod`, or None.
    pub(crate) fn record_type_attributes(&self, typmod: i32) -> Option<Arc<[Attribute]>> {
        let types = self.record_types.lock().unwrap();
        types.by_typmod.get(usize::try_from(typmod).ok()?).cloned()
    }

    /// Keeps a statement of `PREPARE`, which runs in the transaction that starts at
    /// `transaction`. Fails when the session has one with the name.
    pub(crate) fn prepare(
        &self,
        stmt: turso_pg_parser::prepared::PgPrepareStmt,
        transaction: turso_core::WallClockInstant,
    ) -> Result<(), turso_pg_parser::ParseError> {
        let mut prepared = self.prepared.lock().unwrap();
        if prepared.contains_key(&stmt.name) {
            return Err(turso_pg_parser::prepared::already_prepared(&stmt.name));
        }
        prepared.insert(stmt.name.clone(), (stmt, transaction));
        Ok(())
    }

    /// The statement of `PREPARE` with the start of the transaction of the `PREPARE`.
    pub(crate) fn prepared(
        &self,
        name: &str,
    ) -> Result<
        (
            turso_pg_parser::prepared::PgPrepareStmt,
            turso_core::WallClockInstant,
        ),
        turso_pg_parser::ParseError,
    > {
        self.prepared
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| turso_pg_parser::prepared::not_prepared(name))
    }

    /// Forgets one prepared statement.
    pub(crate) fn deallocate(&self, name: &str) -> Result<(), turso_pg_parser::ParseError> {
        self.prepared
            .lock()
            .unwrap()
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| turso_pg_parser::prepared::not_prepared(name))
    }

    pub(crate) fn deallocate_all(&self) {
        self.prepared.lock().unwrap().clear();
    }

    pub(crate) fn mutate(&self, conn: &Connection, mutate: impl FnOnce(&mut ConnectionSettings)) {
        let mut settings = self.settings.lock().unwrap();
        settings.save_memo_before_change(conn.has_active_root_statement(), !conn.get_auto_commit());
        mutate(&mut settings);
    }

    /// The zone that the `TimeZone` setting names.
    pub(crate) fn time_zone(&self) -> Arc<FoundZone> {
        let setting = self.setting("timezone");
        let name = setting.as_deref().unwrap_or(DEFAULT_TIME_ZONE);
        let mut cached = self.time_zone.lock().unwrap();
        if let Some((cached_name, zone)) = cached.as_ref() {
            if cached_name == name {
                return zone.clone();
            }
        }
        let zone = Arc::new(
            turso_pg_tz::lookup(name).expect("the TimeZone setting names a zone that exists"),
        );
        *cached = Some((name.to_owned(), zone.clone()));
        zone
    }

    pub(crate) fn setting(&self, name: &str) -> Option<String> {
        self.settings.lock().unwrap().get(name).map(str::to_owned)
    }

    pub(crate) fn has_setting(&self, name: &str) -> bool {
        self.settings.lock().unwrap().contains(name)
    }

    /// The name of the role set with SET ROLE, or `None` if the session's
    /// login role is current.
    fn role_name(&self) -> Option<String> {
        let settings = self.settings.lock().unwrap();
        settings
            .current
            .role
            .current()
            .as_ref()
            .map(|role| role.name.clone())
    }

    pub(crate) fn name_as_defined(&self, name: &str) -> Option<String> {
        self.settings
            .lock()
            .unwrap()
            .names_as_defined
            .get(&name.to_ascii_lowercase())
            .cloned()
    }

    fn update_settings(
        &self,
        conn: &Connection,
        update: impl FnOnce(&mut ConnectionSettings) -> Option<CoreValues>,
    ) {
        let changed = update(&mut self.settings.lock().unwrap());
        if let Some(values) = changed {
            values.apply(conn);
        }
    }

    fn has_changes_to_end(&self) -> bool {
        self.settings.lock().unwrap().has_changes_to_end()
    }
}

impl ConnectionHooks for PgSessionState {
    fn root_statement_ended(&self, conn: &Connection, failed: bool) {
        if !self.has_changes_to_end() {
            return;
        }
        let transaction_ended = conn.get_auto_commit();
        self.update_settings(conn, |settings| {
            settings.end_statement(failed, transaction_ended)
        });
    }

    fn transaction_rolled_back(&self, conn: &Connection) {
        if !self.has_changes_to_end() {
            return;
        }
        self.update_settings(conn, ConnectionSettings::rollback_transaction);
    }

    fn savepoint_created(&self, _conn: &Connection) -> SavepointMemo {
        Arc::new(self.settings.lock().unwrap().current_values().clone())
    }

    fn rolled_back_to_savepoint(&self, conn: &Connection, memo: &SavepointMemo) {
        let saved = memo
            .downcast_ref::<SettingValues>()
            .expect("savepoint_created stores SettingValues")
            .clone();
        self.update_settings(conn, |settings| settings.rollback_to_savepoint(saved));
    }
}

#[derive(Default)]
pub(crate) struct ConnectionSettings {
    current: SettingValues,
    memo_before_transaction: Option<SettingValues>,
    memo_before_statement: Option<SettingValues>,
    /// Each parameter's name as written when it was first set, by
    /// ascii-lowercase name. SHOW names its column this way. A rollback
    /// keeps the parameter defined, so it keeps this name too.
    names_as_defined: HashMap<String, String>,
}

#[derive(Clone, Debug, Default)]
struct SettingValues {
    search_path: Setting<Option<Vec<String>>>,
    /// The role set with SET ROLE, or `None` for the session's login role.
    role: Setting<Option<SetRole>>,
    /// The `default_transaction_isolation` parameter.
    default_isolation: Setting<IsolationLevel>,
    /// Custom parameters, by ascii-lowercase name. Also contains the `search_path` as the user entered it.
    named: HashMap<String, Setting<Option<String>>>,
    /// whether this struct contains any LOCAL values
    has_transaction_values: bool,
}

/// A role that SET ROLE made current.
#[derive(Clone, Debug)]
pub(crate) struct SetRole {
    pub(crate) id: RoleId,
    /// The name as it was set, which SHOW role returns.
    pub(crate) name: String,
}

/// The values of the settings that core keeps a copy of, so core must be
/// told when one of them changes.
#[derive(Clone, PartialEq)]
struct CoreValues {
    search_path: Option<Vec<String>>,
    role: Option<RoleId>,
    default_isolation: IsolationLevel,
}

impl CoreValues {
    fn apply(self, conn: &Connection) {
        conn.set_default_transaction_isolation(self.default_isolation);
        conn.set_search_path(self.search_path);
        conn.set_current_role(self.role.unwrap_or_else(|| conn.session_role()));
    }
}

#[derive(Clone, Debug, Default)]
struct Setting<T> {
    session_value: T,
    transaction_value: Option<T>,
}

impl ConnectionSettings {
    fn get(&self, name: &str) -> Option<&str> {
        self.current
            .named
            .get(&*setting_key(name))?
            .current()
            .as_deref()
    }

    fn contains(&self, name: &str) -> bool {
        self.current.named.contains_key(&*setting_key(name))
    }

    fn current_values(&self) -> &SettingValues {
        &self.current
    }

    fn has_changes_to_end(&self) -> bool {
        self.memo_before_statement.is_some()
            || self.memo_before_transaction.is_some()
            || self.current.has_transaction_values
    }

    fn save_memo_before_change(&mut self, statement_running: bool, in_transaction: bool) {
        if statement_running && self.memo_before_statement.is_none() {
            self.memo_before_statement = Some(self.current.clone());
        }
        if (statement_running || in_transaction) && self.memo_before_transaction.is_none() {
            self.memo_before_transaction = Some(self.current.clone());
        }
    }

    pub(crate) fn set_search_path(
        &mut self,
        search_path: Option<Vec<String>>,
        scope: SettingScope,
    ) {
        self.current.search_path.set(search_path, scope);
        self.current.has_transaction_values |= scope == SettingScope::Transaction;
    }

    pub(crate) fn set_role(&mut self, role: Option<SetRole>, scope: SettingScope) {
        self.current.role.set(role, scope);
        self.current.has_transaction_values |= scope == SettingScope::Transaction;
    }

    fn set_default_isolation(&mut self, level: IsolationLevel, scope: SettingScope) {
        self.current.default_isolation.set(level, scope);
        self.current.has_transaction_values |= scope == SettingScope::Transaction;
    }

    pub(crate) fn set(&mut self, name: &str, value: Option<String>, scope: SettingScope) {
        let key = setting_key(name).into_owned();
        self.names_as_defined
            .entry(key.clone())
            .or_insert_with(|| name.to_owned());
        self.current.named.entry(key).or_default().set(value, scope);
        self.current.has_transaction_values |= scope == SettingScope::Transaction;
    }

    /// Sets every named parameter to its default value for the session.
    pub(crate) fn reset_all(&mut self) {
        for setting in self.current.named.values_mut() {
            setting.set(None, SettingScope::Session);
        }
    }

    fn end_statement(
        &mut self,
        statement_failed: bool,
        transaction_ended: bool,
    ) -> Option<CoreValues> {
        let memo_before_statement = self.memo_before_statement.take();
        let memo_to_restore = if transaction_ended {
            self.memo_before_transaction
                .take()
                .or(memo_before_statement)
        } else {
            memo_before_statement
        };
        self.change_current_values(|current| {
            if let Some(saved) = memo_to_restore.filter(|_| statement_failed) {
                current.restore(saved);
            }
            if transaction_ended {
                current.end_transaction();
            }
        })
    }

    fn rollback_transaction(&mut self) -> Option<CoreValues> {
        self.memo_before_statement = None;
        let memo_before_transaction = self.memo_before_transaction.take();
        self.change_current_values(|current| {
            if let Some(saved) = memo_before_transaction {
                current.restore(saved);
            }
            current.end_transaction();
        })
    }

    fn rollback_to_savepoint(&mut self, saved: SettingValues) -> Option<CoreValues> {
        self.change_current_values(|current| current.restore(saved))
    }

    /// Applies `change` and returns the values core keeps if any of them
    /// changed.
    fn change_current_values(
        &mut self,
        change: impl FnOnce(&mut SettingValues),
    ) -> Option<CoreValues> {
        let before = self.current.core_values();
        change(&mut self.current);
        let after = self.current.core_values();
        (after != before).then_some(after)
    }
}

impl SettingValues {
    fn core_values(&self) -> CoreValues {
        CoreValues {
            search_path: self.search_path.current().clone(),
            role: self.role.current().as_ref().map(|role| role.id),
            default_isolation: *self.default_isolation.current(),
        }
    }

    fn restore(&mut self, mut saved: SettingValues) {
        self.search_path = saved.search_path;
        self.role = saved.role;
        self.default_isolation = saved.default_isolation;
        self.has_transaction_values = saved.has_transaction_values;
        for (name, setting) in &mut self.named {
            *setting = saved.named.remove(name).unwrap_or_default();
        }
    }

    fn end_transaction(&mut self) {
        self.search_path.end_transaction();
        self.role.end_transaction();
        self.default_isolation.end_transaction();
        for setting in self.named.values_mut() {
            setting.end_transaction();
        }
        self.has_transaction_values = false;
    }
}

impl<T> Setting<T> {
    fn set(&mut self, value: T, scope: SettingScope) {
        match scope {
            SettingScope::Session => {
                self.session_value = value;
                self.transaction_value = None;
            }
            SettingScope::Transaction => self.transaction_value = Some(value),
        }
    }

    fn current(&self) -> &T {
        self.transaction_value
            .as_ref()
            .unwrap_or(&self.session_value)
    }

    fn end_transaction(&mut self) {
        self.transaction_value = None;
    }
}

pub(crate) enum ConfigParameter {
    SearchPath,
    Role,
    ApplicationName,
    TimeZone,
    /// Whether CREATE FUNCTION checks the body of the function, as in
    /// PostgreSQL. It is on by default.
    CheckFunctionBodies,
    DefaultTransactionIsolation,
    TransactionIsolation,
    Fixed(&'static FixedParameter),
}

pub(crate) enum Parameter<'a> {
    BuiltIn(ConfigParameter),
    Custom(&'a str),
}

pub(crate) fn find_parameter(name: &str) -> Option<Parameter<'_>> {
    let parameter = if name.eq_ignore_ascii_case("search_path") {
        ConfigParameter::SearchPath
    } else if name.eq_ignore_ascii_case("role") {
        ConfigParameter::Role
    } else if name.eq_ignore_ascii_case("application_name") {
        ConfigParameter::ApplicationName
    } else if name.eq_ignore_ascii_case("timezone") {
        ConfigParameter::TimeZone
    } else if name.eq_ignore_ascii_case("check_function_bodies") {
        ConfigParameter::CheckFunctionBodies
    } else if name.eq_ignore_ascii_case("default_transaction_isolation") {
        ConfigParameter::DefaultTransactionIsolation
    } else if name.eq_ignore_ascii_case("transaction_isolation") {
        ConfigParameter::TransactionIsolation
    } else if let Some(parameter) = FIXED_PARAMETERS
        .iter()
        .find(|parameter| parameter.name.eq_ignore_ascii_case(name))
    {
        ConfigParameter::Fixed(parameter)
    } else {
        return name.contains('.').then_some(Parameter::Custom(name));
    };
    Some(Parameter::BuiltIn(parameter))
}

impl ConfigParameter {
    pub(crate) fn set(
        &self,
        conn: &Connection,
        value: Option<&str>,
        scope: SettingScope,
    ) -> turso_core::Result<String> {
        match self {
            Self::SearchPath => crate::session::set_search_path(conn, value, scope),
            Self::Role => crate::session::set_role(conn, value, scope),
            Self::ApplicationName => {
                crate::session::session_state(conn)?.mutate(conn, |settings| {
                    settings.set(self.name(), value.map(str::to_owned), scope);
                });
                Ok(value.unwrap_or_default().to_owned())
            }
            Self::TimeZone => {
                let zone = checked_setting(value)?;
                crate::session::session_state(conn)?.mutate(conn, |settings| {
                    settings.set(self.name(), zone.clone(), scope);
                });
                Ok(zone.unwrap_or_else(|| DEFAULT_TIME_ZONE.to_owned()))
            }
            Self::CheckFunctionBodies => {
                let value = value
                    .map(|value| {
                        read_bool_setting(self.name(), value)
                            .map(|on| if on { "on" } else { "off" })
                    })
                    .transpose()?;
                crate::session::session_state(conn)?.mutate(conn, |settings| {
                    settings.set(self.name(), value.map(str::to_owned), scope);
                });
                Ok(value.unwrap_or(CHECK_FUNCTION_BODIES_DEFAULT).to_owned())
            }
            Self::DefaultTransactionIsolation => {
                let level = isolation_level(self.name(), value)?;
                crate::session::session_state(conn)?.mutate(conn, |settings| {
                    settings.set_default_isolation(level, scope)
                });
                conn.set_default_transaction_isolation(level);
                Ok(pg_isolation_name(level).to_owned())
            }
            Self::TransactionIsolation => {
                // PostgreSQL gives this parameter GUC_NO_RESET.
                if value.is_none() {
                    return Err(crate::error::sqlstate_error(
                        turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                        format!("parameter \"{}\" cannot be reset", self.name()),
                        None,
                    ));
                }
                let level = isolation_level(self.name(), value)?;
                // Only REPEATABLE READ passes, and that is the level of every transaction
                // in PostgreSQL mode, so there is nothing to tell core.
                Ok(pg_isolation_name(level).to_owned())
            }
            Self::Fixed(parameter) => {
                if let Some(value) = value {
                    parameter.validate(value)?;
                }
                Ok(parameter.value.to_owned())
            }
        }
    }

    pub(crate) fn get(&self, conn: &Connection) -> String {
        match self {
            Self::SearchPath => crate::session::search_path_setting(conn)
                .unwrap_or_else(|| crate::session::DEFAULT_SEARCH_PATH.to_owned()),
            Self::Role => conn
                .context::<PgSessionState>()
                .and_then(PgSessionState::role_name)
                .unwrap_or_else(|| "none".to_owned()),
            Self::ApplicationName => conn
                .context::<PgSessionState>()
                .and_then(|state| state.setting(self.name()))
                .unwrap_or_default(),
            Self::TimeZone => conn
                .context::<PgSessionState>()
                .and_then(|state| state.setting(self.name()))
                .unwrap_or_else(|| DEFAULT_TIME_ZONE.to_owned()),
            Self::CheckFunctionBodies => conn
                .context::<PgSessionState>()
                .and_then(|state| state.setting(self.name()))
                .unwrap_or_else(|| CHECK_FUNCTION_BODIES_DEFAULT.to_owned()),
            Self::DefaultTransactionIsolation => {
                pg_isolation_name(conn.default_transaction_isolation()).to_owned()
            }
            // A PostgreSQL statement outside a transaction block runs at the default level.
            Self::TransactionIsolation if conn.get_auto_commit() => {
                pg_isolation_name(conn.default_transaction_isolation()).to_owned()
            }
            Self::TransactionIsolation => {
                pg_isolation_name(conn.transaction_isolation()).to_owned()
            }
            Self::Fixed(parameter) => parameter.value.to_owned(),
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::SearchPath => "search_path",
            Self::Role => "role",
            Self::ApplicationName => "application_name",
            Self::TimeZone => "TimeZone",
            Self::CheckFunctionBodies => "check_function_bodies",
            Self::DefaultTransactionIsolation => "default_transaction_isolation",
            Self::TransactionIsolation => "transaction_isolation",
            Self::Fixed(parameter) => parameter.name,
        }
    }

    pub(crate) fn accepts_list(&self) -> bool {
        matches!(
            self,
            Self::Fixed(FixedParameter {
                validation: FixedValidation::DateStyle,
                ..
            })
        )
    }
}

/// The value of check_function_bodies in a session that did not set it, as
/// in PostgreSQL.
const CHECK_FUNCTION_BODIES_DEFAULT: &str = "on";

/// The level `value` names. `None` (RESET, DEFAULT) selects REPEATABLE READ,
/// the level Turso runs every transaction at today.
fn isolation_level(
    name: &str,
    value: Option<&str>,
) -> turso_core::Result<turso_core::IsolationLevel> {
    let Some(value) = value else {
        return Ok(IsolationLevel::Snapshot);
    };
    match turso_pg_parser::translator::check_isolation_level(value) {
        Ok(()) => Ok(IsolationLevel::Snapshot),
        Err(IsolationLevelError::NotSupported) => Err(crate::error::sqlstate_error_with_hint(
            turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("{name} '{value}' is not supported"),
            "Turso transactions are snapshot isolation, i.e. REPEATABLE READ.",
        )),
        Err(IsolationLevelError::Invalid) => Err(crate::error::sqlstate_error(
            turso_pg_catalog::errcodes::ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid value for parameter \"{name}\": \"{value}\""),
            None,
        )),
    }
}

/// The PostgreSQL name of `level`. PostgreSQL implements REPEATABLE READ as snapshot isolation.
fn pg_isolation_name(level: IsolationLevel) -> &'static str {
    match level {
        IsolationLevel::Snapshot => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    }
}

pub(crate) struct FixedParameter {
    name: &'static str,
    value: &'static str,
    validation: FixedValidation,
}

enum FixedValidation {
    Exact,
    Identifier,
    Bool(bool),
    DateStyle,
    Encoding,
    FloatDigits,
}

impl FixedParameter {
    fn validate(&self, value: &str) -> turso_core::Result<()> {
        let value_trimmed = value.trim();
        let valid = match self.validation {
            FixedValidation::Exact => value_trimmed.eq_ignore_ascii_case(self.value),
            FixedValidation::Identifier => value == self.value,
            FixedValidation::Bool(expected) => read_bool_setting(self.name, value)? == expected,
            FixedValidation::DateStyle => {
                let parts: Vec<_> = value_trimmed.split(',').map(str::trim).collect();
                matches!(parts.as_slice(), [style] if style.eq_ignore_ascii_case("iso") || style.eq_ignore_ascii_case("mdy"))
                    || matches!(parts.as_slice(), [style, order] if
                        (style.eq_ignore_ascii_case("iso") && order.eq_ignore_ascii_case("mdy")) ||
                        (style.eq_ignore_ascii_case("mdy") && order.eq_ignore_ascii_case("iso")))
            }
            FixedValidation::Encoding => ["UTF8", "UTF-8", "UNICODE"]
                .iter()
                .any(|encoding| value_trimmed.eq_ignore_ascii_case(encoding)),
            FixedValidation::FloatDigits => matches!(value_trimmed.parse::<i32>(), Ok(1..=3)),
        };
        if valid {
            Ok(())
        } else {
            Err(crate::error::sqlstate_error(
                turso_pg_parser::errcodes::ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "invalid value for parameter \"{}\": \"{value}\"; supported value is \"{}\"",
                    self.name, self.value
                ),
                None,
            ))
        }
    }
}

/// Reads the value of the Boolean setting `name` as PostgreSQL's parse_bool
/// does, and gives PostgreSQL's error for a value that [`parse_bool`] does not
/// read.
fn read_bool_setting(name: &str, value: &str) -> turso_core::Result<bool> {
    parse_bool(value).ok_or_else(|| {
        crate::error::sqlstate_error(
            turso_pg_parser::errcodes::ERRCODE_INVALID_PARAMETER_VALUE,
            format!("parameter \"{name}\" requires a Boolean value"),
            None,
        )
    })
}

// These fixed settings are mainly compatibility stubs for pg_dump, including
// gateways that validate its SET commands through set_config. They report modes
// already in effect; they do not implement configurable PostgreSQL behavior such
// as timeouts, RLS, or alternate date formats. Unsupported values must error.
const FIXED_PARAMETERS: &[FixedParameter] = &[
    FixedParameter {
        name: "DateStyle",
        value: "ISO, MDY",
        validation: FixedValidation::DateStyle,
    },
    FixedParameter {
        name: "IntervalStyle",
        value: "postgres",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "client_encoding",
        value: "UTF8",
        validation: FixedValidation::Encoding,
    },
    FixedParameter {
        name: "standard_conforming_strings",
        value: "on",
        validation: FixedValidation::Bool(true),
    },
    FixedParameter {
        name: "extra_float_digits",
        value: "1",
        validation: FixedValidation::FloatDigits,
    },
    FixedParameter {
        name: "statement_timeout",
        value: "0",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "lock_timeout",
        value: "0",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "idle_in_transaction_session_timeout",
        value: "0",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "transaction_timeout",
        value: "0",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "row_security",
        value: "off",
        validation: FixedValidation::Bool(false),
    },
    FixedParameter {
        name: "bytea_output",
        value: "hex",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "array_nulls",
        value: "on",
        validation: FixedValidation::Bool(true),
    },
    FixedParameter {
        name: "quote_all_identifiers",
        value: "off",
        validation: FixedValidation::Bool(false),
    },
    FixedParameter {
        name: "synchronize_seqscans",
        value: "off",
        validation: FixedValidation::Bool(false),
    },
    FixedParameter {
        name: "default_tablespace",
        value: "",
        validation: FixedValidation::Identifier,
    },
    FixedParameter {
        name: "default_table_access_method",
        value: "heap",
        validation: FixedValidation::Identifier,
    },
    FixedParameter {
        name: "xmloption",
        value: "content",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "client_min_messages",
        value: "warning",
        validation: FixedValidation::Exact,
    },
    // The formatting.c ports know only the C locale's symbols, which are also C.UTF-8's, the
    // database locale.
    FixedParameter {
        name: "lc_monetary",
        value: "C",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "lc_numeric",
        value: "C",
        validation: FixedValidation::Exact,
    },
    FixedParameter {
        name: "lc_time",
        value: "C",
        validation: FixedValidation::Exact,
    },
];

fn setting_key(name: &str) -> std::borrow::Cow<'_, str> {
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(name.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(name)
    }
}

#[cfg(test)]
mod tests {
    use super::{find_parameter, ConfigParameter, Parameter, PgSessionState, FIXED_PARAMETERS};
    use crate::functions::session::Attribute;

    /// A statement that runs again adds no row type to the session.
    #[test]
    fn equal_anonymous_row_types_have_one_type_modifier() {
        let state = PgSessionState::default();
        let columns = |name: &str, atttypid| {
            vec![Attribute {
                attname: name.to_string(),
                atttypid,
                attisdropped: false,
            }]
        };
        assert_eq!(state.assign_record_type_typmod(columns("a", 23)), 0);
        assert_eq!(state.assign_record_type_typmod(columns("a", 23)), 0);
        assert_eq!(state.assign_record_type_typmod(columns("b", 23)), 1);
        assert_eq!(state.assign_record_type_typmod(columns("a", 25)), 2);
        assert_eq!(state.assign_record_type_typmod(columns("b", 23)), 1);
        assert_eq!(
            state.record_type_attributes(2).as_deref(),
            Some(columns("a", 25).as_slice())
        );
        assert_eq!(state.record_type_attributes(3), None);
        assert_eq!(state.record_type_attributes(-1), None);
    }

    #[test]
    fn config_parameter_parses_sql_names() {
        for name in ["search_path", "SEARCH_PATH", "SeArCh_PaTh"] {
            assert!(
                matches!(
                    find_parameter(name),
                    Some(Parameter::BuiltIn(ConfigParameter::SearchPath))
                ),
                "{name}"
            );
        }
        for parameter in FIXED_PARAMETERS {
            for name in [
                parameter.name.to_ascii_lowercase(),
                parameter.name.to_ascii_uppercase(),
            ] {
                assert!(
                    matches!(
                        find_parameter(&name),
                        Some(Parameter::BuiltIn(ConfigParameter::Fixed(_)))
                    ),
                    "{name}"
                );
            }
        }
        for name in ["", "SearchPath", "search_path "] {
            assert!(find_parameter(name).is_none(), "{name}");
        }
    }
}
