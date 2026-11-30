//! MySQL SQL backend over core's `SqlTxn` seam. Registers as `type: mysql`
//! via [`factory`].
//!
//! MySQL coerces a bound string into DATE/DATETIME/numeric columns under its
//! default `sql_mode`, so unlike Postgres this backend does not introspect
//! column types: each JSON scalar binds by its own shape (`bool` → 0/1 to
//! match `TINYINT(1)`, number → int or double, string → bytes, `null` → NULL).
//!
//! Multi-writer safety matches Postgres: a `READ COMMITTED` transaction with
//! `SELECT … FOR UPDATE` on the guard row. Not `REPEATABLE READ`: there, a
//! locking read of a guard row that does not exist yet locks the *gap* where
//! it would go, and every projection in the database shares
//! `kulyrax_projection_state`, so two writers adding new entities — even to
//! different target tables — deadlocked on neighbouring gaps (ERROR 1213).
//! `READ COMMITTED` takes no gap locks for these reads, as on Postgres.
//! Requires row-based binary logging (`binlog_format=ROW`, the MySQL 8
//! default, or `MIXED`) when the binary log is on; `prepare` refuses
//! `STATEMENT` (see `check_binlog_format`).
//!
//! A batch (`begin_batch` … `commit_batch`) holds one pooled connection with
//! one transaction open on it, and loads every guard lane it will read up
//! front, locked, in one query per table. The guard table's key columns are
//! binary-collated (see `ensure_binary_keys`), so a lane matches its entity
//! key exactly, as on SQLite and Postgres.

#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use mysql::prelude::Queryable;
use mysql::{Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts, PooledConn};

mod legacy;
use serde::Deserialize;
use serde_json::Value;

use kulyrax_core::adapter::sql::adapter::SqlError;
use kulyrax_core::adapter::sql::exec::{
    self, GUARDS_COMPONENT, GUARDS_FORMAT, GuardCache, GuardRow, KeyType, KnownGuards,
    Placeholders, SqlPlan, SqlTxn, SqlWrite, check_guards_format,
};
use kulyrax_core::adapter::sql::runtime::SqlRuntimeBuilder;
use kulyrax_core::adapter::{AdapterError, AdapterResult, GuardState, Prepared, StorageAdapter};
use kulyrax_core::event::Event;
use kulyrax_core::execution::stages::{Stage, timed};
use kulyrax_core::format::{FormatError, FormatProblem};
use kulyrax_core::routing::StorageKind;
use kulyrax_core::runtime::AdapterBuildContext;
use kulyrax_core::runtime::config::{
    ConfigError, CustomAdapterConfig, MigrationPolicy, expand_env,
};
use kulyrax_core::upcast::UpcasterRegistry;

/// The `config:` block of a `type: mysql` adapter entry.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MySqlConfig {
    /// The adapter's id. In YAML it is the entry's `id:`, not a key of the
    /// `config:` block.
    #[serde(skip)]
    pub id: String,
    /// The adapter's priority. In YAML it is the entry's `priority:`.
    #[serde(skip)]
    pub priority: u32,
    /// `mysql://user:pass@host:port/db`; `${ENV_VAR}` references are expanded.
    pub url: String,
    /// Connection pool size (default 4).
    #[serde(default)]
    pub pool_size: Option<u32>,
}

impl MySqlConfig {
    /// Id empty, priority 0, the default pool size.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            id: String::new(),
            priority: 0,
            url: url.into(),
            pool_size: None,
        }
    }

    /// Set the adapter's id.
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Set the adapter's priority: lower runs first.
    pub fn with_priority(mut self, priority: u32) -> Self {
        self.priority = priority;
        self
    }

    /// Set the connection pool size.
    pub fn with_pool_size(mut self, pool_size: u32) -> Self {
        self.pool_size = Some(pool_size);
        self
    }
}

/// Shows the URL with its password and secret query parameters hidden.
impl std::fmt::Debug for MySqlConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlConfig")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("url", &kulyrax_core::redact::redact_url(&self.url))
            .field("pool_size", &self.pool_size)
            .finish()
    }
}

/// Registry factory for `type: mysql`.
pub fn factory(
    entry: &CustomAdapterConfig,
    ctx: &AdapterBuildContext,
) -> Result<Box<dyn StorageAdapter>, ConfigError> {
    let cfg: MySqlConfig = entry.backend_config()?;
    let cfg = cfg.with_id(entry.id.clone()).with_priority(entry.priority);
    Ok(Box::new(MySqlAdapter::from_config(&cfg, ctx)?))
}

impl MySqlAdapter {
    /// Build the adapter, with the run's mappings, upcasters and migration
    /// policy from `ctx`. Fails on the checks below; an unreachable server
    /// surfaces on the first write.
    pub fn from_config(cfg: &MySqlConfig, ctx: &AdapterBuildContext) -> Result<Self, ConfigError> {
        let id = cfg.id.clone();
        let url = expand_env(&cfg.url);
        if url.trim().is_empty() {
            return Err(ConfigError::FactoryConfigInvalid(format!(
                "mysql adapter {id:?}: `url` is empty"
            )));
        }
        if Opts::from_url(&url).is_err() {
            return Err(ConfigError::FactoryConfigInvalid(format!(
                "mysql adapter {id:?}: `url` does not parse: {}",
                kulyrax_core::redact::redact_url(&url)
            )));
        }
        Ok(MySqlAdapter::new(
            id,
            &url,
            cfg.pool_size.unwrap_or(4),
            cfg.priority,
            SqlRuntimeBuilder::new(ctx.mappings.sql.clone()),
            Arc::clone(&ctx.upcasters),
            ctx.migration_policy,
        ))
    }
}

/// The pool is held as `Result<Pool, String>`: a connection error surfaces
/// on the event that needs it instead of making construction fallible.
pub struct MySqlAdapter {
    id: String,
    priority: u32,
    pool: Result<Pool, String>,
    builder: SqlRuntimeBuilder,
    upcasters: Arc<UpcasterRegistry>,
    migration_policy: MigrationPolicy,
    /// The open batch, from `begin_batch` to `commit_batch` / `rollback_batch`.
    batch: Mutex<Option<MyBatch>>,
    /// Entities that can have guard lanes (see [`KnownGuards`]). Locked
    /// after `batch`.
    known: Mutex<KnownGuards>,
    /// Each table's key-column types (see [`MySqlAdapter::key_types`]). A
    /// table not found is not cached.
    key_types: Mutex<HashMap<String, Arc<HashMap<String, KeyType>>>>,
    /// Set by `prepare` once the guard table exists.
    prepared: Prepared,
}

/// One batch's held connection, with its transaction open.
struct MyBatch {
    conn: PooledConn,
    cache: GuardCache,
}

fn poisoned() -> AdapterError {
    AdapterError::WriteFailed("MySQL batch lock poisoned by an earlier panic".to_string())
}

impl MySqlAdapter {
    #[doc(hidden)]
    pub fn new(
        id: String,
        url: &str,
        pool_size: u32,
        priority: u32,
        builder: SqlRuntimeBuilder,
        upcasters: Arc<UpcasterRegistry>,
        migration_policy: MigrationPolicy,
    ) -> Self {
        let pool = Opts::from_url(url)
            .map_err(|e| format!("invalid mysql url: {e}"))
            .and_then(|opts| {
                let constraints = PoolConstraints::new(1, pool_size.max(1) as usize)
                    .unwrap_or(PoolConstraints::DEFAULT);
                let opts_builder = OptsBuilder::from_opts(opts)
                    .pool_opts(PoolOpts::default().with_constraints(constraints));
                Pool::new(opts_builder).map_err(|e| e.to_string())
            });
        Self {
            id,
            priority,
            pool,
            builder,
            upcasters,
            migration_policy,
            batch: Mutex::new(None),
            known: Mutex::default(),
            key_types: Mutex::default(),
            prepared: Prepared::default(),
        }
    }

    fn failure(&self, error: AdapterError) -> AdapterResult {
        AdapterResult::failure(self.id.clone(), StorageKind::Sql, error)
    }

    fn pool(&self) -> Result<&Pool, AdapterError> {
        self.pool
            .as_ref()
            .map_err(|e| AdapterError::WriteFailed(e.clone()))
    }

    /// `table`'s columns' key types, from `information_schema`: the integer
    /// types (`tinyint` … `bigint`) are [`KeyType::Integer`], as MySQL stores
    /// `"007"` and `7.0` there as `7`; the rest as sent. MySQL has no `uuid`
    /// type. `db.table` is looked up in `db`, a bare name in `DATABASE()`.
    fn key_types(
        &self,
        conn: &mut PooledConn,
        table: &str,
    ) -> Result<Arc<HashMap<String, KeyType>>, SqlError> {
        if let Some(t) = self
            .key_types
            .lock()
            .ok()
            .and_then(|m| m.get(table).cloned())
        {
            return Ok(t);
        }
        let (schema, name) = match table.split_once('.') {
            Some((s, n)) => (Some(s.to_string()), n.to_string()),
            None => (None, table.to_string()),
        };
        let rows: Vec<(String, String)> = conn
            .exec(
                "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?",
                (schema, name),
            )
            .map_err(my_err)?;
        let map: HashMap<String, KeyType> = rows
            .into_iter()
            .map(|(column, data_type)| {
                let t = match data_type.to_ascii_lowercase().as_str() {
                    "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
                        KeyType::Integer
                    }
                    _ => KeyType::AsSent,
                };
                (column, t)
            })
            .collect();
        let map = Arc::new(map);
        if !map.is_empty()
            && let Ok(mut m) = self.key_types.lock()
        {
            m.insert(table.to_string(), Arc::clone(&map));
        }
        Ok(map)
    }

    fn key_types_for(
        &self,
        conn: &mut PooledConn,
        table: &str,
        columns: &[String],
    ) -> Result<Vec<KeyType>, SqlError> {
        let types = self.key_types(conn, table)?;
        Ok(columns
            .iter()
            .map(|c| types.get(c).copied().unwrap_or(KeyType::AsSent))
            .collect())
    }

    fn canonicalize(&self, conn: &mut PooledConn, plan: &mut SqlPlan) -> Result<(), SqlError> {
        let types = self.key_types_for(conn, &plan.table, &plan.primary_key_columns)?;
        plan.canonicalize_key(&types)
    }

    /// Make every mapped table's guard lanes canonical at start: lanes an
    /// earlier version keyed as sent are re-keyed in place, in one
    /// transaction per table, each change logged, when no two of them are
    /// one lane in canonical form ([`exec::rekey_plan`]); otherwise the start
    /// is refused (exit 4), naming the keys. MySQL filters with
    /// [`exec::strict_key_pattern`] (`entity_key` is `utf8mb4_bin`, so the
    /// match is case-sensitive). MySQL has no `kulyrax rebuild`, so the
    /// refusal's repair is to empty the table and replay.
    fn check_lane_keys(&self, conn: &mut PooledConn) -> Result<(), SqlError> {
        for (table, columns) in exec::mapped_keys(&self.builder) {
            let types = self.key_types_for(conn, &table, &columns)?;
            if types.iter().all(|t| *t == KeyType::AsSent) {
                continue;
            }
            let pattern = exec::strict_key_pattern(&types);
            let read_candidates =
                |c: &mut PooledConn, lock: &str| -> Result<Vec<(String, String)>, SqlError> {
                    let rows: Vec<(String, String)> = c
                        .exec(
                            format!(
                                "SELECT entity_key, facet FROM kulyrax_projection_state \
                                 WHERE target_table = ? AND entity_key NOT REGEXP ?{lock}"
                            ),
                            (&table, &pattern),
                        )
                        .map_err(my_err)?;
                    Ok(rows
                        .into_iter()
                        .filter(|(k, _)| !exec::is_canonical_key(k, &types))
                        .collect())
                };
            if read_candidates(conn, "")?.is_empty() {
                continue;
            }
            conn.query_drop("START TRANSACTION").map_err(my_err)?;
            let result = (|| -> Result<(), SqlError> {
                // Read again with the rows locked, so nothing changes between
                // the reads and the updates.
                let non_canonical = read_candidates(conn, " FOR UPDATE")?;
                let targets: Vec<String> = non_canonical
                    .iter()
                    .filter_map(|(k, _)| exec::canonical_key(k, &types))
                    .collect();
                let mut existing = std::collections::BTreeSet::new();
                for target in &targets {
                    let facets: Vec<String> = conn
                        .exec(
                            "SELECT facet FROM kulyrax_projection_state \
                             WHERE target_table = ? AND entity_key = ? FOR UPDATE",
                            (&table, target),
                        )
                        .map_err(my_err)?;
                    for facet in facets {
                        existing.insert((target.clone(), facet));
                    }
                }
                let moves =
                    exec::rekey_plan(&non_canonical, &existing, &types).map_err(|collisions| {
                        exec::colliding_lanes(
                            &format!("MySQL adapter {}", self.id),
                            &table,
                            &collisions,
                            &format!(
                                "Rebuild it by hand (MySQL has no kulyrax rebuild): stop \
                                 Kulyrax, empty the table and DELETE FROM \
                                 kulyrax_projection_state WHERE target_table = '{table}', then \
                                 replay the full history"
                            ),
                        )
                    })?;
                for (old, new) in &moves {
                    conn.exec_drop(
                        "UPDATE kulyrax_projection_state SET entity_key = ? \
                         WHERE target_table = ? AND entity_key = ?",
                        (new, &table, old),
                    )
                    .map_err(my_err)?;
                }
                conn.query_drop("COMMIT").map_err(my_err)?;
                for (old, new) in &moves {
                    eprintln!(
                        "kulyrax: mysql adapter {}: table {table}: guard lane key {old} -> {new} \
                         (canonical form)",
                        self.id
                    );
                }
                Ok(())
            })();
            if result.is_err() {
                let _ = conn.query_drop("ROLLBACK");
            }
            result?;
        }
        Ok(())
    }
}

impl StorageAdapter for MySqlAdapter {
    fn kind(&self) -> StorageKind {
        StorageKind::Sql
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn priority(&self) -> u32 {
        self.priority
    }

    /// Create the guard table in a transaction of its own, never inside an
    /// event's: MySQL DDL commits the open transaction implicitly (see
    /// `exec::ensure_schema`).
    fn prepare(&self) -> Result<(), AdapterError> {
        // Before the pool, which connected when the adapter was built: a
        // mapping that cannot be used is refused even without a server.
        exec::check_identifiers(&self.builder).map_err(AdapterError::from)?;
        let pool = self.pool()?;
        let once = || -> Result<(), SqlError> {
            let mut conn = pool.get_conn().map_err(my_err)?;
            let (log_bin, format): (i64, String) = conn
                .query_first("SELECT @@log_bin, @@SESSION.binlog_format")
                .map_err(my_err)?
                .unwrap_or((0, String::new()));
            check_binlog_format(log_bin != 0, &format)?;
            exec::ensure_schema(MySqlTxn::begin(&mut conn)?)?;
            ensure_binary_keys(&mut conn)?;
            self.check_lane_keys(&mut conn)
        };
        self.prepared
            .prepare(|| {
                // Several processes starting at once on a new database can
                // deadlock on the DDL's metadata locks (MySQL error 1213,
                // SQLSTATE 40001, which MySQL says to retry). Every step is
                // safe to run again: create-if-not-exists, insert-if-absent,
                // and checks, re-keying included (one transaction per table).
                let mut attempt = 1u32;
                loop {
                    match once() {
                        Err(e) if attempt < PREPARE_ATTEMPTS && is_deadlock(&e) => {
                            let wait = retry_backoff(attempt);
                            eprintln!(
                                "kulyrax: mysql adapter {}: start-up deadlocked (attempt {attempt} \
                                 of {PREPARE_ATTEMPTS}); retrying in {} ms: {e}",
                                self.id,
                                wait.as_millis()
                            );
                            std::thread::sleep(wait);
                            attempt += 1;
                        }
                        result => break result,
                    }
                }
            })
            .map_err(AdapterError::from)
    }

    /// Check out one connection for the whole batch, start its transaction,
    /// and lock and load every guard lane the batch will read.
    fn begin_batch(&self, events: &[&Event]) -> Result<(), AdapterError> {
        self.prepared.require().map_err(AdapterError::WriteFailed)?;
        let mut batch = self.batch.lock().map_err(|_| poisoned())?;
        if batch.is_some() {
            return Err(AdapterError::WriteFailed(
                "a batch is already open on this adapter".to_string(),
            ));
        }
        let mut conn = self
            .pool()?
            .get_conn()
            .map_err(|e| AdapterError::WriteFailed(e.to_string()))?;
        // Events that fail to plan, or whose key is not valid for its column,
        // are left to `handle`, which reports them.
        let plans: Vec<_> = events
            .iter()
            .filter_map(|e| {
                let mut p = exec::plan_event(
                    &self.id,
                    &self.builder,
                    &self.upcasters,
                    self.migration_policy,
                    e,
                )
                .ok()?;
                self.canonicalize(&mut conn, &mut p.plan).ok()?;
                Some(p)
            })
            .collect();
        let mut cache = GuardCache::default();
        {
            let mut txn =
                MySqlTxn::begin(&mut conn).map_err(|e| AdapterError::WriteFailed(e.to_string()))?;
            let mut known = self.known.lock().map_err(|_| poisoned())?;
            exec::prefetch_guards(
                &mut txn,
                plans.iter().map(|p| &p.plan),
                &mut cache,
                &mut known,
            )
            .map_err(|e| AdapterError::WriteFailed(e.to_string()))?;
            // From here the batch owns the transaction; `txn` must not roll it back.
            txn.release();
        }
        *batch = Some(MyBatch { conn, cache });
        Ok(())
    }

    fn commit_batch(&self) -> Result<(), AdapterError> {
        let mut batch = self.batch.lock().map_err(|_| poisoned())?;
        let Some(mut b) = batch.take() else {
            return Ok(());
        };
        timed(Stage::Commit, || b.conn.query_drop("COMMIT")).map_err(|e| {
            // A failed COMMIT can leave the transaction open; end it.
            let _ = b.conn.query_drop("ROLLBACK");
            AdapterError::WriteFailed(e.to_string())
        })
    }

    fn rollback_batch(&self) {
        let Ok(mut batch) = self.batch.lock() else {
            return;
        };
        if let Some(mut b) = batch.take() {
            let _ = b.conn.query_drop("ROLLBACK");
        }
    }

    fn handle(&self, event: &Event) -> AdapterResult {
        if let Err(e) = self.prepared.require() {
            return self.failure(AdapterError::WriteFailed(e));
        }
        let mut planned = match exec::plan_event(
            &self.id,
            &self.builder,
            &self.upcasters,
            self.migration_policy,
            event,
        ) {
            Ok(p) => p,
            Err(result) => return result,
        };

        let mut batch = match self.batch.lock() {
            Ok(b) => b,
            Err(_) => return self.failure(poisoned()),
        };
        let mut own_conn = None;
        let conn = match batch.as_mut() {
            Some(b) => &mut b.conn,
            None => match self.pool().and_then(|p| {
                p.get_conn()
                    .map_err(|e| AdapterError::WriteFailed(e.to_string()))
            }) {
                Ok(c) => own_conn.insert(c),
                Err(e) => return self.failure(e),
            },
        };
        // The key in canonical form before anything reads or notes its lane.
        if let Err(e) = self.canonicalize(conn, &mut planned.plan) {
            return self.failure(e.into());
        }
        // Before any write: this entity may have guard lanes from now on.
        match self.known.lock() {
            Ok(mut known) => known.note(&planned.plan.table, &planned.plan.entity_key),
            Err(_) => return self.failure(poisoned()),
        }

        let outcome = match (batch.as_mut(), own_conn.as_mut()) {
            (Some(b), _) => exec::project_in(
                &mut MySqlTxn::joined(&mut b.conn),
                &planned.plan,
                event,
                &mut b.cache,
            ),
            (None, Some(conn)) => {
                MySqlTxn::begin(conn).and_then(|txn| exec::project(txn, &planned.plan, event))
            }
            (None, None) => Err(SqlError::ExecutionFailed(
                "no connection for the event".to_string(),
            )),
        };
        exec::outcome_result(&self.id, &planned, outcome)
    }
}

#[doc(hidden)]
/// A transaction on one connection: its own (`begin`, committed by
/// `commit`, rolled back if dropped uncommitted), or a share of an open batch
/// transaction (`joined`: `commit` and drop leave it alone).
pub struct MySqlTxn<'a> {
    conn: &'a mut PooledConn,
    /// `true` while this value must still end the transaction itself.
    owns: bool,
}

impl<'a> MySqlTxn<'a> {
    /// `READ COMMITTED`, not `REPEATABLE READ`: see the module docs.
    fn begin(conn: &'a mut PooledConn) -> Result<Self, SqlError> {
        conn.query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .map_err(my_err)?;
        conn.query_drop("START TRANSACTION").map_err(my_err)?;
        Ok(Self { conn, owns: true })
    }

    fn joined(conn: &'a mut PooledConn) -> Self {
        Self { conn, owns: false }
    }

    /// Hand the open transaction over to the caller.
    fn release(&mut self) {
        self.owns = false;
    }
}

impl Drop for MySqlTxn<'_> {
    fn drop(&mut self) {
        if self.owns {
            let _ = self.conn.query_drop("ROLLBACK");
        }
    }
}

fn my_err(e: mysql::Error) -> SqlError {
    SqlError::ExecutionFailed(e.to_string())
}

/// How many times `prepare` runs its steps when they deadlock.
const PREPARE_ATTEMPTS: u32 = 5;

/// The wait after failed attempt `attempt` (1-based): 100 ms, doubling
/// (100, 200, 400, 800).
fn retry_backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis(100u64 << (attempt.saturating_sub(1)).min(10))
}

/// A MySQL deadlock (error 1213, SQLSTATE 40001), as [`my_err`] prints it.
fn is_deadlock(e: &SqlError) -> bool {
    matches!(e, SqlError::ExecutionFailed(m) if m.contains("ERROR 1213 (40001)"))
}

/// Columns of the guard table's primary key.
const GUARD_KEY_COLUMNS: [&str; 3] = ["target_table", "entity_key", "facet"];

/// Make the guard table's key columns binary-collated, if an older version
/// created them with the server's default (case- and accent-insensitive)
/// collation. There, `A` and `a` share one guard lane, while a batch's guard
/// cache keys lanes by exact string, so a batch could decide differently from
/// one event at a time. Binary keys match SQLite and Postgres. The change
/// cannot fail on existing rows: keys unique without case stay unique with it.
fn ensure_binary_keys(conn: &mut PooledConn) -> Result<(), SqlError> {
    let collations: Vec<(String, Option<String>)> = conn
        .query(
            "SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'kulyrax_projection_state'",
        )
        .map_err(my_err)?;
    let binary = GUARD_KEY_COLUMNS.iter().all(|col| {
        collations.iter().any(|(name, collation)| {
            name.eq_ignore_ascii_case(col)
                && collation.as_deref().is_some_and(|c| c.ends_with("_bin"))
        })
    });
    if binary {
        return Ok(());
    }
    conn.query_drop(
        "ALTER TABLE kulyrax_projection_state
            MODIFY target_table VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            MODIFY entity_key   VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            MODIFY facet        VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT ''",
    )
    .map_err(my_err)
}

/// Lanes per `IN (…)` list (two parameters each), well under MySQL's 65,535
/// bound parameters.
const GUARD_READ_CHUNK: usize = 500;

/// Writes run in `READ COMMITTED` transactions (see the module docs), which
/// InnoDB can only log row by row: with the binary log on and
/// `binlog_format=STATEMENT`, every write would fail with ERROR 1665. Caught
/// in `prepare`, before anything is ingested. `ROW` and `MIXED` work.
fn check_binlog_format(log_bin: bool, format: &str) -> Result<(), SqlError> {
    if log_bin && format.eq_ignore_ascii_case("STATEMENT") {
        return Err(SqlError::ExecutionFailed(
            "MySQL has the binary log on with binlog_format=STATEMENT; Kulyrax writes in \
             READ COMMITTED transactions, which need binlog_format=ROW (or MIXED). \
             Set binlog_format=ROW on the server."
                .to_string(),
        ));
    }
    Ok(())
}

/// Binds by the JSON value's own shape; see the module docs for why there is
/// no column-type introspection.
fn json_to_value(v: &Value) -> mysql::Value {
    match v {
        Value::Null => mysql::Value::NULL,
        Value::Bool(b) => mysql::Value::from(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                mysql::Value::from(i)
            } else if let Some(f) = n.as_f64() {
                mysql::Value::from(f)
            } else {
                mysql::Value::from(exec::scalar_to_string(v))
            }
        }
        Value::String(s) => mysql::Value::from(s.clone()),
        Value::Array(_) | Value::Object(_) => mysql::Value::from(exec::scalar_to_string(v)),
    }
}

/// A permission refusal while creating or writing the format marker:
/// 1044 (database access denied), 1142 (table access denied), 1227 (a
/// privilege missing).
fn marker_not_created(store: &str, grant: String, e: &mysql::Error) -> Option<SqlError> {
    let denied = matches!(e, mysql::Error::MySqlError(m) if [1044, 1142, 1227].contains(&m.code));
    denied.then(|| {
        FormatError::new(
            store,
            FormatProblem::MarkerNotCreated {
                grant,
                cause: e.to_string(),
            },
        )
        .into()
    })
}

impl SqlTxn for MySqlTxn<'_> {
    /// In the connection's database, beside the guard table (change 2 of the
    /// decision).
    fn ensure_format_marker(&mut self) -> Result<(), SqlError> {
        let database: Option<String> = self
            .conn
            .query_first("SELECT DATABASE()")
            .map_err(my_err)?
            .flatten();
        let Some(database) = database else {
            return Err(SqlError::ExecutionFailed(
                "MySQL connection has no database selected: name one in the URL".to_string(),
            ));
        };
        let store = format!("MySQL database {database}");
        self.conn
            .query_drop(
                "CREATE TABLE IF NOT EXISTS kulyrax_format (
                    component VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    version   INT NOT NULL,
                    PRIMARY KEY (component)
                )",
            )
            .map_err(|e| {
                marker_not_created(&store, format!("CREATE on `{database}`.*"), &e)
                    .unwrap_or_else(|| my_err(e))
            })?;
        let grant = || format!("SELECT, INSERT on `{database}`.`kulyrax_format`");
        self.conn
            .exec_drop(
                "INSERT IGNORE INTO kulyrax_format (component, version) VALUES (?, ?)",
                (GUARDS_COMPONENT, GUARDS_FORMAT),
            )
            .map_err(|e| marker_not_created(&store, grant(), &e).unwrap_or_else(|| my_err(e)))?;
        let found: Option<i64> = self
            .conn
            .exec_first(
                "SELECT version FROM kulyrax_format WHERE component = ?",
                (GUARDS_COMPONENT,),
            )
            .map_err(|e| marker_not_created(&store, grant(), &e).unwrap_or_else(|| my_err(e)))?;
        let Some(found) = found else {
            return Err(SqlError::ExecutionFailed(format!(
                "{store}: the kulyrax_format row was not written"
            )));
        };
        check_guards_format(&store, found)
    }

    fn ensure_guard_table(&mut self) -> Result<(), SqlError> {
        legacy::migrate_guard_table(self.conn)?;
        self.conn
            .query_drop(
                "CREATE TABLE IF NOT EXISTS kulyrax_projection_state (
                    target_table  VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    entity_key    VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    facet         VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT '',
                    last_sequence BIGINT       NOT NULL,
                    last_event_id VARCHAR(191) NOT NULL,
                    deleted       BOOLEAN      NOT NULL DEFAULT FALSE,
                    permanent     BOOLEAN      NOT NULL DEFAULT FALSE,
                    processed_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (target_table, entity_key, facet)
                )",
            )
            .map_err(my_err)
    }

    fn read_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        lock: bool,
    ) -> Result<Option<GuardState>, SqlError> {
        // FOR UPDATE serializes concurrent writers on this guard row.
        let sql = if lock {
            "SELECT last_sequence, deleted, permanent FROM kulyrax_projection_state
             WHERE target_table = ? AND entity_key = ? AND facet = ? FOR UPDATE"
        } else {
            "SELECT last_sequence, deleted, permanent FROM kulyrax_projection_state
             WHERE target_table = ? AND entity_key = ? AND facet = ?"
        };
        let row: Option<(i64, bool, bool)> = self
            .conn
            .exec_first(
                sql,
                (table.to_string(), entity_key.to_string(), facet.to_string()),
            )
            .map_err(my_err)?;
        Ok(row.map(|(seq, deleted, permanent)| GuardState::new(seq as u64, deleted, permanent)))
    }

    fn has_guard_rows(&mut self, table: &str) -> Result<bool, SqlError> {
        let exists: Option<i64> = self
            .conn
            .exec_first(
                "SELECT EXISTS (SELECT 1 FROM kulyrax_projection_state WHERE target_table = ?)",
                (table.to_string(),),
            )
            .map_err(my_err)?;
        Ok(exists.is_some_and(|n| n != 0))
    }

    /// The requested lanes, `GUARD_READ_CHUNK` per query. Each is matched on
    /// the whole primary key, `(entity_key, facet) IN (…)`, so InnoDB probes
    /// it as a unique key, as `read_guard_lane` does. Matching `entity_key`
    /// alone would scan each entity's range and lock-read the record after
    /// it, which can be another projection's lane: concurrent batches on
    /// different tables deadlocked that way (ERROR 1213). Exact matches,
    /// since the key columns are binary.
    fn read_guard_lanes(
        &mut self,
        table: &str,
        lanes: &[(String, String)],
        lock: bool,
    ) -> Result<Vec<Option<GuardState>>, SqlError> {
        let mut sorted: Vec<(&str, &str)> = lanes
            .iter()
            .map(|(k, f)| (k.as_str(), f.as_str()))
            .collect();
        sorted.sort_unstable();
        sorted.dedup();
        let mut found: HashMap<(String, String), GuardState> = HashMap::new();
        for chunk in sorted.chunks(GUARD_READ_CHUNK) {
            let list = vec!["(?, ?)"; chunk.len()].join(", ");
            let sql = format!(
                "SELECT entity_key, facet, last_sequence, deleted, permanent
                 FROM kulyrax_projection_state
                 WHERE target_table = ? AND (entity_key, facet) IN ({list}){}",
                if lock { " FOR UPDATE" } else { "" }
            );
            let params: Vec<mysql::Value> = std::iter::once(table)
                .chain(chunk.iter().flat_map(|&(k, f)| [k, f]))
                .map(mysql::Value::from)
                .collect();
            let rows: Vec<(String, String, i64, bool, bool)> = self
                .conn
                .exec(sql.as_str(), mysql::Params::Positional(params))
                .map_err(my_err)?;
            for (key, facet, seq, deleted, permanent) in rows {
                let state = GuardState::new(seq as u64, deleted, permanent);
                found.insert((key, facet), state);
            }
        }
        Ok(lanes
            .iter()
            .map(|(k, f)| found.get(&(k.clone(), f.clone())).copied())
            .collect())
    }

    fn execute_write(&mut self, w: &SqlWrite) -> Result<(), SqlError> {
        let sql = w.render(Placeholders::MySql);
        let params: Vec<mysql::Value> = w.values.iter().map(json_to_value).collect();
        self.conn
            .exec_drop(sql.as_str(), mysql::Params::Positional(params))
            .map_err(my_err)
    }

    fn delete_row(&mut self, table: &str, cols: &[String], vals: &[Value]) -> Result<(), SqlError> {
        let where_clause = cols
            .iter()
            .map(|c| format!("{c} = ?"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!("DELETE FROM {table} WHERE {where_clause}");
        let params: Vec<mysql::Value> = vals.iter().map(json_to_value).collect();
        self.conn
            .exec_drop(sql.as_str(), mysql::Params::Positional(params))
            .map_err(my_err)
    }

    fn upsert_guard_row(&mut self, row: &GuardRow) -> Result<(), SqlError> {
        self.conn
            .exec_drop(
                "INSERT INTO kulyrax_projection_state
                    (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, NOW())
                 ON DUPLICATE KEY UPDATE
                    last_sequence = VALUES(last_sequence),
                    last_event_id = VALUES(last_event_id),
                    deleted = VALUES(deleted),
                    permanent = VALUES(permanent),
                    processed_at = VALUES(processed_at)",
                (
                    row.table.clone(),
                    row.entity_key.clone(),
                    row.facet.clone(),
                    row.last_sequence,
                    row.last_event_id.clone(),
                    row.deleted,
                    row.permanent,
                ),
            )
            .map_err(my_err)
    }

    fn bump_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        seq: u64,
        event_id: &str,
    ) -> Result<(), SqlError> {
        self.conn
            .exec_drop(
                "UPDATE kulyrax_projection_state
                    SET last_sequence = ?, last_event_id = ?, processed_at = NOW()
                 WHERE target_table = ? AND entity_key = ? AND facet = ?",
                (
                    seq,
                    event_id.to_string(),
                    table.to_string(),
                    entity_key.to_string(),
                    facet.to_string(),
                ),
            )
            .map_err(my_err)
    }

    fn cascade_facets(
        &mut self,
        table: &str,
        entity_key: &str,
        deleted: bool,
        permanent: bool,
        seq: u64,
        event_id: &str,
    ) -> Result<(), SqlError> {
        if deleted {
            self.conn.exec_drop(
                "UPDATE kulyrax_projection_state
                    SET deleted = TRUE, permanent = ?, last_sequence = ?,
                        last_event_id = ?, processed_at = NOW()
                 WHERE target_table = ? AND entity_key = ? AND facet <> ''",
                (
                    permanent,
                    seq,
                    event_id.to_string(),
                    table.to_string(),
                    entity_key.to_string(),
                ),
            )
        } else {
            self.conn.exec_drop(
                "UPDATE kulyrax_projection_state
                    SET deleted = FALSE, permanent = FALSE
                 WHERE target_table = ? AND entity_key = ? AND facet <> ''",
                (table.to_string(), entity_key.to_string()),
            )
        }
        .map_err(my_err)
    }

    /// Commits a transaction this value began; inside a batch, the batch
    /// commits instead (`StorageAdapter::commit_batch`).
    fn commit(mut self) -> Result<(), SqlError> {
        if !self.owns {
            return Ok(());
        }
        self.owns = false;
        self.conn.query_drop("COMMIT").map_err(my_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_back_off_by_doubling_from_100_ms() {
        let waits: Vec<u128> = (1..PREPARE_ATTEMPTS)
            .map(|a| retry_backoff(a).as_millis())
            .collect();
        assert_eq!(waits, [100, 200, 400, 800]);
    }

    /// The text a deadlock reached `prepare` with, in a concurrent-start
    /// test run (task 2026-11-30-canonical-keys).
    #[test]
    fn a_deadlock_is_recognised_for_a_retry() {
        let seen = SqlError::ExecutionFailed(
            "MySqlError { ERROR 1213 (40001): Deadlock found when trying to get lock; try \
             restarting transaction }"
                .to_string(),
        );
        assert!(is_deadlock(&seen));
        assert!(!is_deadlock(&SqlError::ExecutionFailed(
            "MySqlError { ERROR 1146 (42S02): Table 'x' doesn't exist }".to_string()
        )));
    }

    #[test]
    fn statement_binlog_is_rejected_only_when_the_binlog_is_on() {
        let err = check_binlog_format(true, "STATEMENT").unwrap_err();
        assert!(err.to_string().contains("binlog_format=ROW"), "{err}");
        assert!(check_binlog_format(true, "statement").is_err());
        assert!(check_binlog_format(true, "ROW").is_ok());
        assert!(check_binlog_format(true, "MIXED").is_ok());
        assert!(check_binlog_format(false, "STATEMENT").is_ok());
    }

    fn build(url: &str) -> Result<Box<dyn StorageAdapter>, ConfigError> {
        let raw = serde_json::to_value(serde_json::json!({
            "type": "mysql",
            "id": "my1",
            "priority": 10,
            "config": { "url": url },
        }))
        .map_err(|e| ConfigError::FactoryConfigInvalid(e.to_string()))?;
        let entry = CustomAdapterConfig::new("mysql", "my1", 10, raw);
        let ctx = AdapterBuildContext::new(
            Default::default(),
            Arc::new(UpcasterRegistry::new()),
            MigrationPolicy::default(),
        );
        factory(&entry, &ctx)
    }

    #[test]
    fn factory_rejects_an_empty_url() {
        let err = build("").err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains("`url` is empty"), "{err}");
    }

    #[test]
    fn factory_rejects_an_unparseable_url() {
        let err = build("not a url")
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("`url` does not parse"), "{err}");
    }
}
