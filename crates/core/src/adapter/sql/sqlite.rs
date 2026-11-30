use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, OptionalExtension, params, params_from_iter};

use crate::rebuild::SHADOW_SUFFIX;
use crate::{
    adapter::sql::adapter::SqlError,
    adapter::sql::exec::{
        self, GuardCache, GuardFingerprint, GuardRow, KeyType, KnownGuards, Placeholders,
        ShadowTable, SqlPlan, SqlTxn, SqlWrite,
    },
    adapter::sql::runtime::SqlRuntimeBuilder,
    adapter::{AdapterError, AdapterResult, GuardState, Prepared, StorageAdapter},
    event::Event,
    execution::stages::{Stage, timed},
    routing::StorageKind,
    runtime::config::MigrationPolicy,
    upcast::UpcasterRegistry,
};

/// SQLite runtime adapter (Phase 4: idempotent; Phase 12: sequence-gated
/// upsert; Phase 13: delete & tombstones; Phase 15: facets). Since Phase 19.1
/// the write path lives in [`exec::project`]; this file is the SQLite driver.
pub struct SqliteAdapter {
    id: String,
    priority: u32,
    path: String,
    builder: SqlRuntimeBuilder,
    upcasters: Arc<UpcasterRegistry>,
    migration_policy: MigrationPolicy,
    /// Opened by `prepare` and reused. Opening per event, with the
    /// default rollback journal, cost several disk flushes per write.
    conn: Mutex<Option<Connection>>,
    /// The open batch's guard cache, while a batch transaction is open on
    /// `conn` (Phase 2). Always locked after `conn`.
    batch: Mutex<Option<GuardCache>>,
    /// Entities that can have guard lanes (see [`KnownGuards`]). Locked last.
    known: Mutex<KnownGuards>,
    /// Each table's key-column types, from its declared types (see
    /// [`SqliteAdapter::key_types`]). A table not found is not cached.
    key_types: Mutex<HashMap<String, Arc<HashMap<String, KeyType>>>>,
    /// Set by `prepare` once the guard table exists.
    prepared: Prepared,
}

/// WAL with `synchronous = FULL` flushes the log once per commit, so every
/// committed projection survives a power loss. That durability matters: the
/// source checkpoint advances right after the batch commits, so a lost write
/// would never be reprojected. `synchronous = NORMAL` would be faster but
/// could lose the last commits on power loss.
fn open_connection(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    set_wal(&conn)?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    // Room for the guard statements plus one write per mapped table.
    conn.set_prepared_statement_cache_capacity(64);
    Ok(conn)
}

/// How long a connection waits for another's lock.
const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Switch to WAL, retrying while another connection holds the lock, for up
/// to [`BUSY_TIMEOUT`]. The switch needs the database to itself and SQLite
/// reports `database is locked` at once there, without the busy handler, so
/// connections opening a new database together failed (observed: 8 threads,
/// 2, 3 and 6 of 8 failed in three runs; with the database already in WAL,
/// 0 of 10 runs failed).
fn set_wal(conn: &Connection) -> rusqlite::Result<()> {
    let deadline = std::time::Instant::now() + BUSY_TIMEOUT;
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Err(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

fn poisoned() -> AdapterError {
    AdapterError::WriteFailed("SQLite connection lock poisoned by an earlier panic".to_string())
}

/// Opening writes (the WAL switch), so a database Kulyrax may not write fails
/// here, before the format marker is reached. When it has no marker yet, that
/// is the marker refusal of step 5 (exit 4, naming the right it needs); when
/// it has one, it is an ordinary read-only error.
fn open_err(path: &str, e: rusqlite::Error) -> SqlError {
    let denied = matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ReadOnly | rusqlite::ErrorCode::PermissionDenied)
    );
    if !denied || has_marker(path) != Some(false) {
        return sql_err(e);
    }
    crate::format::FormatError::new(
        format!("SQLite database {path}"),
        crate::format::FormatProblem::MarkerNotCreated {
            grant: "write access to the database file and its directory".to_string(),
            cause: e.to_string(),
        },
    )
    .into()
}

/// Whether the database already holds the guards' format marker, read
/// without writing anything. `None` when that cannot be read (a read-only
/// WAL database may not open read-only): then nothing is claimed about it.
fn has_marker(path: &str) -> Option<bool> {
    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|c| {
            c.query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'kulyrax_format'",
                [],
                |r| r.get::<_, i64>(0),
            )
        })
        .ok()
        .map(|n| n > 0)
}

impl SqliteAdapter {
    /// Build the adapter for a `type: sqlite` entry, with the run's mappings,
    /// upcasters and migration policy from `ctx`. The public constructor
    /// (decision 2026-11-26-adapter-from-config).
    pub fn from_config(
        cfg: &crate::runtime::config::SqliteAdapterConfig,
        ctx: &crate::runtime::registry::AdapterBuildContext,
    ) -> Result<Self, crate::runtime::config::ConfigError> {
        Ok(Self::new(
            cfg.id.clone(),
            cfg.config.path.clone(),
            cfg.priority,
            crate::adapter::sql::runtime::SqlRuntimeBuilder::new(ctx.mappings.sql.clone()),
            Arc::clone(&ctx.upcasters),
            ctx.migration_policy,
        ))
    }

    #[doc(hidden)]
    pub fn new(
        id: String,
        path: String,
        priority: u32,
        builder: SqlRuntimeBuilder,
        upcasters: Arc<UpcasterRegistry>,
        migration_policy: MigrationPolicy,
    ) -> Self {
        Self {
            id,
            path,
            priority,
            builder,
            upcasters,
            migration_policy,
            conn: Mutex::new(None),
            batch: Mutex::new(None),
            known: Mutex::default(),
            key_types: Mutex::default(),
            prepared: Prepared::default(),
        }
    }

    fn failure(&self, error: AdapterError) -> AdapterResult {
        AdapterResult::failure(self.id.clone(), StorageKind::Sql, error)
    }

    /// `table`'s columns' key types, from their declared types: a column of
    /// integer affinity (a declared type containing `INT`, SQLite's rule) is
    /// [`KeyType::Integer`], as SQLite stores `"007"` and `7.0` there as `7`;
    /// every other column is as sent. SQLite has no `uuid` type.
    fn key_types(
        &self,
        conn: &Connection,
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
        let mut stmt = conn
            .prepare("SELECT name, type FROM pragma_table_info(?1)")
            .map_err(sql_err)?;
        let columns = stmt
            .query_map([table], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(sql_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_err)?;
        let map: HashMap<String, KeyType> = columns
            .into_iter()
            .map(|(name, declared)| {
                let t = if declared.to_ascii_uppercase().contains("INT") {
                    KeyType::Integer
                } else {
                    KeyType::AsSent
                };
                (name, t)
            })
            .collect();
        let map = Arc::new(map);
        // A table not created yet (a rebuild's shadow) is looked up again.
        if !map.is_empty()
            && let Ok(mut m) = self.key_types.lock()
        {
            m.insert(table.to_string(), Arc::clone(&map));
        }
        Ok(map)
    }

    fn key_types_for(
        &self,
        conn: &Connection,
        table: &str,
        columns: &[String],
    ) -> Result<Vec<KeyType>, SqlError> {
        let types = self.key_types(conn, table)?;
        Ok(columns
            .iter()
            .map(|c| types.get(c).copied().unwrap_or(KeyType::AsSent))
            .collect())
    }

    fn canonicalize(&self, conn: &Connection, plan: &mut SqlPlan) -> Result<(), SqlError> {
        let types = self.key_types_for(conn, &plan.table, &plan.primary_key_columns)?;
        plan.canonicalize_key(&types)
    }

    /// Make every mapped table's guard lanes canonical at start: lanes an
    /// earlier version keyed as sent are re-keyed in place, in one
    /// transaction per table, each change logged, when no two of them are
    /// one lane in canonical form ([`exec::rekey_plan`]). When some are, the
    /// start is refused (exit 4), naming the keys: only a rebuild can tell
    /// which lane is right.
    fn check_lane_keys(&self, conn: &Connection) -> Result<(), SqlError> {
        for (table, columns) in exec::mapped_keys(&self.builder) {
            let types = self.key_types_for(conn, &table, &columns)?;
            if types.iter().all(|t| *t == KeyType::AsSent) {
                continue;
            }
            // `BEGIN IMMEDIATE`: the write lock first, so no other start
            // re-keys or writes this table's lanes between the read and the
            // updates.
            conn.execute_batch("BEGIN IMMEDIATE").map_err(sql_err)?;
            let committed = self.rekey_table(conn, &table, &types).and_then(|moves| {
                conn.execute_batch("COMMIT")
                    .map_err(sql_err)
                    .map(|()| moves)
            });
            let moves = match committed {
                Ok(moves) => moves,
                Err(e) => {
                    let _ = conn.execute_batch("ROLLBACK");
                    return Err(e);
                }
            };
            for (old, new) in moves {
                eprintln!(
                    "kulyrax: sqlite adapter {}: table {table}: guard lane key {old} -> {new} \
                     (canonical form)",
                    self.id
                );
            }
        }
        Ok(())
    }

    /// [`SqliteAdapter::check_lane_keys`] for one table, inside its
    /// transaction: the moves made, for the caller to log once committed.
    fn rekey_table(
        &self,
        conn: &Connection,
        table: &str,
        types: &[KeyType],
    ) -> Result<Vec<(String, String)>, SqlError> {
        let mut non_canonical = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT entity_key, facet FROM kulyrax_projection_state WHERE target_table = ?1",
                )
                .map_err(sql_err)?;
            let mut rows = stmt.query([table]).map_err(sql_err)?;
            while let Some(row) = rows.next().map_err(sql_err)? {
                let key: String = row.get(0).map_err(sql_err)?;
                if !exec::is_canonical_key(&key, types) {
                    non_canonical.push((key, row.get::<_, String>(1).map_err(sql_err)?));
                }
            }
        }
        if non_canonical.is_empty() {
            return Ok(Vec::new());
        }
        let mut existing = std::collections::BTreeSet::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT facet FROM kulyrax_projection_state \
                     WHERE target_table = ?1 AND entity_key = ?2",
                )
                .map_err(sql_err)?;
            let targets: std::collections::BTreeSet<String> = non_canonical
                .iter()
                .filter_map(|(k, _)| exec::canonical_key(k, types))
                .collect();
            for target in targets {
                let facets = stmt
                    .query_map(params![table, target], |r| r.get::<_, String>(0))
                    .map_err(sql_err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_err)?;
                for facet in facets {
                    existing.insert((target.clone(), facet));
                }
            }
        }
        let moves = exec::rekey_plan(&non_canonical, &existing, types).map_err(|collisions| {
            exec::colliding_lanes(
                &format!("SQLite database {}", self.path),
                table,
                &collisions,
                &format!(
                    "Rebuild the table from the full history: kulyrax rebuild --adapter {} \
                     --events <the history> (with --config and --mappings)",
                    self.id
                ),
            )
        })?;
        for (old, new) in &moves {
            conn.execute(
                "UPDATE kulyrax_projection_state SET entity_key = ?3 \
                 WHERE target_table = ?1 AND entity_key = ?2",
                params![table, old, new],
            )
            .map_err(sql_err)?;
        }
        Ok(moves)
    }

    /// The connection and the open batch, locked in that order.
    #[allow(clippy::type_complexity)]
    fn lock(
        &self,
    ) -> Result<
        (
            MutexGuard<'_, Option<Connection>>,
            MutexGuard<'_, Option<GuardCache>>,
        ),
        AdapterError,
    > {
        let conn = self.conn.lock().map_err(|_| poisoned())?;
        let batch = self.batch.lock().map_err(|_| poisoned())?;
        Ok((conn, batch))
    }
}

fn connection(conn: &Option<Connection>) -> Result<&Connection, AdapterError> {
    conn.as_ref()
        .ok_or_else(|| AdapterError::WriteFailed("SQLite connection unavailable".to_string()))
}

impl StorageAdapter for SqliteAdapter {
    fn kind(&self) -> StorageKind {
        StorageKind::Sql
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn priority(&self) -> u32 {
        self.priority
    }

    /// Open the connection and create the guard table in a transaction of its
    /// own (see `exec::ensure_schema`).
    fn prepare(&self) -> Result<(), AdapterError> {
        let mut guard = self.conn.lock().map_err(|_| poisoned())?;
        self.prepared
            .prepare(|| {
                exec::check_identifiers(&self.builder)?;
                if guard.is_none() {
                    *guard =
                        Some(open_connection(&self.path).map_err(|e| open_err(&self.path, e))?);
                }
                let Some(conn) = guard.as_ref() else {
                    return Err(SqlError::ExecutionFailed(
                        "SQLite connection unavailable".to_string(),
                    ));
                };
                exec::ensure_schema(SqliteTxn::begin_schema(conn)?)?;
                self.check_lane_keys(conn)
            })
            .map_err(AdapterError::from)
    }

    /// `BEGIN` on the held connection, then every guard lane the batch will
    /// read, in one query per table.
    fn begin_batch(&self, events: &[&Event]) -> Result<(), AdapterError> {
        self.prepared.require().map_err(AdapterError::WriteFailed)?;
        let (conn, mut batch) = self.lock()?;
        let conn = connection(&conn)?;
        if batch.is_some() {
            return Err(AdapterError::WriteFailed(
                "a batch is already open on this adapter".to_string(),
            ));
        }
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
                self.canonicalize(conn, &mut p.plan).ok()?;
                Some(p)
            })
            .collect();
        let mut txn =
            SqliteTxn::begin(conn).map_err(|e| AdapterError::WriteFailed(e.to_string()))?;
        let mut cache = GuardCache::default();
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
        *batch = Some(cache);
        Ok(())
    }

    fn commit_batch(&self) -> Result<(), AdapterError> {
        let (conn, mut batch) = self.lock()?;
        if batch.take().is_none() {
            return Ok(());
        }
        let conn = connection(&conn)?;
        timed(Stage::Commit, || conn.execute_batch("COMMIT")).map_err(|e| {
            // A failed COMMIT can leave the transaction open; end it.
            let _ = conn.execute_batch("ROLLBACK");
            AdapterError::WriteFailed(e.to_string())
        })
    }

    fn rollback_batch(&self) {
        let Ok((conn, mut batch)) = self.lock() else {
            return;
        };
        if batch.take().is_some()
            && let Some(conn) = conn.as_ref()
        {
            let _ = conn.execute_batch("ROLLBACK");
        }
    }

    fn shadow_rebuild(&self) -> Option<&dyn crate::rebuild::ShadowRebuild> {
        Some(self)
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
        let (conn, mut batch) = match self.lock() {
            Ok(locks) => locks,
            Err(e) => return self.failure(e),
        };
        let conn = match connection(&conn) {
            Ok(c) => c,
            Err(e) => return self.failure(e),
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

        let outcome = match batch.as_mut() {
            Some(cache) => {
                exec::project_in(&mut SqliteTxn::joined(conn), &planned.plan, event, cache)
            }
            None => SqliteTxn::begin(conn).and_then(|txn| exec::project(txn, &planned.plan, event)),
        };
        exec::outcome_result(&self.id, &planned, outcome)
    }
}

// ---------------------------------------------------------------------------
// SqliteTxn — the driver
// ---------------------------------------------------------------------------

/// A transaction on the adapter's connection: its own (`begin`: `BEGIN`,
/// committed by `commit`, rolled back if dropped uncommitted), or a share of
/// an open batch transaction (`joined`: `commit` and drop leave it alone).
pub struct SqliteTxn<'a> {
    conn: &'a Connection,
    /// `true` while this value must still end the transaction itself.
    owns: bool,
}

impl<'a> SqliteTxn<'a> {
    fn begin(conn: &'a Connection) -> Result<Self, SqlError> {
        conn.execute_batch("BEGIN").map_err(sql_err)?;
        Ok(Self { conn, owns: true })
    }

    fn joined(conn: &'a Connection) -> Self {
        Self { conn, owns: false }
    }

    /// Hand the open transaction over to the caller.
    fn release(&mut self) {
        self.owns = false;
    }

    fn execute(&self, sql: &str, params: impl rusqlite::Params) -> Result<(), SqlError> {
        self.conn
            .prepare_cached(sql)
            .and_then(|mut stmt| stmt.execute(params))
            .map(|_| ())
            .map_err(sql_err)
    }
}

impl Drop for SqliteTxn<'_> {
    fn drop(&mut self) {
        if self.owns {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

fn sql_err(e: rusqlite::Error) -> SqlError {
    SqlError::ExecutionFailed(e.to_string())
}

/// Keys per `IN (…)` list, well under SQLite's bound-parameter limit.
const GUARD_READ_CHUNK: usize = 500;

fn guard_state(row: &rusqlite::Row<'_>, from: usize) -> rusqlite::Result<GuardState> {
    Ok(GuardState {
        last_sequence: row.get::<_, i64>(from)? as u64,
        deleted: row.get::<_, i64>(from + 1)? != 0,
        permanent: row.get::<_, i64>(from + 2)? != 0,
    })
}

impl<'a> SqliteTxn<'a> {
    /// Names the database in errors: its file.
    fn store_name(&self) -> String {
        format!(
            "SQLite database {}",
            self.conn.path().unwrap_or("(in memory)")
        )
    }

    /// `BEGIN IMMEDIATE`, for [`exec::ensure_schema`]: the write lock is
    /// taken up front, waiting on the busy timeout. A deferred transaction
    /// reads the schema first (`CREATE TABLE IF NOT EXISTS` does), and under
    /// WAL a read-then-write fails at once with `database is locked` when
    /// another connection committed in between: concurrent first starts did.
    fn begin_schema(conn: &'a Connection) -> Result<Self, SqlError> {
        conn.execute_batch("BEGIN IMMEDIATE")
            .map_err(|e| refuse_unwritable(conn, e))?;
        Ok(Self { conn, owns: true })
    }
}

/// A write SQLite refused because Kulyrax may not write the database (its
/// only right is write access to the file and its directory), judged by
/// reading the marker on `conn`:
/// - no marker: step 5's marker refusal, naming the right (exit 4);
/// - a marker of a newer format: that refusal (exit 4);
/// - otherwise, or when the marker cannot be read: an ordinary error.
fn refuse_unwritable(conn: &Connection, e: rusqlite::Error) -> SqlError {
    let denied = matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ReadOnly | rusqlite::ErrorCode::PermissionDenied)
    );
    if !denied {
        return sql_err(e);
    }
    let store = format!("SQLite database {}", conn.path().unwrap_or("(in memory)"));
    let has_table = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'kulyrax_format'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n > 0);
    match has_table {
        Ok(false) => crate::format::FormatError::new(
            store,
            crate::format::FormatProblem::MarkerNotCreated {
                grant: "write access to the database file and its directory".to_string(),
                cause: e.to_string(),
            },
        )
        .into(),
        Ok(true) => {
            let version = conn
                .query_row(
                    "SELECT version FROM kulyrax_format WHERE component = ?1",
                    params![exec::GUARDS_COMPONENT],
                    |r| r.get::<_, i64>(0),
                )
                .optional();
            match version {
                Ok(Some(found)) => match exec::check_guards_format(&store, found) {
                    Err(refused) => refused,
                    Ok(()) => sql_err(e),
                },
                _ => sql_err(e),
            }
        }
        Err(_) => sql_err(e),
    }
}

impl SqlTxn for SqliteTxn<'_> {
    /// Runs in `SqliteTxn::begin_schema`'s `BEGIN IMMEDIATE` transaction,
    /// so concurrent first starts take turns. SQLite has no create right
    /// apart from write access, so no existence check comes first.
    fn ensure_format_marker(&mut self) -> Result<(), SqlError> {
        self.conn
            .execute(
                "CREATE TABLE IF NOT EXISTS kulyrax_format (
                    component TEXT PRIMARY KEY,
                    version INTEGER NOT NULL
                )",
                [],
            )
            .map_err(|e| refuse_unwritable(self.conn, e))?;
        self.conn
            .execute(
                "INSERT OR IGNORE INTO kulyrax_format (component, version) VALUES (?1, ?2)",
                params![exec::GUARDS_COMPONENT, exec::GUARDS_FORMAT],
            )
            .map_err(|e| refuse_unwritable(self.conn, e))?;
        let found: i64 = self
            .conn
            .query_row(
                "SELECT version FROM kulyrax_format WHERE component = ?1",
                params![exec::GUARDS_COMPONENT],
                |r| r.get(0),
            )
            .map_err(sql_err)?;
        exec::check_guards_format(&self.store_name(), found)
    }

    fn ensure_guard_table(&mut self) -> Result<(), SqlError> {
        crate::adapter::legacy::migrate_sqlite_guard_table(self.conn)?;
        self.conn
            .execute(
                "CREATE TABLE IF NOT EXISTS kulyrax_projection_state (
                    target_table TEXT NOT NULL,
                    entity_key TEXT NOT NULL,
                    facet TEXT NOT NULL DEFAULT '',
                    last_sequence INTEGER NOT NULL,
                    last_event_id TEXT NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0,
                    permanent INTEGER NOT NULL DEFAULT 0,
                    processed_at TEXT NOT NULL,
                    PRIMARY KEY (target_table, entity_key, facet)
                )",
                [],
            )
            .map(|_| ())
            .map_err(sql_err)
    }

    fn has_guard_rows(&mut self, table: &str) -> Result<bool, SqlError> {
        self.conn
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM kulyrax_projection_state WHERE target_table = ?1)",
            )
            .and_then(|mut stmt| stmt.query_row(params![table], |row| row.get::<_, i64>(0)))
            .map(|n| n != 0)
            .map_err(sql_err)
    }

    fn read_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        _lock: bool, // SQLite writers already serialize; FOR UPDATE is a no-op.
    ) -> Result<Option<GuardState>, SqlError> {
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT last_sequence, deleted, permanent FROM kulyrax_projection_state
                 WHERE target_table = ?1 AND entity_key = ?2 AND facet = ?3",
            )
            .map_err(sql_err)?;
        match stmt.query_row(params![table, entity_key, facet], |row| guard_state(row, 0)) {
            Ok(v) => Ok(Some(v)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(sql_err(e)),
        }
    }

    /// Every lane of the requested entities, `GUARD_READ_CHUNK` entities per
    /// query.
    fn read_guard_lanes(
        &mut self,
        table: &str,
        lanes: &[(String, String)],
        _lock: bool,
    ) -> Result<Vec<Option<GuardState>>, SqlError> {
        let mut keys: Vec<&str> = lanes.iter().map(|(k, _)| k.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        let mut found: HashMap<(String, String), GuardState> = HashMap::new();
        for chunk in keys.chunks(GUARD_READ_CHUNK) {
            let list = (2..chunk.len() + 2)
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT entity_key, facet, last_sequence, deleted, permanent
                 FROM kulyrax_projection_state
                 WHERE target_table = ?1 AND entity_key IN ({list})"
            );
            let mut stmt = self.conn.prepare_cached(&sql).map_err(sql_err)?;
            let params = std::iter::once(table).chain(chunk.iter().copied());
            let rows = stmt
                .query_map(params_from_iter(params), |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        guard_state(row, 2)?,
                    ))
                })
                .map_err(sql_err)?;
            for row in rows {
                let (key, facet, state) = row.map_err(sql_err)?;
                found.insert((key, facet), state);
            }
        }
        Ok(lanes
            .iter()
            .map(|(k, f)| found.get(&(k.clone(), f.clone())).copied())
            .collect())
    }

    fn execute_write(&mut self, w: &SqlWrite) -> Result<(), SqlError> {
        let sql = w.render(Placeholders::Question);
        let binds: Vec<String> = w.values.iter().map(exec::scalar_to_string).collect();
        self.execute(&sql, params_from_iter(binds.iter()))
    }

    fn delete_row(
        &mut self,
        table: &str,
        cols: &[String],
        vals: &[serde_json::Value],
    ) -> Result<(), SqlError> {
        let where_clause = cols
            .iter()
            .map(|c| format!("{c} = ?"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!("DELETE FROM {table} WHERE {where_clause}");
        let binds: Vec<String> = vals.iter().map(exec::scalar_to_string).collect();
        self.execute(&sql, params_from_iter(binds.iter()))
    }

    fn upsert_guard_row(&mut self, row: &GuardRow) -> Result<(), SqlError> {
        self.execute(
            "INSERT INTO kulyrax_projection_state
                (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, datetime('now'))
             ON CONFLICT (target_table, entity_key, facet) DO UPDATE SET
                last_sequence = excluded.last_sequence,
                last_event_id = excluded.last_event_id,
                deleted = excluded.deleted,
                permanent = excluded.permanent,
                processed_at = excluded.processed_at",
            params![
                row.table,
                row.entity_key,
                row.facet,
                row.last_sequence as i64,
                row.last_event_id,
                row.deleted as i64,
                row.permanent as i64
            ],
        )
    }

    fn bump_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        seq: u64,
        event_id: &str,
    ) -> Result<(), SqlError> {
        self.execute(
            "UPDATE kulyrax_projection_state
                SET last_sequence = ?4, last_event_id = ?5, processed_at = datetime('now')
             WHERE target_table = ?1 AND entity_key = ?2 AND facet = ?3",
            params![table, entity_key, facet, seq as i64, event_id],
        )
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
            self.execute(
                "UPDATE kulyrax_projection_state
                    SET deleted = 1, permanent = ?4, last_sequence = ?3,
                        last_event_id = ?5, processed_at = datetime('now')
                 WHERE target_table = ?1 AND entity_key = ?2 AND facet <> ''",
                params![table, entity_key, seq as i64, permanent as i64, event_id],
            )
        } else {
            self.execute(
                "UPDATE kulyrax_projection_state
                    SET deleted = 0, permanent = 0
                 WHERE target_table = ?1 AND entity_key = ?2 AND facet <> ''",
                params![table, entity_key],
            )
        }
    }

    /// Commits a transaction this value began; inside a batch, the batch
    /// commits instead (`StorageAdapter::commit_batch`).
    fn commit(mut self) -> Result<(), SqlError> {
        if !self.owns {
            return Ok(());
        }
        self.conn.execute_batch("COMMIT").map_err(sql_err)?;
        self.owns = false;
        Ok(())
    }

    /// Views and triggers whose SQL names the table (the swap's `DROP TABLE`
    /// would drop its triggers and leave its views pointing at the shadow's
    /// old name), and foreign keys that point at it.
    fn rebuild_blockers(&mut self, table: &str) -> Result<Vec<String>, SqlError> {
        let mut found = Vec::new();
        let mut stmt = self
            .conn
            .prepare(
                "SELECT type, name, tbl_name, sql FROM sqlite_master
                 WHERE type IN ('view', 'trigger') AND sql IS NOT NULL ORDER BY type, name",
            )
            .map_err(sql_err)?;
        let objects: Vec<(String, String, String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .map_err(sql_err)?
            .collect::<Result<_, _>>()
            .map_err(sql_err)?;
        for (kind, name, on, sql) in objects {
            if on.eq_ignore_ascii_case(table) || names_identifier(&sql, table) {
                found.push(format!("{kind} {name}"));
            }
        }
        let mut stmt = self
            .conn
            .prepare(
                "SELECT m.name FROM sqlite_master m, pragma_foreign_key_list(m.name) f
                 WHERE m.type = 'table' AND f.\"table\" = ?1 COLLATE NOCASE
                 GROUP BY m.name ORDER BY m.name",
            )
            .map_err(sql_err)?;
        let referencing: Vec<String> = stmt
            .query_map(params![table], |r| r.get(0))
            .map_err(sql_err)?
            .collect::<Result<_, _>>()
            .map_err(sql_err)?;
        for from in referencing {
            found.push(format!("foreign key from {from}"));
        }
        Ok(found)
    }

    /// SQLite has no `CREATE TABLE … LIKE`: the shadow is created from the
    /// table's own `CREATE TABLE` statement in `sqlite_master`, and each of
    /// its indexes from theirs.
    fn create_shadow_table(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        let table_sql: Option<String> = self
            .conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1",
                params![t.table],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_err)?;
        let Some(table_sql) = table_sql else {
            return Err(SqlError::ExecutionFailed(format!(
                "table {} does not exist, so there is nothing to rebuild",
                t.table
            )));
        };
        let columns = table_sql
            .find('(')
            .map(|i| &table_sql[i..])
            .ok_or_else(|| {
                SqlError::ExecutionFailed(format!(
                    "cannot copy the definition of table {}: {table_sql}",
                    t.table
                ))
            })?;
        let mut stmt = self
            .conn
            .prepare(
                "SELECT name, sql FROM sqlite_master
                 WHERE type = 'index' AND tbl_name = ?1 AND sql IS NOT NULL",
            )
            .map_err(sql_err)?;
        let indexes: Vec<(String, String)> = stmt
            .query_map(params![t.table], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(sql_err)?
            .collect::<Result<_, _>>()
            .map_err(sql_err)?;
        drop(stmt);

        self.conn
            .execute_batch(&format!(
                "DROP TABLE IF EXISTS {shadow}; CREATE TABLE {shadow} {columns}",
                shadow = t.shadow
            ))
            .map_err(sql_err)?;
        for (name, sql) in indexes {
            self.conn
                .execute_batch(&shadow_index_sql(&name, &sql, &t.shadow)?)
                .map_err(sql_err)?;
        }
        self.execute(
            "DELETE FROM kulyrax_projection_state WHERE target_table = ?1",
            params![t.shadow],
        )
    }

    fn guard_fingerprint(
        &mut self,
        tables: &[String],
        _lock: bool, // SQLite writers already serialize.
    ) -> Result<GuardFingerprint, SqlError> {
        let list = (1..=tables.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        self.conn
            .query_row(
                &format!(
                    "SELECT count(*), coalesce(sum(last_sequence), 0)
                     FROM kulyrax_projection_state WHERE target_table IN ({list})"
                ),
                params_from_iter(tables.iter()),
                |row| {
                    Ok(GuardFingerprint {
                        lanes: row.get(0)?,
                        sequence_sum: i128::from(row.get::<_, i64>(1)?),
                    })
                },
            )
            .map_err(sql_err)
    }

    fn swap_in_shadow(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        self.execute(
            "DELETE FROM kulyrax_projection_state WHERE target_table = ?1",
            params![t.table],
        )?;
        self.execute(
            "UPDATE kulyrax_projection_state SET target_table = ?1 WHERE target_table = ?2",
            params![t.table, t.shadow],
        )?;
        self.conn
            .execute_batch(&format!(
                "DROP TABLE {table}; ALTER TABLE {shadow} RENAME TO {table}",
                table = t.table,
                shadow = t.shadow
            ))
            .map_err(sql_err)
    }
}

/// Whether `sql` names `identifier` as a whole word, case-insensitively:
/// `users` in `FROM users u` or `"users"`, not in `users_archive`.
fn names_identifier(sql: &str, identifier: &str) -> bool {
    sql.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .any(|word| word.eq_ignore_ascii_case(identifier))
}

/// `CREATE [UNIQUE] INDEX` for the shadow table, from an index's own
/// statement. The index keeps its name with [`SHADOW_SUFFIX`] added, or
/// removed if it already has it, so names alternate between rebuilds
/// instead of growing: the swap renames the table, not its indexes.
fn shadow_index_sql(name: &str, sql: &str, shadow: &str) -> Result<String, SqlError> {
    let unparsed = || SqlError::ExecutionFailed(format!("cannot copy index {name}: {sql}"));
    let upper = sql.to_ascii_uppercase();
    let on = upper.find(" ON ").ok_or_else(unparsed)?;
    let columns = sql[on..]
        .find('(')
        .map(|i| &sql[on + i..])
        .ok_or_else(unparsed)?;
    let unique = if upper[..on].contains("UNIQUE") {
        "UNIQUE "
    } else {
        ""
    };
    let shadow_name = match name.strip_suffix(SHADOW_SUFFIX) {
        Some(base) => base.to_string(),
        None => format!("{name}{SHADOW_SUFFIX}"),
    };
    Ok(format!(
        "CREATE {unique}INDEX {shadow_name} ON {shadow} {columns}"
    ))
}

impl crate::rebuild::ShadowRebuild for SqliteAdapter {
    fn start_rebuild(
        &self,
        tables: &[ShadowTable],
    ) -> Result<GuardFingerprint, crate::rebuild::RebuildError> {
        let (conn, _batch) = self.lock()?;
        let txn = SqliteTxn::begin(connection(&conn)?)?;
        Ok(exec::start_shadow_rebuild(txn, tables)?)
    }

    fn finish_rebuild(
        &self,
        tables: &[ShadowTable],
        before: GuardFingerprint,
    ) -> Result<(), crate::rebuild::RebuildError> {
        let (conn, _batch) = self.lock()?;
        let txn = SqliteTxn::begin(connection(&conn)?)?;
        Ok(exec::swap_shadow_rebuild(txn, tables, before)?)
    }
}
