//! Phase 19.2–19.4 (moved out of `kulyrax-core` in Phase 28): the Postgres
//! SQL backend.
//!
//! Same `SqlMapping` / `decide()` / guard model as SQLite — this crate
//! supplies only what a driver genuinely owns: an r2d2 connection pool, a
//! `READ COMMITTED` transaction with `SELECT … FOR UPDATE` on the guard row
//! (real multi-writer safety, Phase 19.4), `$N` placeholders, typed column
//! binding (Phase 19.3), and the Postgres guard-table DDL.
//!
//! Registers itself on a [`kulyrax_core::KulyraxRuntime`] under `type:
//! postgres` via [`factory`] — see `kulyrax-backends`, which wires this up by
//! default, or `docs/writing-a-backend.md` for the extension pattern this
//! crate is itself a worked example of.

#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use postgres::{NoTls, Statement};
use r2d2_postgres::PostgresConnectionManager;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use kulyrax_core::adapter::sql::adapter::SqlError;
use kulyrax_core::adapter::sql::exec::{
    self, GUARDS_COMPONENT, GUARDS_FORMAT, GuardCache, GuardFingerprint, GuardRow, KeyType,
    KnownGuards, Placeholders, ShadowTable, SqlTxn, SqlWrite, check_guards_format,
};
use kulyrax_core::adapter::sql::runtime::SqlRuntimeBuilder;
use kulyrax_core::adapter::{AdapterError, AdapterResult, GuardState, Prepared, StorageAdapter};
use kulyrax_core::event::Event;
use kulyrax_core::execution::stages::{Stage, timed};
use kulyrax_core::format::{FormatError, FormatProblem};
use kulyrax_core::rebuild::{RebuildError, ShadowRebuild};
use kulyrax_core::routing::StorageKind;
use kulyrax_core::runtime::AdapterBuildContext;
use kulyrax_core::runtime::config::{ConfigError, CustomAdapterConfig, MigrationPolicy};
use kulyrax_core::upcast::UpcasterRegistry;

mod bulk;
mod legacy;

use bulk::Pending;

type PgPool = r2d2::Pool<PostgresConnectionManager<NoTls>>;

/// Introspected column type — enough to bind a JSON scalar correctly (Phase 19.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgColType {
    Text,
    /// `smallint` (int2) — Postgres's wire protocol requires an exact
    /// width match on a bound parameter, not just "any integer", so this
    /// is its own variant rather than folded into `Int`/`BigInt`.
    SmallInt,
    /// `integer` (int4) — the common case or `PgColType` previously
    /// treated no differently from `bigint`, binding every integer column
    /// as `i64`; Postgres rejects an `i64` bind for an int4 parameter
    /// (`WrongType { postgres: Int4, rust: "i64" }`), so a plain
    /// `INTEGER` column — the default width in nearly every real schema —
    /// never actually worked through this adapter until this variant.
    Int,
    /// `bigint` (int8).
    BigInt,
    Float,
    Bool,
    Timestamptz,
    Timestamp,
    Date,
    /// `uuid`: the value must be a UUID string (checked here, so the error
    /// names the column and the value), bound as a real `uuid`.
    Uuid,
    /// `json` / `jsonb`: the JSON value itself, as JSON text (a JSON string
    /// stays a JSON string), cast to the column's type.
    Json,
    /// An array column: a JSON array is written as a Postgres array literal
    /// (`{1,2}`), a string is taken as one already; cast to the column's
    /// type.
    Array,
    /// Anything else (`numeric`, `bytea`, `inet`, `interval`, enums,
    /// domains, user types, …): the value's text, cast to the column's type,
    /// so Postgres parses it as it would a literal.
    Other,
}

impl PgColType {
    fn from_data_type(dt: &str) -> Self {
        match dt {
            "smallint" => PgColType::SmallInt,
            "integer" => PgColType::Int,
            "bigint" => PgColType::BigInt,
            "real" | "double precision" => PgColType::Float,
            "boolean" => PgColType::Bool,
            "timestamp with time zone" => PgColType::Timestamptz,
            "timestamp without time zone" => PgColType::Timestamp,
            "date" => PgColType::Date,
            "character varying" | "character" | "text" | "name" | "citext" => PgColType::Text,
            "uuid" => PgColType::Uuid,
            "json" | "jsonb" => PgColType::Json,
            "ARRAY" => PgColType::Array,
            _ => PgColType::Other,
        }
    }

    /// Bound as text and cast to the column's own type in the SQL.
    fn is_cast(self) -> bool {
        matches!(self, PgColType::Json | PgColType::Array | PgColType::Other)
    }
}

/// One column of a mapped table: how its values bind, and its type as
/// Postgres names it, for casts and errors.
///
/// `sql_type` comes from `format_type(atttypid, atttypmod)` (e.g. `uuid`,
/// `numeric(10,2)`, `integer[]`, `public."My Type"`): the catalog's own
/// spelling, with every identifier already quoted where it needs to be, and
/// never event data. It is the only text from outside the mapping that goes
/// into SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PgCol {
    kind: PgColType,
    sql_type: String,
}

impl PgCol {
    /// The `::<type>` to put on this column's placeholder, if any. A `uuid`
    /// domain is bound as `uuid` and cast to the domain.
    fn cast(&self) -> Option<&str> {
        (self.kind.is_cast() || self.is_uuid_domain()).then_some(self.sql_type.as_str())
    }

    fn is_uuid_domain(&self) -> bool {
        self.kind == PgColType::Uuid && self.sql_type != "uuid"
    }

    /// The cast for a bare parameter: `text::<type>` (or `uuid::<domain>`).
    /// `$2::numeric` alone would make the parameter itself numeric, and the
    /// text bound to it would be refused; `$2::text::numeric` keeps the
    /// parameter text and casts its value.
    fn placeholder_cast(&self) -> Option<String> {
        let from = if self.is_uuid_domain() {
            "uuid"
        } else {
            "text"
        };
        self.cast().map(|t| format!("{from}::{t}"))
    }
}

type ColTypes = HashMap<String, PgCol>;

/// The `config:` block for `type: postgres` — moved out of
/// `kulyrax-core::runtime::config` in Phase 28 (Postgres no longer has a
/// typed `AdapterConfig` variant; this is parsed by [`factory`] from the
/// `Custom` entry's raw `config:` sub-value).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PostgresConfig {
    /// The adapter's id. In YAML it is the entry's `id:`, not a key of the
    /// `config:` block.
    #[serde(skip)]
    pub id: String,
    /// The adapter's priority. In YAML it is the entry's `priority:`.
    #[serde(skip)]
    pub priority: u32,
    /// `postgres://user:pass@host:port/db`. May contain `${ENV_VAR}` references
    /// (Phase 19.2) so credentials stay out of the committed config.
    pub url: String,
    /// r2d2 pool size (default 4).
    #[serde(default)]
    pub pool_size: Option<u32>,
}

impl PostgresConfig {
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
impl std::fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("url", &kulyrax_core::redact::redact_url(&self.url))
            .field("pool_size", &self.pool_size)
            .finish()
    }
}

/// Postgres SQL adapter (Phase 19). The first adapter **without** a
/// single-writer assumption — concurrent dispatch threads and concurrent
/// Kulyrax instances serialize on the `SELECT … FOR UPDATE` guard row.
pub struct PostgresAdapter {
    id: String,
    priority: u32,
    /// `Err` (a stored message) when the URL didn't parse — every `handle()`
    /// then fails cleanly rather than the factory being fallible.
    pool: Result<PgPool, String>,
    builder: SqlRuntimeBuilder,
    upcasters: Arc<UpcasterRegistry>,
    migration_policy: MigrationPolicy,
    /// Per-target-table `information_schema.columns` map, introspected once.
    col_types: Arc<Mutex<HashMap<String, Arc<ColTypes>>>>,
    /// The open batch, from `begin_batch` to `commit_batch` /
    /// `rollback_batch` (Phase 2).
    batch: Mutex<Option<PgBatch>>,
    /// Entities that can have guard lanes (see [`KnownGuards`]). Locked
    /// after `batch`.
    known: Mutex<KnownGuards>,
    /// Set by `prepare` once the guard table exists.
    prepared: Prepared,
}

/// One batch's held connection, with its transaction open: one checkout and
/// one `BEGIN` per batch instead of per event.
struct PgBatch {
    client: r2d2::PooledConnection<PostgresConnectionManager<NoTls>>,
    /// Statements prepared on `client` during this batch.
    statements: HashMap<String, Statement>,
    cache: GuardCache,
    /// The batch's writes, sent in bulk by `commit_batch` (see [`bulk`]).
    pending: Pending,
}

fn poisoned() -> AdapterError {
    AdapterError::WriteFailed("Postgres batch lock poisoned by an earlier panic".to_string())
}

impl PostgresAdapter {
    /// Build the pool from a connection URL (`postgres://user:pass@host/db`).
    /// Infallible — a bad URL is stored and surfaced per-event, keeping
    /// `build_adapters_from_config` free of a `Result`. The pool is
    /// `build_unchecked` (lazy connect): connectivity problems surface on the
    /// first real write, not at construction.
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
        let pool = url
            .parse::<postgres::Config>()
            .map_err(|e| format!("invalid postgres url: {e}"))
            .map(|config| {
                let manager = PostgresConnectionManager::new(config, NoTls);
                r2d2::Pool::builder()
                    .max_size(pool_size.max(1))
                    .build_unchecked(manager)
            });
        Self {
            id,
            priority,
            pool,
            builder,
            upcasters,
            migration_policy,
            col_types: Arc::new(Mutex::new(HashMap::new())),
            batch: Mutex::new(None),
            known: Mutex::default(),
            prepared: Prepared::default(),
        }
    }

    fn failure(&self, error: AdapterError) -> AdapterResult {
        AdapterResult::failure(self.id.clone(), StorageKind::Sql, error)
    }

    fn client(
        &self,
    ) -> Result<r2d2::PooledConnection<PostgresConnectionManager<NoTls>>, AdapterError> {
        self.pool
            .as_ref()
            .map_err(|e| AdapterError::WriteFailed(e.clone()))?
            .get()
            .map_err(|e| AdapterError::WriteFailed(e.to_string()))
    }

    /// Column types for `table`, introspected + cached on first use.
    fn column_types(
        &self,
        client: &mut postgres::Client,
        table: &str,
    ) -> Result<Arc<ColTypes>, SqlError> {
        if let Some(c) = self
            .col_types
            .lock()
            .ok()
            .and_then(|m| m.get(table).cloned())
        {
            return Ok(c);
        }
        // The table the writes reach: `to_regclass` resolves `table` as an
        // unquoted name in a statement does (through the `search_path`, or
        // exactly for `schema.table`). Looked up by `table_name` alone, a
        // same-named table in another schema could lend its types, and the
        // batched `unnest($n::<type>[])` path then cast values into the real
        // columns silently (G0); a qualified name found nothing.
        // `format_type` gives the column's own type as SQL spells it
        // (`numeric(10,2)`, a domain or enum, schema-qualified where needed),
        // which the batched path casts to.
        let rows = client
            .query(
                "SELECT c.column_name, c.data_type, format_type(a.atttypid, a.atttypmod)
                 FROM information_schema.columns c
                 JOIN pg_class t ON t.relname = c.table_name
                 JOIN pg_namespace n ON n.oid = t.relnamespace AND n.nspname = c.table_schema
                 JOIN pg_attribute a ON a.attrelid = t.oid AND a.attname = c.column_name
                 WHERE t.oid = to_regclass($1)",
                &[&table],
            )
            .map_err(pg_err)?;
        let mut map = ColTypes::new();
        for row in rows {
            let name: String = row.get(0);
            let dt: String = row.get(1);
            map.insert(
                name,
                PgCol {
                    kind: PgColType::from_data_type(&dt),
                    sql_type: row.get(2),
                },
            );
        }
        let arc = Arc::new(map);
        // A table that does not exist yet (a rebuild's shadow, before the
        // rebuild creates it) is looked up again.
        if !arc.is_empty()
            && let Ok(mut m) = self.col_types.lock()
        {
            m.insert(table.to_string(), Arc::clone(&arc));
        }
        Ok(arc)
    }

    /// Make every mapped table's guard lanes canonical at start: lanes an
    /// earlier version keyed as sent are re-keyed in place, in one
    /// transaction per table, each change logged, when no two of them are
    /// one lane in canonical form ([`exec::rekey_plan`]); otherwise the start
    /// is refused (exit 4), naming the keys. Postgres filters with
    /// [`exec::strict_key_pattern`], so only candidates are read.
    fn check_lane_keys(&self, client: &mut postgres::Client) -> Result<(), SqlError> {
        for (table, columns) in exec::mapped_keys(&self.builder) {
            let col_types = self.column_types(client, &table)?;
            let types = key_types_for(&col_types, &columns);
            if types.iter().all(|t| *t == KeyType::AsSent) {
                continue;
            }
            let pattern = exec::strict_key_pattern(&types);
            let read_candidates =
                |c: &mut postgres::Client| -> Result<Vec<(String, String)>, SqlError> {
                    Ok(c.query(
                        "SELECT entity_key, facet FROM kulyrax_projection_state \
                     WHERE target_table = $1 AND entity_key !~ $2",
                        &[&table, &pattern],
                    )
                    .map_err(pg_err)?
                    .iter()
                    .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
                    .filter(|(k, _)| !exec::is_canonical_key(k, &types))
                    .collect())
                };
            if read_candidates(client)?.is_empty() {
                continue;
            }
            // Read again under a lock that lets readers in but no other
            // writer of guard lanes, so nothing changes between the reads
            // and the updates.
            client.batch_execute("BEGIN").map_err(pg_err)?;
            let result = (|| -> Result<(), SqlError> {
                client
                    .batch_execute(
                        "LOCK TABLE kulyrax_projection_state IN SHARE ROW EXCLUSIVE MODE",
                    )
                    .map_err(pg_err)?;
                let non_canonical = read_candidates(client)?;
                let targets: Vec<String> = non_canonical
                    .iter()
                    .filter_map(|(k, _)| exec::canonical_key(k, &types))
                    .collect();
                let existing: std::collections::BTreeSet<(String, String)> = client
                    .query(
                        "SELECT entity_key, facet FROM kulyrax_projection_state \
                         WHERE target_table = $1 AND entity_key = ANY($2)",
                        &[&table, &targets],
                    )
                    .map_err(pg_err)?
                    .iter()
                    .map(|r| (r.get(0), r.get(1)))
                    .collect();
                let moves =
                    exec::rekey_plan(&non_canonical, &existing, &types).map_err(|collisions| {
                        exec::colliding_lanes(
                            &format!("Postgres adapter {}", self.id),
                            &table,
                            &collisions,
                            &format!(
                                "Rebuild the table from the full history: kulyrax rebuild \
                                 --adapter {} --events <the history> (with --config and --mappings)",
                                self.id
                            ),
                        )
                    })?;
                for (old, new) in &moves {
                    client
                        .execute(
                            "UPDATE kulyrax_projection_state SET entity_key = $3 \
                             WHERE target_table = $1 AND entity_key = $2",
                            &[&table, old, new],
                        )
                        .map_err(pg_err)?;
                }
                client.batch_execute("COMMIT").map_err(pg_err)?;
                for (old, new) in &moves {
                    eprintln!(
                        "kulyrax: postgres adapter {}: table {table}: guard lane key {old} -> \
                         {new} (canonical form)",
                        self.id
                    );
                }
                Ok(())
            })();
            if result.is_err() {
                let _ = client.batch_execute("ROLLBACK");
            }
            result?;
        }
        Ok(())
    }
}

/// The canonical-key type of each of `columns`: `uuid` (and a domain over
/// it) is [`KeyType::Uuid`], the integer types [`KeyType::Integer`], the
/// rest as sent.
fn key_types_for(col_types: &ColTypes, columns: &[String]) -> Vec<KeyType> {
    columns
        .iter()
        .map(|c| match col_types.get(c).map(|t| t.kind) {
            Some(PgColType::Uuid) => KeyType::Uuid,
            Some(PgColType::SmallInt | PgColType::Int | PgColType::BigInt) => KeyType::Integer,
            _ => KeyType::AsSent,
        })
        .collect()
}

impl StorageAdapter for PostgresAdapter {
    fn kind(&self) -> StorageKind {
        StorageKind::Sql
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn priority(&self) -> u32 {
        self.priority
    }

    /// Create the guard table in a transaction of its own (see
    /// `exec::ensure_schema`).
    fn prepare(&self) -> Result<(), AdapterError> {
        let pool = self
            .pool
            .as_ref()
            .map_err(|e| AdapterError::WriteFailed(e.clone()))?;
        self.prepared
            .prepare(|| {
                exec::check_identifiers(&self.builder)?;
                let mut client = pool
                    .get()
                    .map_err(|e| SqlError::ExecutionFailed(e.to_string()))?;
                exec::ensure_schema(PostgresTxn::begin(&mut client, Arc::default(), None)?)?;
                self.check_lane_keys(&mut client)
            })
            .map_err(AdapterError::from)
    }

    /// Check out one connection for the whole batch, `BEGIN`, and lock and
    /// load every guard lane the batch will read, one query per table.
    fn begin_batch(&self, events: &[&Event]) -> Result<(), AdapterError> {
        self.prepared.require().map_err(AdapterError::WriteFailed)?;
        let mut batch = self.batch.lock().map_err(|_| poisoned())?;
        if batch.is_some() {
            return Err(AdapterError::WriteFailed(
                "a batch is already open on this adapter".to_string(),
            ));
        }
        let pool = self
            .pool
            .as_ref()
            .map_err(|e| AdapterError::WriteFailed(e.clone()))?;
        let mut client = pool
            .get()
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
                let col_types = self.column_types(&mut client, &p.plan.table).ok()?;
                p.plan
                    .canonicalize_key(&key_types_for(&col_types, &p.plan.primary_key_columns))
                    .ok()?;
                Some(p)
            })
            .collect();
        let mut statements = HashMap::new();
        let mut cache = GuardCache::default();
        {
            let mut txn = PostgresTxn::begin(&mut client, Arc::default(), Some(&mut statements))
                .map_err(|e| AdapterError::WriteFailed(e.to_string()))?;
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
        *batch = Some(PgBatch {
            client,
            statements,
            cache,
            pending: Pending::default(),
        });
        Ok(())
    }

    /// Send the batch's writes in bulk, then `COMMIT`. A failure leaves the
    /// transaction to be rolled back, and the batch falls back to one event
    /// at a time.
    fn commit_batch(&self) -> Result<(), AdapterError> {
        let mut batch = self.batch.lock().map_err(|_| poisoned())?;
        let Some(mut b) = batch.take() else {
            return Ok(());
        };
        let flushed = timed(Stage::Write, || {
            let mut txn =
                PostgresTxn::joined(&mut b.client, Arc::default(), Some(&mut b.statements));
            txn.flush(&mut b.pending)
        });
        if let Err(e) = flushed {
            let _ = b.client.batch_execute("ROLLBACK");
            return Err(AdapterError::WriteFailed(e.to_string()));
        }
        // Close the batch's statements before the connection goes back to the pool.
        b.statements.clear();
        timed(Stage::Commit, || b.client.batch_execute("COMMIT")).map_err(|e| {
            // A failed COMMIT can leave the transaction open; end it.
            let _ = b.client.batch_execute("ROLLBACK");
            AdapterError::WriteFailed(e.to_string())
        })
    }

    fn rollback_batch(&self) {
        let Ok(mut batch) = self.batch.lock() else {
            return;
        };
        if let Some(mut b) = batch.take() {
            b.statements.clear();
            let _ = b.client.batch_execute("ROLLBACK");
        }
    }

    fn shadow_rebuild(&self) -> Option<&dyn ShadowRebuild> {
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

        let mut batch = match self.batch.lock() {
            Ok(b) => b,
            Err(_) => return self.failure(poisoned()),
        };
        let mut own_client = None;
        let client = match batch.as_mut() {
            Some(b) => &mut b.client,
            None => {
                let pool = match &self.pool {
                    Ok(p) => p,
                    Err(e) => return self.failure(AdapterError::WriteFailed(e.clone())),
                };
                match pool.get() {
                    Ok(c) => own_client.insert(c),
                    Err(e) => return self.failure(AdapterError::WriteFailed(e.to_string())),
                }
            }
        };
        let col_types = match self.column_types(client, &planned.plan.table) {
            Ok(t) => t,
            Err(e) => return self.failure(e.into()),
        };
        // The key in canonical form before anything reads or notes its lane.
        let key_types = key_types_for(&col_types, &planned.plan.primary_key_columns);
        if let Err(e) = planned.plan.canonicalize_key(&key_types) {
            return self.failure(e.into());
        }
        let plan = &planned.plan;
        // Before any write: this entity may have guard lanes from now on.
        match self.known.lock() {
            Ok(mut known) => known.note(&plan.table, &plan.entity_key),
            Err(_) => return self.failure(poisoned()),
        }

        let outcome = match batch.as_mut() {
            Some(b) => {
                let mut txn =
                    PostgresTxn::joined(&mut b.client, col_types, Some(&mut b.statements))
                        .deferred(&mut b.pending, &plan.entity_key);
                exec::project_in(&mut txn, plan, event, &mut b.cache)
            }
            None => match own_client.as_mut() {
                Some(client) => PostgresTxn::begin(client, col_types, None)
                    .and_then(|txn| exec::project(txn, plan, event)),
                None => Err(SqlError::ExecutionFailed(
                    "no connection for the event".to_string(),
                )),
            },
        };
        exec::outcome_result(&self.id, &planned, outcome)
    }
}

// ---------------------------------------------------------------------------
// PostgresTxn
// ---------------------------------------------------------------------------

#[doc(hidden)]
/// A transaction on one connection: its own (`begin`: `BEGIN`, committed by
/// `commit`, rolled back if dropped uncommitted), or a share of an open batch
/// transaction (`joined`: `commit` and drop leave it alone).
pub struct PostgresTxn<'a> {
    client: &'a mut postgres::Client,
    col_types: Arc<ColTypes>,
    /// Statements prepared on this connection for the batch, by SQL text, so
    /// each runs in one round trip instead of a prepare plus an execute.
    /// `None` outside a batch.
    statements: Option<&'a mut HashMap<String, Statement>>,
    /// Inside a batch: where target and guard writes are recorded instead of
    /// sent (see [`bulk`]), and the entity they belong to.
    deferred: Option<(&'a mut Pending, &'a str)>,
    /// `true` while this value must still end the transaction itself.
    owns: bool,
}

impl<'a> PostgresTxn<'a> {
    fn begin(
        client: &'a mut postgres::Client,
        col_types: Arc<ColTypes>,
        statements: Option<&'a mut HashMap<String, Statement>>,
    ) -> Result<Self, SqlError> {
        client
            .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            .map_err(pg_err)?;
        Ok(Self {
            client,
            col_types,
            statements,
            deferred: None,
            owns: true,
        })
    }

    fn joined(
        client: &'a mut postgres::Client,
        col_types: Arc<ColTypes>,
        statements: Option<&'a mut HashMap<String, Statement>>,
    ) -> Self {
        Self {
            client,
            col_types,
            statements,
            deferred: None,
            owns: false,
        }
    }

    /// Hand the open transaction over to the caller.
    fn release(&mut self) {
        self.owns = false;
    }

    /// Record target and guard writes for `entity_key` in `pending` instead
    /// of sending them.
    fn deferred(mut self, pending: &'a mut Pending, entity_key: &'a str) -> Self {
        self.deferred = Some((pending, entity_key));
        self
    }

    /// Send everything recorded in `pending`.
    fn flush(&mut self, pending: &mut Pending) -> Result<(), SqlError> {
        if pending.is_empty() {
            return Ok(());
        }
        pending.flush(|sql, params| self.execute(sql, params))
    }

    /// The batch's prepared statement for `sql`, preparing it on first use.
    fn statement(&mut self, sql: &str) -> Result<Option<Statement>, SqlError> {
        let Some(cache) = self.statements.as_deref_mut() else {
            return Ok(None);
        };
        if let Some(stmt) = cache.get(sql) {
            return Ok(Some(stmt.clone()));
        }
        let stmt = self.client.prepare(sql).map_err(pg_err)?;
        cache.insert(sql.to_string(), stmt.clone());
        Ok(Some(stmt))
    }

    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<(), SqlError> {
        match self.statement(sql)? {
            Some(stmt) => self.client.execute(&stmt, params),
            None => self.client.execute(sql, params),
        }
        .map(|_| ())
        .map_err(pg_err)
    }

    fn query(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<postgres::Row>, SqlError> {
        match self.statement(sql)? {
            Some(stmt) => self.client.query(&stmt, params),
            None => self.client.query(sql, params),
        }
        .map_err(pg_err)
    }
}

impl Drop for PostgresTxn<'_> {
    fn drop(&mut self) {
        if self.owns {
            let _ = self.client.batch_execute("ROLLBACK");
        }
    }
}

fn pg_err(e: postgres::Error) -> SqlError {
    SqlError::ExecutionFailed(describe(&e))
}

/// The server's own message for a database error (the driver's `Display`
/// says only "db error"), with its detail and hint; the driver's text for
/// anything else.
fn describe(e: &postgres::Error) -> String {
    let Some(db) = e.as_db_error() else {
        return e.to_string();
    };
    let mut s = db.message().to_string();
    if let Some(d) = db.detail() {
        s.push_str(&format!(" ({d})"));
    }
    if let Some(h) = db.hint() {
        s.push_str(&format!("; hint: {h}"));
    }
    s
}

/// SQL `NULL` for a parameter of any type. `None::<&str>` is accepted only
/// for text parameters, so a null in an `integer`, `date`, `uuid`, ...
/// column failed one event at a time.
#[derive(Debug)]
struct AnyNull;

impl ToSql for AnyNull {
    fn to_sql(
        &self,
        _ty: &Type,
        _out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        Ok(IsNull::Yes)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// A single owned, bindable value.
#[derive(Debug, PartialEq)]
enum Bound {
    Null,
    /// Text, for a text column, or for a column cast from text in the SQL
    /// ([`PgCol::cast`]).
    Text(String),
    Uuid(Uuid),
    SmallInt(i16),
    Int(i32),
    BigInt(i64),
    Float(f64),
    Bool(bool),
    Tstz(DateTime<Utc>),
    Ts(NaiveDateTime),
    Date(NaiveDate),
}

impl Bound {
    fn as_sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Bound::Null => &AnyNull,
            Bound::Text(s) => s,
            Bound::Uuid(v) => v,
            Bound::SmallInt(v) => v,
            Bound::Int(v) => v,
            Bound::BigInt(v) => v,
            Bound::Float(v) => v,
            Bound::Bool(v) => v,
            Bound::Tstz(v) => v,
            Bound::Ts(v) => v,
            Bound::Date(v) => v,
        }
    }
}

/// The one conversion every mapped column goes through, key or value, on
/// both paths: `column` of `table` must exist, and `v` must convert to its
/// type. Every error names the table's column and its type.
fn bind_column(
    col_types: &ColTypes,
    table: &str,
    column: &str,
    v: &Value,
) -> Result<Bound, SqlError> {
    let col = col_types.get(column).ok_or_else(|| {
        SqlError::ExecutionFailed(format!(
            "column '{column}' of mapping is not in table '{table}'"
        ))
    })?;
    bind_value(v, col.kind).map_err(|e| {
        let why = match e {
            SqlError::ExecutionFailed(m) => m,
            other => other.to_string(),
        };
        SqlError::ExecutionFailed(format!("column '{column}' ({}): {why}", col.sql_type))
    })
}

/// Convert a JSON value to the bind form for `col_type` (Phase 19.3).
fn bind_value(v: &Value, col_type: PgColType) -> Result<Bound, SqlError> {
    if v.is_null() {
        return Ok(Bound::Null);
    }
    match col_type {
        PgColType::Uuid => v
            .as_str()
            .and_then(exec::canonical_uuid)
            .and_then(|s| Uuid::parse_str(&s).ok())
            .map(Bound::Uuid)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected a UUID, got {v}"))),
        PgColType::Json => serde_json::to_string(v)
            .map(Bound::Text)
            .map_err(|e| SqlError::ExecutionFailed(format!("not JSON: {e}"))),
        PgColType::Array => pg_array_literal(v).map(Bound::Text).ok_or_else(|| {
            SqlError::ExecutionFailed(format!(
                "expected a JSON array or a Postgres array literal, got {v}"
            ))
        }),
        PgColType::Other => Ok(Bound::Text(exec::scalar_to_string(v))),
        PgColType::Bool => v
            .as_bool()
            .map(Bound::Bool)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected boolean, got {v}"))),
        PgColType::SmallInt => v
            .as_i64()
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected integer, got {v}")))
            .and_then(|n| {
                i16::try_from(n)
                    .map(Bound::SmallInt)
                    .map_err(|_| SqlError::ExecutionFailed(format!("{n} does not fit in smallint")))
            }),
        PgColType::Int => v
            .as_i64()
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected integer, got {v}")))
            .and_then(|n| {
                i32::try_from(n)
                    .map(Bound::Int)
                    .map_err(|_| SqlError::ExecutionFailed(format!("{n} does not fit in integer")))
            }),
        PgColType::BigInt => v
            .as_i64()
            .map(Bound::BigInt)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected integer, got {v}"))),
        PgColType::Float => v
            .as_f64()
            .map(Bound::Float)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected number, got {v}"))),
        PgColType::Timestamptz => v
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| Bound::Tstz(dt.with_timezone(&Utc)))
            .ok_or_else(|| {
                SqlError::ExecutionFailed(format!("expected an RFC 3339 timestamp, got {v}"))
            }),
        PgColType::Timestamp => v
            .as_str()
            .and_then(|s| {
                NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S")
                    .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
                    .ok()
            })
            .map(Bound::Ts)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected a timestamp, got {v}"))),
        PgColType::Date => v
            .as_str()
            .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
            .map(Bound::Date)
            .ok_or_else(|| SqlError::ExecutionFailed(format!("expected a date, got {v}"))),
        PgColType::Text => Ok(Bound::Text(exec::scalar_to_string(v))),
    }
}

/// A Postgres array literal for `v`: a JSON array becomes `{1,"a b",NULL}`
/// (nested arrays nest; strings and objects are double-quoted and escaped),
/// a JSON string is taken as a literal already. `None` for anything else.
/// Postgres checks the elements against the array's element type.
fn pg_array_literal(v: &Value) -> Option<String> {
    fn element(v: &Value, out: &mut String) {
        match v {
            Value::Null => out.push_str("NULL"),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Number(n) => out.push_str(&n.to_string()),
            Value::Array(items) => array(items, out),
            Value::String(s) => quoted(s, out),
            Value::Object(_) => quoted(&v.to_string(), out),
        }
    }
    fn quoted(s: &str, out: &mut String) {
        out.push('"');
        for c in s.chars() {
            if c == '"' || c == '\\' {
                out.push('\\');
            }
            out.push(c);
        }
        out.push('"');
    }
    fn array(items: &[Value], out: &mut String) {
        out.push('{');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            element(item, out);
        }
        out.push('}');
    }
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Array(items) => {
            let mut out = String::new();
            array(items, &mut out);
            Some(out)
        }
        _ => None,
    }
}

impl PostgresTxn<'_> {
    fn bind_write(&self, w: &SqlWrite) -> Result<Vec<Bound>, SqlError> {
        w.columns
            .iter()
            .zip(&w.values)
            .map(|(col, val)| bind_column(&self.col_types, &w.table, col, val))
            .collect()
    }

    /// What follows `::` on `column`'s placeholder (`text::numeric(10,2)`),
    /// if it is cast.
    fn cast(&self, column: &str) -> Option<String> {
        self.col_types.get(column).and_then(PgCol::placeholder_cast)
    }

    /// Run one event's statement. A value the server could not parse as its
    /// column's type (SQLSTATE class 22, data exception: the cast of a text
    /// value) is reported against the column whose value the server's
    /// message quotes, or every cast column when it quotes none of them.
    fn execute_bound(
        &mut self,
        sql: &str,
        columns: &[String],
        bounds: &[Bound],
    ) -> Result<(), SqlError> {
        let params: Vec<&(dyn ToSql + Sync)> = bounds.iter().map(|b| b.as_sql()).collect();
        let result = match self.statement(sql)? {
            Some(stmt) => self.client.execute(&stmt, &params),
            None => self.client.execute(sql, &params),
        };
        let Err(e) = result else {
            return Ok(());
        };
        let data_exception = e.code().is_some_and(|c| c.code().starts_with("22"));
        if !data_exception {
            return Err(pg_err(e));
        }
        let message = describe(&e);
        let cast: Vec<(&String, &PgCol, &str)> = columns
            .iter()
            .zip(bounds)
            .filter_map(|(c, b)| match (self.col_types.get(c), b) {
                (Some(t), Bound::Text(v)) if t.cast().is_some() => Some((c, t, v.as_str())),
                _ => None,
            })
            .collect();
        let quoted: Vec<&(&String, &PgCol, &str)> = cast
            .iter()
            .filter(|(_, _, v)| message.contains(&format!("\"{v}\"")))
            .collect();
        let name = |(c, t, _): &&(&String, &PgCol, &str)| format!("'{c}' ({})", t.sql_type);
        let named: Vec<String> = if quoted.is_empty() {
            cast.iter().map(|x| name(&x)).collect()
        } else {
            quoted.iter().map(name).collect()
        };
        Err(SqlError::ExecutionFailed(match named.as_slice() {
            [] => message,
            [one] => format!("column {one}: {message}"),
            many => format!("one of columns {}: {message}", many.join(", ")),
        }))
    }
}

fn guard_state(row: &postgres::Row, from: usize) -> GuardState {
    GuardState::new(
        row.get::<_, i64>(from) as u64,
        row.get(from + 1),
        row.get(from + 2),
    )
}

/// A permission refusal while creating or writing the format marker.
fn marker_not_created(store: &str, grant: String, e: &postgres::Error) -> Option<SqlError> {
    (e.code() == Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)).then(|| {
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

impl SqlTxn for PostgresTxn<'_> {
    /// In `current_schema()`, the schema an unqualified `CREATE TABLE` uses,
    /// so the marker always sits beside the guard table (change 2 of the
    /// decision), and `IF NOT EXISTS` looks only there: a `kulyrax_format`
    /// later on the `search_path` is another store's. The unqualified
    /// `INSERT`/`SELECT` then find this one, as `current_schema()` comes first.
    fn ensure_format_marker(&mut self) -> Result<(), SqlError> {
        let row = self
            .client
            .query_one(
                "SELECT current_database()::text, current_schema()::text",
                &[],
            )
            .map_err(pg_err)?;
        let database: String = row.get(0);
        let schema: Option<String> = row.get(1);
        let Some(schema) = schema else {
            return Err(SqlError::ExecutionFailed(format!(
                "Postgres database {database}: no schema on the search_path exists, so there \
                 is nowhere to keep the guard table"
            )));
        };
        let store = format!("Postgres database {database}, schema {schema}");
        // As for the guard table: a concurrent first creation can lose the
        // race on the pg_type insert with `unique_violation`.
        self.client
            .batch_execute("SAVEPOINT kulyrax_format_table")
            .map_err(pg_err)?;
        let created = self.client.batch_execute(
            "CREATE TABLE IF NOT EXISTS kulyrax_format (
                component text    PRIMARY KEY,
                version   integer NOT NULL
            )",
        );
        match created {
            Ok(()) => self
                .client
                .batch_execute("RELEASE SAVEPOINT kulyrax_format_table")
                .map_err(pg_err)?,
            Err(e) if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) => self
                .client
                .batch_execute("ROLLBACK TO SAVEPOINT kulyrax_format_table")
                .map_err(pg_err)?,
            Err(e) => {
                return Err(
                    marker_not_created(&store, format!("CREATE on schema {schema}"), &e)
                        .unwrap_or_else(|| pg_err(e)),
                );
            }
        }
        let grant = || format!("SELECT, INSERT on table {schema}.kulyrax_format");
        self.client
            .execute(
                "INSERT INTO kulyrax_format (component, version) VALUES ($1, $2)
                 ON CONFLICT (component) DO NOTHING",
                &[&GUARDS_COMPONENT, &(GUARDS_FORMAT as i32)],
            )
            .map_err(|e| marker_not_created(&store, grant(), &e).unwrap_or_else(|| pg_err(e)))?;
        let found: i32 = self
            .client
            .query_one(
                "SELECT version FROM kulyrax_format WHERE component = $1",
                &[&GUARDS_COMPONENT],
            )
            .map_err(|e| marker_not_created(&store, grant(), &e).unwrap_or_else(|| pg_err(e)))?
            .get(0);
        check_guards_format(&store, i64::from(found))
    }

    fn ensure_guard_table(&mut self) -> Result<(), SqlError> {
        // `IF NOT EXISTS` isn't safe under concurrent first creation: two
        // sessions can both see the table missing and race on the pg_type
        // catalog insert, so the loser gets a `unique_violation` instead of
        // the quiet no-op the SQL text implies. Run the DDL in its own
        // savepoint so that benign race only unwinds to here instead of
        // aborting the caller's whole transaction, and swallow exactly that
        // one error code — by definition the winner already created the
        // table, so there is nothing left to do.
        legacy::migrate_guard_table(self.client)?;
        self.client
            .batch_execute("SAVEPOINT kulyrax_guard_table")
            .map_err(pg_err)?;
        let result = self.client.batch_execute(
            "CREATE TABLE IF NOT EXISTS kulyrax_projection_state (
                    target_table  text        NOT NULL,
                    entity_key    text        NOT NULL,
                    facet         text        NOT NULL DEFAULT '',
                    last_sequence bigint      NOT NULL,
                    last_event_id text        NOT NULL,
                    deleted       boolean     NOT NULL DEFAULT false,
                    permanent     boolean     NOT NULL DEFAULT false,
                    processed_at  timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (target_table, entity_key, facet)
                )",
        );
        match result {
            Ok(()) => self
                .client
                .batch_execute("RELEASE SAVEPOINT kulyrax_guard_table")
                .map_err(pg_err),
            Err(e) if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) => self
                .client
                .batch_execute("ROLLBACK TO SAVEPOINT kulyrax_guard_table")
                .map_err(pg_err),
            Err(e) => Err(pg_err(e)),
        }
    }

    fn has_guard_rows(&mut self, table: &str) -> Result<bool, SqlError> {
        let rows = self.query(
            "SELECT EXISTS (SELECT 1 FROM kulyrax_projection_state WHERE target_table = $1)",
            &[&table],
        )?;
        Ok(rows.first().is_none_or(|r| r.get::<_, bool>(0)))
    }

    fn read_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        lock: bool,
    ) -> Result<Option<GuardState>, SqlError> {
        // Phase 19.4: FOR UPDATE serializes concurrent writers on this row.
        let sql = if lock {
            "SELECT last_sequence, deleted, permanent FROM kulyrax_projection_state
             WHERE target_table = $1 AND entity_key = $2 AND facet = $3 FOR UPDATE"
        } else {
            "SELECT last_sequence, deleted, permanent FROM kulyrax_projection_state
             WHERE target_table = $1 AND entity_key = $2 AND facet = $3"
        };
        let rows = self.query(sql, &[&table, &entity_key, &facet])?;
        Ok(rows.first().map(|r| guard_state(r, 0)))
    }

    /// Every lane of the requested entities in one query, locked in
    /// `(entity_key, facet)` order.
    fn read_guard_lanes(
        &mut self,
        table: &str,
        lanes: &[(String, String)],
        lock: bool,
    ) -> Result<Vec<Option<GuardState>>, SqlError> {
        let mut keys: Vec<&str> = lanes.iter().map(|(k, _)| k.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        let sql = if lock {
            "SELECT entity_key, facet, last_sequence, deleted, permanent
             FROM kulyrax_projection_state
             WHERE target_table = $1 AND entity_key = ANY($2)
             ORDER BY entity_key, facet FOR UPDATE"
        } else {
            "SELECT entity_key, facet, last_sequence, deleted, permanent
             FROM kulyrax_projection_state
             WHERE target_table = $1 AND entity_key = ANY($2)"
        };
        let rows = self.query(sql, &[&table, &keys])?;
        let found: HashMap<(String, String), GuardState> = rows
            .iter()
            .map(|r| ((r.get(0), r.get(1)), guard_state(r, 2)))
            .collect();
        Ok(lanes
            .iter()
            .map(|(k, f)| found.get(&(k.clone(), f.clone())).copied())
            .collect())
    }

    fn execute_write(&mut self, w: &SqlWrite) -> Result<(), SqlError> {
        // Bound here, inside or outside a batch, so a value that doesn't fit
        // its column fails this event's `handle`.
        let bounds = self.bind_write(w)?;
        if let Some((pending, entity_key)) = self.deferred.as_mut() {
            return pending.write(entity_key, &self.col_types, w, bounds);
        }
        // Cast columns carry `::<type>` on their placeholder: the value is
        // bound as text and Postgres parses it as the column's type, in the
        // INSERT and, through `excluded`, the ON CONFLICT update.
        let sql = w.render_with_casts(Placeholders::Dollar, |c| self.cast(c));
        self.execute_bound(&sql, &w.columns, &bounds)
    }

    fn delete_row(&mut self, table: &str, cols: &[String], vals: &[Value]) -> Result<(), SqlError> {
        // Key columns convert exactly as written columns do (`bind_column`):
        // a key column not in the table is the same error, not text.
        let bounds = cols
            .iter()
            .zip(vals)
            .map(|(col, v)| bind_column(&self.col_types, table, col, v))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some((pending, entity_key)) = self.deferred.as_mut() {
            pending.delete(
                table,
                entity_key,
                &self.col_types,
                cols.iter().cloned().zip(bounds).collect(),
            );
            return Ok(());
        }
        let where_clause = cols
            .iter()
            .enumerate()
            .map(|(i, c)| match self.cast(c) {
                Some(t) => format!("{c} = ${}::{t}", i + 1),
                None => format!("{c} = ${}", i + 1),
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!("DELETE FROM {table} WHERE {where_clause}");
        self.execute_bound(&sql, cols, &bounds)
    }

    fn upsert_guard_row(&mut self, row: &GuardRow) -> Result<(), SqlError> {
        if let Some((pending, _)) = self.deferred.as_mut() {
            pending.guard(row);
            return Ok(());
        }
        self.execute(
            "INSERT INTO kulyrax_projection_state
                (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, now())
             ON CONFLICT (target_table, entity_key, facet) DO UPDATE SET
                last_sequence = excluded.last_sequence,
                last_event_id = excluded.last_event_id,
                deleted = excluded.deleted,
                permanent = excluded.permanent,
                processed_at = excluded.processed_at",
            &[
                &row.table,
                &row.entity_key,
                &row.facet,
                &(row.last_sequence as i64),
                &row.last_event_id,
                &row.deleted,
                &row.permanent,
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
        if let Some((pending, _)) = self.deferred.as_mut() {
            pending.bump(table, entity_key, facet, seq, event_id);
            return Ok(());
        }
        self.execute(
            "UPDATE kulyrax_projection_state
                SET last_sequence = $4, last_event_id = $5, processed_at = now()
             WHERE target_table = $1 AND entity_key = $2 AND facet = $3",
            &[&table, &entity_key, &facet, &(seq as i64), &event_id],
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
        // The cascade updates every named-facet lane of the entity, including
        // lanes this batch never loaded, so it runs as a statement of its own,
        // after everything recorded so far.
        if let Some((pending, key)) = self.deferred.take() {
            let flushed = self.flush(pending);
            self.deferred = Some((pending, key));
            flushed?;
        }
        if deleted {
            self.execute(
                "UPDATE kulyrax_projection_state
                    SET deleted = true, permanent = $4, last_sequence = $3,
                        last_event_id = $5, processed_at = now()
                 WHERE target_table = $1 AND entity_key = $2 AND facet <> ''",
                &[&table, &entity_key, &(seq as i64), &permanent, &event_id],
            )
        } else {
            self.execute(
                "UPDATE kulyrax_projection_state
                    SET deleted = false, permanent = false
                 WHERE target_table = $1 AND entity_key = $2 AND facet <> ''",
                &[&table, &entity_key],
            )
        }
    }

    /// Commits a transaction this value began; inside a batch, the batch
    /// commits instead (`StorageAdapter::commit_batch`).
    fn commit(mut self) -> Result<(), SqlError> {
        if !self.owns {
            return Ok(());
        }
        self.client.batch_execute("COMMIT").map_err(pg_err)?;
        self.owns = false;
        Ok(())
    }

    /// Views over the table (its `DROP` would fail), foreign keys into or
    /// out of it (`LIKE` copies none, and an incoming one blocks the `DROP`),
    /// and columns owning a sequence, `serial` or identity (the table and its
    /// shadow would share it, and the `DROP` takes it along).
    fn rebuild_blockers(&mut self, table: &str) -> Result<Vec<String>, SqlError> {
        let mut found = Vec::new();
        for row in self.query(
            "SELECT DISTINCT v.oid::regclass::text FROM pg_depend d
             JOIN pg_rewrite r ON r.oid = d.objid
             JOIN pg_class v ON v.oid = r.ev_class
             WHERE d.classid = 'pg_rewrite'::regclass AND d.refobjid = $1::text::regclass
               AND v.oid <> $1::text::regclass
             ORDER BY 1",
            &[&table],
        )? {
            found.push(format!("view {}", row.get::<_, String>(0)));
        }
        for row in self.query(
            "SELECT conname::text, conrelid::regclass::text, confrelid::regclass::text
             FROM pg_constraint
             WHERE contype = 'f'
               AND (conrelid = $1::text::regclass OR confrelid = $1::text::regclass)
             ORDER BY 1",
            &[&table],
        )? {
            let (name, from, to): (String, String, String) = (row.get(0), row.get(1), row.get(2));
            found.push(format!("foreign key {name} ({from} -> {to})"));
        }
        for row in self.query(
            "SELECT a.attname::text, pg_get_serial_sequence($1, a.attname)
             FROM pg_attribute a
             WHERE a.attrelid = $1::text::regclass AND a.attnum > 0 AND NOT a.attisdropped
               AND pg_get_serial_sequence($1, a.attname) IS NOT NULL
             ORDER BY a.attnum",
            &[&table],
        )? {
            let (column, sequence): (String, String) = (row.get(0), row.get(1));
            found.push(format!("column {column} owning sequence {sequence}"));
        }
        Ok(found)
    }

    /// `LIKE … INCLUDING ALL` copies columns, defaults, constraints and
    /// indexes.
    fn create_shadow_table(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        self.client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {shadow}; CREATE TABLE {shadow} (LIKE {table} INCLUDING ALL)",
                shadow = t.shadow,
                table = t.table
            ))
            .map_err(pg_err)?;
        self.execute(
            "DELETE FROM kulyrax_projection_state WHERE target_table = $1",
            &[&t.shadow],
        )
    }

    fn guard_fingerprint(
        &mut self,
        tables: &[String],
        lock: bool,
    ) -> Result<GuardFingerprint, SqlError> {
        let sql = format!(
            "SELECT count(*)::bigint, coalesce(sum(last_sequence), 0)::text FROM (
                 SELECT last_sequence FROM kulyrax_projection_state
                 WHERE target_table = ANY($1){}
             ) lanes",
            if lock { " FOR UPDATE" } else { "" }
        );
        let rows = self.query(&sql, &[&tables])?;
        let row = rows
            .first()
            .ok_or_else(|| SqlError::ExecutionFailed("guard fingerprint returned no row".into()))?;
        let sum: String = row.get(1);
        Ok(GuardFingerprint::new(
            row.get(0),
            sum.parse().map_err(|e| {
                SqlError::ExecutionFailed(format!("guard sequence sum {sum:?}: {e}"))
            })?,
        ))
    }

    /// Blocks every other writer, and reader, of `tables` until the swap
    /// commits.
    fn lock_tables(&mut self, tables: &[String]) -> Result<(), SqlError> {
        self.client
            .batch_execute(&format!(
                "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
                tables.join(", ")
            ))
            .map_err(pg_err)
    }

    fn swap_in_shadow(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        self.execute(
            "DELETE FROM kulyrax_projection_state WHERE target_table = $1",
            &[&t.table],
        )?;
        self.execute(
            "UPDATE kulyrax_projection_state SET target_table = $1 WHERE target_table = $2",
            &[&t.table, &t.shadow],
        )?;
        self.client
            .batch_execute(&format!(
                "DROP TABLE {table}; ALTER TABLE {shadow} RENAME TO {table}",
                table = t.table,
                shadow = t.shadow
            ))
            .map_err(pg_err)
    }
}

impl ShadowRebuild for PostgresAdapter {
    fn start_rebuild(&self, tables: &[ShadowTable]) -> Result<GuardFingerprint, RebuildError> {
        let mut client = self.client()?;
        Ok(PostgresTxn::begin(&mut client, Arc::default(), None)
            .and_then(|txn| exec::start_shadow_rebuild(txn, tables))?)
    }

    fn finish_rebuild(
        &self,
        tables: &[ShadowTable],
        before: GuardFingerprint,
    ) -> Result<(), RebuildError> {
        let mut client = self.client()?;
        Ok(PostgresTxn::begin(&mut client, Arc::default(), None)
            .and_then(|txn| exec::swap_shadow_rebuild(txn, tables, before))?)
    }
}

/// Registry factory for `type: postgres`.
pub fn factory(
    entry: &CustomAdapterConfig,
    ctx: &AdapterBuildContext,
) -> Result<Box<dyn StorageAdapter>, ConfigError> {
    let cfg: PostgresConfig = entry.backend_config()?;
    let cfg = cfg.with_id(entry.id.clone()).with_priority(entry.priority);
    Ok(Box::new(PostgresAdapter::from_config(&cfg, ctx)?))
}

impl PostgresAdapter {
    /// Build the adapter, with the run's mappings, upcasters and migration
    /// policy from `ctx`. Fails on the checks below; an unreachable server
    /// surfaces on the first write.
    pub fn from_config(
        cfg: &PostgresConfig,
        ctx: &AdapterBuildContext,
    ) -> Result<Self, ConfigError> {
        let id = cfg.id.clone();

        // Checked here rather than in config validation, which cannot see
        // registry-resolved types.
        let url = kulyrax_core::runtime::config::expand_env(&cfg.url);
        if url.trim().is_empty() {
            return Err(ConfigError::FactoryConfigInvalid(format!(
                "postgres adapter {id:?}: `url` is empty"
            )));
        }
        if url.parse::<postgres::Config>().is_err() {
            return Err(ConfigError::FactoryConfigInvalid(format!(
                "postgres adapter {id:?}: `url` does not parse: {}",
                kulyrax_core::redact::redact_url(&url)
            )));
        }

        Ok(PostgresAdapter::new(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_type_names_map_to_bind_categories() {
        assert_eq!(PgColType::from_data_type("smallint"), PgColType::SmallInt);
        assert_eq!(PgColType::from_data_type("integer"), PgColType::Int);
        assert_eq!(PgColType::from_data_type("bigint"), PgColType::BigInt);
        assert_eq!(PgColType::from_data_type("boolean"), PgColType::Bool);
        assert_eq!(
            PgColType::from_data_type("double precision"),
            PgColType::Float
        );
        assert_eq!(
            PgColType::from_data_type("timestamp with time zone"),
            PgColType::Timestamptz
        );
        assert_eq!(PgColType::from_data_type("date"), PgColType::Date);
        assert_eq!(PgColType::from_data_type("text"), PgColType::Text);
        assert_eq!(
            PgColType::from_data_type("character varying"),
            PgColType::Text
        );
        assert_eq!(PgColType::from_data_type("uuid"), PgColType::Uuid);
        assert_eq!(PgColType::from_data_type("jsonb"), PgColType::Json);
        assert_eq!(PgColType::from_data_type("json"), PgColType::Json);
        assert_eq!(PgColType::from_data_type("ARRAY"), PgColType::Array);
        assert_eq!(PgColType::from_data_type("numeric"), PgColType::Other);
        assert_eq!(PgColType::from_data_type("bytea"), PgColType::Other);
    }

    fn col(kind: PgColType, sql_type: &str) -> PgCol {
        PgCol {
            kind,
            sql_type: sql_type.to_string(),
        }
    }

    /// A uuid is validated and bound as a real UUID, in the usual forms.
    #[test]
    fn uuids_bind_as_uuids() {
        use serde_json::json;
        let want = Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").unwrap();
        for form in [
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            // Postgres also takes a hyphen after any group of four digits.
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
        ] {
            assert_eq!(
                bind_value(&json!(form), PgColType::Uuid).unwrap(),
                Bound::Uuid(want),
                "{form}"
            );
        }
        for bad in [
            json!("not-a-uuid"),
            json!("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1"),
            json!("6f1c1e0a-zzzz-4a8e-9c3b-2f6a7d8e9f01"),
            // Postgres refuses the URN form.
            json!("urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            json!(42),
        ] {
            assert!(bind_value(&bad, PgColType::Uuid).is_err(), "{bad}");
        }
    }

    /// Key and value columns go through `bind_column`: an error names the
    /// column, its type and the value; a column not in the table is one
    /// error, whatever the column is for.
    #[test]
    fn errors_name_the_column_type_and_value() {
        use serde_json::json;
        let types = ColTypes::from([("owner".to_string(), col(PgColType::Uuid, "uuid"))]);
        let err = bind_column(&types, "items", "owner", &json!("nope"))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("column 'owner' (uuid)"), "{err}");
        assert!(err.contains("expected a UUID, got \"nope\""), "{err}");
        let err = bind_column(&types, "items", "id", &json!("x"))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("column 'id' of mapping is not in table 'items'"),
            "{err}"
        );
    }

    /// Every other non-native type binds as text and is cast in the SQL;
    /// `uuid` is cast only when it is a domain.
    #[test]
    fn casts_by_type() {
        use serde_json::json;
        assert_eq!(col(PgColType::Uuid, "uuid").cast(), None);
        assert_eq!(col(PgColType::Uuid, "item_id").cast(), Some("item_id"));
        // A bare parameter keeps the type it is bound as, then is cast.
        assert_eq!(
            col(PgColType::Other, "numeric(10,2)")
                .placeholder_cast()
                .as_deref(),
            Some("text::numeric(10,2)")
        );
        assert_eq!(
            col(PgColType::Uuid, "item_id")
                .placeholder_cast()
                .as_deref(),
            Some("uuid::item_id")
        );
        assert_eq!(col(PgColType::Uuid, "uuid").placeholder_cast(), None);
        assert_eq!(
            col(PgColType::Other, "numeric(10,2)").cast(),
            Some("numeric(10,2)")
        );
        assert_eq!(col(PgColType::Json, "jsonb").cast(), Some("jsonb"));
        assert_eq!(col(PgColType::Array, "integer[]").cast(), Some("integer[]"));
        assert_eq!(col(PgColType::Text, "text").cast(), None);
        assert_eq!(col(PgColType::Int, "integer").cast(), None);
        // JSON keeps its JSON form: a string stays a quoted JSON string.
        assert_eq!(
            bind_value(&json!("x"), PgColType::Json).unwrap(),
            Bound::Text("\"x\"".into())
        );
        assert_eq!(
            bind_value(&json!(12.5), PgColType::Other).unwrap(),
            Bound::Text("12.5".into())
        );
        assert_eq!(
            bind_value(&json!(null), PgColType::Uuid).unwrap(),
            Bound::Null
        );
    }

    #[test]
    fn json_arrays_become_postgres_array_literals() {
        use serde_json::json;
        assert_eq!(
            pg_array_literal(&json!([1, 2, null])).as_deref(),
            Some("{1,2,NULL}")
        );
        assert_eq!(
            pg_array_literal(&json!(["a b", "q\"x", "b\\s"])).as_deref(),
            Some(r#"{"a b","q\"x","b\\s"}"#)
        );
        assert_eq!(
            pg_array_literal(&json!([[1, 2], [3, 4]])).as_deref(),
            Some("{{1,2},{3,4}}")
        );
        assert_eq!(pg_array_literal(&json!("{7,8}")).as_deref(), Some("{7,8}"));
        assert_eq!(pg_array_literal(&json!(5)), None);
    }

    #[test]
    fn bind_value_coerces_by_column_type() {
        use serde_json::json;
        assert!(matches!(
            bind_value(&json!(42), PgColType::Int).unwrap(),
            Bound::Int(42)
        ));
        assert!(matches!(
            bind_value(&json!(true), PgColType::Bool).unwrap(),
            Bound::Bool(true)
        ));
        assert!(matches!(
            bind_value(&json!("2026-01-02T03:04:05Z"), PgColType::Timestamptz).unwrap(),
            Bound::Tstz(_)
        ));
        assert!(matches!(
            bind_value(&json!("2026-01-02"), PgColType::Date).unwrap(),
            Bound::Date(_)
        ));
        assert!(matches!(
            bind_value(&json!(null), PgColType::Int).unwrap(),
            Bound::Null
        ));
        // wrong shape for the column → a clear error, not a silent coercion
        assert!(bind_value(&json!("not a number"), PgColType::Int).is_err());
        assert!(bind_value(&json!("nonsense"), PgColType::Timestamptz).is_err());
    }

    /// A plain `integer` (int4) column — not `bigint` — must bind as `i32`,
    /// not `i64`. Before `PgColType::Int`/`PgColType::BigInt` were split
    /// apart, every integer column bound as `i64` regardless of its actual
    /// Postgres width; rust-postgres's extended protocol rejects an `i64`
    /// value for a server-negotiated int4 parameter slot
    /// (`WrongType { postgres: Int4, rust: "i64" }`), so a plain `INTEGER`
    /// column — the default width in nearly every real schema — never
    /// actually worked through this adapter. This only asserts the binding
    /// categories are distinct; `pg_backend.rs`'s integration tests exercise
    /// the real wire-level behavior against a live Postgres.
    #[test]
    fn smallint_int_and_bigint_bind_to_their_own_width() {
        use serde_json::json;
        assert!(matches!(
            bind_value(&json!(42), PgColType::SmallInt).unwrap(),
            Bound::SmallInt(42)
        ));
        assert!(matches!(
            bind_value(&json!(42), PgColType::Int).unwrap(),
            Bound::Int(42)
        ));
        assert!(matches!(
            bind_value(&json!(42), PgColType::BigInt).unwrap(),
            Bound::BigInt(42)
        ));
        // A value that doesn't fit the column's width is a clear error, not
        // a silent truncation.
        assert!(bind_value(&json!(i64::MAX), PgColType::Int).is_err());
        assert!(bind_value(&json!(100_000), PgColType::SmallInt).is_err());
    }

    #[test]
    fn factory_rejects_an_unparseable_url() {
        let raw = serde_json::to_value(serde_json::json!({
            "type": "postgres",
            "id": "pg1",
            "priority": 10,
            "config": { "url": "" },
        }))
        .unwrap();
        let entry = CustomAdapterConfig::new("postgres", "pg1", 10, raw);
        let ctx = AdapterBuildContext::new(
            Default::default(),
            Arc::new(UpcasterRegistry::new()),
            MigrationPolicy::default(),
        );
        let result = factory(&entry, &ctx);
        assert!(matches!(result, Err(ConfigError::FactoryConfigInvalid(_))));
    }
}
