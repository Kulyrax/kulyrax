//! Phase 19.1: the backend-agnostic SQL write path.
//!
//! The read-guard-lane → [`decide`] → apply → record-guard transaction that
//! used to be inlined in `sqlite.rs` lives here once. A backend supplies only a
//! [`SqlTxn`] — connection, transaction, placeholder style, and DDL. `decide()`
//! and the orchestration are written a single time; SQLite and Postgres differ
//! only in the four things a driver genuinely must own.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use super::adapter::SqlError;
use super::runtime::SqlRuntimeBuilder;
use crate::adapter::{
    AdapterError, AdapterResult, GuardState, OnExisting, Operation, SkipReason, WriteDecision,
    decide,
};
use crate::event::Event;
use crate::execution::stages::{Stage, timed};
use crate::routing::StorageKind;
use crate::runtime::config::MigrationPolicy;
use crate::upcast::UpcasterRegistry;

// ---------------------------------------------------------------------------
// Neutral write description (Phase 19.1) — `SqlMapping::build` stops emitting a
// finished SQL string; each backend renders this.
// ---------------------------------------------------------------------------

/// One projection write, dialect-neutral. `conflict_target` empty → a plain
/// `INSERT` (`on_existing: ignore`); non-empty → `INSERT … ON CONFLICT (…) DO
/// UPDATE SET <set_columns = excluded.…>`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SqlWrite {
    /// The target table.
    pub table: String,
    /// All inserted columns, in a deterministic (sorted) order.
    pub columns: Vec<String>,
    /// Positionally paired with `columns`.
    pub values: Vec<Value>,
    /// The `ON CONFLICT (…)` target — the mapping's `primary_key` columns.
    pub conflict_target: Vec<String>,
    /// Columns that appear in `DO UPDATE SET` (all columns for a full replace,
    /// only the non-key columns for a named facet).
    pub set_columns: Vec<String>,
}

/// Placeholder style — originally the one real dialect branch (Phase 19.1);
/// as of Phase 25.3 it also picks the upsert clause, since MySQL has no
/// `ON CONFLICT` at all (see [`SqlWrite::render`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Placeholders {
    /// SQLite: `?1, ?2, …`
    Question,
    /// Postgres: `$1, $2, …`
    Dollar,
    /// MySQL: bare, unnumbered `?` — the wire protocol has no numbered-
    /// placeholder syntax, params bind purely by position (Phase 25.3).
    MySql,
}

impl Placeholders {
    fn nth(self, i: usize) -> String {
        match self {
            Placeholders::Question => format!("?{i}"),
            Placeholders::Dollar => format!("${i}"),
            Placeholders::MySql => "?".to_string(),
        }
    }
}

impl SqlWrite {
    /// Render the `INSERT [… upsert …]` statement text. `ON CONFLICT (…) DO
    /// UPDATE SET …` is byte-identical between SQLite and Postgres — only the
    /// placeholder tokens differ. MySQL (Phase 25.3) has no `ON CONFLICT` at
    /// all: its upsert clause is `ON DUPLICATE KEY UPDATE`, keyed off the
    /// table's own primary key rather than a stated `conflict_target`.
    pub fn render(&self, ph: Placeholders) -> String {
        self.render_with_casts(ph, |_| None)
    }

    /// [`SqlWrite::render`], with `cast(column)` appended to that column's
    /// placeholder as `::<type>` when it returns one (Postgres: a value
    /// bound as text and cast to the column's own type, e.g. `$2::uuid`).
    /// The `ON CONFLICT … DO UPDATE` reads the cast values through
    /// `excluded`, so they are cast there too. `cast` must return a type as
    /// the database spells it (from its catalog), never event data.
    pub fn render_with_casts(
        &self,
        ph: Placeholders,
        cast: impl Fn(&str) -> Option<String>,
    ) -> String {
        let cols = self.columns.join(", ");
        let vals = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| match cast(c) {
                Some(t) => format!("{}::{t}", ph.nth(i + 1)),
                None => ph.nth(i + 1),
            })
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!("INSERT INTO {} ({}) VALUES ({})", self.table, cols, vals);
        if !self.conflict_target.is_empty() {
            match ph {
                Placeholders::MySql => {
                    let set = self
                        .set_columns
                        .iter()
                        .map(|c| format!("{c} = VALUES({c})"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    sql.push_str(&format!(" ON DUPLICATE KEY UPDATE {set}"));
                }
                Placeholders::Question | Placeholders::Dollar => {
                    let set = self
                        .set_columns
                        .iter()
                        .map(|c| format!("{c} = excluded.{c}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    sql.push_str(&format!(
                        " ON CONFLICT ({}) DO UPDATE SET {}",
                        self.conflict_target.join(", "),
                        set
                    ));
                }
            }
        }
        sql
    }
}

/// The guard table every SQL backend keeps its lanes in.
pub const GUARD_TABLE: &str = "kulyrax_projection_state";

/// The format-marker table (step 5), created beside [`GUARD_TABLE`] in the
/// same schema or database: `(component text PRIMARY KEY, version integer)`.
pub const FORMAT_TABLE: &str = "kulyrax_format";
/// The [`FORMAT_TABLE`] row that versions the guard table.
pub const GUARDS_COMPONENT: &str = "guards";
/// The guard table's format version. A database with guard rows and no
/// marker was written by 0.12.x and is format 1.
pub const GUARDS_FORMAT: u32 = 1;

/// Refuse a stored guard format this version does not read. `store` names
/// the database (never a URL); `found` is the marker row's value as read.
pub fn check_guards_format(store: &str, found: i64) -> Result<(), SqlError> {
    let found = u32::try_from(found).map_err(|_| {
        crate::format::FormatError::new(
            store,
            crate::format::FormatProblem::Unrecognized(format!("{FORMAT_TABLE} version {found}")),
        )
    })?;
    crate::format::FormatError::check(store, found, GUARDS_FORMAT)?;
    Ok(())
}

/// The guard row `kulyrax_projection_state` — one lane for `(table, entity_key, facet)`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct GuardRow {
    /// The projected table.
    pub table: String,
    /// The entity's key: its primary-key values, encoded as one string.
    pub entity_key: String,
    /// The facet this lane belongs to; `""` for the default lane.
    pub facet: String,
    /// The sequence of the last event projected into this lane.
    pub last_sequence: u64,
    /// That event's id.
    pub last_event_id: String,
    /// The lane is tombstoned.
    pub deleted: bool,
    /// The tombstone is permanent: nothing projects this entity again.
    pub permanent: bool,
}

// ---------------------------------------------------------------------------
// Backend seam
// ---------------------------------------------------------------------------

/// One backend's transaction. Everything a driver genuinely must own — nothing
/// about *when* to write or *what* to decide (that is [`project`]).
///
/// **Public extension surface.** Implement this trait for a SQL store and
/// every SQL mapping feature (facets, deletes, tombstones, resurrection)
/// works unchanged; the trait is the entire contract. A breaking change here
/// is a breaking change to `kulyrax-core`.
///
/// **The atomicity contract.** `read_guard_lane` through `commit` all run
/// against the *same* underlying transaction: the guard read
/// (`read_guard_lane`), the target write (`execute_write`/`delete_row`), and
/// the guard write (`upsert_guard_row`/`bump_guard_lane`/`cascade_facets`)
/// must be indivisible from the perspective of any other writer — either all
/// of them land, or none do. Schema setup (`ensure_guard_table`) is kept out
/// of that transaction: see [`ensure_schema`]. How the shipped backends meet
/// it:
/// - **SQLite** ([`super::sqlite::SqliteTxn`]): SQLite serializes writers
///   itself, plus a real `rusqlite::Transaction`; `lock` is a no-op.
/// - **Postgres** (`kulyrax-adapter-postgres`): `READ COMMITTED` with
///   `SELECT … FOR UPDATE` on the guard row when `lock` is set.
/// - **MySQL** (`kulyrax-adapter-mysql`): the same pessimistic lock under
///   `READ COMMITTED` (not `REPEATABLE READ`, whose gap locks on missing guard
///   rows deadlock writers adding neighbouring entities).
///
/// **This seam has no built-in retry path** — unlike the KV/Document/Graph
/// traits below, `SqlError` carries no "someone else changed this, retry"
/// variant, and [`project`] never retries. A new backend needs a real
/// pessimistic lock reachable from a client transaction (`SELECT … FOR
/// UPDATE` or equivalent) to be safe under concurrent writers; a store
/// without one is only safe under this trait's single-writer assumption
/// (SQLite's own fallback). A backend needing optimistic retry instead would
/// have to extend `SqlError` with a conflict variant and add a retry loop
/// around its own `handle()` — the pattern `KvBackend`'s Redis
/// implementation and `GraphBackend`'s Neo4j implementation both use.
pub trait SqlTxn: Sized {
    /// Step 5's format marker, run by [`ensure_schema`] before
    /// [`SqlTxn::ensure_guard_table`] (and so before any 0.12 migration):
    /// 1. `CREATE TABLE IF NOT EXISTS` [`FORMAT_TABLE`], unqualified, so it is
    ///    in the schema or database the guard table is in. (Postgres and
    ///    MySQL check the create right even when the table exists; the guard
    ///    table's own `CREATE TABLE IF NOT EXISTS` already needs it at every
    ///    start, so the marker asks for no right the guard table does not);
    /// 2. insert `(`[`GUARDS_COMPONENT`]`, `[`GUARDS_FORMAT`]`)` only if the
    ///    row is absent, atomically (`ON CONFLICT DO NOTHING`, `INSERT
    ///    IGNORE`, `INSERT OR IGNORE`): concurrent first starts leave one row;
    /// 3. read the row back and pass it to [`check_guards_format`].
    ///
    /// A permission error in 1 or 2 is [`SqlError::Format`] with
    /// [`crate::format::FormatProblem::MarkerNotCreated`], naming the store
    /// and the grant it needs.
    fn ensure_format_marker(&mut self) -> Result<(), SqlError>;

    /// `CREATE TABLE IF NOT EXISTS kulyrax_projection_state (…)` — Phase 11.2 /
    /// 13.2 / 15.2 shape, in the backend's own DDL. Only ever called through
    /// [`ensure_schema`], from the adapter's `StorageAdapter::prepare`, in a
    /// transaction of its own; never by [`project`].
    fn ensure_guard_table(&mut self) -> Result<(), SqlError>;

    /// Read one guard lane. `lock` → `SELECT … FOR UPDATE` where the backend
    /// supports it (Postgres, Phase 19.4); a no-op flag on SQLite (writers
    /// already serialize).
    fn read_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        lock: bool,
    ) -> Result<Option<GuardState>, SqlError>;

    /// Whether `table` has any guard rows yet (see [`KnownGuards`]). The
    /// default answers `true`, which makes [`prefetch_guards`] read every
    /// lane, as without this check.
    fn has_guard_rows(&mut self, _table: &str) -> Result<bool, SqlError> {
        Ok(true)
    }

    /// Read many lanes of one table at once, for a batch (see
    /// [`prefetch_guards`]); the result is positionally paired with `lanes`
    /// (`(entity_key, facet)`). The default reads them one by one through
    /// [`SqlTxn::read_guard_lane`]; a backend overrides it with one query.
    fn read_guard_lanes(
        &mut self,
        table: &str,
        lanes: &[(String, String)],
        lock: bool,
    ) -> Result<Vec<Option<GuardState>>, SqlError> {
        lanes
            .iter()
            .map(|(key, facet)| self.read_guard_lane(table, key, facet, lock))
            .collect()
    }

    /// Apply the projection `INSERT [… ON CONFLICT …]`.
    fn execute_write(&mut self, w: &SqlWrite) -> Result<(), SqlError>;

    /// `DELETE FROM <table> WHERE <col> = ? [AND …]` (Phase 13.2).
    fn delete_row(&mut self, table: &str, cols: &[String], vals: &[Value]) -> Result<(), SqlError>;

    /// Upsert one guard lane's state (after a write).
    fn upsert_guard_row(&mut self, row: &GuardRow) -> Result<(), SqlError>;

    /// Bump `last_sequence` / `last_event_id` on one existing lane without
    /// changing `deleted` — Phase 13.2 `SkipAlreadyDeleted`.
    fn bump_guard_lane(
        &mut self,
        table: &str,
        entity_key: &str,
        facet: &str,
        seq: u64,
        event_id: &str,
    ) -> Result<(), SqlError>;

    /// Phase 15.3: cascade a default-facet delete's tombstone to every named
    /// facet lane, or (with `deleted = false`, `seq`/`event_id` ignored) clear
    /// them on a resurrection.
    fn cascade_facets(
        &mut self,
        table: &str,
        entity_key: &str,
        deleted: bool,
        permanent: bool,
        seq: u64,
        event_id: &str,
    ) -> Result<(), SqlError>;

    /// Commit the transaction: the writes and their guard rows together.
    fn commit(self) -> Result<(), SqlError>;

    /// For a rebuild ([`crate::rebuild`]): the objects that would make
    /// swapping `table` out fail or lose something (a dependent view, a
    /// foreign key, an owned sequence…), each named with its kind, for
    /// example `view users_active`. Checked before anything is created. The
    /// default finds none.
    fn rebuild_blockers(&mut self, _table: &str) -> Result<Vec<String>, SqlError> {
        Ok(Vec::new())
    }

    /// For a rebuild ([`crate::rebuild`]): drop `t.shadow` if a failed
    /// rebuild left it, create it empty with `t.table`'s columns, keys and
    /// indexes, and delete any guard lanes recorded under its name. The
    /// default refuses: the backend does not support rebuilds.
    fn create_shadow_table(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        Err(rebuild_unsupported(&t.table))
    }

    /// The [`GuardFingerprint`] of `tables`' guard lanes, locking them
    /// (`FOR UPDATE`) when `lock` is set.
    fn guard_fingerprint(
        &mut self,
        tables: &[String],
        _lock: bool,
    ) -> Result<GuardFingerprint, SqlError> {
        Err(rebuild_unsupported(&tables.join(", ")))
    }

    /// Lock `tables` against every other writer until this transaction ends.
    /// The default does nothing, for a backend whose writers already
    /// serialize on the whole database (SQLite).
    fn lock_tables(&mut self, _tables: &[String]) -> Result<(), SqlError> {
        Ok(())
    }

    /// Replace `t.table` with `t.shadow`: its guard lanes by the shadow's
    /// (renamed to `t.table`), then the table itself (dropped, and the
    /// shadow renamed in its place).
    fn swap_in_shadow(&mut self, t: &ShadowTable) -> Result<(), SqlError> {
        Err(rebuild_unsupported(&t.table))
    }
}

fn rebuild_unsupported(tables: &str) -> SqlError {
    SqlError::ExecutionFailed(format!(
        "this SQL backend cannot rebuild {tables} into a shadow table"
    ))
}

/// A table a rebuild replaces, and the shadow table it builds the new
/// content in (see [`crate::rebuild`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShadowTable {
    /// The table being rebuilt.
    pub table: String,
    /// The shadow table its new content is built in.
    pub shadow: String,
}

/// What a rebuild checks is unchanged before it swaps the shadow tables in:
/// how many guard lanes the rebuilt tables have, and the sum of their
/// sequences. Every write a projection makes adds a lane or raises a lane's
/// sequence, so any writer that projected into these tables during the
/// rebuild changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct GuardFingerprint {
    /// How many guard lanes the tables have.
    pub lanes: i64,
    /// The sum of those lanes' last sequences.
    pub sequence_sum: i128,
}

/// Start a rebuild of `tables` in `txn`: refuse if any table has a
/// [`SqlTxn::rebuild_blockers`] (before anything is created), else create
/// every shadow table, take the target tables' [`GuardFingerprint`], and
/// commit.
pub fn start_shadow_rebuild<T: SqlTxn>(
    mut txn: T,
    tables: &[ShadowTable],
) -> Result<GuardFingerprint, SqlError> {
    let mut blockers = Vec::new();
    for t in tables {
        for object in txn.rebuild_blockers(&t.table)? {
            blockers.push(format!("{}: {object}", t.table));
        }
    }
    if !blockers.is_empty() {
        return Err(SqlError::RebuildRefused(format!(
            "cannot rebuild into shadow tables, the swap would fail or drop these: {}. Remove \
             them, or rebuild another way",
            blockers.join("; ")
        )));
    }
    for t in tables {
        txn.create_shadow_table(t)?;
    }
    let names: Vec<String> = tables.iter().map(|t| t.table.clone()).collect();
    let before = txn.guard_fingerprint(&names, false)?;
    txn.commit()?;
    Ok(before)
}

/// Finish a rebuild in one transaction: lock the target tables, check that
/// their guard lanes are as `before` found them, swap every shadow table in,
/// and commit. A changed fingerprint means another writer projected into the
/// tables during the rebuild; the swap is refused and nothing changes.
pub fn swap_shadow_rebuild<T: SqlTxn>(
    mut txn: T,
    tables: &[ShadowTable],
    before: GuardFingerprint,
) -> Result<(), SqlError> {
    let names: Vec<String> = tables.iter().map(|t| t.table.clone()).collect();
    txn.lock_tables(&names)?;
    let now = txn.guard_fingerprint(&names, true)?;
    if now != before {
        return Err(SqlError::RebuildRefused(format!(
            "another writer projected into {} during the rebuild ({} guard lanes before, {} \
             now); the rebuilt tables were not swapped in. Stop every other writer to these \
             tables and run the rebuild again",
            names.join(", "),
            before.lanes,
            now.lanes
        )));
    }
    for t in tables {
        txn.swap_in_shadow(t)?;
    }
    txn.commit()
}

/// What [`project`] resolved to — the adapter maps this onto an `AdapterResult`
/// with the version metadata it already holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SqlOutcome {
    /// The row was inserted.
    Created,
    /// An existing row was overwritten.
    Updated,
    /// The row was removed and its tombstone recorded.
    Deleted,
    /// Nothing was written, for this reason.
    Skipped(crate::adapter::SkipReason),
}

/// Everything [`project`] needs from the runtime builder — the neutral write
/// plus the resolved identity and the mapping's gating fields.
#[non_exhaustive]
pub struct SqlPlan {
    /// The target table.
    pub table: String,
    /// The entity's key: its primary-key values, encoded as one string.
    pub entity_key: String,
    /// The primary-key values, paired with `primary_key_columns`.
    pub key_values: Vec<Value>,
    /// The primary-key columns, in the mapping's order.
    pub primary_key_columns: Vec<String>,
    /// The mapping's `on_existing`.
    pub on_existing: OnExisting,
    /// The mapping's operation.
    pub operation: Operation,
    /// Whether a delete is permanent.
    pub permanent: bool,
    /// The facet this write owns; `""` for the default lane.
    pub facet: String,
    /// The row write itself.
    pub write: SqlWrite,
}

/// Refuse table and column names that are not plain SQL identifiers
/// (`[A-Za-z_][A-Za-z0-9_]*`; a table may be schema-qualified, `schema.table`):
/// they come from mappings and are written into statements as they are. A
/// SQL adapter calls this from its `StorageAdapter::prepare`.
pub fn check_identifiers(builder: &SqlRuntimeBuilder) -> Result<(), SqlError> {
    fn plain(s: &str) -> bool {
        let mut chars = s.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    }
    let mut bad = Vec::new();
    let mut reserved = Vec::new();
    for (event, m) in builder.mappings() {
        let table_ok = match m.table.split_once('.') {
            Some((schema, table)) => plain(schema) && plain(table),
            None => plain(&m.table),
        };
        if !table_ok {
            bad.push(format!("{event}: table {:?}", m.table));
        }
        // Not the shadow suffix: a rebuild's own mappings target the shadows
        // (see `reserved::sql_own_table`).
        if let Some(why) = crate::adapter::reserved::sql_own_table(&m.table) {
            reserved.push(format!("{event}: table {:?} ({why})", m.table));
        }
        for column in m.columns.keys().chain(m.primary_key.iter()) {
            if !plain(column) {
                bad.push(format!("{event}: column {column:?}"));
            }
        }
    }
    if !reserved.is_empty() {
        reserved.sort();
        return Err(SqlError::BuildFailed(format!(
            "SQL mappings name tables Kulyrax keeps for itself: {}",
            reserved.join(", ")
        )));
    }
    if bad.is_empty() {
        return Ok(());
    }
    bad.sort();
    bad.dedup();
    Err(SqlError::BuildFailed(format!(
        "SQL mappings name tables or columns that are not plain identifiers \
         (letters, digits and `_`, not starting with a digit; a table may be \
         `schema.table`): {}",
        bad.join(", ")
    )))
}

/// Create the guard table in `txn`, a transaction of its own, and commit it.
///
/// A SQL adapter calls this from its `StorageAdapter::prepare`, never inside
/// an event's transaction: on MySQL, any DDL commits the open transaction
/// implicitly, even `CREATE TABLE IF NOT EXISTS` on a table that exists, and
/// every later statement then autocommits on its own — the guard read, target
/// write and guard write would stop being atomic.
pub fn ensure_schema<T: SqlTxn>(mut txn: T) -> Result<(), SqlError> {
    timed(Stage::Schema, || {
        txn.ensure_format_marker()?;
        // A kill here: the marker is written (committed on MySQL, whose DDL
        // commits; rolled back on SQLite and Postgres) and the 0.12 rename in
        // `ensure_guard_table` has not run. The kill tests start again here.
        crate::crash::crash_point("format-marker-written");
        txn.ensure_guard_table()?;
        txn.commit()
    })
}

/// Guard lanes already read or written in an open batch transaction, so
/// `decide()` reads each lane from the store at most once per batch and later
/// events for an entity see what earlier ones wrote. Keyed by
/// `(table, entity_key)`, then facet; `None` means no guard row.
#[derive(Debug, Default)]
pub struct GuardCache {
    entities: HashMap<(String, String), HashMap<String, Option<GuardState>>>,
}

impl GuardCache {
    fn get(&self, table: &str, entity_key: &str, facet: &str) -> Option<Option<GuardState>> {
        self.entities
            .get(&(table.to_string(), entity_key.to_string()))
            .and_then(|lanes| lanes.get(facet).copied())
    }

    fn set(&mut self, table: &str, entity_key: &str, facet: &str, state: Option<GuardState>) {
        self.entities
            .entry((table.to_string(), entity_key.to_string()))
            .or_default()
            .insert(facet.to_string(), state);
    }

    /// Apply [`SqlTxn::cascade_facets`] to the cached named-facet lanes of
    /// this entity, as its `UPDATE` does to the stored ones: existing lanes
    /// change, absent ones stay absent, and lanes not cached are read from
    /// the store (which has the update) when needed.
    fn cascade_facets(
        &mut self,
        table: &str,
        entity_key: &str,
        deleted: bool,
        permanent: bool,
        seq: u64,
    ) {
        let Some(lanes) = self
            .entities
            .get_mut(&(table.to_string(), entity_key.to_string()))
        else {
            return;
        };
        for (_, state) in lanes.iter_mut().filter(|(facet, _)| !facet.is_empty()) {
            if let Some(s) = state {
                if deleted {
                    *s = GuardState {
                        last_sequence: seq,
                        deleted: true,
                        permanent,
                    };
                } else {
                    s.deleted = false;
                    s.permanent = false;
                }
            }
        }
    }
}

/// Most entities a [`KnownGuards`] tracks per table before it stops trusting
/// the table to be fresh and reads every lane again (~24 bytes each).
pub const KNOWN_GUARDS_CAP: usize = 5_000_000;

/// Which entities can have guard lanes, per target table, so a rebuild into
/// an empty projection does not look up guards that cannot exist.
///
/// The first time an adapter sees a table, [`prefetch_guards`] asks the store
/// whether it has any guard rows ([`SqlTxn::has_guard_rows`]). If not, the
/// table is *fresh*: from then on a lane can only exist for an entity this
/// adapter wrote, so every write path calls [`KnownGuards::note`] first, and
/// `prefetch_guards` reads only lanes of noted entities; the rest are absent
/// without a lookup. Entities are kept as 64-bit hashes: a collision only
/// costs an unneeded read, never a missed lane. Past [`KNOWN_GUARDS_CAP`]
/// entities, or for a table that had guard rows, every lane is read.
///
/// Assumes one writer per projection: a second writer adding guard rows to a
/// fresh table would not be seen.
#[derive(Debug, Default)]
pub struct KnownGuards {
    tables: HashMap<String, Option<std::collections::HashSet<u64>>>,
}

impl KnownGuards {
    /// `entity_key` of `table` may be written from now on.
    pub fn note(&mut self, table: &str, entity_key: &str) {
        let Some(Some(keys)) = self.tables.get_mut(table) else {
            return;
        };
        keys.insert(key_hash(entity_key));
        if keys.len() > KNOWN_GUARDS_CAP {
            self.tables.insert(table.to_string(), None);
        }
    }

    /// `false` only when `table` is fresh and `entity_key` was never noted.
    fn may_have_lanes(&self, table: &str, entity_key: &str) -> bool {
        match self.tables.get(table) {
            Some(Some(keys)) => keys.contains(&key_hash(entity_key)),
            _ => true,
        }
    }
}

fn key_hash(entity_key: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    entity_key.hash(&mut h);
    h.finish()
}

/// Load every guard lane `plans` will read into `cache`, one
/// [`SqlTxn::read_guard_lanes`] call per table, locked (`FOR UPDATE` where the
/// backend supports it). A named facet also needs its entity's default lane.
/// Tables and lanes go in sorted order, so concurrent writers lock rows in
/// the same order. Lanes `known` rules out are cached as absent without a
/// read; every entity in `plans` is then noted in `known`, since the batch
/// may write it.
pub fn prefetch_guards<'p, T: SqlTxn>(
    txn: &mut T,
    plans: impl IntoIterator<Item = &'p SqlPlan>,
    cache: &mut GuardCache,
    known: &mut KnownGuards,
) -> Result<(), SqlError> {
    let mut by_table: BTreeMap<&str, BTreeSet<(&str, &str)>> = BTreeMap::new();
    for plan in plans {
        let lanes = by_table.entry(plan.table.as_str()).or_default();
        lanes.insert((plan.entity_key.as_str(), plan.facet.as_str()));
        if !plan.facet.is_empty() {
            lanes.insert((plan.entity_key.as_str(), ""));
        }
    }
    for (table, lanes) in by_table {
        if !known.tables.contains_key(table) {
            let fresh = !timed(Stage::Read, || txn.has_guard_rows(table))?;
            known
                .tables
                .insert(table.to_string(), fresh.then(Default::default));
        }
        let batch_keys: BTreeSet<&str> = lanes.iter().map(|(key, _)| *key).collect();
        let mut to_read: Vec<(String, String)> = Vec::new();
        for (key, facet) in lanes {
            if cache.get(table, key, facet).is_some() {
                continue;
            }
            if known.may_have_lanes(table, key) {
                to_read.push((key.to_string(), facet.to_string()));
            } else {
                cache.set(table, key, facet, None);
            }
        }
        let lanes = to_read;
        // After the check above (so this batch's new entities read as
        // absent) and before any write.
        for key in batch_keys {
            known.note(table, key);
        }
        if lanes.is_empty() {
            continue;
        }
        let states = timed(Stage::Read, || txn.read_guard_lanes(table, &lanes, true))?;
        if states.len() != lanes.len() {
            return Err(SqlError::ExecutionFailed(format!(
                "read_guard_lanes returned {} states for {} lanes",
                states.len(),
                lanes.len()
            )));
        }
        for ((key, facet), state) in lanes.iter().zip(states) {
            cache.set(table, key, facet, state);
        }
    }
    Ok(())
}

/// One lane, from `cache` if it holds it, else from the store (then cached).
fn read_lane<T: SqlTxn>(
    txn: &mut T,
    cache: &mut GuardCache,
    table: &str,
    entity_key: &str,
    facet: &str,
) -> Result<Option<GuardState>, SqlError> {
    if let Some(state) = cache.get(table, entity_key, facet) {
        return Ok(state);
    }
    let state = timed(Stage::Read, || {
        txn.read_guard_lane(table, entity_key, facet, true)
    })?;
    cache.set(table, entity_key, facet, state);
    Ok(state)
}

/// The Phase 11–15 SQL write path, once, over any [`SqlTxn`], committing the
/// transaction on success: one event, one transaction. The adapter must have
/// been prepared (see [`ensure_schema`] and [`crate::adapter::Prepared`]).
pub fn project<T: SqlTxn>(
    mut txn: T,
    plan: &SqlPlan,
    event: &Event,
) -> Result<SqlOutcome, SqlError> {
    let outcome = project_in(&mut txn, plan, event, &mut GuardCache::default())?;
    timed(Stage::Commit, || txn.commit())?;
    Ok(outcome)
}

/// [`project`] without the commit, for an event inside a batch transaction:
/// guard lanes come from `cache` when it has them, and every guard write
/// updates it. The caller commits (or rolls back) the whole batch.
pub fn project_in<T: SqlTxn>(
    txn: &mut T,
    plan: &SqlPlan,
    event: &Event,
    cache: &mut GuardCache,
) -> Result<SqlOutcome, SqlError> {
    let is_named_facet = !plan.facet.is_empty();

    // Phase 15.3: a named facet can only touch a row the default facet created
    // and has not tombstoned.
    if is_named_facet {
        let default_state = read_lane(txn, cache, &plan.table, &plan.entity_key, "")?;
        let present = matches!(default_state, Some(s) if !s.deleted);
        if !present {
            return Ok(SqlOutcome::Skipped(SkipReason::EntityAbsent));
        }
    }

    // Phase 12.2 / 13.1 / 15.2: read this lane, decide, write — all in the txn.
    let stored = read_lane(txn, cache, &plan.table, &plan.entity_key, &plan.facet)?;
    let effective_mode = if is_named_facet {
        OnExisting::Replace
    } else {
        plan.on_existing
    };
    let decision = decide(plan.operation, effective_mode, stored, event.sequence);
    let was_tombstoned_default = !is_named_facet && matches!(stored, Some(s) if s.deleted);

    let outcome = match decision {
        WriteDecision::SkipIdempotent => {
            return Ok(SqlOutcome::Skipped(SkipReason::AlreadyProjected));
        }
        WriteDecision::SkipStale => return Ok(SqlOutcome::Skipped(SkipReason::StaleSequence)),
        WriteDecision::SkipTombstoned => return Ok(SqlOutcome::Skipped(SkipReason::Tombstoned)),
        WriteDecision::SkipAlreadyDeleted => {
            // Phase 13.2: still bump last_sequence so a later resurrection
            // compares against the highest delete sequence seen.
            timed(Stage::Write, || {
                txn.bump_guard_lane(
                    &plan.table,
                    &plan.entity_key,
                    &plan.facet,
                    event.sequence,
                    &event.event_id,
                )
            })?;
            if let Some(state) = stored {
                cache.set(
                    &plan.table,
                    &plan.entity_key,
                    &plan.facet,
                    Some(GuardState {
                        last_sequence: event.sequence,
                        ..state
                    }),
                );
            }
            return Ok(SqlOutcome::Skipped(SkipReason::AlreadyDeleted));
        }
        WriteDecision::Insert => SqlOutcome::Created,
        WriteDecision::Update => SqlOutcome::Updated,
        WriteDecision::Delete => SqlOutcome::Deleted,
    };

    let (deleted, row_permanent) = if decision == WriteDecision::Delete {
        (true, plan.permanent)
    } else {
        (false, false)
    };
    // Phase 15.3: a default-facet delete cascades its tombstone to every named
    // facet; a resurrection clears them.
    let cascade = !is_named_facet
        && (decision == WriteDecision::Delete
            || (was_tombstoned_default && decision == WriteDecision::Insert));

    // The target write and its guard row, timed as one stage.
    timed(Stage::Write, || -> Result<(), SqlError> {
        if decision == WriteDecision::Delete {
            txn.delete_row(&plan.table, &plan.primary_key_columns, &plan.key_values)?;
        } else {
            txn.execute_write(&plan.write)?;
        }

        txn.upsert_guard_row(&GuardRow {
            table: plan.table.clone(),
            entity_key: plan.entity_key.clone(),
            facet: plan.facet.clone(),
            last_sequence: event.sequence,
            last_event_id: event.event_id.clone(),
            deleted,
            permanent: row_permanent,
        })?;

        if cascade && decision == WriteDecision::Delete {
            txn.cascade_facets(
                &plan.table,
                &plan.entity_key,
                true,
                plan.permanent,
                event.sequence,
                &event.event_id,
            )?;
        } else if cascade {
            txn.cascade_facets(&plan.table, &plan.entity_key, false, false, 0, "")?;
        }
        Ok(())
    })?;

    cache.set(
        &plan.table,
        &plan.entity_key,
        &plan.facet,
        Some(GuardState {
            last_sequence: event.sequence,
            deleted,
            permanent: row_permanent,
        }),
    );
    if cascade {
        cache.cascade_facets(
            &plan.table,
            &plan.entity_key,
            deleted,
            row_permanent,
            event.sequence,
        );
    }

    Ok(outcome)
}

/// An event's [`SqlPlan`] and its observed / target schema versions.
#[non_exhaustive]
pub struct PlannedEvent {
    /// The write to make.
    pub plan: SqlPlan,
    /// The payload version the event arrived with.
    pub source_version: u32,
    /// The mapping's version, which the payload was upcast to.
    pub projected_version: u32,
}

/// Build `event`'s plan, the step every SQL adapter's `handle` starts with.
/// `Err` is the finished result to return instead: a skip or failure for a
/// version with no upcaster chain (per `policy`), or a failure to build.
pub fn plan_event(
    adapter_id: &str,
    builder: &SqlRuntimeBuilder,
    upcasters: &UpcasterRegistry,
    policy: MigrationPolicy,
    event: &Event,
) -> Result<PlannedEvent, AdapterResult> {
    let projection = match builder.build(event, upcasters) {
        Ok(p) => p,
        Err(SqlError::UnsupportedVersion {
            from_version,
            to_version,
            reason,
            ..
        }) => {
            return Err(match policy {
                MigrationPolicy::Strict => AdapterResult::unsupported_version(
                    adapter_id.to_string(),
                    StorageKind::Sql,
                    reason,
                    from_version,
                    to_version,
                ),
                MigrationPolicy::IgnoreUnmatched => AdapterResult::skipped_versioned(
                    adapter_id.to_string(),
                    StorageKind::Sql,
                    SkipReason::UnsupportedVersion,
                    from_version,
                    to_version,
                ),
            });
        }
        Err(e) => {
            return Err(AdapterResult::failure(
                adapter_id.to_string(),
                StorageKind::Sql,
                AdapterError::WriteFailed(e.to_string()),
            ));
        }
    };
    Ok(PlannedEvent {
        source_version: projection.source_version,
        projected_version: projection.projected_version,
        plan: SqlPlan {
            table: projection.table,
            entity_key: projection.entity_key,
            key_values: projection.key_values,
            primary_key_columns: projection.primary_key_columns,
            on_existing: projection.on_existing,
            operation: projection.operation,
            permanent: projection.permanent,
            facet: projection.facet,
            write: projection.write,
        },
    })
}

/// How a primary-key column's values are made canonical in the entity key,
/// so that two spellings of one key are one guard lane, as they are one row.
/// A backend that knows a key column's type says so
/// ([`SqlPlan::canonicalize_key`]); otherwise keys compare as sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyType {
    /// The value as the event sent it.
    AsSent,
    /// A UUID: any form Postgres's `uuid` input accepts (any case, braces,
    /// hyphens after any group of four digits or none) becomes the lower-case
    /// hyphenated form; anything else is refused.
    Uuid,
    /// An integer column: an integer, an integral float (`7.0`) or a string
    /// of digits with an optional sign (`"007"`, `"+7"`) becomes the JSON
    /// integer (`7`). Any other value is left as sent, for the store to
    /// judge.
    Integer,
}

impl KeyType {
    /// `v` in canonical form for this type. `Err` (a reason) only for a
    /// [`KeyType::Uuid`] value that is not a UUID.
    pub fn canonical(self, v: &Value) -> Result<Value, String> {
        match self {
            KeyType::AsSent => Ok(v.clone()),
            KeyType::Uuid => v
                .as_str()
                .and_then(canonical_uuid)
                .map(Value::String)
                .ok_or_else(|| format!("expected a UUID, got {v}")),
            KeyType::Integer => Ok(canonical_integer(v).map_or_else(|| v.clone(), Value::from)),
        }
    }
}

/// The lower-case hyphenated form of a UUID string Postgres's `uuid` input
/// accepts: 32 hex digits, optionally in braces, with a hyphen allowed after
/// any group of four digits (never two in a row, never first or last).
pub fn canonical_uuid(s: &str) -> Option<String> {
    let inner = match s.strip_prefix('{') {
        Some(rest) => rest.strip_suffix('}')?,
        None => s,
    };
    let mut hex = String::with_capacity(32);
    let mut after_hyphen = false;
    for c in inner.chars() {
        if c == '-' {
            if hex.is_empty() || !hex.len().is_multiple_of(4) || after_hyphen || hex.len() == 32 {
                return None;
            }
            after_hyphen = true;
        } else if c.is_ascii_hexdigit() && hex.len() < 32 {
            hex.push(c.to_ascii_lowercase());
            after_hyphen = false;
        } else {
            return None;
        }
    }
    if hex.len() != 32 || after_hyphen {
        return None;
    }
    Some(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}

fn canonical_integer(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().or_else(|| {
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && *f >= i64::MIN as f64 && *f < i64::MAX as f64)
                .map(|f| f as i64)
        }),
        Value::String(s) => {
            let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            s.strip_prefix('+').unwrap_or(s).parse::<i64>().ok()
        }
        _ => None,
    }
}

impl SqlPlan {
    /// Make the entity key canonical: each primary-key value through its
    /// column's [`KeyType`] (`types` pairs with `primary_key_columns`), and
    /// the key encoded again. The row write keeps the values as sent; the
    /// store reads them into the same row. A value that cannot be made
    /// canonical fails the event, naming the column.
    pub fn canonicalize_key(&mut self, types: &[KeyType]) -> Result<(), SqlError> {
        if types.iter().all(|t| *t == KeyType::AsSent) {
            return Ok(());
        }
        let values = self
            .key_values
            .iter()
            .zip(&self.primary_key_columns)
            .zip(types.iter().chain(std::iter::repeat(&KeyType::AsSent)))
            .map(|((v, col), t)| {
                t.canonical(v).map_err(|why| {
                    SqlError::BuildFailed(format!("key column '{col}' of '{}': {why}", self.table))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.entity_key = super::runtime::encode_entity_key(&values)?;
        Ok(())
    }
}

/// Whether `entity_key`, as stored in a guard lane, is canonical for these
/// key types: every value already in its canonical form. A key that does
/// not decode, has the wrong arity or holds a value that cannot be made
/// canonical is not.
pub fn is_canonical_key(entity_key: &str, types: &[KeyType]) -> bool {
    let Ok(Value::Array(values)) = serde_json::from_str::<Value>(entity_key) else {
        return false;
    };
    values.len() == types.len()
        && values
            .iter()
            .zip(types)
            .all(|(v, t)| t.canonical(v).is_ok_and(|c| c == *v))
}

/// Each mapped table once, with its primary-key columns, sorted by table:
/// what a backend checks at start ([`is_canonical_key`]).
pub fn mapped_keys(builder: &SqlRuntimeBuilder) -> Vec<(String, Vec<String>)> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in builder.mappings().values() {
        out.entry(m.table.clone())
            .or_insert_with(|| m.primary_key.iter().cloned().collect());
    }
    out.into_iter().collect()
}

/// A regular expression (POSIX ERE, for Postgres `~` and MySQL `REGEXP`)
/// that every stored key [`is_canonical_key`] accepts for `types` matches,
/// with one exception: an [`KeyType::Integer`] value that is not an integer
/// (left as sent) does not match. So a key that does not match is only a
/// candidate, checked with [`is_canonical_key`]; a key that matches is
/// canonical. Lets a backend find candidates without reading every key.
pub fn strict_key_pattern(types: &[KeyType]) -> String {
    const JSON_SCALAR: &str =
        r#"("([^"\\]|\\.)*"|-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?|true|false|null)"#;
    const UUID: &str = r#""[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}""#;
    const INTEGER: &str = "-?(0|[1-9][0-9]*)";
    let parts: Vec<&str> = types
        .iter()
        .map(|t| match t {
            KeyType::Uuid => UUID,
            KeyType::Integer => INTEGER,
            KeyType::AsSent => JSON_SCALAR,
        })
        .collect();
    format!(r"^\[{}\]$", parts.join(","))
}

/// `entity_key` with every value in canonical form for `types`, encoded
/// again; `None` when it does not decode, has the wrong arity, or holds a
/// value that cannot be made canonical (a uuid key that is not a UUID).
pub fn canonical_key(entity_key: &str, types: &[KeyType]) -> Option<String> {
    let Ok(Value::Array(values)) = serde_json::from_str::<Value>(entity_key) else {
        return None;
    };
    if values.len() != types.len() {
        return None;
    }
    let canonical = values
        .iter()
        .zip(types)
        .map(|(v, t)| t.canonical(v).ok())
        .collect::<Option<Vec<_>>>()?;
    super::runtime::encode_entity_key(&canonical).ok()
}

/// How a table's guard lanes written as sent (before keys were canonical)
/// become canonical: each `(old key, new key)`, or, when that would merge
/// lanes, every collision, for the refusal.
///
/// `non_canonical` is every lane `(key, facet)` whose key is not canonical;
/// `existing` is every lane already stored under one of their canonical
/// keys. A collision is two lanes that would end up at one `(key, facet)`:
/// a non-canonical lane whose canonical lane exists, or two non-canonical
/// lanes with one canonical key and facet. Merging them would keep one
/// lane's sequence and lose the other's, so the table must be rebuilt. A key
/// that cannot be made canonical is refused the same way.
pub fn rekey_plan(
    non_canonical: &[(String, String)],
    existing: &BTreeSet<(String, String)>,
    types: &[KeyType],
) -> Result<Vec<(String, String)>, Vec<String>> {
    let mut claimed: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut collisions = Vec::new();
    let mut moves: BTreeSet<(String, String)> = BTreeSet::new();
    for (old, facet) in non_canonical {
        let Some(new) = canonical_key(old, types) else {
            collisions.push(format!("{old} cannot be made canonical"));
            continue;
        };
        let lane = (new.clone(), facet.clone());
        let facet_note = if facet.is_empty() {
            String::new()
        } else {
            format!(" (facet {facet})")
        };
        if existing.contains(&lane) {
            collisions.push(format!("{old} and {new}{facet_note}"));
        } else if let Some(other) = claimed.get(&lane) {
            collisions.push(format!("{other} and {old}, both {new}{facet_note}"));
        } else {
            claimed.insert(lane, old.clone());
            moves.insert((old.clone(), new));
        }
    }
    if collisions.is_empty() {
        Ok(moves.into_iter().collect())
    } else {
        collisions.sort();
        collisions.dedup();
        Err(collisions)
    }
}

/// The start-up refusal (exit 4) for a table whose lanes written as sent
/// cannot be re-keyed in place ([`rekey_plan`]'s collisions): two spellings
/// of one key hold two lanes, and which one is right only a rebuild from the
/// history can tell. `repair` says what to run.
pub fn colliding_lanes(store: &str, table: &str, collisions: &[String], repair: &str) -> SqlError {
    SqlError::Format(crate::format::FormatError::new(
        store,
        crate::format::FormatProblem::Unrecognized(format!(
            "table {table}: its guard lanes hold keys as an earlier version wrote them, and some \
             are one key in canonical form: {}. {repair}",
            collisions.join("; ")
        )),
    ))
}

/// The adapter result for a [`project`] / [`project_in`] outcome.
pub fn outcome_result(
    adapter_id: &str,
    planned: &PlannedEvent,
    outcome: Result<SqlOutcome, SqlError>,
) -> AdapterResult {
    let (id, kind) = (adapter_id.to_string(), StorageKind::Sql);
    let (sv, pv) = (planned.source_version, planned.projected_version);
    match outcome {
        Ok(SqlOutcome::Created) => AdapterResult::created_versioned(id, kind, sv, pv),
        Ok(SqlOutcome::Updated) => AdapterResult::updated_versioned(id, kind, sv, pv),
        Ok(SqlOutcome::Deleted) => AdapterResult::deleted_versioned(id, kind, sv, pv),
        Ok(SqlOutcome::Skipped(reason)) => {
            AdapterResult::skipped_versioned(id, kind, reason, sv, pv)
        }
        Err(e) => AdapterResult::failure(id, kind, AdapterError::WriteFailed(e.to_string())),
    }
}

// ---------------------------------------------------------------------------
// Shared bind helper
// ---------------------------------------------------------------------------

/// Canonical text form of a JSON scalar for a text-affinity bind (SQLite, and
/// the fallback for a typed column in an external SQL backend). `pub` (not
/// `pub(crate)`) so a backend crate outside `kulyrax-core` — e.g.
/// `kulyrax-adapter-postgres`/`-mysql` — can reuse it for its own text-column
/// binding fallback, the same way the in-tree SQLite adapter does.
pub fn scalar_to_string(v: &Value) -> String {
    crate::adapter::json_scalar_to_string(v)
}

impl GuardFingerprint {
    /// The guard table's lane count and sequence sum, as a backend computes
    /// them. `GuardFingerprint` is `#[non_exhaustive]`; build it with this.
    pub fn new(lanes: i64, sequence_sum: i128) -> Self {
        Self {
            lanes,
            sequence_sum,
        }
    }
}

impl ShadowTable {
    /// `table` and the shadow table a rebuild writes before the swap.
    /// `ShadowTable` is `#[non_exhaustive]`; build it with this.
    pub fn new(table: impl Into<String>, shadow: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            shadow: shadow.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(conflict: &[&str], set: &[&str]) -> SqlWrite {
        SqlWrite {
            table: "users".into(),
            columns: vec!["email".into(), "id".into()],
            values: vec![Value::String("a@b.com".into()), Value::String("u1".into())],
            conflict_target: conflict.iter().map(|s| s.to_string()).collect(),
            set_columns: set.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn plain_insert_renders_without_on_conflict() {
        let w = write(&[], &[]);
        assert_eq!(
            w.render(Placeholders::Question),
            "INSERT INTO users (email, id) VALUES (?1, ?2)"
        );
        assert_eq!(
            w.render(Placeholders::Dollar),
            "INSERT INTO users (email, id) VALUES ($1, $2)"
        );
    }

    #[test]
    fn upsert_renders_identically_apart_from_placeholders() {
        let w = write(&["id"], &["email", "id"]);
        assert_eq!(
            w.render(Placeholders::Question),
            "INSERT INTO users (email, id) VALUES (?1, ?2) ON CONFLICT (id) DO UPDATE SET email = excluded.email, id = excluded.id"
        );
        assert_eq!(
            w.render(Placeholders::Dollar),
            "INSERT INTO users (email, id) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET email = excluded.email, id = excluded.id"
        );
    }

    /// Postgres: a cast column's placeholder carries `::<type>`; the others,
    /// and the `ON CONFLICT` clause, are unchanged.
    #[test]
    fn casts_go_on_the_placeholders_they_name() {
        let w = write(&["id"], &["email", "id"]);
        assert_eq!(
            w.render_with_casts(Placeholders::Dollar, |c| (c == "id")
                .then(|| "uuid".to_string())),
            "INSERT INTO users (email, id) VALUES ($1, $2::uuid) ON CONFLICT (id) DO UPDATE SET email = excluded.email, id = excluded.id"
        );
    }

    #[test]
    fn uuids_take_their_canonical_form_as_postgres_reads_them() {
        let want = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        for form in [
            want,
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
            "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}",
        ] {
            assert_eq!(canonical_uuid(form).as_deref(), Some(want), "{form}");
        }
        for bad in [
            "",
            "not-a-uuid",
            "urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
            "-a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11-",
            "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eeb-c99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ] {
            assert_eq!(canonical_uuid(bad), None, "{bad}");
        }
    }

    #[test]
    fn integers_take_their_canonical_form() {
        use serde_json::json;
        for (v, want) in [
            (json!(7), json!(7)),
            (json!("7"), json!(7)),
            (json!("007"), json!(7)),
            (json!("+7"), json!(7)),
            (json!("-7"), json!(-7)),
            (json!(7.0), json!(7)),
            // Not integers: left as sent, for the store to judge.
            (json!(7.5), json!(7.5)),
            (json!("seven"), json!("seven")),
            (json!(" 7"), json!(" 7")),
            (json!(true), json!(true)),
        ] {
            assert_eq!(KeyType::Integer.canonical(&v), Ok(want.clone()), "{v}");
        }
        assert_eq!(KeyType::AsSent.canonical(&json!("007")), Ok(json!("007")));
        assert!(KeyType::Uuid.canonical(&json!("nope")).is_err());
    }

    #[test]
    fn stored_keys_are_checked_against_their_types() {
        use KeyType::{AsSent, Integer, Uuid};
        let uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        assert!(is_canonical_key(&format!("[\"{uuid}\"]"), &[Uuid]));
        assert!(!is_canonical_key(
            &format!("[\"{}\"]", uuid.to_uppercase()),
            &[Uuid]
        ));
        assert!(is_canonical_key("[7]", &[Integer]));
        assert!(!is_canonical_key("[\"7\"]", &[Integer]));
        assert!(is_canonical_key("[\"A\",7]", &[AsSent, Integer]));
        assert!(!is_canonical_key("[7]", &[AsSent, Integer]), "arity");
        assert!(!is_canonical_key("not json", &[Integer]));
    }

    #[test]
    fn lanes_rekey_unless_two_become_one() {
        use KeyType::Integer;
        let lanes = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter()
                .map(|(k, f)| (k.to_string(), f.to_string()))
                .collect()
        };
        assert_eq!(
            canonical_key("[\"007\"]", &[Integer]).as_deref(),
            Some("[7]")
        );
        assert_eq!(canonical_key("[1,2]", &[Integer]), None, "arity");

        // No collision: each moves; one key's facets move together.
        let moves = rekey_plan(
            &lanes(&[("[\"7\"]", ""), ("[\"7\"]", "price"), ("[\"8\"]", "")]),
            &BTreeSet::from([("[9]".to_string(), String::new())]),
            &[Integer],
        );
        assert_eq!(
            moves,
            Ok(vec![
                ("[\"7\"]".to_string(), "[7]".to_string()),
                ("[\"8\"]".to_string(), "[8]".to_string()),
            ])
        );

        // The canonical lane exists already.
        let err = rekey_plan(
            &lanes(&[("[\"7\"]", "")]),
            &BTreeSet::from([("[7]".to_string(), String::new())]),
            &[Integer],
        )
        .unwrap_err();
        assert_eq!(err, ["[\"7\"] and [7]"]);

        // Two spellings, one canonical lane; another facet does not collide.
        let err = rekey_plan(
            &lanes(&[("[\"7\"]", ""), ("[\"007\"]", ""), ("[\"8\"]", "a")]),
            &BTreeSet::from([("[8]".to_string(), "b".to_string())]),
            &[Integer],
        )
        .unwrap_err();
        assert_eq!(err, ["[\"7\"] and [\"007\"], both [7]"]);

        // A uuid key that is not a UUID cannot be re-keyed.
        let err = rekey_plan(
            &lanes(&[("[\"nope\"]", "")]),
            &BTreeSet::new(),
            &[KeyType::Uuid],
        )
        .unwrap_err();
        assert_eq!(err, ["[\"nope\"] cannot be made canonical"]);
    }

    /// The pattern matches every canonical key of these shapes, and not the
    /// non-canonical spellings (checked here as a plain regex would: by the
    /// pieces it is built from).
    #[test]
    fn the_strict_pattern_is_built_per_type() {
        use KeyType::{AsSent, Integer, Uuid};
        assert_eq!(strict_key_pattern(&[Integer]), r"^\[-?(0|[1-9][0-9]*)\]$");
        let p = strict_key_pattern(&[Uuid, AsSent]);
        assert!(p.starts_with(r#"^\[""#) && p.ends_with(r"\]$"), "{p}");
        assert!(p.contains("[0-9a-f]{8}-[0-9a-f]{4}"), "{p}");
    }

    #[test]
    fn facet_upsert_sets_only_non_key_columns() {
        let w = write(&["id"], &["email"]);
        assert_eq!(
            w.render(Placeholders::Dollar),
            "INSERT INTO users (email, id) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET email = excluded.email"
        );
    }

    #[test]
    fn composite_conflict_target() {
        let w = write(&["post_id", "tag_id"], &["note"]);
        assert!(
            w.render(Placeholders::Question)
                .contains("ON CONFLICT (post_id, tag_id) DO UPDATE SET note = excluded.note")
        );
    }
}
