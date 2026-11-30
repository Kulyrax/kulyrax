//! Keys in canonical form (rc.2, the owner's "keys compare as sent"): an
//! integer key sent as `"7"` once and `7` another time is one row to SQLite
//! (integer affinity) and must be one guard lane, so an older event in one
//! spelling after a newer one in the other is stale.
//!
//! Guard lanes an earlier version keyed as sent are re-keyed in place at
//! start, each change logged, unless two of them are one key in canonical
//! form: then the start is refused (a format refusal, exit 4), naming the
//! table, the keys and the repair.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use kulyrax_core::adapter::sql::mapping::SqlMapping;
use kulyrax_core::adapter::sql::runtime::SqlRuntimeBuilder;
use kulyrax_core::adapter::sql::sqlite::SqliteAdapter;
use kulyrax_core::adapter::{AdapterError, StorageAdapter};
use kulyrax_core::event::Event;
use kulyrax_core::runtime::config::MigrationPolicy;
use kulyrax_core::upcast::UpcasterRegistry;

fn adapter(db: &Path) -> SqliteAdapter {
    let m: SqlMapping = kulyrax_core::yaml::from_str(
        "event: Set\ntable: t\nprimary_key: id\nversion: 1\non_existing: replace\ncolumns:\n  id: payload.id\n  v: payload.v\n",
    )
    .expect("mapping");
    SqliteAdapter::new(
        "sql".into(),
        db.to_string_lossy().to_string(),
        10,
        SqlRuntimeBuilder::new(HashMap::from([("Set".to_string(), m)])),
        Arc::new(UpcasterRegistry::new()),
        MigrationPolicy::default(),
    )
}

fn db_with_table(dir: &Path) -> std::path::PathBuf {
    let db = dir.join("app.db");
    rusqlite::Connection::open(&db)
        .and_then(|c| c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"))
        .expect("create table");
    db
}

fn set(seq: u64, id: serde_json::Value, v: &str) -> Event {
    Event::new(
        format!("e{seq}"),
        "Set",
        seq,
        serde_json::json!({ "id": id, "v": v }).to_string(),
    )
}

fn rows(db: &Path) -> Vec<(i64, String)> {
    let c = rusqlite::Connection::open(db).expect("open");
    let mut s = c
        .prepare("SELECT id, v FROM t ORDER BY id")
        .expect("prepare");
    s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
}

/// The newer event spells the key `"7"`, the older one `7` (and `"007"`, `7.0`):
/// the older ones are stale, one event at a time and batched.
#[test]
fn an_integer_key_in_another_spelling_is_the_same_entity() {
    for batched in [false, true] {
        for older_id in [
            serde_json::json!(7),
            serde_json::json!("007"),
            serde_json::json!(7.0),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let db = db_with_table(dir.path());
            let a = adapter(&db);
            a.prepare().expect("prepare");
            let events = [
                set(5, serde_json::json!("7"), "newer"),
                set(3, older_id.clone(), "older"),
            ];
            let outcomes: Vec<String> = if batched {
                let refs: Vec<&Event> = events.iter().collect();
                a.begin_batch(&refs).expect("begin");
                let o = events
                    .iter()
                    .map(|e| format!("{:?}", a.handle(e).outcome))
                    .collect();
                a.commit_batch().expect("commit");
                o
            } else {
                events
                    .iter()
                    .map(|e| format!("{:?}", a.handle(e).outcome))
                    .collect()
            };
            assert_eq!(
                outcomes,
                ["Created", "Skipped(StaleSequence)"],
                "batched {batched}, older id {older_id}"
            );
            assert_eq!(
                rows(&db),
                vec![(7, "newer".to_string())],
                "batched {batched}, {older_id}"
            );
        }
    }
}

fn insert_lane(db: &Path, key: &str, seq: i64) {
    rusqlite::Connection::open(db)
        .and_then(|c| {
            c.execute(
                "INSERT INTO kulyrax_projection_state \
                 (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at) \
                 VALUES ('t', ?1, '', ?2, 'old', 0, 0, '2026-11-30T00:00:00Z')",
                rusqlite::params![key, seq],
            )
        })
        .expect("lane");
}

fn lanes(db: &Path) -> Vec<(String, i64)> {
    let c = rusqlite::Connection::open(db).expect("open");
    let mut s = c
        .prepare("SELECT entity_key, last_sequence FROM kulyrax_projection_state WHERE target_table = 't' ORDER BY entity_key")
        .expect("prepare");
    s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("lanes")
}

/// Lanes keyed as sent (`["7"]`, `["008"]`, as rc.1 and earlier kept keys
/// an event sent as strings), none of which is another's canonical key, are
/// re-keyed in place at start (`[7]`, `[8]`), keeping their sequences; an
/// older event is then stale against them.
#[test]
fn lanes_keyed_as_sent_are_rekeyed_at_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = db_with_table(dir.path());
    adapter(&db)
        .prepare()
        .expect("first start creates the guard table");
    insert_lane(&db, "[\"7\"]", 5);
    insert_lane(&db, "[\"008\"]", 6);
    let a = adapter(&db);
    a.prepare().expect("re-keyed, not refused");
    assert_eq!(
        lanes(&db),
        vec![("[7]".to_string(), 5), ("[8]".to_string(), 6)]
    );
    let o = format!(
        "{:?}",
        a.handle(&set(3, serde_json::json!(7), "older")).outcome
    );
    assert_eq!(o, "Skipped(StaleSequence)");
}

/// Two lanes that are one key in canonical form (`["7"]` and `[7]`, two
/// spellings that each got a lane before rc.2) cannot both be kept: the
/// start is refused, naming the table, both keys and the repair, and no lane
/// is changed.
#[test]
fn colliding_lanes_are_refused_at_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = db_with_table(dir.path());
    adapter(&db)
        .prepare()
        .expect("first start creates the guard table");
    insert_lane(&db, "[\"7\"]", 5);
    insert_lane(&db, "[7]", 3);
    let err = adapter(&db).prepare().expect_err("refused");
    assert!(matches!(err, AdapterError::Format(_)), "{err:?}");
    let msg = err.to_string();
    for want in ["table t", "[\"7\"] and [7]", "kulyrax rebuild"] {
        assert!(msg.contains(want), "{want}: {msg}");
    }
    assert_eq!(
        lanes(&db),
        vec![("[\"7\"]".to_string(), 5), ("[7]".to_string(), 3)],
        "nothing changed"
    );
}

/// A text key is compared as sent: `"7"` and `7` in a TEXT column are two
/// rows to SQLite, so two entities.
#[test]
fn a_text_key_is_compared_as_sent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("app.db");
    rusqlite::Connection::open(&db)
        .and_then(|c| c.execute_batch("CREATE TABLE t (id TEXT PRIMARY KEY, v TEXT)"))
        .expect("create table");
    let a = adapter(&db);
    a.prepare().expect("prepare");
    let o1 = format!(
        "{:?}",
        a.handle(&set(5, serde_json::json!("A"), "x")).outcome
    );
    let o2 = format!(
        "{:?}",
        a.handle(&set(3, serde_json::json!("a"), "y")).outcome
    );
    assert_eq!((o1.as_str(), o2.as_str()), ("Created", "Created"));
}
