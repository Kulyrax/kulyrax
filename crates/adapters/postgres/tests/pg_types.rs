//! Column types beyond the natively bound ones (smallint, integer, bigint,
//! real / double precision, boolean, timestamp / timestamptz, date, text).
//!
//! The owner's rc.1 test: a table whose primary key is `uuid` failed. The
//! adapter bound every other type as Rust text, which the driver refuses for
//! a `uuid` parameter (one event at a time), and the batched path sent
//! `text[]` and relied on an assignment cast that Postgres does not have from
//! text to `uuid`, `numeric`, `jsonb`, … Now a `uuid` is validated and bound
//! as one, and every other non-native type is bound as text and cast to the
//! column's own type in the SQL (`$3::numeric(10,2)`, `u.c3::integer[]`).
//!
//! Each case runs both paths: one event at a time (no batch) and batched
//! (`begin_batch` … `commit_batch`, the run loop's default), through insert,
//! update and delete.
//!
//! **Gated on `KULYRAX_PG_URL`.** Each test makes a schema of its own.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use kulyrax_adapter_postgres::PostgresAdapter;
use kulyrax_core::adapter::StorageAdapter;
use kulyrax_core::adapter::sql::mapping::SqlMapping;
use kulyrax_core::adapter::sql::runtime::SqlRuntimeBuilder;
use kulyrax_core::event::Event;
use kulyrax_core::runtime::config::MigrationPolicy;
use kulyrax_core::upcast::UpcasterRegistry;

type E = Box<dyn std::error::Error>;
type R = Result<(), E>;
type Items = Vec<(String, String, String)>;
type KRows = Vec<(String, Option<String>)>;

static SEQ: AtomicU32 = AtomicU32::new(0);

const U1: &str = "6f1c1e0a-4d1b-4a8e-9c3b-2f6a7d8e9f01";
const U2: &str = "0b7e5c2d-9a14-4f3e-8d21-5c6b7a8f9e02";
const O1: &str = "a3d4e5f6-0718-4293-a4b5-c6d7e8f90a03";
const O2: &str = "b4e5f607-1829-43a4-b5c6-d7e8f90a1b04";

fn base() -> Option<String> {
    std::env::var("KULYRAX_PG_URL").ok()
}

/// A fresh schema, its URL (`search_path` set to it), and `ddl` run in it.
fn schema(base: &str, ddl: &str) -> Result<(String, String), Box<dyn std::error::Error>> {
    let s = format!(
        "kx_types_{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    );
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options=-c%20search_path%3D{s}");
    let mut c = postgres::Client::connect(&url, postgres::NoTls)?;
    c.batch_execute(&format!("CREATE SCHEMA {s}; SET search_path TO {s}; {ddl}"))?;
    Ok((s, url))
}

fn drop_schema(base: &str, s: &str) -> R {
    postgres::Client::connect(base, postgres::NoTls)?
        .batch_execute(&format!("DROP SCHEMA {s} CASCADE"))?;
    Ok(())
}

fn mapping(yaml: &str) -> SqlMapping {
    kulyrax_core::yaml::from_str(yaml).expect("mapping")
}

fn adapter(url: &str, mappings: HashMap<String, SqlMapping>) -> PostgresAdapter {
    PostgresAdapter::new(
        "pg".into(),
        url,
        2,
        10,
        SqlRuntimeBuilder::new(mappings),
        Arc::new(UpcasterRegistry::new()),
        MigrationPolicy::default(),
    )
}

fn ev(id: &str, event_type: &str, seq: u64, payload: serde_json::Value) -> Event {
    Event::new(id, event_type, seq, payload.to_string())
}

/// How events are sent: one at a time, or in batches.
#[derive(Clone, Copy, Debug)]
enum Path {
    OneAtATime,
    Batched,
}

fn one_at_a_time(a: &PostgresAdapter, batch: &[Event]) -> Vec<String> {
    batch
        .iter()
        .map(|e| format!("{}: {:?}", e.event_id, a.handle(e).outcome))
        .collect()
}

/// Send `batches` on `path`: each event's final outcome, as text, in order,
/// then a "rolled back: …" note for every batch that did not commit.
///
/// The batched path does what the run loop's `dispatch_batch` does: the
/// first failed event or a failed commit rolls the batch back, and the batch
/// is sent again one event at a time, which isolates the failing event. So
/// a valid batch must commit as a batch ([`failed`] counts the note), and an
/// invalid value is reported by the per-event path.
fn send(a: &PostgresAdapter, path: Path, batches: &[Vec<Event>]) -> Vec<String> {
    let mut out = Vec::new();
    let mut notes = Vec::new();
    for batch in batches {
        if let Path::OneAtATime = path {
            out.extend(one_at_a_time(a, batch));
            continue;
        }
        let refs: Vec<&Event> = batch.iter().collect();
        if let Err(e) = a.begin_batch(&refs) {
            notes.push(format!("rolled back: begin_batch: {e}"));
            out.extend(one_at_a_time(a, batch));
            continue;
        }
        let mut outcomes = Vec::new();
        let mut failed_event = None;
        for e in batch {
            let o = format!("{}: {:?}", e.event_id, a.handle(e).outcome);
            if o.contains("Failed") {
                failed_event = Some(o);
                break;
            }
            outcomes.push(o);
        }
        if let Some(o) = failed_event {
            a.rollback_batch();
            notes.push(format!("rolled back: {o}"));
            out.extend(one_at_a_time(a, batch));
        } else if let Err(e) = a.commit_batch() {
            a.rollback_batch();
            notes.push(format!("rolled back: commit_batch: {e}"));
            out.extend(one_at_a_time(a, batch));
        } else {
            out.extend(outcomes);
        }
    }
    out.extend(notes);
    out
}

fn failed(outcomes: &[String]) -> Vec<&String> {
    outcomes
        .iter()
        .filter(|o| o.contains("Failed") || o.starts_with("rolled back"))
        .collect()
}

/// A uuid primary key, and a uuid foreign key to `owners`.
const ITEMS_DDL: &str = "CREATE TABLE owners (id uuid PRIMARY KEY); \n     INSERT INTO owners VALUES ('a3d4e5f6-0718-4293-a4b5-c6d7e8f90a03'), ('b4e5f607-1829-43a4-b5c6-d7e8f90a1b04'); \n     CREATE TABLE items (id uuid PRIMARY KEY, owner uuid REFERENCES owners (id), name text);";

fn items_mappings() -> HashMap<String, SqlMapping> {
    HashMap::from([
        (
            "ItemSet".to_string(),
            mapping(
                "event: ItemSet\ntable: items\nprimary_key: id\nversion: 1\non_existing: replace\ncolumns:\n  id: payload.id\n  owner: payload.owner\n  name: payload.name\n",
            ),
        ),
        (
            "ItemDeleted".to_string(),
            mapping(
                "event: ItemDeleted\ntable: items\nprimary_key: id\nversion: 1\noperation: delete\ncolumns:\n  id: payload.id\n",
            ),
        ),
    ])
}

fn set(n: u64, id: &str, owner: &str, name: &str) -> Event {
    ev(
        &format!("set-{n}"),
        "ItemSet",
        n,
        serde_json::json!({ "id": id, "owner": owner, "name": name }),
    )
}

fn delete(n: u64, id: &str) -> Event {
    ev(
        &format!("del-{n}"),
        "ItemDeleted",
        n,
        serde_json::json!({ "id": id }),
    )
}

/// `(id, owner, name)` of every row, as text, ordered by id.
fn items(url: &str) -> Result<Items, E> {
    let mut c = postgres::Client::connect(url, postgres::NoTls)?;
    Ok(c.query(
        "SELECT id::text, owner::text, name FROM items ORDER BY id",
        &[],
    )?
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect())
}

/// A uuid primary key and a uuid column: insert two rows, then update one
/// and delete the other (in a second batch, so the batched path updates and
/// deletes stored rows).
#[test]
fn uuid_primary_key_and_column() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let mut wrong = Vec::new();
    for path in [Path::OneAtATime, Path::Batched] {
        let (s, url) = schema(&base, ITEMS_DDL)?;
        let a = adapter(&url, items_mappings());
        a.prepare()?;
        let outcomes = send(
            &a,
            path,
            &[
                vec![set(1, U1, O1, "first"), set(2, U2, O1, "second")],
                vec![set(3, U1, O2, "renamed"), delete(4, U2)],
            ],
        );
        let rows = items(&url)?;
        let want = vec![(U1.to_string(), O2.to_string(), "renamed".to_string())];
        if !failed(&outcomes).is_empty() || rows != want {
            wrong.push(format!("{path:?}: outcomes {outcomes:?}; rows {rows:?}"));
        }
        drop(a);
        drop_schema(&base, &s)?;
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A string that is not a UUID fails its event, naming the column and the
/// type, on both paths, and writes nothing; a valid event beside it in the
/// same batch is still written.
#[test]
fn an_invalid_uuid_fails_the_event_naming_the_column() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let mut wrong = Vec::new();
    for path in [Path::OneAtATime, Path::Batched] {
        for (bad_id, bad_owner, column) in [
            ("not-a-uuid", O1, "id"),
            (U2, "6f1c1e0a-zzzz-4a8e-9c3b-2f6a7d8e9f01", "owner"),
        ] {
            let (s, url) = schema(&base, ITEMS_DDL)?;
            let a = adapter(&url, items_mappings());
            a.prepare()?;
            let outcomes = send(
                &a,
                path,
                &[vec![
                    set(1, U1, O1, "good"),
                    set(2, bad_id, bad_owner, "bad"),
                ]],
            );
            let rows = items(&url)?;
            let bad = &outcomes[1];
            let names_it = bad.contains("Failed")
                && bad.contains(&format!("'{column}'"))
                && bad.contains("uuid");
            let good_written = rows.len() == 1 && rows[0].0 == U1;
            if !names_it || !good_written || outcomes[0].contains("Failed") {
                wrong.push(format!(
                    "{path:?}, bad {column}: outcomes {outcomes:?}; rows {rows:?}"
                ));
            }
            drop(a);
            drop_schema(&base, &s)?;
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// UUIDs in the usual forms (any case, braces, no hyphens) are stored as
/// the same UUID.
#[test]
fn uuid_forms() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let forms = [
        "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
        "a0eebc999c0b4ef8bb6d6bb9bd380a11",
    ];
    for path in [Path::OneAtATime, Path::Batched] {
        for form in forms {
            let (s, url) = schema(&base, ITEMS_DDL)?;
            let a = adapter(&url, items_mappings());
            a.prepare()?;
            let outcomes = send(&a, path, &[vec![set(1, form, O1, "x")]]);
            let rows = items(&url)?;
            drop(a);
            drop_schema(&base, &s)?;
            assert!(
                failed(&outcomes).is_empty(),
                "{path:?} {form}: {outcomes:?}"
            );
            assert_eq!(
                rows.first().map(|r| r.0.as_str()),
                Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                "{path:?} {form}"
            );
        }
    }
    Ok(())
}

/// One column of another common type: the DDL type, a valid value and how
/// Postgres prints it back (`col::text`), and an invalid value.
struct Kind {
    /// Run first in the test's schema (an enum's `CREATE TYPE`).
    pre: &'static str,
    ddl: &'static str,
    value: serde_json::Value,
    stored: &'static str,
    invalid: serde_json::Value,
}

fn kinds() -> Vec<Kind> {
    use serde_json::json;
    vec![
        Kind {
            pre: "",
            ddl: "numeric(10,2)",
            value: json!(12.5),
            stored: "12.50",
            invalid: json!("twelve"),
        },
        Kind {
            pre: "",
            ddl: "numeric",
            value: json!("12345678901234567890.123456789"),
            stored: "12345678901234567890.123456789",
            invalid: json!("1.2.3"),
        },
        Kind {
            pre: "",
            ddl: "jsonb",
            value: json!({ "a": [1, 2], "b": "x" }),
            stored: r#"{"a": [1, 2], "b": "x"}"#,
            invalid: serde_json::Value::Null, // any JSON value is valid jsonb
        },
        Kind {
            pre: "",
            ddl: "json",
            value: json!("a string"),
            stored: r#""a string""#,
            invalid: serde_json::Value::Null,
        },
        Kind {
            pre: "",
            ddl: "timestamptz",
            value: json!("2026-11-28T10:00:00+05:00"),
            stored: "2026-11-28 05:00:00+00",
            invalid: json!("yesterday-ish"),
        },
        Kind {
            pre: "",
            ddl: "date",
            value: json!("2026-11-30"),
            stored: "2026-11-30",
            invalid: json!("2026-13-40"),
        },
        Kind {
            pre: "",
            ddl: "bytea",
            value: json!("\\xdeadbeef"),
            stored: "\\xdeadbeef",
            invalid: json!("\\xZZ"),
        },
        Kind {
            pre: "",
            ddl: "inet",
            value: json!("192.168.0.1"),
            // `inet::text` prints the netmask.
            stored: "192.168.0.1/32",
            invalid: json!("999.1.1.1"),
        },
        Kind {
            pre: "",
            ddl: "interval",
            value: json!("1 day 02:00:00"),
            stored: "1 day 02:00:00",
            invalid: json!("a while"),
        },
        Kind {
            pre: "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');",
            ddl: "mood",
            value: json!("happy"),
            stored: "happy",
            invalid: json!("ecstatic"),
        },
        Kind {
            pre: "",
            ddl: "integer[]",
            value: json!([1, 2, null]),
            stored: "{1,2,NULL}",
            invalid: json!(["one"]),
        },
        Kind {
            pre: "",
            ddl: "text[]",
            value: json!(["a b", "q\"x"]),
            stored: r#"{"a b","q\"x"}"#,
            invalid: json!(7),
        },
        Kind {
            pre: "",
            ddl: "integer[][]",
            value: json!([[1, 2], [3, 4]]),
            stored: "{{1,2},{3,4}}",
            invalid: json!([[1, 2], [3]]),
        },
    ]
}

fn kind_mapping() -> HashMap<String, SqlMapping> {
    HashMap::from([
        (
            "KSet".to_string(),
            mapping(
                "event: KSet\ntable: k\nprimary_key: id\nversion: 1\non_existing: replace\ncolumns:\n  id: payload.id\n  v: payload.v\n",
            ),
        ),
        (
            "KDeleted".to_string(),
            mapping(
                "event: KDeleted\ntable: k\nprimary_key: id\nversion: 1\noperation: delete\ncolumns:\n  id: payload.id\n",
            ),
        ),
    ])
}

fn k_rows(url: &str) -> Result<KRows, E> {
    let mut c = postgres::Client::connect(url, postgres::NoTls)?;
    c.batch_execute("SET TIME ZONE 'UTC'")?;
    Ok(c.query("SELECT id::text, v::text FROM k ORDER BY id", &[])?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

/// Every type in [`kinds`], on both paths: a valid value is stored (insert,
/// then update over it, then a delete of another row); an invalid one fails
/// its event and names the column. Reports every type that does not.
#[test]
fn other_common_types() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let mut wrong = Vec::new();
    for kind in kinds() {
        for path in [Path::OneAtATime, Path::Batched] {
            let (s, url) = schema(
                &base,
                &format!(
                    "{} CREATE TABLE k (id text PRIMARY KEY, v {});",
                    kind.pre, kind.ddl
                ),
            )?;
            let a = adapter(&url, kind_mapping());
            a.prepare()?;
            let kset = |n: u64, id: &str, v: &serde_json::Value| {
                ev(
                    &format!("k-{n}"),
                    "KSet",
                    n,
                    serde_json::json!({ "id": id, "v": v }),
                )
            };
            let kdel = |n: u64, id: &str| {
                ev(
                    &format!("kd-{n}"),
                    "KDeleted",
                    n,
                    serde_json::json!({ "id": id }),
                )
            };
            let mut outcomes = send(
                &a,
                path,
                &[
                    vec![
                        kset(1, "a", &serde_json::Value::Null),
                        kset(2, "b", &kind.value),
                    ],
                    vec![kset(3, "a", &kind.value), kdel(4, "b")],
                ],
            );
            let rows = k_rows(&url)?;
            let want = vec![("a".to_string(), Some(kind.stored.to_string()))];
            if !failed(&outcomes).is_empty() || rows != want {
                wrong.push(format!(
                    "{} {path:?}: outcomes {outcomes:?}; rows {rows:?}",
                    kind.ddl
                ));
            }
            if !kind.invalid.is_null() {
                outcomes = send(&a, path, &[vec![kset(5, "c", &kind.invalid)]]);
                let names_it = outcomes[0].contains("Failed") && outcomes[0].contains("'v'");
                if !names_it || k_rows(&url)?.len() != 1 {
                    wrong.push(format!(
                        "{} {path:?}, invalid {}: {outcomes:?}",
                        kind.ddl, kind.invalid
                    ));
                }
            }
            drop(a);
            drop_schema(&base, &s)?;
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Key columns convert exactly as other columns do. A primary key of a cast
/// type (`numeric`, an enum, a `uuid` domain): insert, update over the stored
/// row, delete it, on both paths. Before rc.2 the per-event delete compared
/// `numeric = text`.
#[test]
fn primary_keys_of_cast_types() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let cases = [
        (
            "",
            "numeric",
            serde_json::json!(10.5),
            serde_json::json!(11),
        ),
        (
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');",
            "mood",
            serde_json::json!("ok"),
            serde_json::json!("sad"),
        ),
        (
            "CREATE DOMAIN item_id AS uuid;",
            "item_id",
            serde_json::json!(U1),
            serde_json::json!(U2),
        ),
    ];
    let mut wrong = Vec::new();
    for (pre, ty, kept, deleted) in &cases {
        for path in [Path::OneAtATime, Path::Batched] {
            let (s, url) = schema(
                &base,
                &format!("{pre} CREATE TABLE k (id {ty} PRIMARY KEY, v text);"),
            )?;
            let a = adapter(&url, kind_mapping());
            a.prepare()?;
            let kset = |n: u64, id: &serde_json::Value, v: &str| {
                ev(
                    &format!("k-{n}"),
                    "KSet",
                    n,
                    serde_json::json!({ "id": id, "v": v }),
                )
            };
            let kdel = |n: u64, id: &serde_json::Value| {
                ev(
                    &format!("kd-{n}"),
                    "KDeleted",
                    n,
                    serde_json::json!({ "id": id }),
                )
            };
            let outcomes = send(
                &a,
                path,
                &[
                    vec![kset(1, kept, "first"), kset(2, deleted, "x")],
                    vec![kset(3, kept, "updated"), kdel(4, deleted)],
                ],
            );
            let rows = k_rows(&url)?;
            let values: Vec<Option<String>> = rows.into_iter().map(|(_, v)| v).collect();
            if !failed(&outcomes).is_empty() || values != vec![Some("updated".to_string())] {
                wrong.push(format!(
                    "{ty} {path:?}: outcomes {outcomes:?}; values {values:?}"
                ));
            }
            drop(a);
            drop_schema(&base, &s)?;
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Keys in canonical form (rc.2): the newer event spells the uuid key in
/// upper case, the older one in lower case (or braced, or without hyphens).
/// One row to Postgres, so one guard lane: the older event is stale, one
/// event at a time and batched. Before rc.2 it was applied over the newer.
#[test]
fn a_uuid_key_in_another_spelling_is_the_same_entity() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let upper = U1.to_ascii_uppercase();
    let braced = format!("{{{U1}}}");
    let simple = U1.replace('-', "");
    let mut wrong = Vec::new();
    for path in [Path::OneAtATime, Path::Batched] {
        for older in [U1, braced.as_str(), simple.as_str()] {
            let (s, url) = schema(&base, ITEMS_DDL)?;
            let a = adapter(&url, items_mappings());
            a.prepare()?;
            let outcomes = send(
                &a,
                path,
                &[vec![
                    set(5, &upper, O1, "newer"),
                    set(3, older, O2, "older"),
                ]],
            );
            let rows = items(&url)?;
            let want_rows = vec![(U1.to_string(), O1.to_string(), "newer".to_string())];
            if outcomes.first().map(|o| o.ends_with("Created")) != Some(true)
                || outcomes
                    .get(1)
                    .map(|o| o.ends_with("Skipped(StaleSequence)"))
                    != Some(true)
                || outcomes.len() != 2
                || rows != want_rows
            {
                wrong.push(format!(
                    "{path:?}, older {older}: outcomes {outcomes:?}; rows {rows:?}"
                ));
            }
            drop(a);
            drop_schema(&base, &s)?;
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

fn insert_item_lane(url: &str, key: &str, seq: i64) -> R {
    postgres::Client::connect(url, postgres::NoTls)?.execute(
        "INSERT INTO kulyrax_projection_state \
         (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent) \
         VALUES ('items', $1, '', $2, 'old', false, false)",
        &[&key, &seq],
    )?;
    Ok(())
}

/// `(entity_key, last_sequence)` of every `items` lane, sorted byte-wise
/// (Postgres's `ORDER BY` would sort by the database's collation).
fn item_lanes(url: &str) -> Result<Vec<(String, i64)>, E> {
    let mut lanes: Vec<(String, i64)> = postgres::Client::connect(url, postgres::NoTls)?
        .query(
            "SELECT entity_key, last_sequence FROM kulyrax_projection_state \
             WHERE target_table = 'items'",
            &[],
        )?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    lanes.sort();
    Ok(lanes)
}

/// Lanes whose uuid key is not in canonical form (an upper-case one, a
/// braced one), none another's canonical key, are re-keyed in place at
/// start, keeping their sequences; an older event is then stale.
#[test]
fn uuid_lanes_keyed_as_sent_are_rekeyed_at_start() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let (s, url) = schema(&base, ITEMS_DDL)?;
    adapter(&url, items_mappings()).prepare()?;
    insert_item_lane(&url, &format!("[\"{}\"]", U1.to_ascii_uppercase()), 5)?;
    insert_item_lane(&url, &format!("[\"{{{U2}}}\"]"), 6)?;
    let a = adapter(&url, items_mappings());
    let prepared = a.prepare().map_err(|e| e.to_string());
    let lanes = item_lanes(&url)?;
    let older = format!("{:?}", a.handle(&set(3, U1, O1, "older")).outcome);
    drop(a);
    drop_schema(&base, &s)?;
    prepared?;
    let mut want = vec![(format!("[\"{U1}\"]"), 5), (format!("[\"{U2}\"]"), 6)];
    want.sort();
    assert_eq!(lanes, want);
    assert_eq!(older, "Skipped(StaleSequence)");
    Ok(())
}

/// Two lanes that are one uuid in canonical form (upper case and lower
/// case) are refused at start, naming the table, both keys and the repair;
/// no lane changes.
#[test]
fn colliding_uuid_lanes_are_refused_at_start() -> R {
    let Some(base) = base() else {
        eprintln!("SKIP: KULYRAX_PG_URL not set");
        return Ok(());
    };
    let (s, url) = schema(&base, ITEMS_DDL)?;
    adapter(&url, items_mappings()).prepare()?;
    let upper = format!("[\"{}\"]", U1.to_ascii_uppercase());
    let lower = format!("[\"{U1}\"]");
    insert_item_lane(&url, &upper, 5)?;
    insert_item_lane(&url, &lower, 3)?;
    let err = adapter(&url, items_mappings()).prepare().err().map(|e| {
        (
            matches!(e, kulyrax_core::adapter::AdapterError::Format(_)),
            e.to_string(),
        )
    });
    let lanes = item_lanes(&url)?;
    drop_schema(&base, &s)?;
    let (is_format, msg) = err.ok_or("prepare did not refuse")?;
    assert!(is_format, "{msg}");
    for want in [
        "table items".to_string(),
        format!("{upper} and {lower}"),
        "kulyrax rebuild".to_string(),
    ] {
        assert!(msg.contains(&want), "{want}: {msg}");
    }
    let mut want = vec![(upper, 5), (lower, 3)];
    want.sort();
    assert_eq!(lanes, want, "nothing changed");
    Ok(())
}
