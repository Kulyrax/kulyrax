//! Keys in canonical form (rc.2): an integer key sent as `"7"` once and `7`
//! another time is one row to MySQL, so one guard lane. Lanes an earlier
//! version keyed as sent are re-keyed at start, or refused if two collide.
//!
//! **Gated on `KULYRAX_MYSQL_URL`.** A fresh database per binary
//! (`common::mysql_url`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use kulyrax_adapter_mysql::MySqlAdapter;
use kulyrax_core::adapter::sql::mapping::SqlMapping;
use kulyrax_core::adapter::sql::runtime::SqlRuntimeBuilder;
use kulyrax_core::adapter::{AdapterError, StorageAdapter};
use kulyrax_core::event::Event;
use kulyrax_core::runtime::config::MigrationPolicy;
use kulyrax_core::upcast::UpcasterRegistry;
use mysql::prelude::Queryable;

mod common;
use common::mysql_url;

type R = Result<(), Box<dyn std::error::Error>>;

static SEQ: AtomicU32 = AtomicU32::new(0);

fn table(url: &str) -> Result<String, Box<dyn std::error::Error>> {
    let t = format!("ck_{}", SEQ.fetch_add(1, Ordering::Relaxed));
    mysql::Pool::new(url)?
        .get_conn()?
        .query_drop(format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, v TEXT)"))?;
    Ok(t)
}

fn adapter(url: &str, t: &str) -> MySqlAdapter {
    let m: SqlMapping = kulyrax_core::yaml::from_str(&format!(
        "event: Set\ntable: {t}\nprimary_key: id\nversion: 1\non_existing: replace\ncolumns:\n  id: payload.id\n  v: payload.v\n"
    ))
    .expect("mapping");
    MySqlAdapter::new(
        "mysql".into(),
        url,
        2,
        10,
        SqlRuntimeBuilder::new(HashMap::from([("Set".to_string(), m)])),
        Arc::new(UpcasterRegistry::new()),
        MigrationPolicy::default(),
    )
}

fn set(seq: u64, id: serde_json::Value, v: &str) -> Event {
    Event::new(
        format!("e{seq}"),
        "Set",
        seq,
        serde_json::json!({ "id": id, "v": v }).to_string(),
    )
}

/// The newer event spells the key `"7"`, the older one `7` / `"007"` /
/// `7.0`: the older ones are stale, one event at a time and batched.
#[test]
fn an_integer_key_in_another_spelling_is_the_same_entity() -> R {
    let Some(url) = mysql_url() else {
        eprintln!("SKIP: KULYRAX_MYSQL_URL not set");
        return Ok(());
    };
    let mut wrong = Vec::new();
    for batched in [false, true] {
        for older in [
            serde_json::json!(7),
            serde_json::json!("007"),
            serde_json::json!(7.0),
        ] {
            let t = table(&url)?;
            let a = adapter(&url, &t);
            a.prepare()?;
            let events = [
                set(5, serde_json::json!("7"), "newer"),
                set(3, older.clone(), "older"),
            ];
            let outcomes: Vec<String> = if batched {
                let refs: Vec<&Event> = events.iter().collect();
                a.begin_batch(&refs)?;
                let o = events
                    .iter()
                    .map(|e| format!("{:?}", a.handle(e).outcome))
                    .collect();
                a.commit_batch()?;
                o
            } else {
                events
                    .iter()
                    .map(|e| format!("{:?}", a.handle(e).outcome))
                    .collect()
            };
            let rows: Vec<(i64, String)> = mysql::Pool::new(url.as_str())?
                .get_conn()?
                .query(format!("SELECT id, v FROM {t} ORDER BY id"))?;
            if outcomes != ["Created", "Skipped(StaleSequence)"]
                || rows != vec![(7, "newer".to_string())]
            {
                wrong.push(format!(
                    "batched {batched}, older {older}: {outcomes:?}; rows {rows:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

fn insert_lane(url: &str, t: &str, key: &str, seq: i64) -> R {
    mysql::Pool::new(url)?.get_conn()?.exec_drop(
        "INSERT INTO kulyrax_projection_state \
         (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at) \
         VALUES (?, ?, '', ?, 'old', 0, 0, NOW())",
        (t, key, seq),
    )?;
    Ok(())
}

fn lanes(url: &str, t: &str) -> Result<Vec<(String, i64)>, Box<dyn std::error::Error>> {
    Ok(mysql::Pool::new(url)?.get_conn()?.exec(
        "SELECT entity_key, last_sequence FROM kulyrax_projection_state \
         WHERE target_table = ? ORDER BY entity_key",
        (t,),
    )?)
}

/// Lanes keyed as sent (`["7"]`, `["008"]`), none another's canonical key,
/// are re-keyed in place at start, keeping their sequences; an older event
/// is then stale.
#[test]
fn lanes_keyed_as_sent_are_rekeyed_at_start() -> R {
    let Some(url) = mysql_url() else {
        eprintln!("SKIP: KULYRAX_MYSQL_URL not set");
        return Ok(());
    };
    let t = table(&url)?;
    adapter(&url, &t).prepare()?;
    insert_lane(&url, &t, "[\"7\"]", 5)?;
    insert_lane(&url, &t, "[\"008\"]", 6)?;
    let a = adapter(&url, &t);
    a.prepare()?;
    assert_eq!(
        lanes(&url, &t)?,
        vec![("[7]".to_string(), 5), ("[8]".to_string(), 6)]
    );
    let o = format!(
        "{:?}",
        a.handle(&set(3, serde_json::json!(7), "older")).outcome
    );
    assert_eq!(o, "Skipped(StaleSequence)");
    Ok(())
}

/// Two lanes that are one key in canonical form (`["7"]` and `[7]`) are
/// refused at start, naming the table, both keys and the repair (MySQL has
/// no `kulyrax rebuild`); no lane changes.
#[test]
fn colliding_lanes_are_refused_at_start() -> R {
    let Some(url) = mysql_url() else {
        eprintln!("SKIP: KULYRAX_MYSQL_URL not set");
        return Ok(());
    };
    let t = table(&url)?;
    adapter(&url, &t).prepare()?;
    insert_lane(&url, &t, "[\"7\"]", 5)?;
    insert_lane(&url, &t, "[7]", 3)?;
    let err = adapter(&url, &t).prepare().expect_err("refused");
    assert!(matches!(err, AdapterError::Format(_)), "{err:?}");
    let msg = err.to_string();
    for want in [
        format!("table {t}"),
        "[\"7\"] and [7]".to_string(),
        "replay".to_string(),
    ] {
        assert!(msg.contains(&want), "{want}: {msg}");
    }
    assert_eq!(
        lanes(&url, &t)?,
        vec![("[\"7\"]".to_string(), 5), ("[7]".to_string(), 3)],
        "nothing changed"
    );
    Ok(())
}
