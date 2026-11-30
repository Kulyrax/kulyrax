//! The CLI's exit codes (`docs/stability.md` §3), each through the binary:
//! 0 ok, 1 internal, 2 invalid input, 3 events failed or dead-lettered,
//! 4 refused by a safety check. SQLite and file stores only; no Docker.

use std::path::{Path, PathBuf};
use std::process::Command;

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_kulyrax"))
}

fn write(path: PathBuf, s: &str) {
    std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
    std::fs::write(path, s).expect("write");
}

const GOOD: &str = r#"{"event_id":"e1","event_type":"U","payload":"{\"id\":\"u1\",\"name\":\"Ada\"}","metadata":{},"version":1,"sequence":1}"#;
/// The payload is not JSON, so the SQL adapter fails the event.
const BAD: &str = r#"{"event_id":"e2","event_type":"U","payload":"not json","metadata":{},"version":1,"sequence":2}"#;

/// A SQLite project projecting `U` into `table`, with a directory source
/// holding `events`.
fn project(table: &str, events: &[&str]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path();
    write(
        p.join("config.yaml"),
        "version: 1\nrouting:\n  file: routing.yaml\nadapters:\n  - type: sqlite\n    id: sql\n    priority: 10\n    config:\n      path: app.db\nsources:\n  - type: directory\n    id: in\n    path: events\n    state_dir: state\n",
    );
    write(p.join("routing.yaml"), "U: [sql]\n");
    write(
        p.join("mappings/sql/u.yaml"),
        &format!(
            "event: U\ntable: {table}\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n  name: payload.name\n"
        ),
    );
    std::fs::create_dir_all(p.join("mappings/document")).expect("mkdir");
    std::fs::create_dir_all(p.join("events")).expect("mkdir");
    for (i, e) in events.iter().enumerate() {
        write(p.join(format!("events/{i:03}.json")), e);
    }
    // Kulyrax projects into tables the user owns; it does not create them.
    rusqlite::Connection::open(p.join("app.db"))
        .and_then(|c| {
            c.execute_batch(&format!(
                "CREATE TABLE \"{table}\" (id TEXT PRIMARY KEY, name TEXT)"
            ))
        })
        .expect("create the table");
    dir
}

/// Run `kulyrax <args>` in `dir`; its exit code and its output.
fn kulyrax(dir: &Path, args: &[&str]) -> (Option<i32>, String) {
    let out = Command::new(bin())
        .args(args)
        .current_dir(dir)
        .output()
        .expect("run kulyrax");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code(), text)
}

const RUN_ONCE: &[&str] = &[
    "run",
    "--config",
    "config.yaml",
    "--mappings",
    "mappings",
    "--once",
];

fn assert_code(got: (Option<i32>, String), want: i32) {
    assert_eq!(got.0, Some(want), "{}", got.1);
}

#[test]
fn exit_0_when_every_event_projects() {
    let p = project("users", &[GOOD]);
    assert_code(kulyrax(p.path(), RUN_ONCE), 0);
}

#[test]
fn exit_1_on_an_internal_error() {
    // `--event` names a directory: reading it is an I/O error.
    let p = project("users", &[GOOD]);
    let args = [
        "run",
        "--config",
        "config.yaml",
        "--mappings",
        "mappings",
        "--event",
        "events",
    ];
    assert_code(kulyrax(p.path(), &args), 1);
}

#[test]
fn exit_2_on_invalid_input() {
    let p = project("users", &[GOOD]);
    // Bad arguments (clap).
    assert_code(kulyrax(p.path(), &["run", "--no-such-flag"]), 2);

    // A misspelt config key.
    let config = std::fs::read_to_string(p.path().join("config.yaml")).expect("read");
    write(
        p.path().join("bad.yaml"),
        &config.replace("priority: 10", "priority: 10\n    depends_om: []"),
    );
    let args = [
        "run",
        "--config",
        "bad.yaml",
        "--mappings",
        "mappings",
        "--once",
    ];
    assert_code(kulyrax(p.path(), &args), 2);

    // An unknown source type.
    write(
        p.path().join("bad.yaml"),
        &config.replace("type: directory", "type: no_such_source"),
    );
    assert_code(kulyrax(p.path(), &args), 2);

    // A rebuild of an adapter that is not in the config.
    let args = [
        "rebuild",
        "--config",
        "config.yaml",
        "--mappings",
        "mappings",
        "--events",
        "events",
        "--adapter",
        "nope",
    ];
    assert_code(kulyrax(p.path(), &args), 2);
}

/// An edge mapping must name both endpoints' labels (decision
/// 2026-11-28-edge-labels): one without `from_label` or `to_label`, or with
/// an empty one, is refused when the mappings load, naming the file.
#[test]
fn exit_2_when_an_edge_mapping_lacks_a_label() {
    let edge = "kind: edge\nevent: U\nedge_type: KNOWS\nfrom_label: User\nto_label: User\nversion: 1\nfrom: payload.id\nto: payload.name\n";
    let without = |key: &str| {
        edge.lines()
            .filter(|l| !l.starts_with(key))
            .map(|l| format!("{l}\n"))
            .collect::<String>()
    };
    for (mapping, says) in [
        (without("from_label"), "from_label"),
        (without("to_label"), "to_label"),
        (
            edge.replace("from_label: User", "from_label: \"\""),
            "empty from_label",
        ),
    ] {
        let p = project("users", &[GOOD]);
        write(p.path().join("mappings/graph/edge.yaml"), &mapping);
        let got = kulyrax(p.path(), RUN_ONCE);
        assert!(got.1.contains(says), "{says}\n{}", got.1);
        // A missing key fails parsing, which names the file; an empty one
        // fails validation, which names the event.
        assert!(
            got.1.contains("edge.yaml") || got.1.contains("event \"U\""),
            "names the file or the event\n{}",
            got.1
        );
        assert_code(got, 2);
    }
}

#[test]
fn exit_3_when_events_fail_or_are_dead_lettered() {
    let p = project("users", &[GOOD, BAD]);
    // Failed, with no DLQ.
    assert_code(kulyrax(p.path(), RUN_ONCE), 3);

    // Dead-lettered: handled, but `--once` still reports it.
    let p = project("users", &[GOOD, BAD]);
    let mut args = RUN_ONCE.to_vec();
    args.extend(["--dlq", "dlq"]);
    assert_code(kulyrax(p.path(), &args), 3);

    // One event (`run --event`), a replay, a dry run, a rebuild.
    let p = project("users", &[GOOD, BAD]);
    write(p.path().join("bad.json"), BAD);
    let base = ["--config", "config.yaml", "--mappings", "mappings"];
    let with = |cmd: &str, extra: &[&str]| {
        let mut a = vec![cmd];
        a.extend(base);
        a.extend(extra);
        kulyrax(p.path(), &a)
    };
    assert_code(with("run", &["--event", "bad.json"]), 3);
    assert_code(with("replay", &["--events", "events"]), 3);
    assert_code(with("dry-run", &["--event", "bad.json"]), 3);
    assert_code(
        with("rebuild", &["--events", "events", "--adapter", "sql"]),
        3,
    );
}

#[test]
fn exit_4_when_a_safety_check_refuses() {
    // The source's lock is held by another process (here, this test). The
    // outbox source takes its lock before it connects, so no database is
    // needed: the URL is never used.
    let p = project("users", &[GOOD]);
    let config = std::fs::read_to_string(p.path().join("config.yaml")).expect("read");
    let outbox = "  - type: postgres_outbox\n    id: o\n    state_dir: state\n    config:\n      url: postgres://app@127.0.0.1:1/app\n      table: outbox\n      sequence_column: id\n";
    let (head, _) = config.split_once("  - type: directory").expect("sources");
    write(p.path().join("config.yaml"), &format!("{head}{outbox}"));
    std::fs::create_dir_all(p.path().join("state")).expect("mkdir");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(p.path().join("state/o.lock"))
        .expect("lock file");
    lock.try_lock().expect("take the lock");
    let held = kulyrax(p.path(), RUN_ONCE);
    assert!(
        held.1.contains("is in use by another process"),
        "{}",
        held.1
    );
    assert_code(held, 4);
    drop(lock);

    // A file store's lock is held by another process (here, this test): only
    // one process may write to a file store. (D7 left this at 1; the owner
    // made it 4, decision 2026-11-26-exit-codes.)
    let p = project("users", &[GOOD]);
    let config = std::fs::read_to_string(p.path().join("config.yaml")).expect("read");
    let doc =
        "  - type: file\n    id: doc\n    priority: 20\n    config:\n      root: store\nsources:";
    write(
        p.path().join("config.yaml"),
        &config.replacen("sources:", doc, 1),
    );
    let lock_path = p.path().join("store/.kulyrax/lock");
    std::fs::create_dir_all(lock_path.parent().expect("parent")).expect("mkdir");
    let store_lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .expect("lock file");
    store_lock.try_lock().expect("take the store's lock");
    let held = kulyrax(p.path(), RUN_ONCE);
    assert!(
        held.1.contains("is in use by another process"),
        "{}",
        held.1
    );
    assert_code(held, 4);
    drop(store_lock);

    // A rebuild whose table a view depends on: the swap would break it. (A
    // mapped table named like a shadow, the other case D7 tested here, is now
    // refused when the mappings load: exit 2, below.)
    let p = project("users", &[GOOD]);
    rusqlite::Connection::open(p.path().join("app.db"))
        .and_then(|c| c.execute_batch("CREATE VIEW users_named AS SELECT name FROM users"))
        .expect("create the view");
    let args = [
        "rebuild",
        "--config",
        "config.yaml",
        "--mappings",
        "mappings",
        "--events",
        "events",
        "--adapter",
        "sql",
    ];
    assert_code(kulyrax(p.path(), &args), 4);

    // `init` would overwrite a file.
    let p = project("users", &[GOOD]);
    assert_code(kulyrax(p.path(), &["init", "."]), 4);
}

/// A mapping that targets one of Kulyrax's own objects is refused when the
/// mappings load, naming the file, the key and the name: SQL tables (without
/// case, rebuild shadows by suffix), document collections and fields,
/// key-value namespaces, graph labels.
#[test]
fn exit_2_when_a_mapping_names_what_kulyrax_keeps() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "sql",
            "event: U\ntable: Kulyrax_Format\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n",
            "`table: Kulyrax_Format`",
        ),
        (
            "sql",
            "event: U\ntable: kulyrax_projection_state\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n",
            "`table: kulyrax_projection_state`",
        ),
        (
            "sql",
            "event: U\ntable: users__kulyrax_rebuild\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n",
            "`table: users__kulyrax_rebuild`",
        ),
        (
            "document",
            "event: U\ncollection: kulyrax_format\nid: payload.id\nversion: 1\ndocument:\n  n: payload.name\n",
            "`collection: kulyrax_format`",
        ),
        (
            "document",
            "event: U\ncollection: users\nid: payload.id\nversion: 1\ndocument:\n  __kulyrax_guard: payload.name\n",
            "`document field: __kulyrax_guard`",
        ),
        (
            "keyvalue",
            "event: U\nnamespace: __kulyrax\nkey: payload.id\nversion: 1\nvalue:\n  n: payload.name\n",
            "`namespace: __kulyrax`",
        ),
        (
            "graph",
            "kind: node\nevent: U\nlabel: __KulyraxFormat\nkey: payload.id\nversion: 1\nproperties:\n  n: payload.name\n",
            "`label: __KulyraxFormat`",
        ),
        (
            "graph",
            "kind: edge\nevent: U\nedge_type: KNOWS\nfrom_label: User\nto_label: __KulyraxGuard\nversion: 1\nfrom: payload.id\nto: payload.name\n",
            "`to_label: __KulyraxGuard`",
        ),
    ];
    // 0.12's guard table, now its tombstone (spelled only in `legacy`).
    let legacy = kulyrax_core::adapter::legacy::LEGACY_GUARD_TABLE;
    let legacy_case = (
        "sql",
        format!(
            "event: U\ntable: {legacy}\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n"
        ),
        format!("`table: {legacy}`"),
    );
    let all = cases
        .iter()
        .map(|(k, m, s)| (*k, m.to_string(), s.to_string()))
        .chain(std::iter::once(legacy_case));
    for (kind, mapping, says) in all {
        let p = project("users", &[GOOD]);
        std::fs::remove_file(p.path().join("mappings/sql/u.yaml")).expect("remove");
        write(
            p.path().join(format!("mappings/{kind}/reserved.yaml")),
            &mapping,
        );
        let got = kulyrax(p.path(), RUN_ONCE);
        assert!(got.1.contains(says.as_str()), "{kind}: {says}\n{}", got.1);
        assert!(got.1.contains("reserved.yaml"), "names the file\n{}", got.1);
        assert_code(got, 2);
    }
}

/// A source checkpoint a newer Kulyrax wrote: the start is refused before
/// any event is read, and the checkpoint is kept.
#[test]
fn exit_4_when_a_checkpoint_is_newer() {
    let p = project("users", &[GOOD]);
    let cp = p.path().join("state/in.json");
    let newer = r#"{"format": 2, "position": "000.json#0", "committed_at": "0"}"#;
    write(cp.clone(), newer);
    let got = kulyrax(p.path(), RUN_ONCE);
    assert!(got.1.contains("written by a newer Kulyrax"), "{}", got.1);
    assert_code(got, 4);
    assert_eq!(std::fs::read_to_string(&cp).expect("kept"), newer);
    let rows: i64 = rusqlite::Connection::open(p.path().join("app.db"))
        .and_then(|c| c.query_row("SELECT count(*) FROM users", [], |r| r.get(0)))
        .expect("count");
    assert_eq!(rows, 0, "nothing was projected");
}

/// A file store whose batch log a newer Kulyrax wrote (magic `KLXWAL02`), or
/// that is not a Kulyrax batch log at all: the start is refused and the log
/// is kept. Before step 5 the newest such log was deleted as torn.
#[test]
fn exit_4_when_a_batch_log_is_not_this_versions() {
    for (magic, says) in [
        (&b"KLXWAL02"[..], "written by a newer Kulyrax"),
        (
            &b"NOTALOG!"[..],
            "not in a format this version of Kulyrax knows",
        ),
    ] {
        let p = project("users", &[GOOD]);
        let config = std::fs::read_to_string(p.path().join("config.yaml")).expect("read");
        let doc = "  - type: file\n    id: doc\n    priority: 20\n    config:\n      root: store\nsources:";
        write(
            p.path().join("config.yaml"),
            &config.replacen("sources:", doc, 1),
        );
        let log = p.path().join("store/.kulyrax/wal/0000000000000001.log");
        let mut bytes = magic.to_vec();
        bytes.extend_from_slice(&[0; 12]);
        std::fs::create_dir_all(log.parent().expect("parent")).expect("mkdir");
        std::fs::write(&log, &bytes).expect("write the log");

        let got = kulyrax(p.path(), RUN_ONCE);
        assert!(got.1.contains(says), "{}", got.1);
        assert_code(got, 4);
        assert_eq!(std::fs::read(&log).expect("the log is kept"), bytes);
    }
}

/// The project for the canonical-key tests: SQLite, an INTEGER key `nums.id`,
/// one event that sends the key as the string `"7"`, already run once (so
/// the guard holds the canonical lane `[7]`).
fn nums_project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path();
    write(
        p.join("config.yaml"),
        "version: 1\nrouting:\n  file: routing.yaml\nadapters:\n  - type: sqlite\n    id: sql\n    priority: 10\n    config:\n      path: app.db\nsources:\n  - type: directory\n    id: in\n    path: events\n    state_dir: state\n",
    );
    write(p.join("routing.yaml"), "N: [sql]\n");
    write(
        p.join("mappings/sql/n.yaml"),
        "event: N\ntable: nums\nprimary_key: id\nversion: 1\ncolumns:\n  id: payload.id\n  name: payload.name\n",
    );
    std::fs::create_dir_all(p.join("mappings/document")).expect("mkdir");
    write(
        p.join("events/000.json"),
        r#"{"event_id":"n1","event_type":"N","payload":"{\"id\":\"7\",\"name\":\"seven\"}","metadata":{},"version":1,"sequence":1}"#,
    );
    rusqlite::Connection::open(p.join("app.db"))
        .and_then(|c| c.execute_batch("CREATE TABLE nums (id INTEGER PRIMARY KEY, name TEXT)"))
        .expect("create the table");
    assert_code(kulyrax(p, RUN_ONCE), 0);
    dir
}

/// A guard lane as an earlier version kept it: keyed as sent.
fn insert_nums_lane(p: &Path, key: &str) {
    rusqlite::Connection::open(p.join("app.db"))
        .and_then(|c| {
            c.execute(
                "INSERT INTO kulyrax_projection_state \
                 (target_table, entity_key, facet, last_sequence, last_event_id, deleted, permanent, processed_at) \
                 VALUES ('nums', ?1, '', 1, 'old', 0, 0, '2026-11-30T00:00:00Z')",
                [key],
            )
        })
        .expect("a lane keyed as sent");
}

/// rc.2, keys in canonical form: a lane keyed as sent (`["8"]`) that is no
/// other lane's canonical key is re-keyed at start (`[8]`), and the change
/// is logged; the run goes on (exit 0).
#[test]
fn a_lane_keyed_as_sent_is_rekeyed_and_logged() {
    let dir = nums_project();
    let p = dir.path();
    insert_nums_lane(p, "[\"8\"]");
    let got = kulyrax(p, RUN_ONCE);
    assert!(
        got.1
            .contains("sqlite adapter sql: table nums: guard lane key [\"8\"] -> [8]"),
        "{}",
        got.1
    );
    assert_code(got, 0);
}

/// rc.2: a lane keyed as sent (`["7"]`) whose canonical key already has a
/// lane (`[7]`) makes the start refuse (exit 4), naming the table, both keys
/// and `kulyrax rebuild`; the rebuild from the history replaces the lanes,
/// and the next start runs.
#[test]
fn exit_4_on_colliding_lanes_until_rebuilt() {
    let dir = nums_project();
    let p = dir.path();
    insert_nums_lane(p, "[\"7\"]");
    let got = kulyrax(p, RUN_ONCE);
    assert!(got.1.contains("table nums"), "{}", got.1);
    assert!(got.1.contains("[\"7\"] and [7]"), "{}", got.1);
    assert!(got.1.contains("kulyrax rebuild"), "{}", got.1);
    assert_code(got, 4);

    let rebuild = [
        "rebuild",
        "--config",
        "config.yaml",
        "--mappings",
        "mappings",
        "--events",
        "events",
        "--adapter",
        "sql",
    ];
    assert_code(kulyrax(p, &rebuild), 0);
    assert_code(kulyrax(p, RUN_ONCE), 0);
}
