---
status: completed
---

# SQL keys in canonical form (rc.2)

## Objective

The owner, before rc.2: fix "keys compare as sent". For key columns with a
typed SQL column, put the value in canonical form before building the entity
key / guard lane: uuid → lower-case hyphenated (accept what Postgres
accepts, refuse anything else); integer keys → canonical decimal. In every
SQL adapter where the type is known (Postgres by introspection; MySQL /
SQLite where declared types allow it; otherwise document). Reproduce first:
the same key in two spellings, an older event in one after a newer one in
the other → applied today, `Skipped(StaleSequence)` after. Existing lanes
under non-canonical keys: detect at start-up and refuse with exit 4 and
"rebuild this table", never re-key silently. rc.2 notes: a "check your
data" line for Postgres users with UUID keys sent in mixed case. PR, merge
when every required check is green, then STOP (the owner tags rc.2).

Then (the owner, after #47, before rc.2), one PR: non-canonical lanes at
start-up are re-keyed in place in one transaction, each change logged, when
canonicalizing a table's lanes produces no collisions; refused with exit 4
only on collisions, naming the table and the colliding keys (rebuild for
SQLite / Postgres, empty-and-replay for MySQL); tests for both cases on all
three backends; the rc.2 notes say the "keys always sent as strings" case
upgrades automatically. MySQL's 1213 retry at start-up backs off (100 ms,
200 ms, 400 ms …) and logs each retry with its attempt number. Drop
"(draft)" from the rc.2 notes, close this record. Merge when every required
check is green; then tag `v1.0.0-rc.2` as a pre-release.

## Acceptance criteria

- [x] Failing tests first: the new tests fail on unchanged main.
- [x] Postgres: `uuid` (and a domain over it) keys lower-case hyphenated,
  accepting exactly Postgres's input forms; integer keys canonical.
- [x] SQLite (integer affinity) and MySQL (`tinyint` … `bigint`) integer keys
  canonical; every other key as sent, documented.
- [x] Both paths: one event at a time and batched.
- [x] Start-up check on all three backends (#47: refused every non-canonical
  lane; superseded by the next two).
- [x] Non-canonical lanes with no collision are re-keyed in place, one
  transaction per table, sequences kept, each change logged; tested on
  SQLite, Postgres, MySQL and through the CLI.
- [x] Colliding lanes are refused (exit 4), naming the table, each colliding
  pair and the repair, with nothing changed; tested on the same four.
- [x] MySQL start-up retries a deadlock with backoff (100, 200, 400, 800 ms),
  logging each attempt.
- [x] Docs and rc.2 notes, with the "check your data" lines; "(draft)"
  dropped.
- [x] Gates and Docker suites green locally (Verification); #47 merged with
  every required check green; this PR merges only on the same condition
  (the ruleset requires them).

## Decisions

- **Only the entity key is made canonical, not the row values.** The
  database already reads every accepted spelling into the same row (Postgres
  parses the uuid, SQLite and MySQL convert to the integer); the lane is what
  compared as sent. So `SqlPlan::canonicalize_key` changes `entity_key` and
  leaves `key_values` and the write alone.
- **In each adapter, right after `plan_event`**, from the column types the
  adapter reads: core cannot know them. `plan_event` is unchanged (a new
  argument would break semver); `canonicalize_key` is a new method. An
  out-of-tree backend that does not call it keeps keys as sent.
- **Postgres's own uuid input rules**, in core (`canonical_uuid`): any case,
  braces, hyphens after any group of four digits or none; not `urn:uuid:`.
  The Postgres bind now uses the same parser, so the key and the value
  written always agree on what is a UUID.
- **Integers**: an integer, an integral float (`7.0`) or a string of digits
  with an optional sign (`"007"`, `"+7"`) becomes the integer; anything else
  stays as sent, for the store to judge (SQLite keeps `"seven"` as text).
  Postgres integer columns take JSON integers only, so its keys were already
  canonical; the rule is applied the same way for uniformity.
- **The start-up check is a format refusal** (`FormatError`, so exit 4 and
  `PrepareFailure::refused`). It runs per mapped table in `prepare`, after
  `ensure_schema`. `kulyrax rebuild` stays usable: its runtime maps the
  shadow tables only, which do not exist when it prepares (and empty lookups
  are not cached, so the shadow's types are read once it does).
- **Cost of the check**: SQLite reads every lane key of each mapped table
  with a typed key, stopping at the first bad one; Postgres and MySQL filter
  on the server with `strict_key_pattern` (`!~` / `NOT REGEXP`; MySQL's
  `entity_key` is `utf8mb4_bin`, so case-sensitive) and check only the
  candidates exactly.
- **MySQL has no rebuild**: its refusal says to empty the table, delete its
  lanes and replay.
- **Re-key unless two lanes become one** (the owner's follow-up). A lane
  whose canonical key no other lane of the table (same facet) holds or
  becomes can only be that key's lane, so moving it loses nothing; where
  two meet, only the history can say which sequence is right, so that stays
  a refusal. `rekey_plan` in core decides for all three backends; each
  backend runs it in one transaction per table holding the guard table's
  write lock (SQLite `BEGIN IMMEDIATE`, Postgres `LOCK … SHARE ROW
  EXCLUSIVE`, MySQL the candidates and targets `FOR UPDATE`), re-reading the
  candidates inside it, so a concurrent start cannot interleave. The log line
  is written after the commit.
- **MySQL `prepare` retries a deadlock** (error 1213, SQLSTATE 40001), up to
  5 attempts, waiting 100, 200, 400, 800 ms (`retry_backoff`), each retry
  logged with its attempt number. Concurrent first starts deadlocked once in
  the suite run (Verification). MySQL documents 1213 as retryable, and every
  step of `prepare` can run again (create-if-not-exists, insert-if-absent,
  checks, the re-key's own transaction). Recognised from the error text
  (`ERROR 1213 (40001)`), as `my_err` keeps only text.

## Verification

| Check | Command / source | Result |
|---|---|---|
| Before the fix | the new tests copied into a worktree of unchanged main (`605cee7`), its own target directory; `cargo test` for `kulyrax-core --test sql_canonical_keys`, `kulyrax-adapter-postgres --test pg_types`, `kulyrax-adapter-mysql --test mysql_canonical_keys`, `kulyrax-cli --test exit_codes`, against `kx-pg` / `kx-mysql` | every new test failed (7): SQLite `["Created", "Created"]` for `"7"` then `7`; MySQL the same, **row `(7, "older")`**; Postgres the upper-case uuid then the lower-case one: both `Created`, **row holds the older event's data**; no refusal at start on any backend; the CLI run exited 0 with the stray lane. The existing tests in those files passed |
| After: core | `cargo test -p kulyrax-core --lib adapter::sql::exec`; `--test sql_canonical_keys` | 9 passed (uuid forms as Postgres reads them, integer forms, stored-key checks, the pattern); 3 passed: `"7"` then `7` / `"007"` / `7.0` → `Skipped(StaleSequence)`, row `(7, "newer")`, both paths; a `["7"]` lane refused (`AdapterError::Format`, names `table t`, the key, `kulyrax rebuild`), left in place; a TEXT key compared as sent |
| After: CLI | `cargo test -p kulyrax-cli --test exit_codes exit_4_on_lanes_keyed_as_sent_until_rebuilt` | passed: a `["8"]` lane → `run --once` exits 4 naming `table nums` and `kulyrax rebuild`; `kulyrax rebuild` exits 0; the next `run --once` exits 0 |
| Gates | scratchpad `e1-gates.sh` | fmt, clippy `-D warnings`, clippy `unstable-pb`, rustdoc: ok; workspace 172 binaries, 695 passed, 0 failed; 6 examples build |
| Docker suites | scratchpad `docker-suites.sh`, `suite-runs/keys-20261130-111142` | postgres 55 (`pg_types` 7: the two new tests pass), redis 28, mongodb 31, elasticsearch 20, neo4j 35, source-postgres 18, ingest 17, cli 43 passed. mysql 37/1: `mysql_format::concurrent_first_starts_leave_one_marker`, 4 of 8 concurrent `prepare`s failed `ERROR 1213 (40001): Deadlock found when trying to get lock` |
| That deadlock | the test alone, 20 runs on the fix and 20 on unchanged main (its own worktree and target directory) | 20/20 and 20/20 passed. Rare (1 in 26 runs on the fix), and not shown to be this change or not: the start-up check adds an `information_schema.COLUMNS` read beside the DDL other starts run. Fixed in `prepare` either way (Decisions) |
| After the retry | `cargo test -p kulyrax-adapter-mysql --no-fail-fast -- --test-threads=1` | 39 passed (unit tests include `a_deadlock_is_recognised_for_a_retry`); `mysql_canonical_keys` 2 passed |
| Re-key: core | `cargo test -p kulyrax-core --lib adapter::sql::exec`; `--test sql_canonical_keys` | 10 passed (`lanes_rekey_unless_two_become_one`); 4 passed: `["7"]`, `["008"]` re-keyed to `[7]`, `[8]` with their sequences, an older event then `Skipped(StaleSequence)`; `["7"]` beside `[7]` refused naming both, nothing changed |
| Re-key: CLI | `cargo test -p kulyrax-cli --test exit_codes` | 11 passed: `["8"]` → exit 0, output has `sqlite adapter sql: table nums: guard lane key ["8"] -> [8]`; `["7"]` beside `[7]` → exit 4 naming `table nums`, `["7"] and [7]`, `kulyrax rebuild`; rebuild exits 0; the next run exits 0 |
| Re-key: Postgres, MySQL | `pg_types`, `mysql_canonical_keys` against `kx-pg` / `kx-mysql` | 8 passed (upper-case uuid lanes re-keyed; two cases of one uuid refused); MySQL re-keyed and colliding cases passed, `retries_back_off_by_doubling_from_100_ms` passed. A first Postgres run failed only on row order (`ORDER BY` under the database collation); the test now sorts in Rust |
| Re-key: gates | scratchpad `e1-gates.sh`, log `rekey-gates.log` | clippy `-D warnings`, clippy `unstable-pb`, rustdoc: ok; workspace 172 binaries, 702 passed, 0 failed; 6 examples build. `fmt --check` failed on one SQLite edit; `cargo fmt` applied, `cargo fmt --check` then ok (a formatting-only change) |
| Re-key: Docker suites | scratchpad `docker-suites.sh`, `suite-runs/rekey-20261130-145558` | postgres 56, mysql 41, redis 28, mongodb 31, elasticsearch 20, neo4j 35, source-postgres 18, ingest 17, cli 44 passed, 0 failed |

## Risks and open questions

- Keys of other types still compare as sent (text, `numeric`, enums, UUIDs
  in MySQL `BINARY(16)` / `CHAR(36)` or SQLite): documented.
- A store whose integer keys were always sent as strings (`"7"`): its lanes
  are re-keyed on the first rc.2 start (#47 refused it; fixed here).
- A re-key of a large table holds the guard table's write lock for its one
  transaction, delaying other writers on that store at start-up; documented
  in the rc.2 known limits.
- `dry-run` shows the entity key as planned, before the backend makes it
  canonical (it opens no database).

## Outcome

Keys of uuid and integer SQL columns are in canonical form on all three
backends, on both paths (#47). Lanes an earlier version keyed as sent are
upgraded in place at start, each change logged, unless two collide, which is
refused with exit 4 naming the pairs and the repair (branch
`fix/rekey-lanes`, the last change before rc.2). MySQL's start-up deadlock
retry backs off from 100 ms and logs each attempt. The rc.2 notes are final.
CI on the PR is recorded on the PR itself.
