---
status: in-progress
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

## Acceptance criteria

- [x] Failing tests first: the new tests fail on unchanged main.
- [x] Postgres: `uuid` (and a domain over it) keys lower-case hyphenated,
  accepting exactly Postgres's input forms; integer keys canonical.
- [x] SQLite (integer affinity) and MySQL (`tinyint` … `bigint`) integer keys
  canonical; every other key as sent, documented.
- [x] Both paths: one event at a time and batched.
- [x] Start-up check on all three backends: a non-canonical lane is refused
  (exit 4), naming the table, the key and the repair; nothing re-keyed.
- [x] Docs and rc.2 notes, with the "check your data" lines.
- [ ] Gates and Docker suites green; PR; merged with every required check
  green.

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
- **MySQL `prepare` retries a deadlock** (error 1213, SQLSTATE 40001), up to
  5 times, 25 ms × attempt apart. Concurrent first starts deadlocked once in
  the suite run (Verification). MySQL documents 1213 as retryable, and every
  step of `prepare` can run again (create-if-not-exists, insert-if-absent,
  checks). Recognised from the error text (`ERROR 1213 (40001)`), as
  `my_err` keeps only text.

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

## Risks and open questions

- Keys of other types still compare as sent (text, `numeric`, enums, UUIDs
  in MySQL `BINARY(16)` / `CHAR(36)` or SQLite): documented.
- A store whose integer keys were always sent as strings (`"7"`) never had
  two lanes for one key, but is refused once all the same: its lanes are not
  canonical. The rebuild fixes it; the rc.2 notes say so.
- `dry-run` shows the entity key as planned, before the backend makes it
  canonical (it opens no database).

## Outcome
