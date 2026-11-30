---
status: completed
---

# Postgres: uuid keys and other non-native column types (rc.2)

## Objective

The owner's real-world test of rc.1 (2026-11-30): a Postgres table with a
`uuid` primary key fails, and key columns are not typed like other columns.
Instructions, in short: reproduce first (per-event and batched paths); one
conversion path for keys and values, the same error for a column missing
from the table; a `uuid` type, validated and bound as a real uuid; every
other non-native type bound as text with an explicit cast to the column's
type (from the catalog, quoted safely) in INSERT, UPDATE, WHERE and ON
CONFLICT, and in the batched `unnest` path; invalid values fail the event
with Postgres's error, naming the column; tests (uuid PK insert/update/
delete, uuid FK, numeric, jsonb, an enum, both paths, an invalid UUID);
check MySQL and SQLite for the same key-column inconsistency; docs and rc.2
notes; PR, merge when every required check is green.

## Acceptance criteria

- [x] Failing tests first, on both paths (`pg_types.rs`, run against
  unchanged main).
- [x] One conversion for key and value columns (`bind_column`); a mapped
  column missing from the table is the same error for both.
- [x] `uuid`: validated, bound as `uuid`; an invalid one fails the event
  naming the column and the value.
- [x] Other non-native types: text cast to the column's `format_type`, per
  event (`$n::text::<type>`) and batched (`u.cN::<type>` after `unnest`).
- [x] Tests for every type the owner listed, both paths; all green.
- [x] MySQL and SQLite checked (Verification).
- [x] Docs (mapping reference, Column types) and the rc.2 notes.
- [x] Gates and Docker suites green; PR; merged with every required check
  green.

## Decisions

- **Cast after `unnest`, not before.** The owner's instruction reads "cast
  each column from text[] to its real type". Casting the array
  (`$3::text[]::integer[][]`) would make `unnest` flatten an array column's
  values to single integers. The batch passes `text[]` and casts each row's
  value in the select list (`SELECT u.c3::integer[] FROM unnest(...) AS
  u(...)`): the same cast, per value, which keeps arrays whole.
- **`$n::text::<type>`, not `$n::<type>`.** A cast on a bare parameter makes
  Postgres infer the parameter as that type, so a text bind is refused
  (observed: `error serializing parameter 1`). The double cast keeps the
  parameter text.
- **Type names from `format_type(atttypid, atttypmod)`**: the catalog's own
  spelling, identifiers already quoted, never event data. The only text from
  outside the mapping that reaches SQL.
- **UUID forms**: those the `uuid` crate parses (hyphenated, simple, braced,
  `urn:uuid:`, any case). Postgres also accepts a hyphen after any group of
  four digits; those are refused, naming the column.
- **NULL** binds as an any-type null (`AnyNull`): `None::<&str>` was
  accepted only for text parameters, a third bug found by the reproduction.
- **Postgres errors keep the server's message** (`describe`): the driver's
  `Display` said only "db error".

## Verification

| Check | Command / source | Result |
|---|---|---|
| Reproduction (an earlier draft of the tests) | `cargo test -p kulyrax-adapter-postgres --test pg_types`, unchanged adapter, `kx-pg` | 5/5 failed. Per event: every non-native type `error serializing parameter N`, uuid included. Batched: `commit_batch: ... db error`, batch lost. Also: a JSON `null` in `timestamptz` / `date` failed per event (`None::<&str>` bound to a typed parameter) |
| The final tests, before the fix | the final `pg_types.rs` copied into a worktree of unchanged main (`ddf92b8`), the same command | 5/5 failed (`uuid_primary_key_and_column`, `an_invalid_uuid_fails_the_event_naming_the_column`, `uuid_forms`, `other_common_types`, `primary_keys_of_cast_types`); 55 `error serializing parameter N` in the log |
| The final tests, after | the same, on the fix | 5/5 passed (39.6 s): uuid PK + uuid FK insert/update/delete, invalid UUID in the key and in the FK column (event fails naming `'id'` / `'owner'` and `uuid`, the valid event beside it written), UUID forms; `numeric(10,2)`, `numeric`, `jsonb`, `json`, `timestamptz`, `date`, `bytea`, `inet`, `interval`, an enum, `integer[]`, `text[]`, `integer[][]` as values (insert NULL, update, delete; an invalid value fails naming `'v'`); `numeric`, enum and `uuid`-domain primary keys. Each on both paths; a valid batch commits without a rollback |
| Unit tests | `cargo test -p kulyrax-adapter-postgres --lib`; `cargo test -p kulyrax-core --lib` (`casts_go_on_the_placeholders_they_name`) | 8 passed; core below (gates) |
| Gates | scratchpad `e1-gates.sh` | fmt, clippy `-D warnings`, clippy `unstable-pb`, rustdoc: ok; workspace 170 binaries, 683 passed, 0 failed; 6 examples build |
| Docker suites | scratchpad `docker-suites.sh`, `suite-runs/uuid2-20261130-093317` and `uuid3-20261130-094819` | mysql 36, redis 28, mongodb 31, elasticsearch 20, neo4j 35, source-postgres 18, ingest 17, cli 42 passed. postgres: 52/1 the first time, then 53/0. The one failure, `pg_rebuild_swaps_the_shadow_table_in`, counted 4 indexes for 2: its check (`pg_indexes WHERE tablename = $1`) counts every schema, and the local database's `public` held a same-named table from an old run (Windows reused the process id in the name `t_<pid>_<n>`; 400 such tables). Local clutter and a test that counts across schemas, not this change; the re-run (another pid) passed. A first suite run did not compile: my "before" run had shared this worktree's target directory and left main's `kulyrax-core` there; `cargo clean -p kulyrax-core` fixed it |
| CI coverage | `.github/workflows/ci.yml`, the backend jobs' `--test` lists, against each crate's `tests/` | the Postgres job ran `pg_backend`, `pg_rename` and `pg_format` only, so neither `pg_types` nor G0's `pg_column_types` ran in CI (the workspace job has no database: they skip); the Neo4j job missed G0's `neo4j_edge_labels`. All three added. The MySQL job runs the whole crate; Redis, MongoDB and Elasticsearch list every suite that needs a server |
| CI on #45 (recorded afterwards) | `gh pr checks 45`, head `427ec4b`; the `test (postgres)` and `test (neo4j)` job logs | 18/18 green. The Postgres job ran `pg_types` (5 passed, 11 s) and `pg_column_types` (2 passed); the Neo4j job ran `neo4j_edge_labels` (3 passed). Merged `d829442` (merge commit, `--match-head-commit`) |
| MySQL | `crates/adapters/mysql/src/lib.rs` `execute_write`, `delete_row` (read) | keys and values both through `json_to_value`; no type introspection; a missing column is MySQL's own `Unknown column` error for both. No inconsistency |
| SQLite | `crates/core/src/adapter/sql/sqlite.rs` `execute_write`, `delete_row` (read) | keys and values both `scalar_to_string`, bound as text; column affinity applies to the comparison. No inconsistency |

## Risks and open questions

- Keys compare as sent (the guard keeps the event's key text): a UUID sent
  in two cases is two guard lanes for one row. Pre-existing, core; in the
  docs and the rc.2 known limits.

## Outcome

Fixed in #45, merged `d829442`. On Postgres, `uuid` is bound as a real uuid
and every other non-native type is bound as text and cast to the column's
own type, the same for key and value columns, one event at a time and
batched. NULL binds for any type, and errors name the column. CI now runs the
Postgres and Neo4j suites it had been skipping. The rc.2 notes are drafted in
`RELEASES/v1.0.0-rc.2.md`. Still open: keys compare as sent (recorded under
Risks).
