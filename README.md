# Kulyrax

[![CI](https://github.com/Kulyrax/kulyrax/actions/workflows/ci.yml/badge.svg)](https://github.com/Kulyrax/kulyrax/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#status)

**Kulyrax** deterministically projects events into SQL, document, key-value, and graph
stores using explicit, schema-driven mappings. It is **projection-only**: it consumes an
event log it does not own and never produces, buffers, or stores events itself (see
[`architecture.md` §1.1](architecture.md)).

[▶ Your read model is just a projection (1-min video)](https://youtu.be/2QscvJPQ9so)

Every storage kind has a real database backend, not just a file-backed default — SQL on
SQLite, Postgres, or MySQL; key-value on Redis; document on MongoDB or Elasticsearch;
graph on Neo4j — all behind the exact same sequence-gated idempotency model, alongside
file-backed document, key-value and graph adapters. Adding another is a public
extension point, not a fork: see
[`docs/writing-a-backend.md`](docs/writing-a-backend.md).

## Install

Download the archive for your platform from the
[latest release](https://github.com/Kulyrax/kulyrax/releases/latest), unpack it, and
put `kulyrax` on your `PATH`. One binary, every backend included.

| Platform | Archive |
|---|---|
| Linux x86_64 | `kulyrax-<version>-x86_64-unknown-linux-gnu.tar.gz` |
| macOS, Apple Silicon | `kulyrax-<version>-aarch64-apple-darwin.tar.gz` |
| macOS, Intel | `kulyrax-<version>-x86_64-apple-darwin.tar.gz` |
| Windows x86_64 | `kulyrax-<version>-x86_64-pc-windows-msvc.zip` |

Each archive has a `.sha256` file next to it. The binaries are not code-signed yet, so
macOS and Windows will ask you to confirm the first run.

**Or build from source** with Rust 1.89 or newer (no `protoc` install needed):

```sh
cargo install --git https://github.com/Kulyrax/kulyrax kulyrax-cli
```

## Start your own project

```sh
kulyrax init my-project
cd my-project
kulyrax run --config config.yaml --mappings mappings --once
```

`init` writes a config, a routing file, one mapping and two sample events, all
commented. It projects into JSON files under `./out` so it runs with no database;
the config shows how to add SQLite. It refuses to overwrite existing files.

## Quickstart

```sh
git clone https://github.com/Kulyrax/kulyrax.git
cd kulyrax
bash examples/sqlite-quickstart/run.sh
```

That's it — three events go in, a projected SQLite table comes out:

```
OK — app.db.users matches expected/users.txt:
u1|Ada|ada.lovelace@example.com
u2|Grace|grace@example.com
```

What just ran, unpacked (all under [`examples/sqlite-quickstart/`](examples/sqlite-quickstart/)):

```sh
kulyrax run --config config.yaml --mappings mappings --once
```

- **`config.yaml`** points at a `sqlite` adapter and a `directory` event source.
- **`mappings/sql/user_registered.yaml`** and **`user_email_changed.yaml`** map
  `event_type` → SQL columns, one file per event type.
- **`routing.yaml`** says which adapters each event type reaches.
- **`events/events.ndjson`** is the input — three NDJSON events.

**You create the tables, Kulyrax fills them.** Kulyrax never creates or migrates your
read-model schema; it only creates its own bookkeeping table (`kulyrax_projection_state`).
That's why `run.sh` calls `dbtool init` to create `users` before the run. Without it,
every event fails because the table doesn't exist.

Same event, three other storage kinds, one call each: `examples/postgres/` (a real
transactional Postgres backend), `examples/embedded/` (call `kulyrax-core` as a library,
no CLI), `examples/grpc-producer/` (stream events into a long-lived `kulyrax ingest`
service instead of reading a file).

## Reading a Postgres outbox

If your service writes its events to an outbox table in its own Postgres database
(13 or newer), Kulyrax can read it directly:

```yaml
sources:
  - type: postgres_outbox
    id: orders-outbox
    state_dir: ./.kulyrax/state      # Kulyrax's checkpoint and lock, not your database
    config:
      url: ${OUTBOX_DATABASE_URL}
      table: public.outbox
      sequence_column: id            # a serial / identity column: the order and each event's sequence
      # columns: { event_id, event_type, payload, metadata, version } default to those names
```

Kulyrax only reads the table (a role with `SELECT` is enough) and never deletes or
updates a row: cleaning the outbox stays your job. At start-up it checks the table,
the columns, and that the sequence behind `sequence_column` has `INCREMENT 1` and
`CACHE 1`. A missing value (an insert still in flight, or rolled back) holds delivery
until no transaction that could still insert it is running and `gap_grace_ms`
(default 1 s) has passed, then is skipped; if it
commits after all within `watch_retention_ms` (default one hour), it is delivered
late, logged, and counted in `kulyrax sources`. One process reads a source at a time.
Details: [decision record](docs/ledger/decisions/2026-11-24-postgres-outbox-source.md).

## Changing a running project

Config, routing and mappings are read when a process starts. A long-running
`kulyrax run` (without `--once`) or `kulyrax ingest` picks up edits when you ask:

```sh
kulyrax reload --config config.yaml
```

The process re-reads and validates everything between batches, builds the new
adapters, and switches over. If anything is invalid it keeps running on the previous
configuration and `reload` prints why (exit 2). Changing `sources:` needs a restart.
Pass the same config file the process was started with.

A changed SQL mapping only applies to new events. To re-project the whole history
with it, rebuild the adapter's tables:

```sh
kulyrax rebuild --config config.yaml --mappings mappings --events history/ --adapter sql
```

The history is projected into shadow tables (`<table>__kulyrax_rebuild`) while
readers keep the current ones, then each table and its guard lanes are swapped in
with one transaction. SQLite and Postgres. Hard limits:

- **Every other writer to those tables must be paused** for the whole rebuild. If one
  wrote meanwhile, the swap is refused and nothing changes.
- **Tables it can't rebuild are refused up front,** before anything is created,
  naming each object: on Postgres a dependent view, a foreign key into or out of
  the table, or a `serial` / identity column; on SQLite a view or trigger that uses
  the table, or a foreign key pointing at it.

## Why Kulyrax exists

A single event often needs to reach a SQL table (transactions), a document store (read
models), a key-value store (fast lookups), and a graph (relationships) — and that
fan-out logic tends to get duplicated across services, implemented inconsistently, and
be hard to reason about when something fails. Kulyrax centralizes it with deterministic
routing, explicit mappings, and a startup-time validation pass, so a redelivered or
out-of-order event is a clean, explainable skip rather than a duplicate write.

## Core principles

- **Event-first** — routing is by `event_type`, never content or metadata heuristics.
- **Deterministic** — no implicit behavior; the same event log always produces the same
  projected state.
- **Schema-explicit** — mappings are declared YAML, not inferred from payloads.
- **Fail fast** — bad config, unroutable events, and missing adapter capabilities are
  caught at startup, not mid-run.
- **Storage-agnostic** — adapters define *how* to write; mappings define *what*.

## How it compares

| Tool | What it does | Use it instead of Kulyrax when… |
|---|---|---|
| **Debezium** | Captures row changes from a database's log and publishes them as events. | You need to *produce* events from an existing database. It sits upstream of Kulyrax, not in its place. |
| **Kafka Connect** | Moves records between Kafka and other systems through per-connector sinks. | You are already on Kafka and an off-the-shelf sink does what you need. Kulyrax has no Kafka source yet ([roadmap](ROADMAP.md)). |
| **Materialize** | A streaming SQL database that keeps views over streams up to date inside itself. | You need joins or aggregates across streams, queried from Materialize. |
| **Kulyrax** | Projects each event into read models in *your* stores (SQL, document, key-value, graph) with one mapping format, one per-entity sequence guard against duplicates and reordering, and dependency order across targets. | You own the event log and want idempotent read models in several databases without writing projection code. |

## What Kulyrax is not

Not a streaming platform (no Kafka-alternative ambitions), not an ETL/ELT tool, not a
workflow engine, not a database, not a schema-inference system. It prefers explicitness
over convenience throughout.

## Learn more

- [`docs/concepts.md`](docs/concepts.md) — the mental model: the event envelope,
  `sequence` vs `position`, the guard, facets, `decide()`.
- [`docs/mapping-reference.md`](docs/mapping-reference.md) — every mapping field, per
  storage kind, with examples, and the [rules for names](docs/mapping-reference.md#names)
  (namespaces, collections, tables, columns, labels) each backend checks at start-up.
- [`docs/required-grants.md`](docs/required-grants.md) — what the database user Kulyrax
  connects as must be allowed to do, per backend, and Redis's eviction policy.
- [`architecture.md`](architecture.md) — the three-part structure (engine / sources /
  adapters), dependency rules, and open-source vs. product scope.
- [`docs/producer-contract.md`](docs/producer-contract.md) — the ordering/delivery
  assumptions a producer must satisfy.
- [`proto/README.md`](proto/README.md) — write a non-Rust producer against the gRPC
  ingestion contract.
- [`docs/writing-a-backend.md`](docs/writing-a-backend.md) — add a real database
  backend for a storage kind Kulyrax doesn't ship, without forking the crate.
- [`ROADMAP.md`](ROADMAP.md) — where things stand and what's still open.

## Contributing

Bug reports, mapping-reference corrections, and new backends are all welcome — see
[`CONTRIBUTING.md`](CONTRIBUTING.md) for dev setup and the PR process, and
[`docs/writing-a-backend.md`](docs/writing-a-backend.md) specifically for adding a
database backend.

## Status

Latest release notes: **[`RELEASES/v1.0.0-rc.2.md`](RELEASES/v1.0.0-rc.2.md)** (fixes since rc.1; see "Check your data"). Upgrading from 0.12.1: read [`RELEASES/v1.0.0-rc.1.md`](RELEASES/v1.0.0-rc.1.md) first ("Data correctness: check your data", then the upgrade guide). The last security release is [`v0.12.1`](RELEASES/v0.12.1.md).

Kulyrax is a **1.0 release candidate**. The public Rust API, the YAML files, the
CLI and its exit codes, the gRPC contract and the persisted formats are what
1.0 freezes under semver ([`docs/stability.md`](docs/stability.md)). A release
candidate may still change where testing shows it must; the release notes say
what changed.

### Known limits

- **File stores** (`file`, `keyvalue`, `graph`) are for development and small
  workloads: under about 1,000 events/s on the reference laptop. Use a database
  backend in production.
- **One reader per source.** Each source takes a lock; a second Kulyrax process
  on the same source is refused. There is no multi-node mode.
- **The Postgres outbox source needs Postgres 13 or later.**
- **No published benchmarks** yet.

### Known issues in earlier releases

Three bugs could write wrong data without an error. They are fixed in
1.0.0-rc.1, whose notes say how to check your data and repair it:
[Data correctness: check your data](RELEASES/v1.0.0-rc.1.md#data-correctness-check-your-data).

- **Postgres, v0.12.1 and v0.12.2:** with a table of the same name in
  another schema, values could be cast to that table's column types.
- **Neo4j, v0.9.0 to v0.12.2:** an edge could attach to another label's node
  with the same id, or miss its nodes when it arrived before them.
- **File graph store, v0.9.0 to v0.12.2:** deleting a node could delete the
  edges of another label's node with the same id.

Security problems: see [`SECURITY.md`](SECURITY.md). What the database user
needs: [`docs/required-grants.md`](docs/required-grants.md).

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at your
option.
