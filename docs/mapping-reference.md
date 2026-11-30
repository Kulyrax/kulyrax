# Mapping reference

Every field a mapping file can declare, per storage kind. See
[`docs/concepts.md`](concepts.md) for the concepts these fields implement
(`decide()`, guard lanes, facets) before reading this as a lookup table.

All four kinds share the same vocabulary for `version`, `operation`,
`on_existing`, `permanent`, `facet`, and `requires_capabilities` — only the
identity/body fields differ (`table`+`primary_key`+`columns` vs.
`collection`+`id`+`document` vs. `namespace`+`key`+`value` vs. the graph
`kind`-tagged node/edge fields).

Mapping files live under `mappings/<kind>/` (`sql`, `document`, `keyvalue`,
`graph`) and end in `.yaml` or `.yml`. Group them into subfolders however you
like, for example `mappings/sql/orders/order_created.yaml`: the folder layout
has no meaning, because each file names its own `event`. The storage kind comes
from the top-level folder only. Anything whose name starts with `.` is skipped,
as are files with other extensions. Two files for the same event in one kind
fail loading, and the error names both files.

`sql/` and `document/` must exist (they may be empty); `keyvalue/` and `graph/`
are optional. An event that routing sends to an adapter but that has no loaded
mapping fails validation at startup with `Missing<Kind>Mapping`.

## Routing (`routing.yaml`)

Routing decides which adapters each event type reaches. The config names the
file, relative to the config file itself:

```yaml
# config.yaml
routing:
  file: routing.yaml
```

```yaml
# routing.yaml: event_type: [adapter ids it reaches]
UserRegistered: [sql-primary]
UserEmailChanged: [sql-primary, doc-readmodel]
```

Each adapter id must match an `id:` under `adapters:` in the config. An event
type that isn't listed reaches no adapter. The file must end in `.yaml` or
`.yml`; a `routing.json` from an older version fails at startup with a message
explaining the conversion.

Every file you write for Kulyrax (config, routing, mappings) is YAML. Events
stay JSON, because that is the contract with producers.

## Shared fields

| field | required | default | meaning |
|---|---|---|---|
| `event` | yes | — | the `event_type` this mapping matches. One mapping file per event type per adapter. |
| `version` | yes | — | target schema version this mapping projects into (≥ 1). Feeds the upcaster chain when an incoming event's `version` differs. |
| `operation` | no | `upsert` | `upsert` (create/update) or `delete` (tombstone). A `delete` mapping's body must resolve only the identity — no columns/document/value/properties beyond what identity needs. |
| `on_existing` | no | `ignore` | `upsert`-only. `ignore`: first write for an entity wins, later ones are `SkipIdempotent`. `replace`: sequence-gated full overwrite. |
| `permanent` | no | `false` | `delete`-only. Marks the tombstone permanent — every later event for this key is rejected forever, no resurrection. |
| `facet` | no | none (default facet) | names an independent partial-update lane on the same entity (see [Facets](concepts.md#facets)). Omit for the mapping that owns the whole entity. |
| `requires_capabilities` | no | `[]` | list of `write` / `idempotent` / `upsert` / `transactions` / `delete` — validated at startup against the adapter this mapping routes to; a missing capability fails config validation, not a runtime write. |

## SQL (`mappings/sql/`)

| field | required | meaning |
|---|---|---|
| `table` | yes | target table name. Kulyrax does not create it — you own the schema. |
| `primary_key` | yes | a column name, or a YAML list of column names for a composite key. Every listed column must also be a key in `columns`. |
| `columns` | yes | map of `column: path`. `payload.<field>` / `metadata.<field>` path expressions resolve each column's value from the event. |

```yaml
event: UserRegistered
table: users
primary_key: id
version: 1
columns:
  id: payload.id
  name: payload.name
```

Composite key and a full-replace update:

```yaml
event: OrderLineUpdated
table: order_lines
primary_key: [order_id, line_no]
version: 1
on_existing: replace
columns:
  order_id: payload.order_id
  line_no: payload.line_no
  qty: payload.qty
```

Delete — body is exactly the primary key:

```yaml
event: OrderCancelled
table: orders
primary_key: id
version: 1
operation: delete
permanent: true
columns:
  id: payload.id
```

### Column types (Postgres)

The Postgres backend reads each mapped table's column types when it first
writes to it, and converts every mapped column the same way, key or value,
one event at a time or batched. A mapped column that is not in the table
fails the event, naming the column and the table.

| column type | the event's value | written as |
|---|---|---|
| `smallint`, `integer`, `bigint` | a JSON integer that fits | that integer |
| `real`, `double precision` | a JSON number | that number |
| `boolean` | `true` / `false` | that boolean |
| `timestamptz` | an RFC 3339 string (`2026-11-30T10:00:00+05:00`) | that instant |
| `timestamp` | `YYYY-MM-DDTHH:MM:SS` or `YYYY-MM-DD HH:MM:SS` | that time |
| `date` | `YYYY-MM-DD` | that date |
| `text`, `varchar`, `char`, `citext`, `name` | any scalar | its text |
| `uuid` (and a domain over it) | a UUID string: hyphenated, simple (32 hex digits), or braced, any case | a `uuid` |
| `json`, `jsonb` | any JSON value | that JSON (a JSON string stays a JSON string: `"x"`) |
| arrays (`integer[]`, `text[]`, `integer[][]`, …) | a JSON array, or a string holding a Postgres array literal (`{1,2}`) | an array of the element type |
| anything else: `numeric`, `bytea`, `inet`, `interval`, enums, domains, user types | a scalar, as Postgres reads its text (`bytea` takes `\x…` hex) | parsed by Postgres as the column's type, as a literal would be |

A JSON `null` writes SQL `NULL` in any column. A value that does not fit its
column fails its event, and only that event: a batch holding one is rolled
back and sent again one event at a time. The error names the column, its
type and the value; for the last row, it is Postgres's own error, such as
`column 'amount' (numeric(10,2)): invalid input syntax for type numeric:
"twelve"`.

SQLite and MySQL bind values without reading the column types: SQLite as
text, with the column's affinity applied; MySQL as the JSON value's own type,
with MySQL's conversions.

### Keys in canonical form (SQL)

Each entity's guard lane is keyed by its primary-key values. Where the
column's type says two spellings are one row, they are one lane: the key is
put in canonical form first, so an older event in one spelling after a newer
one in another is skipped as stale.

| backend | key column | canonical form |
|---|---|---|
| Postgres | `uuid` (or a domain over it) | lower-case, hyphenated. Accepted: what Postgres accepts (any case, braces, hyphens after any group of four digits, or none); anything else fails the event |
| Postgres | `smallint`, `integer`, `bigint` | the integer (these columns take JSON integers only) |
| SQLite | a declared type containing `INT` (integer affinity) | the integer, for an integer, an integral float (`7.0`) or a string of digits with an optional sign (`"007"`); other values as sent |
| MySQL | `tinyint` … `bigint` | the same as SQLite |
| all | anything else (text, `numeric`, enums, MySQL `BINARY(16)` / `CHAR(36)` UUIDs, …) | as sent: send each key in one form |

The row itself is written from the values as sent; the database reads them
into the same row.

**Lanes from earlier versions.** Before 1.0.0-rc.2, keys were kept as sent.
At start, the SQLite, Postgres and MySQL backends look for lanes of a mapped
table whose key is not in canonical form.

- **No collisions:** if no two of them are one key in canonical form (and
  none is already stored under its canonical key), they are re-keyed in
  place, in one transaction per table, keeping their sequences. Each change
  is logged on standard error:
  `kulyrax: <backend> adapter <id>: table <table>: guard lane key <old> -> <new> (canonical form)`.
- **Collisions:** otherwise the start is refused (exit 4), naming the table
  and each pair of colliding keys, and nothing changes. Merging two lanes
  would keep one sequence and lose the other. Rebuild the table from the
  full history (`kulyrax rebuild`, SQLite and Postgres). MySQL has no
  rebuild: empty the table, delete its lanes
  (`DELETE FROM kulyrax_projection_state WHERE target_table = '<table>'`)
  and replay the history.

## Document (`mappings/document/`)

The identical mapping file routes to either document backend — `file`
(file-backed) or `mongodb` — chosen by which adapter
`routing.yaml` points the event type at. Nothing in the mapping itself names
a backend; on MongoDB, `document` becomes the document's fields directly
(the projected value *is* the Mongo document, keyed by `_id: <id>`) and a
named `facet` becomes a server-side `$set` instead of a read-merge-write.

| field | required | meaning |
|---|---|---|
| `collection` | yes | output subdirectory under the document adapter's root (file), or the target MongoDB collection name (MongoDB). |
| `id` | yes | path expression resolving the entity's identity (must be a JSON scalar). |
| `document` | yes for `upsert` | a JSON-like template; leaf values are `payload.`/`metadata.` paths, resolved recursively. Must be empty (`null`/`{}`/`[]`) for `operation: delete`. |

```yaml
event: UserRegistered
collection: users
id: payload.id
version: 1
document:
  id: payload.id
  name: payload.name
  address:
    city: payload.city
```

Named facet — shallow-merges only its own top-level keys into the existing document:

```yaml
event: ProfileUpdated
collection: users
id: payload.id
version: 1
facet: profile
document:
  bio: payload.bio
```

## Key-value (`mappings/keyvalue/`)

The identical mapping file routes to either KV backend — `keyvalue` (file-backed)
or `redis` — chosen by which adapter `routing.yaml` points the event
type at. Nothing in the mapping itself names a backend.

| field | required | meaning |
|---|---|---|
| `namespace` | yes | keyspace segment — the KV analog of a SQL `table` / document `collection`. On Redis this is the value key's prefix (`{namespace}:{key}`); the guard lives at `__kulyrax:guard:{namespace}:{key}`. |
| `key` | yes | path expression resolving the entity's identity. |
| `value` | yes for `upsert` | a JSON-like template, same leaf-path rules as `document`. Empty for `operation: delete`. |

```yaml
event: SessionStarted
namespace: sessions
key: payload.session_id
version: 1
value:
  user_id: payload.user_id
  started_at: payload.started_at
```

## Graph (`mappings/graph/`)

A graph mapping is a `kind`-tagged union: one of `node`, `edge` or
`subgraph` per mapping file. The identical mapping file routes to either graph backend
— `graph` (file-backed) or `neo4j` — chosen by which adapter
`routing.yaml` points the event type at. On Neo4j, `label`/`edge_type`
become the node label / relationship type directly, `properties` become the
record's properties, and a node's `key` (or an edge's resolved identity)
becomes its `id` property.

**`kind: node`** — a node *is* an entity, so facets apply the same as SQL/document/KV:

| field | required | meaning |
|---|---|---|
| `label` | yes | node label. |
| `key` | yes | path expression resolving the node id (scalar). |
| `properties` | yes for `upsert` | JSON-like template, same leaf-path rules. |

```yaml
kind: node
event: UserRegistered
label: User
key: payload.id
version: 1
properties:
  name: payload.name
```

**`kind: edge`** — identity is `[edge_type, from_label, from, to_label, to]`
plus an optional `discriminator` for parallel edges (a multigraph). Edges are
not faceted. A node is its label and its id, so an edge names both for each
end: `User u1` and `Org u1` are different nodes, and an edge between two
`User`s never touches an `Org`.

| field | required | meaning |
|---|---|---|
| `edge_type` | yes | edge type/label. |
| `from_label` | yes | label of the source node. |
| `from` | yes | path expression resolving the source node id. |
| `to_label` | yes | label of the target node. |
| `to` | yes | path expression resolving the target node id. |
| `discriminator` | no | extra key component distinguishing parallel edges between the same ordered pair. |
| `properties` | no | JSON-like template for edge properties; without it the edge has none. |

An edge may arrive before its nodes. Neo4j then creates placeholder nodes with
the mapped labels and ids, and the real nodes merge into them when they arrive;
the file store indexes the edge under each endpoint's label and id, so the
node, once written, owns it (deleting the node deletes it). A mapping without
`from_label` or `to_label` is refused when the mappings are loaded (exit 2).

```yaml
kind: edge
event: UserFollowed
edge_type: FOLLOWS
from_label: User
to_label: User
from: payload.follower_id
to: payload.followee_id
version: 1
properties:
  since: payload.followed_at
```

**`kind: subgraph`** — several records from one event, such as a node and its
edges. `records` lists `kind: node` and `kind: edge` mappings with every field above
except `event` and `version`, which they take from the subgraph. Each record keeps
its own guard lane and is decided on its own at the event's sequence, so a record
that is already up to date is skipped while the others are written. They are
applied in order, in one transaction: if one fails, none of the event's records is
written. The event's outcome is `created` if any record was created, else
`updated`, else `deleted`, else the first record's skip.

| field | required | meaning |
|---|---|---|
| `records` | yes | node and edge mappings, at least one, applied in this order. |

```yaml
kind: subgraph
event: OrderPlaced
version: 1
records:
  - kind: node
    label: Order
    key: payload.order_id
    on_existing: replace
    properties:
      total: payload.total
  - kind: node
    label: Customer
    key: payload.customer_id
    properties:
      name: payload.customer_name
  - kind: edge
    edge_type: PLACED
    from_label: Customer
    to_label: Order
    from: payload.customer_id
    to: payload.order_id
```

The adapter needs the capabilities of every record (here `upsert`, for the
`on_existing: replace` order). `dry-run` lists each record's write.

Two records that resolve to the same lane (the same node twice, say, because two
`key` paths hold the same id) are decided in order at the one event sequence: the
first is written, and the second is skipped as stale. Validation can't detect this,
since keys are resolved from the payload.

## Names

What a name in a mapping may be, per backend. Each rule is checked when the
adapter is prepared, before anything is written; a name outside it stops the
start-up with an error naming it. Values from events (keys, ids) are a separate
matter, covered at the end.

### Names Kulyrax keeps for itself

A mapping may not target what Kulyrax keeps its own data in. Such a mapping
file is refused when the mappings load, before any adapter starts: the error
names the file, the key and the name, and the CLI exits `2`. A mapping built
in code (not loaded from a file) is refused by the adapter's `prepare`.

| Mapping kind | Key | Reserved |
|---|---|---|
| SQL | `table` | `kulyrax_projection_state` (guards), `kulyrax_format` (format marker), 0.12's guard table name (now its tombstone), `kulyrax_tombstone_tmp` (the tombstone's temporary name), and any name ending in `__kulyrax_rebuild` (rebuild shadows). Compared without case, since Postgres folds unquoted names and MySQL compares them without case. A schema-qualified table is judged by its table part. |
| Document | `collection` | `kulyrax_projection_state`, `kulyrax_format`, 0.12's guard collection name (now its tombstone), `kulyrax_tombstone_tmp`: MongoDB's guards, format marker, 0.12 tombstone and its temporary name, and Elasticsearch's format-marker index. One list for every document backend, compared without case. |
| Document | a top-level field of `document` | any name starting with `__kulyrax`: Elasticsearch keeps each document's guard in `__kulyrax_guard`. |
| Key-value | `namespace` | any name starting with `__kulyrax`: Redis keeps guards under `__kulyrax:guard:` and its format marker at `__kulyrax:format`. |
| Graph | a node's `label` | any label starting with `__Kulyrax` (Neo4j's guard and format-marker labels) or with 0.12's guard-label prefix. Labels are case-sensitive, so these are too. |

0.12's names (its guard table, collection and label, and its file-store
directory) are listed in the
[rc.1 notes, "Upgrading from 0.12.1"](../RELEASES/v1.0.0-rc.1.md#upgrading-from-0121).

File stores need no entry: their names may not contain `.`, so none can be
`.kulyrax` or 0.12's directory.

### File stores (`file`, `keyvalue`, `graph`)

A key-value `namespace`, a document `collection`, a graph `label` or
`edge_type` becomes a directory under the store's root, so it must:

- be 1 to 64 bytes of ASCII letters, digits, `_` and `-` (so no `/`, `.`, `:`
  or spaces);
- not be a Windows device name (`con`, `prn`, `aux`, `nul`, `com1`–`com9`,
  `lpt1`–`lpt9`, in any case).

Two names that are one directory on a case-insensitive file system are refused
together (`Users` and `users`), and so are two adapters on one root that would
write the same directory (a key-value namespace and a document collection both
named `users`).

### SQL (`sqlite`, `postgres`, `mysql`)

`table`, every column name and `primary_key` are written into SQL unquoted, so
each must be a plain identifier: ASCII letters, digits and `_`, not starting
with a digit. A table may be `schema.table`, each part a plain identifier.

### Redis

A `namespace` must be non-empty, contain no `:`, and not start with `__kulyrax`
(above). Values live at `<namespace>:<key>`, guards under `__kulyrax:guard:` and
the format marker at `__kulyrax:format`, so such a namespace could meet another
namespace's keys, the guards or the marker.

### Neo4j

A `label` or `edge_type` must be non-empty and contain no backtick: it is
written into Cypher between backticks.

### MongoDB and Elasticsearch

No rule on collection or index names beyond the reserved ones (above); they
reach the driver as data.

### Values from events

Keys, document ids and node ids come from the payload and can be any string:

- **File stores** encode them into file names. Ids made of lowercase letters,
  digits, `_`, `-`, `@` and inner `.` keep their names; any other byte becomes
  `^` and two hex digits (`User` → `^55ser`), and ids too long for a file name
  are hashed. No id can leave the store's root, and two different ids never
  share a file, even on a case-insensitive file system.
- **Elasticsearch** refuses the document ids `.` and `..` (the event fails):
  they are URL dot segments and would address another endpoint. Any other id
  is sent percent-encoded.
- **SQL and Neo4j** bind event values as parameters; **Redis** and **MongoDB**
  use them as keys and fields as they are.

## Next

- [`docs/concepts.md`](concepts.md) for `decide()`, the guard, and facets.
- [`examples/`](../examples/) for complete, runnable configs using several
  of these fields together.
