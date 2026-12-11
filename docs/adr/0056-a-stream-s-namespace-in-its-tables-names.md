# ADR 0056: A stream's namespace in its tables' names

Status: proposed, 2026-12-11.

## Context

A source names a stream by a namespace, such as a database schema, and a name within it:
`shop.items` is the stream `items` in the namespace `shop`. Streams shown alike may be distinct:
`public."a.b"` and `"public.a".b` both show as `public.a.b`.

A destination keeps a pipeline's tables where its configuration says, as the Postgres destination
keeps them in the one schema `schema` names, under the privileges `check` verifies there. SQL
reads a `.` in a name as a qualifier, so a table named `shop.items` in one identifier is read by
`SELECT … FROM shop.items` as another table.

A table's path keys its state records, the SQL catalog's rows and the files destination's
manifest, and decides which tables a reset drops and which child tables a merge would leave
behind. The engine names a table from its path (ADR 0009) and records that name for good
(ADR 0005).

## Decision

- **A table's path holds its stream's namespace.** `TablePath` is the stream's namespace, if it
  has one, then its name and one segment per child level. It is built from the stream
  (`TablePath::of`), never from its shown name. So `shop.items` and the child table `items` of a
  stream `shop` are two paths, as are the tables of `public."a.b"` and `"public.a".b`. A path
  without a namespace is stored as before. The wire carries it as `TablePath.namespace`.
- **A namespace is the outermost level of a table's name.** Naming joins the namespace, the name
  and each level's keys with `__`, escaping each `__` inside one of them, as a column path is
  joined. `shop.items` asks for `shop__items`, and its array `tags` for `shop__items__tags`.
  Every destination creates that identifier where its configuration says, as the Postgres
  destination does in `schema`. Naming never writes a `.` that the source did not write. Of two
  paths asking for one name, the later takes a hash.
- **Rejected:**
  - The shown name as one identifier: SQL reads its `.` as a qualifier, so
    `SELECT … FROM shop.items` reads another table.
  - A schema per namespace by default: it needs `CREATE` on the database, during a run for a CDC
    source's new schema, and a SQL destination assumes one schema throughout. It stays open as an
    opt-in that the destination declares, the engine records for each table, and a run refuses
    to change.
  - A table name per stream: it may come later as a requested identifier, refused where it
    differs from the recorded one.

## Consequences

- A path in a namespace is stored as `{"namespace":"shop","segments":["items","tags"]}` and a
  path outside any as its segments, `["orders","lines"]`, and no other form is read, so one path
  has one key in state, in a SQL catalog and in a files manifest. A stream outside any namespace
  keeps its table's path, name and records.
- Distinct streams load distinct tables, however they are shown, so a plan never refuses two
  streams for their tables. A reset takes the tables in its stream's namespace whose path begins
  with its name, and leaves those of a stream shown as it is.
- The protocol carries the namespace as `TablePath.namespace`, at major version 9.
- Every stream of a Postgres source lands with its schema in front, `public__orders` rather than
  `orders`, in the destination's one schema, which needs no privilege beyond those `check`
  verifies. A destination's identifier length holds the namespace and the name together: Postgres's
  63 bytes cut a longer pair, and of two cut alike, the later takes a hash.
- The name a table records never moves (ADR 0005), so this rule is final for every table it has
  named. A schema per namespace and a table name per stream apply, when they come, only to
  tables not yet recorded.
