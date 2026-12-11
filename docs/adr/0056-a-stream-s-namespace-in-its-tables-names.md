# ADR 0056: A stream's namespace in its tables' names

Status: accepted, 2026-12-11.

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
(ADR 0005). A run's report, its live status and a reset by name name a stream as it is shown.

## Decision

- **A table's path holds its stream's namespace.** `TablePath` is the stream's namespace, if it
  has one, then its name and one segment per child level. It is built from the stream
  (`TablePath::of`), never from its shown name. So `shop.items` and the child table `items` of a
  stream `shop` are two paths, as are the tables of `public."a.b"` and `"public.a".b`. A path
  without a namespace is stored as its segments. The wire carries the namespace as
  `TablePath.namespace`.
- **A namespace is the outermost level of a table's name.** Naming joins the namespace, the name
  and each level's keys with `__`, escaping each `__` inside one of them, as a column path is
  joined. `shop.items` asks for `shop__items`, and its array `tags` for `shop__items__tags`.
  Every destination creates that identifier where its configuration says, as the Postgres
  destination does in `schema`. Naming never writes a `.` that the source did not write.
- **Of two paths asking for one name, the later to be named takes a hash.** A stream's table is
  named as its load is planned, in plan order. A child table is named as its first rows arrive,
  so of two child tables first loaded together that ask for one name, such as the array `tags`
  of `shop.items` and the array `tags` below the array `items` of a stream `shop`, either may
  keep the name in a fresh load. A name a commit records never moves.
- **One plan never holds two streams shown alike.** They have tables of two paths, but a run's
  report and status and a reset by name could not tell them apart, so the plan refuses the later
  as `plan_streams_shown_alike`. Two pipelines may load them.
- **No load stands on tables under a shown name.** Tables recorded outside any namespace under a
  namespaced stream's shown name, one segment, as `["shop.items"]`, reach no path of its own. A
  table under a shown name is the stream of no namespace's where state records one, and otherwise
  the namespaced streams' shown as it. A run refuses as `table_path_superseded`:
  - a recorded namespaced stream with tables under its shown name, which its load would leave
    behind, whether it has reads, a table of its own, both or neither;
  - a namespaced stream whose reads stand on tables under its shown name that a stream of no
    namespace holds, with no table of its own;
  - a stream of no namespace, recorded nowhere, at whose path state records tables a namespaced
    stream shown as it, with no table of its own, may hold.

  A reset of the namespaced stream with its tables drops those under its shown name, after which
  it loads from its beginning into a table of its own. A reset that would drop tables under a
  shown name that another stream shown alike may hold, whose reads stand on them, is refused as
  `stream_ambiguous`, unless it resets both. That takes their identities, through the Rust or
  Python API: the command line names a stream as it is shown, and a shown name that names two is
  refused, never guessed (ADR 0054). A stream of no namespace may take over tables under its name
  that a namespaced stream with a table of its own leaves: refusing it there too would refuse
  streams that hold nothing of another's.
- **Rejected:**
  - The shown name as one identifier: SQL reads its `.` as a qualifier, so
    `SELECT … FROM shop.items` reads another table.
  - A schema per namespace by default: it needs `CREATE` on the database, during a run for a CDC
    source's new schema, and a SQL destination assumes one schema throughout. It stays open as an
    opt-in that the destination declares, the engine records for each table, and a run refuses
    to change.
  - A table name per stream: it may come later as a requested identifier, refused where it
    differs from the recorded one.
  - Keying the report, the status and resets by a stream's parts: the refusal of streams shown
    alike in one plan keeps every shown name a key, at the cost of a pipeline per such stream.

## Consequences

- A path in a namespace is stored as `{"namespace":"shop","segments":["items","tags"]}` and a
  path outside any as its segments, `["orders","lines"]`, and no other form is read, so one path
  has one key in state, in a SQL catalog and in a files manifest. A stream outside any namespace
  has the path `[name]` and lands under its name.
- A reset takes the tables in its stream's namespace whose path begins with its name, and leaves
  those of a stream of the same name in another namespace, or shown as it is. `state reset`
  lists each stream it reset by its identity, and each table it dropped by its path.
- The protocol carries the namespace as `TablePath.namespace`, at major version 9.
- Every stream of a Postgres source lands with its schema in front, `public__orders` rather than
  `orders`, in the destination's one schema, which needs no privilege beyond those `check`
  verifies. A destination's identifier length holds the namespace and the name together: Postgres's
  63 bytes cut a longer pair, and of two cut alike, the later takes a hash.
- The name a table records never moves (ADR 0005), so this rule is final for every table it has
  named. A schema per namespace and a table name per stream apply, when they come, only to
  tables not yet recorded.
