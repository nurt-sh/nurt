# ADR 0002: Connector contract shape

Status: accepted, 2026-09-23.

## Context

Streams registered as methods (`Streams::new().add("tickets", Self::tickets)`) would read well,
but stable Rust cannot store a borrowed-argument `async fn` with a `Send` future behind a name
without boxing tricks that leak into author code.

## Decision

- Each stream is a type implementing `ReadStream<S>`, with its own `Cursor` type and
  `CURSOR_VERSION`; `Streams::new().with(TicketsStream)` registers it.
- Author traits declare `-> impl Future<Output = _> + Send`; authors write `async fn`. The SDK
  boxes futures only at the engine-facing traits (`Source`, `Destination`).
- `nurt-connector` re-exports the Arrow crates its traits take and give, `arrow_array`,
  `arrow_buffer` and `arrow_schema`, so a connector builds batches at the SDK's version of Arrow
  without naming it. These crates rather than the `arrow` umbrella keep a connector's build to
  what the SDK compiles already; a connector that needs more of Arrow depends on it at the same
  version.
- `ConnectorErrorKind` has `Fenced` (a stale session's commit) and `Stopped` (the engine asked a
  read to stop) beside its other kinds; the SDK turns `Stopped` into a clean end of a read the
  engine asked to stop, and fails any other read with it, as the engine does, so a source that
  says it was stopped unasked leaves its partition unfinished rather than done.
- A `ConnectorError` keeps what classifies it apart from its one-line message: its kind, code,
  limit, wait, hint and causes. Its hint, `with_hint`, says how its user may mend it, as `list
  fewer schemas`, apart from the message and its subject: a host keeps it as connector text, as it
  keeps the message, and a report gives it as the connector's words. It takes an `Option` of a
  hint as readily, and no hint, `None` or nothing but whitespace, leaves the error the hint it
  has, so a hint only some failures have is one call and never drops one; `with_code` takes an
  `Option` of a code alike, `None` leaving the code it has. A hint that gives a statement to run
  names what its user may see as its system's syntax quotes a name, never with `in_quotes`, and
  leaves what must never be shown, as a role's name, as a placeholder in angle brackets: ``GRANT
  USAGE ON SCHEMA "sales" TO <role>``. `context` names a subject before the message, `table
  orders: …`, and keeps all of them, so a connector says where an error arose without making
  another error that would drop them; `ContextExt::at`, in the prelude, the way a connector
  reaches it, since `Result` is std's and takes no inherent method, does so on a connector's own
  result, named apart from the `context` that anyhow, eyre and snafu give every result so the two
  never meet. `with_subject` names what an error is about, as `table "orders"`, first and once: an
  error about a subject keeps it, so each layer that works on a table names it with no check of
  what the error already says, and what `context` names follows it; `ContextExt::about` does so on
  a result. The subject is kept at the start of the message, where it shows, and crosses the wire
  as a part of the error of its own as well, so a host keeps it as it keeps the message and a
  served connector's error is about the subject an in-process one is about. `with_kind` gives a
  connector's own error another kind and keeps the rest, as `with_code` gives it another code, so
  an error classified where it was met, as a server's refusal, is re-kinded where the connector
  knows more, never formatted into a new one's message, which would keep its words alone.
  `without_hint` drops a hint that no longer fits a re-kinded error, and `with_retry_after` gives
  one made `RateLimited` the wait its remote asked for, which a connector classifying its server's
  refusal of a connection past its limit knows. `ResultExt` classifies a foreign error, which
  becomes the cause of a new one, so on a connector's own error it would drop what classifies it.
  A value beyond a limit is `exceeds`, of kind `Data`, and a configured value beyond one
  `config_exceeds`, of kind `Config`: each coded `limit_exceeded` (`LIMIT_EXCEEDED`) and carrying
  the limit it passed, which that code always does.
- A value, a row or a column a destination does not store, or a source reads that its column's
  Arrow type does not hold, is a `Data` error coded from the SDK's names for refused values,
  which every connector shares and a host keeps as they are. Each is defined by the refusal,
  and where more than one fits, the first of these wins, listed in one place, on
  `ConnectorError`:
  1. `limit_exceeded`: a size or a count beyond a numeric limit, as a row's bytes, with the
     limit;
  2. `type_unstorable`: a batch's column of an Arrow type its table's column does not hold when
     the batch is written;
  3. `text_unstorable`: text holding a character the destination's text does not store;
  4. `value_out_of_range`: a value beyond the range its column holds, as a decimal of more
     integer digits;
  5. `value_unrepresentable`: a value within that range its column would hold only as another
     or not at all, as one finer than it keeps or an infinite date.

  A type a destination never stores it leaves out of its capabilities' `types`, and the engine
  lowers a column of it before a table or a batch holds it; a schema change asking for one
  anyway is `Unsupported`. A message naming a column, or a row by its key, quotes it with
  `in_quotes`, in the prelude (ADR 0043).
- Every code the SDK gives a connector's error, and every code it names for a connector to
  give, is a documented constant of `nurt_connector::codes`, named after its text, saying its
  kind, what it means and what its user does. `codes::ALL` lists each once with the kinds of
  error that carry it and who gives it (`codes::By`): the connector itself, or a part of the SDK
  on its behalf, as its configuration's parse (`config_invalid`), every source's adapter
  (`cursor_version`, `unknown_stream`), `sqlgen` or the merge; the protocol's and the host's
  codes are listed apart, as given by `Serve` and `Host`. `codes::given_by(parts)` answers which
  reach a connector that uses those parts, so a connector's guide is held to the SDK's answer
  rather than a list of its own. A host keeps every listed code as it is, since a code is a name
  that says nothing of what a connector was sent. The codes of a connection to a database or a
  service, as `connection_lost`, `login_failed`, the TLS codes, the timeouts, `deadlock` and
  `too_many_connections`, are named once there, each of the kind a retry or the user mends, so
  a second connector refuses as the first does; a code only one system has stays its
  connector's own.
- What a connector was told to reach and cannot is coded with the SDK's names for it too, each
  defined by what it means rather than by where a connector first met it, so every database
  connector says it alike: `schema_missing`, `table_missing` and `column_missing`, `Config`
  errors for a schema, a table or a column its system does not hold, and `permission_denied`, an
  `Auth` error for what its credentials may not do, a policy that shows them less than the whole
  of what they read, as row-level security binding a role does, among it: `Auth` is what the
  credentials' grants mend, and `Config` what the configuration does. `column_missing` is a
  `Data` error where a commit's table lacks a column its rows were written with. What a source
  would read as a stream, as a table, whose name no `StreamName` takes is refused by every
  source alike, as the `Config` error `stream_name_invalid` that
  `ConnectorError::stream_name_invalid` makes, its message saying why, the character that made
  it no stream's quoted with `in_quotes`, and the reason its cause: left out, it would go unread
  unseen, and a name made up for it could be another stream's. What would never be a stream, as
  a hidden file is to the files source, is no stream whatever its name, and is not refused. What
  a source would read as a partition whose name no `PartitionId` takes it refuses alike, as the
  `Config` error `partition_id_invalid` that `ConnectorError::partition_id_invalid` makes. Each
  identifier's limit is a constant of `nurt_connector::limits`, `MAX_PARTITION_ID_BYTES` and
  `MAX_STREAM_NAME_BYTES` among them, and either refusal of a name past its limit carries it, as
  `exceeds` carries one. A host keeps a limit only under a name the protocol gives one: it names
  a partition id's, `partition id bytes`, so a served source's refusal of one reaches its host
  with its limit, and names no stream name's, so a refusal of one reaches it without.
- A read's request names the columns its stream excludes (`ReadRequest::exclude`,
  `Emitter::excluded`). A source may leave them out, as a database source leaves them out of its
  query, and the SDK projects every batch it pushes without them before anything holds it, so a
  served source's batches carry none of them; a JSON push keeps them, for the engine's shredder
  to skip.
- Destinations store state as opaque `StateRecord { key, value }` pairs; the engine owns their
  encoding (`StateEntry`), so destinations never interpret state.
- `discard_staged` is not reachable from the engine-facing session: the SDK calls it inside
  `open`, so no engine code path can skip it.
- The `testing` feature certifies connectors in-process. Destination clauses read published data
  through a `Probe` the connector author supplies.
- The workspace allows `clippy::unused_async_trait_impl`: implementing an async trait method
  with `async fn` is correct even when that implementation never awaits.

## Consequences

Stream registration is one type per stream rather than one method. Cursor types are checked at
compile time per stream, and cursor format changes are explicit.
