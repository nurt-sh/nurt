//! What a source's read handler writes to.

mod admit;
mod cut;
#[cfg(test)]
mod tests;

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use serde::Serialize;

use crate::cursor::Cursor;
use crate::error::{ConnectorError, Result, ResultExt};
use crate::exclusion::Exclusion;
use crate::sink::{Headroom, PartitionSink, Push, SourceEvent};
use admit::Admitted;

/// Sends one partition's data and checkpoints to the engine, with cursors of type `C`.
///
/// Every method fails with a [`Stopped`](crate::ConnectorErrorKind::Stopped) error once the
/// engine asks the read to stop; returning that error with `?` ends the read cleanly.
#[derive(Debug)]
pub struct Emitter<C> {
    sink: PartitionSink,
    cursor_version: u16,
    follow: bool,
    resumes: bool,
    /// The schema of the batch last checked, whose schema message was found within limits.
    schema: Option<SchemaRef>,
    /// Whether a batch was left with some of its pieces pushed and not the rest, a call pushing
    /// them dropped or failed between them: nothing may follow those rows.
    torn: bool,
    cursor: PhantomData<fn(&C)>,
}

impl<C: Serialize> Emitter<C> {
    pub(crate) fn new(sink: PartitionSink, cursor_version: u16, follow: bool) -> Self {
        Self {
            sink,
            cursor_version,
            follow,
            resumes: false,
            schema: None,
            torn: false,
            cursor: PhantomData,
        }
    }

    /// Says the host gave the read a cursor.
    pub(crate) fn resuming(mut self, resumes: bool) -> Self {
        self.resumes = resumes;
        self
    }

    /// Whether the host gave the read a cursor to start from; where it gave none, the read's
    /// cursor is the stream's default, and its host is heard for no position until the read
    /// sends a checkpoint.
    pub fn resumes(&self) -> bool {
        self.resumes
    }

    /// Whether the engine asks this read to follow its unbounded partition once caught up,
    /// waiting for more until asked to stop, rather than return once caught up to where the
    /// source stood when the read started ([`ReadRequest::follow`](crate::ReadRequest::follow)).
    pub fn follows(&self) -> bool {
        self.follow
    }

    /// The top-level columns the stream excludes, which a read may leave out of what it sends,
    /// as a database source leaves them out of its query ([`ReadRequest::exclude`]).
    ///
    /// Whatever it sends, every batch it pushes is projected without them here, before anything
    /// holds it; a JSON push keeps them, and the engine skips their values as it shreds it.
    ///
    /// [`ReadRequest::exclude`]: crate::ReadRequest::exclude
    pub fn excluded(&self) -> &Exclusion {
        self.sink.excluded()
    }

    /// The limits the engine holds this read's pushes to: a JSON push's bytes and a value's
    /// nesting among them, which an encoder outside this crate keeps within before it pushes,
    /// and the frame a batch is cut to, which a source sizing its batches aims at.
    pub fn limits(&self) -> crate::Limits {
        self.sink.limits()
    }

    /// Resolves once the engine asks the read to stop, or stops listening: a read waiting for
    /// data selects on it, and returns.
    pub async fn stopped(&self) {
        self.sink.stopped().await;
    }

    /// Whether the engine has asked the read to stop, or stopped listening, by now.
    pub(crate) fn stop_asked(&self) -> bool {
        self.sink.is_stopped()
    }

    /// Pushes `rows`, each a JSON object, as JSON lines for the engine to infer their schema; an
    /// empty slice pushes nothing.
    ///
    /// A row that is not an object refuses the push, sending nothing, with a data error coded
    /// `json_not_object`.
    pub async fn rows<T: Serialize>(&mut self, rows: &[T]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut json = Vec::new();
        for (row, number) in rows.iter().zip(1_usize..) {
            let start = json.len();
            // serde_json, not sonic-rs: rows holding serde_json's raw values or arbitrary-precision
            // numbers serialize through its private tokens, which sonic-rs writes out as objects.
            serde_json::to_writer(&mut json, row).data("serializing rows")?;
            // The engine reads a push that opens with an array as that array's elements.
            if json.get(start) != Some(&b'{') {
                return Err(
                    ConnectorError::data(format!("row {number}: not a JSON object"))
                        .with_code("json_not_object"),
                );
            }
            // A raw value is written as it was given, and a line end in it lies between tokens;
            // serde_json escapes every line end it writes inside a string.
            for byte in &mut json[start..] {
                if *byte == b'\n' {
                    *byte = b' ';
                }
            }
            json.push(b'\n');
        }
        self.json(Bytes::from(json)).await
    }

    /// Pushes raw JSON: an array of objects or newline-delimited objects.
    pub async fn json(&mut self, json: Bytes) -> Result<()> {
        self.untorn()?;
        self.sink.limits().admit_json(json.len())?;
        self.sink.send(SourceEvent::Push(Push::Json(json))).await
    }

    /// Pushes an Arrow batch, without the columns the stream excludes; an empty batch pushes
    /// nothing.
    ///
    /// A source sizes its batches to about the [`limits`](Self::limits)' `frame_bytes` of data,
    /// built any way, Arrow's builders included:
    ///
    /// - A batch within a frame, its schema and dictionaries among what it keeps alive, is held
    ///   as it is. The spare capacity of the buffers it alone holds, as builders leave them, is
    ///   given back first where it is material, so it is held, and charged, for what its data
    ///   takes.
    /// - A batch beyond a frame is cut into pieces of consecutive rows, each the longest a frame
    ///   holds, and pushed in turn, as a served read's batch is cut on the wire. Each piece is a
    ///   copy that keeps alive its own rows, the schema, and a copy of the values of each of its
    ///   dictionary fields, one a field however many share them.
    /// - Refused before anything is pushed, `LIMIT_EXCEEDED` against `frame_bytes`, so the read
    ///   may go on: a batch with a row no frame holds beside what every piece keeps, or with a
    ///   dictionary that does not fit in a frame beside the schema and every field's copy, as
    ///   one of about half a frame does not.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe only within a frame. The pieces of one batch go one after another, nothing
    /// else between them, and a call dropped or refused after some of them went leaves its read
    /// unable to send anything more, since what followed would follow rows that never went:
    /// every later call fails, as does the read's end, `Internal`, or `Stopped` once the engine
    /// asked the read to stop.
    pub async fn batch(&mut self, batch: RecordBatch) -> Result<()> {
        self.untorn()?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = self.sink.projection().arrow(batch)?;
        let admitted = admit::admit(batch, self.sink.holds_whole(), &self.sink.limits())?;
        self.check_schema(admitted.schema())?;
        self.push(admitted, Push::Arrow).await
    }

    /// Pushes a change batch, which the engine validates where it reads it, without the columns
    /// the stream excludes; an empty batch pushes nothing.
    ///
    /// It is held to the limits, and cut, as [`batch`](Self::batch) holds and cuts a batch.
    pub async fn changes(&mut self, batch: RecordBatch) -> Result<()> {
        self.untorn()?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = self.sink.projection().changes(batch)?;
        let admitted = admit::admit(batch, self.sink.holds_whole(), &self.sink.limits())?;
        self.check_schema(admitted.schema())?;
        self.push(admitted, Push::Changes).await
    }

    /// Pushes `admitted`, as `push` makes a push of a batch: whole, or each of its pieces in turn.
    async fn push(&mut self, admitted: Admitted, push: fn(RecordBatch) -> Push) -> Result<()> {
        let mut pieces = match admitted {
            Admitted::Whole(batch) => return self.sink.send(SourceEvent::Push(push(batch))).await,
            Admitted::Cut(pieces) => pieces,
        };
        // Once a piece went, the batch is torn until its last has.
        while let Some(piece) = pieces.next()? {
            self.sink.send(SourceEvent::Push(push(piece))).await?;
            self.torn = true;
        }
        self.torn = false;
        Ok(())
    }

    /// Refuses a call, or a read's end, after a batch was left with some of its pieces pushed and
    /// not the rest; the engine's request to stop is answered as it is.
    pub(crate) fn untorn(&self) -> Result<()> {
        if !self.torn {
            return Ok(());
        }
        if self.stop_asked() {
            return Err(ConnectorError::stopped());
        }
        Err(ConnectorError::internal(
            "a batch was left with some of its pieces pushed and not the rest, a push of them \
             dropped or refused between them: the read sends nothing after them",
        ))
    }

    /// Checks that `schema`, as the message that carries it, is within the sink's limit on schema
    /// bytes; a schema equal to the schema checked last, its metadata included, is not checked
    /// again.
    fn check_schema(&mut self, schema: &SchemaRef) -> Result<()> {
        if self
            .schema
            .as_ref()
            .is_some_and(|checked| Arc::ptr_eq(checked, schema) || **checked == **schema)
        {
            return Ok(());
        }
        let message = nurt_wire::schema_message_bytes(schema);
        self.sink.limits().admit_schema(message)?;
        self.schema = Some(Arc::clone(schema));
        Ok(())
    }

    /// Seals everything pushed since the last checkpoint; a restart resumes from `cursor`.
    ///
    /// A read that finishes its partition sends none after its last push, so the partition is
    /// recorded done ([`ReadStream::read`](crate::ReadStream::read)).
    ///
    /// A cursor too long, or one that does not encode, is refused before anything is sent, as
    /// [`check_cursor`](Self::check_cursor) says, and the read may go on.
    pub async fn checkpoint(&mut self, cursor: &C) -> Result<()> {
        self.untorn()?;
        let cursor = self.encoded(cursor)?;
        let answers = self.sink.pending_barrier();
        self.sink
            .send(SourceEvent::Checkpoint { cursor, answers })
            .await
    }

    /// Checks that a checkpoint at `cursor` is one [`checkpoint`](Self::checkpoint) sends,
    /// sending nothing: refused as it refuses it, a cursor longer than the read's
    /// [`limits`](Self::limits)' `cursor_bytes`, or than the protocol's
    /// [`CURSOR_BYTES`](crate::limits::CURSOR_BYTES), as `Data` coded
    /// [`LIMIT_EXCEEDED`](crate::LIMIT_EXCEEDED) carrying that limit and its encoded length, and
    /// one that does not encode as `Internal`.
    ///
    /// A source that passes over a checkpoint whose cursor is too long, or refuses one before
    /// the rows it would follow are pushed, asks here rather than measure the SDK's encoding:
    ///
    /// ```
    /// use nurt_connector::{Emitter, Result};
    ///
    /// /// Checkpoints at `value` where a checkpoint holds it, and passes over one that does not.
    /// async fn checkpointed(out: &mut Emitter<String>, value: &String) -> Result<()> {
    ///     if out.check_cursor(value).is_ok() {
    ///         out.checkpoint(value).await?;
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn check_cursor(&self, cursor: &C) -> Result<()> {
        self.encoded(cursor).map(drop)
    }

    /// `cursor` encoded as a checkpoint sends it, within the read's limits and the protocol's.
    fn encoded(&self, cursor: &C) -> Result<Cursor> {
        let cursor = Cursor::encode(self.cursor_version, cursor)?;
        self.sink.limits().admit_cursor(cursor.bytes().len())?;
        Ok(cursor)
    }

    /// Whether the engine is waiting for a checkpoint at the next safe point.
    pub fn checkpoint_due(&self) -> bool {
        self.sink.pending_barrier().is_some()
    }

    /// Tells the engine the stream's partitions changed, as a topic's whose partitions were
    /// increased or a consumer's rebalanced: a run that follows its source plans the stream
    /// again now, rather than at its next interval.
    pub async fn replan(&mut self) -> Result<()> {
        self.untorn()?;
        self.sink.send(SourceEvent::Replan).await
    }

    /// Tells the engine how many records this read is behind its source's newest, as the source
    /// measures it, and how much more its retention keeps before it drops where the read stands:
    /// the engine reports the stream's lag and least headroom from them.
    pub async fn behind(&mut self, records: u64, headroom: Headroom) -> Result<()> {
        self.untorn()?;
        self.sink
            .send(SourceEvent::Behind { records, headroom })
            .await
    }
}
