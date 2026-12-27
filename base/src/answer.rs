//! How an answer's rows are written, in every format a door sends: JSON, a text table, Arrow, CSV, TSV, NDJSON,
//! Parquet, Excel and the console's typed answer, whole or in pieces. In every build (no lake), so a page writes the
//! bytes a node writes (designs/l2-b4-front-and-web.md).

use anyhow::Result;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::json as arrow_json;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::ident;
use serde_json::{json as j, Value};
use std::sync::Arc;

// ---------------------------------------------------------------- the formats
//
// Each format an answer is sent in is one entry: its name (`?format=`), its content type, how a piece of it is written
// when it is sent in pieces, and how the whole answer is written. A door asks `format` for the entry by name. The
// built-in formats are `FORMATS`; an extension adds one to the registry's `Formats` (the Excel workbook, `xlsx.rs`).

/// One answer format.
pub struct Format {
    /// What `?format=` names it.
    pub name: &'static str,
    pub content_type: &'static str,
    /// How a piece of it is written (`Encoding`); none for a format rendered whole: a text table, a typed answer, a
    /// Parquet or an Excel file is one thing to its reader.
    pub shape: Option<Shape>,
    /// The whole answer's bytes, from its parts.
    whole: Encode,
}

/// An answer's bytes from its parts: its schema, its rows and its status (`Answer`'s), and where a typed answer's rows
/// are kept for its later pages.
pub type Encode = fn(&SchemaRef, &[RecordBatch], &Status, Keep<'_>) -> Result<Vec<u8>>;

/// The formats, JSON first: an answer is JSON when no format is named, or one this build doesn't have.
const FORMATS: &[Format] = &[
    Format { name: "json", content_type: "application/json", shape: Some(Shape::Json), whole: |_, b, _, _| json(b) },
    Format { name: "table", content_type: "text/plain", shape: None, whole: |_, b, _, _| Ok(pretty_format_batches(&b.iter().map(|b| as_text(b, Written::Text).map(|t| t.into_owned())).collect::<Result<Vec<_>>>()?)?.to_string().into_bytes()) },
    Format { name: "typed", content_type: "application/json", shape: None, whole: |_, b, _, keep| typed(b, SHOWN, keep) },
    Format { name: "arrow", content_type: "application/vnd.apache.arrow.stream", shape: Some(Shape::Arrow), whole: |_, b, _, _| arrow_stream(b) },
    Format { name: "csv", content_type: "text/csv; charset=utf-8", shape: Some(Shape::Csv(b',')), whole: |_, b, _, _| csv(b, b',') },
    Format { name: "tsv", content_type: "text/tab-separated-values; charset=utf-8", shape: Some(Shape::Csv(b'\t')), whole: |_, b, _, _| csv(b, b'\t') },
    Format { name: "ndjson", content_type: "application/x-ndjson", shape: Some(Shape::Lines), whole: |_, b, _, _| json_lines(b) },
    Format { name: "parquet", content_type: "application/vnd.apache.parquet", shape: None, whole: |_, b, _, _| parquet(b) },
    Format { name: "agent", content_type: "application/json", shape: None, whole: |s, b, _, keep| agent_kept(s, b, agent_budget(), keep, &[]) },
];

/// The formats extensions add (`add`), after the built-in ones (`FORMATS`).
#[derive(Default)]
pub struct Formats(Vec<Format>);

impl crate::registry::Section for Formats {
    const NAME: &'static str = "answer formats";

    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let names: Vec<&str> = FORMATS.iter().chain(&self.0).map(|f| f.name).collect();
        match names.iter().enumerate().find(|(i, n)| names[..*i].contains(n)) {
            Some((_, n)) => Err(format!("two answer formats are named {n}")),
            None => Ok(()),
        }
    }
}

impl Formats {
    /// A format rendered whole: its name (`?format=`), its content type and its bytes.
    pub fn add(&mut self, name: &'static str, content_type: &'static str, whole: Encode) { self.0.push(Format { name, content_type, shape: None, whole }) }
}

/// Every format: the built-in ones, then the extensions' (`Formats`).
pub fn all() -> impl Iterator<Item = &'static Format> {
    FORMATS.iter().chain(crate::registry::get().find::<Formats>().map_or(&[][..], |f| &f.0[..]))
}

/// The format `name`s (`?format=`): its entry, JSON's when none is named or this build has none of that name.
pub fn format(name: Option<&str>) -> &'static Format {
    name.and_then(|n| all().find(|f| f.name == n)).unwrap_or(&FORMATS[0])
}

pub fn content_type(format: Option<&str>) -> &'static str { self::format(format).content_type }

/// Every format's name, as `?format=` and `pondra sql --format` take them.
pub fn format_names() -> impl Iterator<Item = &'static str> { all().map(|f| f.name) }

/// The formats an answer can be sent in pieces of (the others are rendered whole).
pub fn streams(format: Option<&str>) -> bool { self::format(format).shape.is_some() }

/// About how much Arrow a door sends at a time: at SF1, lineitem over HTTP comes in 0.98 s in pieces of 4 MB that take
/// the batches a plan has ready together (`pieces`), against 1.22 s in pieces of 4 MB alone and 1.94 s in pieces of 1 MB.
/// What an answer holds as it goes is bounded by it, whatever the answer's size: about 50 MB over a fetch of SF1
/// lineitem over HTTP (6M rows), against about 17 MB in pieces of 1 MB.
pub const PIECE: usize = 4 << 20;

/// A batch cut into pieces of about `PIECE` of Arrow (by its rows' average size). An empty batch is one
/// empty piece, so that CSV's header comes with the first piece, as `render` writes it; so is a batch of
/// one row, whatever its size (a piece is at least a row, and a row's average is the whole batch).
pub fn piece_rows(b: &RecordBatch) -> Vec<RecordBatch> {
    let rows = b.num_rows();
    if rows <= 1 {
        return vec![b.clone()];
    }
    let per_row = (size(b) / rows).max(1);
    let step = (PIECE / per_row).max(1);
    (0..rows).step_by(step).map(|at| b.slice(at, step.min(rows - at))).collect()
}

/// The bytes a batch's rows take — not the buffers they sit in, which a batch cut from a bigger
/// one shares with it, and a builder leaves half empty.
pub fn size(b: &RecordBatch) -> usize { b.columns().iter().map(values_size).sum() }

/// `size`, a column's. Arrow's own count of a slice (`get_slice_memory_size`) leaves out the strings past 12 bytes that a
/// view points to, and takes in every item of a list's buffer for a few of its rows.
pub fn values_size(c: &ArrayRef) -> usize {
    use datafusion::arrow::array::{Array, AsArray};
    let own = || c.to_data().get_slice_memory_size().unwrap_or_else(|_| c.get_array_memory_size());
    // (never more than the buffers hold: a value many rows share isn't counted for each)
    let pointed = |used: usize, buffers: &[datafusion::arrow::buffer::Buffer]| used.min(buffers.iter().map(|b| b.len()).sum());
    let items = |values: ArrayRef, from: usize, to: usize| values_size(&values.slice(from, to - from));
    let nulls = c.nulls().map_or(0, |_| c.len().div_ceil(8));
    match c.data_type() {
        DataType::Utf8View => { let v = c.as_string_view(); own() + pointed(v.total_buffer_bytes_used(), v.data_buffers()) }
        DataType::BinaryView => { let v = c.as_binary_view(); own() + pointed(v.total_buffer_bytes_used(), v.data_buffers()) }
        DataType::List(_) => { let (l, o) = (c.as_list::<i32>(), c.as_list::<i32>().value_offsets()); nulls + size_of_val(o) + items(l.values().clone(), o[0] as usize, o[c.len()] as usize) }
        DataType::LargeList(_) => { let (l, o) = (c.as_list::<i64>(), c.as_list::<i64>().value_offsets()); nulls + size_of_val(o) + items(l.values().clone(), o[0] as usize, o[c.len()] as usize) }
        DataType::Map(..) => { let (m, o) = (c.as_map(), c.as_map().value_offsets()); nulls + size_of_val(o) + items(Arc::new(m.entries().clone()), o[0] as usize, o[c.len()] as usize) }
        DataType::FixedSizeList(..) => nulls + values_size(c.as_fixed_size_list().values()),
        DataType::Struct(_) => nulls + c.as_struct().columns().iter().map(values_size).sum::<usize>(),
        _ => own(),
    }
}

/// Batches as the pieces a door sends them in: small ones next to each other as one, up to about `PIECE` (a plan's batches
/// are 8,192 rows, so a narrow answer would otherwise be a message every 100 KB), and big ones cut (`piece_rows`).
pub fn pieces(batches: impl IntoIterator<Item = RecordBatch>) -> Vec<RecordBatch> { pieces_to(PIECE, batches) }

/// `pieces`, small batches put together up to about `most` alone: where a piece isn't written but handed over (ADR-128), joining
/// costs a copy, and a piece about 50 µs, so batches of half a megabyte or more go as they are.
pub fn pieces_to(most: usize, batches: impl IntoIterator<Item = RecordBatch>) -> Vec<RecordBatch> {
    let (mut out, mut run, mut held) = (vec![], vec![], 0);
    for b in batches {
        let s = size(&b);
        if held + s > most {
            out.extend(together(std::mem::take(&mut run)));
            held = 0;
        }
        held += s;
        run.push(b);
    }
    out.extend(together(run));
    out
}

/// Batches of one answer as one batch's pieces (each batch's own when their schemas differ).
fn together(run: Vec<RecordBatch>) -> Vec<RecordBatch> {
    match run.as_slice() {
        [one] => piece_rows(one),
        [first, rest @ ..] if rest.iter().all(|b| b.schema_ref() == first.schema_ref()) => match datafusion::arrow::compute::concat_batches(first.schema_ref(), &run) {
            Ok(b) => piece_rows(&b),
            Err(_) => run.iter().flat_map(piece_rows).collect(),
        },
        _ => run.iter().flat_map(piece_rows).collect(),
    }
}

/// The pieces of one answer in one format. Written together they are what `render` writes for the
/// whole answer: JSON's brackets and commas across pieces, CSV's header once, one Arrow stream.
pub struct Encoding {
    shape: Shape,
    begun: bool, // the first piece is written (JSON's "[" and CSV's header go with it)
    rows: usize, // JSON rows written so far (a comma goes before each but the first)
    arrow: Option<(StreamWriter<Vec<u8>>, SchemaRef)>, // (the stream's writer, and the schema it is written with: `arrow_schema`)
}

#[derive(Clone, Copy)]
pub enum Shape {
    Json,
    Lines,
    Csv(u8),
    Arrow,
}

impl Encoding {
    pub fn new(format: Option<&str>) -> Self {
        let shape = self::format(format).shape.unwrap_or(Shape::Json); // (a format rendered whole goes in pieces as JSON)
        Encoding { shape, begun: false, rows: 0, arrow: None }
    }

    /// A batch as this encoding sends it (`as_sent`).
    pub fn lean(&self, b: RecordBatch) -> RecordBatch {
        match self.shape {
            Shape::Arrow => as_sent(b, Some("arrow")),
            _ => compact(b),
        }
    }

    /// The Arrow form, its stream written with `schema` (an `arrow_schema`) from the start: a whole answer whose schema is
    /// known before its first batch keeps its columns when it has no rows.
    pub fn with_schema(schema: SchemaRef) -> Encoding {
        // (an `arrow_schema` has no dictionary, the one thing a writer refuses, and a Vec takes every byte)
        let w = StreamWriter::try_new(Vec::new(), &schema).expect("an arrow_schema is written as an Arrow stream");
        Encoding { shape: Shape::Arrow, begun: false, rows: 0, arrow: Some((w, schema)) }
    }

    /// The bytes of one piece.
    fn piece(&mut self, b: &RecordBatch) -> anyhow::Result<Vec<u8>> {
        match self.shape {
            Shape::Json if b.num_rows() == 0 => Ok(self.open()),
            Shape::Json => {
                // (the piece's rows as `render` writes them, `[r1,…,rn]`: its "[" is the answer's, or the comma after
                // the rows before, and its "]" goes. Each row cut out of JSON lines and copied on its own, a byte at a
                // time, cost a 3 MB answer in pieces a third more instructions than written whole.)
                let mut rows = json([b])?;
                rows.pop();
                match (self.rows, std::mem::replace(&mut self.begun, true)) {
                    (0, false) => {}
                    (0, true) => drop(rows.drain(..1)), // (an empty piece wrote the "[")
                    _ => rows[0] = b',',
                }
                self.rows += b.num_rows();
                Ok(rows)
            }
            Shape::Lines => lines(b),
            Shape::Csv(delimiter) => {
                let header = !std::mem::replace(&mut self.begun, true);
                let mut out = vec![];
                csv_rows(b, delimiter, header, &mut out)?;
                Ok(out)
            }
            Shape::Arrow => {
                let (mut w, schema) = match self.arrow.take() {
                    Some(open) => open,
                    None => {
                        let schema = Arc::new(arrow_schema(&b.schema())); // (its schema goes with the first piece)
                        (StreamWriter::try_new(Vec::new(), &schema)?, schema)
                    }
                };
                let b = arrow_batch(&schema, b.clone())?; // (no view is sent: the cast copies out only its rows' strings)
                // (the piece's bytes go into a Vec reserved for their size once, not grown a copy at a time: its rows' bytes,
                // and room for the message's header and each buffer's padding)
                w.get_mut().reserve(size(&b) + 64 * 3 * b.num_columns() + 4096);
                w.write(&b)?;
                let out = std::mem::take(w.get_mut());
                self.arrow = Some((w, schema));
                Ok(out)
            }
        }
    }

    /// One step of the answer: a piece, or (None) what closes it.
    pub fn step(&mut self, piece: Option<&RecordBatch>) -> anyhow::Result<Vec<u8>> {
        match piece {
            Some(b) => self.piece(b),
            None => self.end(),
        }
    }

    /// What closes the answer: JSON's "]" (after its "[", if no piece had rows), Arrow's end of stream.
    fn end(&mut self) -> anyhow::Result<Vec<u8>> {
        match self.shape {
            Shape::Json => {
                let mut out = self.open();
                out.push(b']');
                Ok(out)
            }
            Shape::Arrow => {
                let mut w = match self.arrow.take() {
                    Some((w, _)) => w,
                    None => StreamWriter::try_new(Vec::new(), &datafusion::arrow::datatypes::Schema::empty())?, // (no rows at all: as `answer::ipc` writes them)
                };
                w.finish()?;
                Ok(std::mem::take(w.get_mut()))
            }
            Shape::Lines | Shape::Csv(_) => Ok(vec![]),
        }
    }

    /// JSON's "[", once: before the first piece's rows, or before the "]" when there are none.
    fn open(&mut self) -> Vec<u8> {
        if std::mem::replace(&mut self.begun, true) {
            vec![]
        } else {
            b"[".to_vec()
        }
    }
}

/// `out` with `more` after it. The first piece's bytes are the answer's as they are, not copied into an empty buffer.
fn joined(mut out: Vec<u8>, more: Vec<u8>) -> Vec<u8> {
    if out.is_empty() {
        return more;
    }
    out.extend(more);
    out
}

/// A piece's rows as newline-delimited JSON (`render`'s own writer, one line a row).
fn lines(b: &RecordBatch) -> anyhow::Result<Vec<u8>> { json_lines([b]) }

// ---------------------------------------------------------------- the answer stream
//
// What a statement answers, at every door and to every caller (step 8's phase 8, l3/answer-stream-prep.md): its schema
// before any row, then its parts in order, the last its `End`. A door pulls the parts and writes them; a caller that
// wants the whole answer (MCP, a procedure's caller, a run's record) takes it whole (`Answer::whole`). A part goes in with
// its writer: rows and the end now, notices and encoded bytes with their pieces.

/// What a statement answers: its schema, then its parts.
pub struct Answer {
    pub schema: SchemaRef,
    pub parts: futures::stream::BoxStream<'static, Result<Part>>,
}

/// One part of an answer.
pub enum Part {
    Rows(RecordBatch),
    /// Rows already written in a format, named by its entry (`FormatId`): a piece of an answer a door asked for in that
    /// format, written on the queries' runtime as its plan makes it (`query::send_rest`). A door that asks for none
    /// (Postgres) is never given one.
    Encoded(FormatId, bytes::Bytes),
    End(Status),
}

/// A format entry's handle, which `Part::Encoded` names its bytes by: its place in the formats' list (`all`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FormatId(u16);

/// The handle of the format `name`s (`format`).
pub fn format_id(name: Option<&str>) -> FormatId {
    // (by name: a `const` slice may be a copy of its own where each function uses it, so its entries' addresses differ)
    FormatId(name.and_then(|n| all().position(|f| f.name == n)).unwrap_or(0) as u16)
}

/// The format a handle names (JSON's for one this build doesn't have).
pub fn format_of(id: FormatId) -> &'static Format { all().nth(usize::from(id.0)).unwrap_or(&FORMATS[0]) }

/// What an answer says once its rows are done: what a statement that isn't a query answers (`said`: a write's rows and
/// job, a checkpoint's, a CALL's), which a door sends instead of rows (Postgres's command tag, HTTP's JSON).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    pub said: Option<Value>,
    /// What its statement said after its first row was handed to the door (`routines::heard`), in order. Those said
    /// before go with the answer's start (Postgres's notices before its rows, HTTP's and Flight's headers); a door writes
    /// these after the rows where it can (Postgres's door, as NoticeResponses before its tag).
    pub notices: Vec<Notice>,
    /// What the statement was, as Postgres's command tag names it (`Kind`): set by the statement's dispatcher
    /// (`routines::one_of`, `one_in`). None: a query (SELECT).
    pub kind: Option<Kind>,
    /// The tag's count where it isn't rows sent: MOVE's rows moved, a RETURNING's rows written (`MAX_ROWS` may send fewer:
    /// `pg::counted`). (A write with no rows answer counts in `said`'s `rows`.)
    pub rows: Option<u64>,
    /// How the statement changed its session's transaction (BEGIN, COMMIT…), which Postgres's status byte shows.
    pub txn: Option<Txn>,
}

impl Status {
    /// The rows its statement wrote, as a door counts them: a write's own count (`said`'s `rows`), else its tag's (`rows`: a
    /// RETURNING's rows written, a bare one's or a writing WITH's, whatever `MAX_ROWS` sent). None: it said none (a query, a
    /// CALL). The one rule of Flight SQL's update count (`statement::run_count`) and Postgres's command tag (`pg::done`).
    pub fn written(&self) -> Option<u64> { self.said.as_ref().and_then(|s| s["rows"].as_u64()).or(self.rows) }
}

/// An answer taken whole.
#[derive(Clone, Debug)]
pub struct Whole {
    pub schema: SchemaRef,
    pub rows: Vec<RecordBatch>,
    pub status: Status,
}

impl Answer {
    /// Rows already made, their schema the first batch's (an empty one when there are none).
    pub fn rows(rows: Vec<RecordBatch>) -> Answer { Whole::rows(rows).answer() }

    /// What a statement that isn't a query answered: no rows, and `said`.
    pub fn done(said: Value) -> Answer { Whole::done(said).answer() }

    /// The same answer, its `End` saying it was a statement of `kind` (`Status::kind`), and its count `rows` where given
    /// (else the End's own). Only the End changes; rows pass as they come. A caller's kind wins over one its inner
    /// statements said: a CALL whose body ends with an INSERT is a CALL to its caller.
    pub fn kinded(self, kind: Kind, rows: Option<u64>) -> Answer {
        use futures::StreamExt;
        let parts = self.parts.map(move |part| match part {
            Ok(Part::End(mut status)) => {
                status.kind = Some(kind.clone());
                status.rows = rows.or(status.rows);
                Ok(Part::End(status))
            }
            other => other,
        });
        Answer { schema: self.schema, parts: Box::pin(parts) }
    }

    /// The whole answer: its rows, and its status. One that stops before its `End` is an error, never a whole answer cut
    /// short; one already written in a format has no rows to give.
    pub async fn whole(self) -> Result<Whole> {
        use futures::StreamExt;
        let (mut rows, mut status, mut parts) = (vec![], None, self.parts);
        while let Some(part) = parts.next().await {
            match part? {
                Part::Rows(b) => rows.push(b),
                Part::Encoded(..) => anyhow::bail!("an answer written in a format has no rows to take whole"),
                Part::End(s) => status = Some(s),
            }
        }
        let status = status.ok_or_else(stopped)?;
        Ok(Whole { schema: self.schema, rows, status })
    }

    /// Its bytes, as a door that asked for a format writes them: each `Encoded` part as it comes, until its `End`. An
    /// error, or a stream that stops before its `End`, ends them with an error, so a client never takes a cut answer for a
    /// whole one.
    pub fn encoded(self) -> futures::stream::BoxStream<'static, Result<bytes::Bytes>> { self.encoded_then(Ended::default()) }

    /// `encoded`, and its `End`'s status put in `ended` once the bytes are done: what its statement said after its first
    /// piece, which HTTP sends as a trailer to a client that takes them (`server::pieces`).
    pub fn encoded_then(self, ended: Ended) -> futures::stream::BoxStream<'static, Result<bytes::Bytes>> {
        use futures::StreamExt;
        Box::pin(futures::stream::unfold(Some((self.parts, ended)), |state| async move {
            let (mut parts, ended) = state?;
            match parts.next().await {
                Some(Ok(Part::Encoded(_, b))) => Some((Ok(b), Some((parts, ended)))),
                Some(Ok(Part::End(status))) => {
                    *ended.lock().unwrap_or_else(|e| e.into_inner()) = Some(status);
                    None
                }
                Some(Ok(Part::Rows(_))) => Some((Err(anyhow::anyhow!("rows in an answer asked for in a format")), None)),
                Some(Err(e)) => Some((Err(e), None)),
                None => Some((Err(stopped()), None)),
            }
        }))
    }

    /// Its rows, as a door that writes rows itself takes them (Postgres): each `Rows` part's batch as it comes, until its
    /// `End`. An error, or a stream that stops before its `End`, ends them with an error, as `encoded` does.
    pub fn batches(self) -> futures::stream::BoxStream<'static, Result<RecordBatch>> { self.batches_then(Ended::default()) }

    /// `batches`, and its `End`'s status put in `ended` once the rows are done: what its statement said after them, which
    /// the door writes then (`Status::notices`).
    pub fn batches_then(self, ended: Ended) -> futures::stream::BoxStream<'static, Result<RecordBatch>> {
        use futures::StreamExt;
        Box::pin(futures::stream::unfold(Some((self.parts, ended)), |state| async move {
            let (mut parts, ended) = state?;
            match parts.next().await {
                Some(Ok(Part::Rows(b))) => Some((Ok(b), Some((parts, ended)))),
                Some(Ok(Part::End(status))) => {
                    *ended.lock().unwrap_or_else(|e| e.into_inner()) = Some(status);
                    None
                }
                Some(Ok(Part::Encoded(..))) => Some((Err(anyhow::anyhow!("bytes in an answer asked for as rows")), None)),
                Some(Err(e)) => Some((Err(e), None)),
                None => Some((Err(stopped()), None)),
            }
        }))
    }
}

impl Answer {
    /// One body written whole in `format` (`render`'s, or the bytes the results cache kept): one `Encoded` part, then its end.
    pub fn written(format: Option<&str>, schema: SchemaRef, body: bytes::Bytes) -> Answer {
        let parts = [Ok(Part::Encoded(format_id(format), body)), Ok(Part::End(Status::default()))];
        Answer { schema, parts: Box::pin(futures::stream::iter(parts)) }
    }

    /// What it settled as, for a door that sends a format's body (HTTP, a page, Flight): one `Encoded` part and its end
    /// is a body whole, with its length; an end that says what a statement did is that (JSON); anything else goes in
    /// pieces as it comes, the parts read here put back in front. An answer made whole is read at once; a handed one is
    /// sent in pieces by its door without asking.
    pub async fn settled(self) -> Result<Settled> {
        use futures::StreamExt;
        let (schema, mut parts) = (self.schema, self.parts);
        let first = match parts.next().await {
            Some(Ok(Part::End(Status { said: Some(said), .. }))) => return Ok(Settled::Said(said)),
            Some(Ok(Part::Encoded(id, body))) => match parts.next().await {
                Some(Ok(Part::End(_))) => return Ok(Settled::Whole(body)),
                second => vec![Some(Ok(Part::Encoded(id, body))), second],
            },
            first => vec![first],
        };
        let again = futures::stream::iter(first.into_iter().flatten()).chain(parts);
        Ok(Settled::Pieces(Answer { schema, parts: Box::pin(again) }))
    }
}

/// A remembered answer as the results cache keeps it (`app::Results`): its bytes, and its rows once a door that takes rows
/// read them back (`Takes::KeptRows`), so an answer asked again is read from its Arrow once, not at each ask.
#[derive(Clone, Debug)]
pub struct Remembered { pub body: bytes::Bytes, rows: Arc<std::sync::OnceLock<Vec<RecordBatch>>> }

impl Remembered {
    pub fn new(body: bytes::Bytes) -> Self { Remembered { body, rows: Default::default() } }

    /// Its rows, read from its Arrow the first time they're asked for.
    fn rows(&self) -> Result<Vec<RecordBatch>> {
        if let Some(rows) = self.rows.get() {
            return Ok(rows.clone());
        }
        let rows = read_ipc(&self.body)?;
        let _ = self.rows.set(rows.clone()); // (two asking at once both read it: one keeps its rows)
        Ok(rows)
    }
}

/// What a door takes of a statement's answer (`statement::run`): written in a format, by one rule for every door that
/// asks for one (HTTP's `?format=`, the console's typed first page of `rows` rows, Flight's Arrow); or the rows, which
/// its caller takes whole or writes itself (a runner inside the node, MCP's tools, Flight's writes and kept answers).
/// Only an answer in a format, or rows kept as Arrow's (`KeptRows`, the Postgres door's), is remembered by the results
/// cache; only one in a format may go to its door in pieces.
#[derive(Clone, Copy, Debug)]
pub enum Takes<'a> {
    Format { format: Option<&'a str>, rows: Option<usize> },
    Rows,
    /// Rows as they are (`Rows`), that the results cache keeps as HTTP's Arrow answer: its key (`kept_as`) and bytes
    /// (`statement::run_once`), so an answer either door kept is the other's. The Postgres door's, which encodes them itself.
    KeptRows,
}

impl Takes<'_> {
    /// The format it asks for (None: JSON, or rows).
    pub fn format(&self) -> Option<&str> {
        match self {
            Takes::Format { format, .. } => *format,
            Takes::Rows | Takes::KeptRows => None,
        }
    }

    /// The results cache's name for this encoding (a key's start): the format, JSON when none is given, then a typed
    /// first page's rows; an agent answer's budget is its session's, so one cut to another budget is never this one.
    /// None for `Rows`, which nothing keeps. `KeptRows`: Arrow's.
    pub fn kept_as(&self) -> Option<std::borrow::Cow<'_, str>> {
        use std::borrow::Cow;
        let (format, rows) = match self {
            Takes::Format { format, rows } => (format, rows),
            Takes::KeptRows => return Some(Cow::Borrowed("arrow")),
            Takes::Rows => return None,
        };
        let format = match format.unwrap_or("json") {
            "agent" => Cow::Owned(format!("agent:{}", agent_budget())),
            format => Cow::Borrowed(format),
        };
        Some(match rows {
            None => format,
            Some(n) => Cow::Owned(format!("{format}:{n}")),
        })
    }

    /// An answer the results cache kept for it (`kept_as`'s bytes, `Remembered`), as it takes one: for `KeptRows` its rows, read
    /// back from their Arrow once and shared by each ask (`Remembered::rows`); else the bytes as they were written.
    pub fn kept(&self, kept: Remembered) -> Result<Answer> {
        Ok(match self {
            Takes::KeptRows => Answer::rows(kept.rows()?),
            _ => Answer::written(self.format(), Arc::new(Schema::empty()), kept.body),
        })
    }

    /// Does the answer's header name its columns' types (`?format=typed`'s `sql`, an agent answer's `type`)? Then its
    /// statement's column types are marked on it first (`statement::run_once`, `type_names::of_field`).
    pub fn names_types(&self) -> bool { matches!(self, Takes::Format { format: Some("typed" | "agent"), .. }) }

    /// Does it take a key lookup's answer (`statement::pointed`)? A door's does, in any format, or as rows (`KeptRows`).
    pub fn takes_point(&self) -> bool { !matches!(self, Takes::Rows) }

    /// The format a query's answer may go to its door in, in pieces as its plan makes them (`query::arm`): one that
    /// streams. None: collected. (An EXPLAIN is collected whatever its door takes: `statement::run_once` asks.)
    pub fn pieces(&self) -> Option<Option<&str>> {
        match self {
            Takes::Format { format, .. } if streams(*format) => Some(*format),
            _ => None,
        }
    }
}

/// What an answer settled as (`Answer::settled`), as a door that sends a body sends it.
pub enum Settled {
    /// One body, whole: what `Results` keeps and the others asking at the same moment share.
    Whole(bytes::Bytes),
    /// What a statement that isn't a query said (`Status::said`).
    Said(Value),
    /// Its bytes in pieces, each written as `render` writes its rows (`query::hand_out`, or a plan's own as it made them),
    /// so the pieces together are the answer's bytes. A failure later cuts the body short. (HTTP sends it: `server::pieces`.)
    Pieces(Answer),
    /// Nothing: its answer went to the door in pieces as its plan made them, and the door has it already.
    Sent,
}

/// Where `Answer::batches_then` puts its answer's `End` status.
pub type Ended = Arc<std::sync::Mutex<Option<Status>>>;

/// An answer that stopped before its end.
fn stopped() -> anyhow::Error { anyhow::anyhow!("the answer stopped before its end") }

impl Whole {
    /// `Answer::rows`, whole.
    pub fn rows(rows: Vec<RecordBatch>) -> Whole {
        let schema = rows.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
        Whole { schema, rows, status: Status::default() }
    }

    /// `Answer::done`, whole.
    pub fn done(said: Value) -> Whole { Whole { schema: Arc::new(Schema::empty()), rows: vec![], status: Status { said: Some(said), ..Default::default() } } }

    /// Does it answer with rows, as a query does? Not when it says what a statement did (`Status::said`).
    pub fn is_rows(&self) -> bool { self.status.said.is_none() }

    /// The answer again, its parts as they were.
    pub fn answer(self) -> Answer {
        let parts = self.rows.into_iter().map(|b| Ok(Part::Rows(b))).chain([Ok(Part::End(self.status))]);
        Answer { schema: self.schema, parts: Box::pin(futures::stream::iter(parts)) }
    }
}

/// What a statement says besides its answer, in the order it says it: a procedure's printed line, a script's RAISE, a
/// write's note, a cut answer's warning (`routines::heard`). Postgres's door sends each with its severity and code; HTTP,
/// Flight, MCP and the run log show its line (`Display`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub severity: Severity,
    pub code: &'static str,
    pub text: String,
}

/// A notice's severity, as Postgres names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Notice,
    Warning,
}

impl Notice {
    /// A NOTICE (SQLSTATE 00000).
    pub fn notice(text: impl Into<String>) -> Notice { Notice { severity: Severity::Notice, code: "00000", text: text.into() } }

    /// A WARNING (SQLSTATE 01000).
    pub fn warning(text: impl Into<String>) -> Notice { Notice { severity: Severity::Warning, code: "01000", text: text.into() } }

    /// A line a procedure's code printed (Python has no RAISE): a WARNING when it begins "WARNING: ", as it is shown.
    pub fn printed(line: String) -> Notice {
        match line.strip_prefix("WARNING: ") {
            Some(w) => Notice::warning(w),
            None => Notice::notice(line),
        }
    }
}

impl Severity {
    /// Its word in Postgres's NoticeResponse.
    pub fn word(self) -> &'static str {
        match self {
            Severity::Notice => "NOTICE",
            Severity::Warning => "WARNING",
        }
    }
}

/// Its line, as the doors that show notices as text show it: a warning's begins "WARNING: ".
impl std::fmt::Display for Notice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.severity {
            Severity::Notice => f.write_str(&self.text),
            Severity::Warning => write!(f, "WARNING: {}", self.text),
        }
    }
}

// ---------------------------------------------------------------- the kinds
//
// What a statement was, as its answer says it: a door makes Postgres's command tag from it, and a client sees that tag.

/// What a statement was, as its answer says: its command's words as Postgres's command tag names them ("SELECT",
/// "INSERT", "CREATE TABLE", "BEGIN", "DECLARE CURSOR"). A door makes its tag from it (`tag`). Rows, for the kinds that
/// count them (`counts`): rows changed for INSERT, UPDATE, DELETE and MERGE; rows sent for SELECT and FETCH (a CREATE
/// TABLE … AS is SELECT, its rows written); rows moved for MOVE; rows copied for COPY.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kind(std::borrow::Cow<'static, str>);

impl Kind {
    pub fn new(words: impl Into<std::borrow::Cow<'static, str>>) -> Kind { Kind(words.into()) }

    /// The command's words, as the tag starts with them.
    pub fn words(&self) -> &str { &self.0 }

    /// Whether the tag ends with a row count.
    pub fn counts(&self) -> bool { matches!(self.words(), "SELECT" | "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY" | "FETCH" | "MOVE") }

    /// The tag before its count: `INSERT 0` (Postgres's oid comes before the count), else the words.
    pub fn prefix(&self) -> String {
        match self.words() {
            "INSERT" => "INSERT 0".into(),
            words => words.into(),
        }
    }

    /// The whole tag: the prefix and the count, for a kind that counts and `rows` it; else the words.
    pub fn tag(&self, rows: Option<u64>) -> String {
        match (self.counts(), rows) {
            (true, Some(n)) => format!("{} {n}", self.prefix()),
            _ => self.words().into(),
        }
    }
}

/// How a statement changed its session's transaction, which Postgres's status byte shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Txn {
    Started,
    Ended,
}

// ---------------------------------------------------------------- rows as JSON
//
// The one place rows become JSON, for every door and every answer that carries rows inside it: Arrow's writer, so a
// value is written the same way wherever it goes (a NULL left out of its row's object, but where an answer asks for it
// said: `json_first`). `json` is an array of row objects (`[]` for none), `json_lines` one object a line (NDJSON),
// `json_each` each row's object on its own, and `json_values` the first rows as values, for an answer that holds them
// inside JSON of its own.

/// Rows as a JSON array of objects.
pub fn json<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<Vec<u8>> { json_array(batches, false) }

/// The registry's text answers section: how a column of a type whose storage isn't its text (INET's 17 bytes, FILE's struct)
/// shows in a JSON or CSV answer, asked of its field. The column types fill it (`column_types::show_of`, a floor above this
/// one); a JSON answer writes a struct as its own object, and an Arrow answer keeps the storage and the type's extension name,
/// which `marked` gives a field that says neither (`max(ip)`, the items of `array_agg(ip)`).
#[derive(Default)]
pub struct Shown {
    show_of: Option<ShowOf>,
    marked: Option<fn(&Field) -> Option<Field>>,
    text: Option<TextOf>,
}

type ShowOf = fn(&Field) -> Option<fn(&ArrayRef) -> anyhow::Result<ArrayRef>>;
/// A column's values as SQL's cast to text writes them (`casts::texts`).
type TextOf = fn(&ArrayRef) -> datafusion::common::Result<ArrayRef>;

impl crate::registry::Section for Shown {
    const NAME: &'static str = "text answers";
}

impl Shown {
    pub fn set(&mut self, show_of: ShowOf, marked: fn(&Field) -> Option<Field>, text: TextOf) { *self = Shown { show_of: Some(show_of), marked: Some(marked), text: Some(text) } }
}

/// What an answer's values are written as (`as_text`): JSON; text, which has no lists and structs (a CSV, a text table, a
/// spreadsheet); a CSV that formats its days and times itself (`DATE_FORMAT`); or Parquet, which keeps its columns' types.
#[derive(Clone, Copy, PartialEq)]
pub enum Written {
    Json,
    Text,
    Formatted,
    Parquet,
}

/// `b` as a text answer writes it (`Shown`): each column of a type whose storage isn't text as its text, but for one a JSON
/// answer writes as JSON itself, a struct marked as one (FILE's object); each address and interval inside a list,
/// a struct or a map as its text (`interval_math::spans_as_text`); a list, a struct or a map where the answer has no such value,
/// as a cast to text writes it; and so a day or a time outside the years 1 to 9999 (`far`), in a column whose others are as Arrow writes them.
/// A batch with none, nearly every one, is as it was.
pub fn as_text(b: &RecordBatch, to: Written) -> Result<std::borrow::Cow<'_, RecordBatch>> {
    use crate::interval_math::{holds_spans, spans_as_text};
    use std::borrow::Cow;
    let (registered, text) = crate::registry::get().find::<Shown>().map_or((None, None), |s| (s.show_of, s.text));
    let flat = matches!(to, Written::Text | Written::Formatted);
    let object = |f: &Field| f.data_type().is_nested() && f.metadata().contains_key(crate::type_names::MARK);
    let show_of = |f: &Field| registered.and_then(|of| of(f)).filter(|_| flat || !object(f));
    let far = |c: &ArrayRef| matches!(to, Written::Json | Written::Text) && far(c);
    let own = |f: &Field, c: &ArrayRef| holds_spans(f.data_type()) || show_of(f).is_some() || text.is_some() && (flat && f.data_type().is_nested() || far(c));
    if !b.schema_ref().fields().iter().zip(b.columns()).any(|(f, c)| own(f, c)) {
        return Ok(Cow::Borrowed(b));
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in b.schema_ref().fields().iter().zip(b.columns()) {
        let (field, c) = match show_of(f) {
            Some(show) => (Field::new(f.name(), DataType::Utf8, f.is_nullable()), show(c)?),
            None => (f.as_ref().clone(), c.clone()),
        };
        let c = match (spans_as_text(&c)?, text) {
            (c, Some(text)) if flat && c.data_type().is_nested() => text(&c)?,
            (c, Some(text)) if far(&c) => far_as_text(&c, text)?,
            (c, _) => c,
        };
        fields.push(field.with_data_type(c.data_type().clone()));
        columns.push(c);
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, b.schema_ref().metadata().clone()));
    Ok(Cow::Owned(RecordBatch::try_new_with_options(schema, columns, &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?))
}

/// The first and the last day or time of the years 1 to 9999, as a type counts them. Outside them Arrow's formatter writes a day
/// as no reader here or elsewhere does (`+12000-02-03`), and past the year 262142 it fails: a CSV stopped at such a day, and a
/// JSON answer held the failure's words in its place. (A count of nanoseconds never leaves them.)
fn near(t: &DataType) -> Option<(i64, i64)> {
    let of = |a_second: i64| Some((-62_135_596_800 * a_second, 253_402_300_800 * a_second - 1));
    match t {
        DataType::Date32 => Some((-719_162, 2_932_896)),
        DataType::Timestamp(TimeUnit::Second, _) => of(1),
        DataType::Timestamp(TimeUnit::Millisecond, _) => of(1_000),
        DataType::Timestamp(TimeUnit::Microsecond, _) => of(1_000_000),
        _ => None,
    }
}

/// Whether a column holds, at any depth, a day or a time outside those years (`near`).
fn far(c: &ArrayRef) -> bool {
    use datafusion::arrow::array::{Array, ArrayData};
    fn outside<T: Copy + Into<i64> + Ord>(v: &[T], (first, last): (i64, i64)) -> bool {
        v.iter().min().is_some_and(|&v| v.into() < first) || v.iter().max().is_some_and(|&v| v.into() > last)
    }
    fn held(d: &ArrayData) -> bool {
        match near(d.data_type()) {
            Some(years) if d.data_type() == &DataType::Date32 => outside(&d.buffer::<i32>(0)[..d.len()], years),
            Some(years) => outside(&d.buffer::<i64>(0)[..d.len()], years),
            None => d.child_data().iter().any(held),
        }
    }
    crate::nested::holds(c.data_type(), &|t| near(t).is_some()) && held(&c.to_data())
}

/// `c` with its days and times, at any depth, as texts: one outside `near`'s years as `text` writes it (a time's with the `T`
/// that Arrow's have), any other as Arrow writes it.
fn far_as_text(c: &ArrayRef, text: TextOf) -> datafusion::common::Result<ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, BooleanArray, StringArray};
    use datafusion::arrow::compute::{cast, kernels::zip::zip, not, nullif};
    use datafusion::arrow::datatypes::Int64Type;
    let Some((first, last)) = near(c.data_type()) else {
        let to = crate::nested::retyped(c.data_type(), &|t| near(t).map(|_| DataType::Utf8));
        return crate::nested::rebuilt(c, &to, &|c, _| far_as_text(c, text));
    };
    let counts = match c.data_type() {
        DataType::Date32 => cast(&cast(c, &DataType::Int32)?, &DataType::Int64)?,
        _ => cast(c, &DataType::Int64)?,
    };
    let far: BooleanArray = counts.as_primitive::<Int64Type>().iter().map(|v| Some(v.is_some_and(|v| v < first || v > last))).collect();
    let texts = cast(&text(&nullif(c, &not(&far)?)?)?, &DataType::Utf8)?;
    let texts: StringArray = match c.data_type() {
        DataType::Date32 => texts.as_string::<i32>().clone(),
        _ => texts.as_string::<i32>().iter().map(|v| v.map(|v| v.replacen(' ', "T", 1))).collect(),
    };
    Ok(zip(&far, &texts, &cast(&nullif(c, &far)?, &DataType::Utf8)?)?)
}

/// arrow-json's writer as every answer's JSON is written: a NULL as `null` (`nulls`) or left out, and a map's every entry
/// (`Encoders`). A file (`file`) also writes its bytes and floats as a reader reads them back (`Encoders`).
fn json_writer(nulls: bool, file: bool) -> arrow_json::WriterBuilder {
    arrow_json::WriterBuilder::new().with_explicit_nulls(nulls).with_encoder_factory(Arc::new(Encoders { file }))
}

/// The encoders of every answer's JSON: a map written as a JSON object of its every entry (`Entries`), arrow-json's own
/// leaving out an entry whose value is NULL and refusing a map whose keys aren't text; and, for a file, bytes and floats
/// as `Hex` and `Floats`.
#[derive(Debug)]
struct Encoders {
    file: bool,
}

impl arrow_json::writer::EncoderFactory for Encoders {
    fn make_default_encoder<'a>(
        &self,
        field: &'a datafusion::arrow::datatypes::FieldRef,
        array: &'a dyn datafusion::arrow::array::Array,
        options: &'a arrow_json::writer::EncoderOptions,
    ) -> std::result::Result<Option<arrow_json::writer::NullableEncoder<'a>>, datafusion::arrow::error::ArrowError> {
        use datafusion::arrow::array::{Array, AsArray};
        // (a file's bytes and non-finite floats: the text a reader gets back. A batch with none keeps arrow-json's encoder.)
        if self.file && (is_bytes(array.data_type()) || !finite(array)) {
            let shown = ArrayFormatter::try_new(array, &FormatOptions::default())?;
            let encoder: Box<dyn arrow_json::writer::Encoder + 'a> = if is_bytes(array.data_type()) { Box::new(Hex(shown)) } else { Box::new(Floats(shown, String::new())) };
            return Ok(Some(arrow_json::writer::NullableEncoder::new(encoder, array.nulls().cloned())));
        }
        let Some(map) = array.as_map_opt().filter(|m| m.keys().null_count() == 0 && m.entries().null_count() == 0) else { return Ok(None) }; // (a NULL key or entry: arrow-json's refusal)
        let (keys, values) = (arrow_json::writer::make_encoder(field, map.keys().as_ref(), options)?, arrow_json::writer::make_encoder(field, map.values().as_ref(), options)?);
        Ok(Some(arrow_json::writer::NullableEncoder::new(Box::new(Entries { offsets: map.offsets().clone(), keys, values, key: vec![] }), map.nulls().cloned())))
    }
}

/// Whether a float column has no NaN or infinity, which JSON has no number for.
fn finite(a: &dyn datafusion::arrow::array::Array) -> bool {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{Float16Type, Float32Type, Float64Type};
    match a.data_type() {
        DataType::Float64 => a.as_primitive::<Float64Type>().values().iter().all(|v| v.is_finite()),
        DataType::Float32 => a.as_primitive::<Float32Type>().values().iter().all(|v| v.is_finite()),
        DataType::Float16 => a.as_primitive::<Float16Type>().values().iter().all(|v| v.is_finite()),
        _ => true,
    }
}

/// A file's bytes as `"\x00ff"`, the text a reader reads back as the bytes (a JSON answer keeps Arrow's bare hex).
struct Hex<'a>(ArrayFormatter<'a>);

impl arrow_json::writer::Encoder for Hex<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        use std::io::Write;
        write!(out, "\"\\\\x{}\"", self.0.value(idx)).expect("bytes written to a Vec");
    }
}

/// A file's float as its text, NaN, infinities as `"NaN"`, `"Infinity"` and `"-Infinity"` (Postgres's words, and `to_json`'s),
/// else a JSON number. (`text` is kept between values, as `Entries`' key is.)
struct Floats<'a>(ArrayFormatter<'a>, String);

impl arrow_json::writer::Encoder for Floats<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        use std::fmt::Write;
        self.1.clear();
        write!(self.1, "{}", self.0.value(idx)).expect("a float written to a String");
        let text = match self.1.as_str() {
            "NaN" => "\"NaN\"",
            "inf" => "\"Infinity\"",
            "-inf" => "\"-Infinity\"",
            t => t,
        };
        out.extend_from_slice(text.as_bytes());
    }
}

/// A map's entries as a JSON object: each key, one whose JSON isn't a string as that JSON's text (`1` as `"1"`, as DuckDB
/// writes it), and its value, a NULL as `null`: a key that is there with a NULL value isn't one that's missing.
struct Entries<'a> {
    offsets: datafusion::arrow::buffer::OffsetBuffer<i32>,
    keys: arrow_json::writer::NullableEncoder<'a>,
    values: arrow_json::writer::NullableEncoder<'a>,
    key: Vec<u8>,
}

impl arrow_json::writer::Encoder for Entries<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let (start, end) = (self.offsets[idx] as usize, self.offsets[idx + 1] as usize);
        out.push(b'{');
        for i in start..end {
            if i > start {
                out.push(b',');
            }
            self.key.clear();
            self.keys.encode(i, &mut self.key);
            match self.key.first() {
                Some(b'"') => out.extend_from_slice(&self.key),
                _ => serde_json::to_writer(&mut *out, &String::from_utf8_lossy(&self.key)).expect("a string written to a Vec"),
            }
            out.push(b':');
            match self.values.is_null(i) {
                true => out.extend_from_slice(b"null"),
                false => self.values.encode(i, out),
            }
        }
        out.push(b'}');
    }
}

/// Rows as a JSON array of objects, a NULL as `null` (`nulls`) or left out.
fn json_array<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>, nulls: bool) -> Result<Vec<u8>> {
    let mut w = json_writer(nulls, false).build::<_, arrow_json::writer::JsonArray>(Vec::new());
    for b in batches {
        w.write(as_text(b, Written::Json)?.as_ref())?;
    }
    w.finish()?;
    Ok(w.into_inner())
}

/// Rows as newline-delimited JSON, one object a line.
pub fn json_lines<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<Vec<u8>> { lines_of(batches, false) }

/// A file's rows as newline-delimited JSON: as `json_lines`, but bytes and floats as a reader reads them back (`Encoders`).
pub fn json_file(b: &RecordBatch) -> Result<Vec<u8>> { lines_of([b], true) }

fn lines_of<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>, file: bool) -> Result<Vec<u8>> {
    let mut w = json_writer(false, file).build::<_, arrow_json::writer::LineDelimited>(Vec::new());
    for b in batches {
        w.write(as_text(b, Written::Json)?.as_ref())?;
    }
    w.finish()?;
    Ok(w.into_inner())
}

/// Each row's JSON object on its own, in order.
pub fn json_each(b: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    Ok(json_lines([b])?.split(|&c| c == b'\n').take(b.num_rows()).map(<[u8]>::to_vec).collect())
}

/// The first `n` rows as JSON values (only those rows are written). Parsed back, a number keeps what a double holds:
/// an answer that carries rows to a reader takes `json_first`'s text instead.
pub fn json_values(batches: &[RecordBatch], n: usize) -> Result<Vec<Value>> { Ok(serde_json::from_slice(&json(&first(batches, n))?)?) }

/// The first `n` rows as a JSON array, as written: for an answer that holds them inside JSON of its own, put in as they
/// are (`serde_json::value::RawValue`), so a value reads as every door writes it (a DECIMAL's every digit). With `nulls`,
/// each row has every column, a NULL as `null`: MCP's, so an agent tells a NULL from a column that isn't there.
pub fn json_first(batches: &[RecordBatch], n: usize, nulls: bool) -> Result<Box<serde_json::value::RawValue>> {
    Ok(serde_json::value::RawValue::from_string(String::from_utf8(json_array(&first(batches, n), nulls)?)?)?)
}

/// The batches' first `n` rows.
fn first(batches: &[RecordBatch], n: usize) -> Vec<RecordBatch> {
    let mut left = n;
    batches.iter().map_while(|b| (left > 0).then(|| {
        let take = left.min(b.num_rows());
        left -= take;
        b.slice(0, take)
    })).collect()
}

/// What keeps an answer's rows for its later pages and says the id they are kept under (`pages::keep` on a node, by the
/// lake the answer came from; a page keeps none). Only the console's typed answer asks it.
pub type Keep<'a> = &'a (dyn Fn(&[RecordBatch]) -> Option<String> + Sync);

/// Rows as `?format=` asks: JSON, a text table, or Arrow IPC (straight into pandas, Polars and
/// DuckDB, no JSON parsing); or a file of them to download: CSV, TSV, NDJSON, Parquet, Excel.
pub fn render(batches: &[RecordBatch], format: Option<&str>, keep: Keep<'_>) -> anyhow::Result<bytes::Bytes> {
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(bytes::Bytes::from((self::format(format).whole)(&schema, batches, &Status::default(), keep)?))
}

/// An Arrow stream: the pieces a door sends an answer in, one after another (the same bytes as they make).
fn arrow_stream(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut enc = Encoding::new(Some("arrow"));
    let mut out = vec![];
    for piece in pieces(batches.iter().map(|b| enc.lean(b.clone()))) {
        out = joined(out, enc.step(Some(&piece))?);
    }
    Ok(joined(out, enc.step(None)?))
}

/// CSV (or TSV, by its delimiter), with a header.
fn csv(batches: &[RecordBatch], delimiter: u8) -> Result<Vec<u8>> {
    let mut out = vec![];
    for (i, b) in batches.iter().enumerate() {
        csv_rows(b, delimiter, i == 0, &mut out)?;
    }
    Ok(out)
}

/// A column's values for `csv_rows`: a text column's copied as they are, any other's through Arrow's formatter.
enum Cells<'a> {
    Utf8(&'a datafusion::arrow::array::StringArray),
    View(&'a datafusion::arrow::array::StringViewArray),
    Shown(ArrayFormatter<'a>),
}

/// `b`'s rows as CSV lines, added to `out`, its names' line first where `header`: as arrow-csv writes them, but for an empty string,
/// which is `""` as Postgres writes it (a NULL is nothing, so the two were one), bytes, and lists, structs and maps, which it
/// refuses (`csv_columns`).
pub fn csv_rows(b: &RecordBatch, delimiter: u8, header: bool, out: &mut Vec<u8>) -> Result<()> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::error::ArrowError;
    let b = csv_columns(b, Written::Text)?;
    if let Some(c) = b.columns().iter().find(|c| c.data_type().is_nested()) {
        return Err(ArrowError::CsvError(format!("Nested type {} is not supported in CSV", c.data_type())).into()); // (arrow-csv's words, and so its SQLSTATE)
    }
    if header {
        // (the names, as a row's values are below: an empty name is nothing, not `""`)
        let start = out.len();
        for (i, f) in b.schema_ref().fields().iter().enumerate() {
            if i > 0 {
                out.push(delimiter);
            }
            if !f.name().is_empty() {
                csv_field(f.name(), delimiter, out);
            }
        }
        csv_end(start, out);
    }
    let options = FormatOptions::default();
    let columns = b
        .columns()
        .iter()
        .map(|c| -> Result<_> {
            let cells = match c.data_type() {
                DataType::Utf8 => Cells::Utf8(c.as_string::<i32>()),
                DataType::Utf8View => Cells::View(c.as_string_view()),
                _ => Cells::Shown(ArrayFormatter::try_new(c.as_ref(), &options)?),
            };
            Ok((c.logical_nulls(), cells))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut text = String::new();
    for row in 0..b.num_rows() {
        let start = out.len();
        for (i, (nulls, cells)) in columns.iter().enumerate() {
            if i > 0 {
                out.push(delimiter); // (three lines in the file, as its style has it)
            }
            match cells {
                _ if nulls.as_ref().is_some_and(|n| n.is_null(row)) => {}
                Cells::Utf8(c) => csv_field(c.value(row), delimiter, out),
                Cells::View(c) => csv_field(c.value(row), delimiter, out),
                Cells::Shown(c) => {
                    text.clear();
                    c.value(row).write(&mut text).map_err(|e| ArrowError::CsvError(format!("Error processing row {}, col {}: {e}", row + 1, i + 1)))?;
                    csv_field(&text, delimiter, out);
                }
            }
        }
        csv_end(start, out);
    }
    Ok(())
}

/// `t` as one CSV field: empty is `""`, and a field holding the delimiter, a quote, CR or LF is quoted, its quotes doubled.
fn csv_field(t: &str, delimiter: u8, out: &mut Vec<u8>) {
    let t = t.as_bytes();
    if t.is_empty() {
        out.extend_from_slice(b"\"\"");
        return;
    }
    // (no early exit: the four bytes are looked for in one pass the compiler can vectorize)
    let quote = t.iter().fold(false, |q, &c| q | (c == delimiter) | (c == b'"') | (c == b'\r') | (c == b'\n'));
    if !quote {
        out.extend_from_slice(t);
        return;
    }
    out.push(b'"');
    for (i, part) in t.split(|&c| c == b'"').enumerate() {
        if i > 0 {
            out.extend_from_slice(b"\"\"");
        }
        out.extend_from_slice(part);
    }
    out.push(b'"');
}

/// The end of a CSV line that began at `start`: a line with nothing on it is `""`, as arrow-csv writes it.
fn csv_end(start: usize, out: &mut Vec<u8>) {
    if out.len() == start {
        out.extend_from_slice(b"\"\"");
    }
    out.push(b'\n');
}

/// `b` as a CSV writes it: a type's whose storage isn't its text as its text (`as_text`), and bytes as Postgres writes them, `\x00ff`
/// (bare hex, Arrow's, was read back as the bytes of its letters).
pub fn csv_columns(b: &RecordBatch, to: Written) -> Result<std::borrow::Cow<'_, RecordBatch>> {
    use std::borrow::Cow;
    let b = as_text(b, to)?;
    if !b.schema_ref().fields().iter().any(|f| is_bytes(f.data_type())) {
        return Ok(b);
    }
    let fields: Vec<Field> = b.schema_ref().fields().iter().map(|f| match is_bytes(f.data_type()) {
        true => Field::new(f.name(), DataType::LargeUtf8, f.is_nullable()),
        false => f.as_ref().clone(),
    }).collect();
    let columns = b.columns().iter().map(|c| match is_bytes(c.data_type()) {
        true => hex(c),
        false => Ok(c.clone()),
    }).collect::<Result<Vec<ArrayRef>>>()?;
    let schema = Arc::new(Schema::new_with_metadata(fields, b.schema_ref().metadata().clone()));
    Ok(Cow::Owned(RecordBatch::try_new_with_options(schema, columns, &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?))
}

/// Whether a type's values are bytes, which a CSV or JSON file writes as `\x` and their hex.
fn is_bytes(t: &DataType) -> bool { matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)) }

/// A bytes column as `\x` and its hex, each value a text (a NULL stays one).
fn hex(c: &ArrayRef) -> Result<ArrayRef> {
    use datafusion::arrow::array::{Array, LargeStringBuilder};
    use std::fmt::Write;
    let shown = ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default())?;
    let mut text = LargeStringBuilder::new();
    for i in 0..c.len() {
        match c.is_null(i) {
            true => text.append_null(),
            false => {
                write!(text, "\\x{}", shown.value(i))?;
                text.append_value(""); // (the value ends here: what was written is it)
            }
        }
    }
    Ok(Arc::new(text.finish()))
}

/// A Parquet file of the rows (intervals as text: `storable`).
fn parquet(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let batches = batches.iter().map(|b| storable(as_text(b, Written::Parquet)?.as_ref())).collect::<Result<Vec<_>>>()?; // (an INET's text; a FILE stays a struct)
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, None)?;
    for b in &batches {
        w.write(b)?;
    }
    Ok(w.into_inner()?)
}

// ---------------------------------------------------------------- a cut answer
//
// A principal with `MAX_ROWS n` (step 6 piece 6b) is sent at most n rows of an answer: its plan is given a LIMIT of n + 1
// (`App::run_query`), so the engine stops early, and the one more row says the answer was cut. Each door says so in its
// own way: Arrow's and Flight's streams in their schema's metadata (`CUT`), the console's typed answer in a field, and
// every door's notices (`cut_said`): HTTP's `x-pondra-notices` and `x-pondra-cut` headers, a WARNING on Postgres, MCP's
// note.

/// The schema metadata key of a cut answer: the rows it was cut at.
pub const CUT: &str = "pondra.cut";

/// `batches` with at most `n` rows: when they have more, their first n, each batch's schema saying it was cut (`CUT`), and
/// true.
pub fn cut(batches: Vec<RecordBatch>, n: u64) -> Result<(Vec<RecordBatch>, bool)> {
    if batches.iter().map(|b| b.num_rows() as u64).sum::<u64>() <= n {
        return Ok((batches, false));
    }
    let (mut left, mut out) = (n as usize, vec![]);
    for b in batches {
        if left == 0 {
            break;
        }
        let b = b.slice(0, left.min(b.num_rows()));
        left -= b.num_rows();
        let mut said = b.schema().metadata().clone();
        said.insert(CUT.to_string(), n.to_string());
        let schema = Arc::new(Schema::new_with_metadata(b.schema().fields().clone(), said));
        out.push(b.with_schema(schema)?);
    }
    Ok((out, true))
}

/// `schema` (a door's, announced before the rows), saying where the answer was cut when its batches say so (`CUT`).
pub fn with_cut(schema: SchemaRef, batches: &[RecordBatch]) -> SchemaRef {
    match batches.first().and_then(|b| b.schema_ref().metadata().get(CUT).cloned()) {
        Some(n) => {
            let mut said = schema.metadata().clone();
            said.insert(CUT.to_string(), n);
            Arc::new(Schema::new_with_metadata(schema.fields().clone(), said))
        }
        None => schema,
    }
}

/// The rows an answer was cut at, from its schema (`CUT`).
pub fn cut_at(schema: &Schema) -> Option<u64> { schema.metadata().get(CUT).and_then(|n| n.parse().ok()) }

const CUT_WORDS: &str = "the answer is cut at ";

/// What a cut answer says (`routines::heard`): a WARNING.
pub fn cut_said(n: u64) -> Notice {
    Notice::warning(format!("{CUT_WORDS}{n} rows: MAX_ROWS {n} holds this user (an option of its own or of a role it holds). Ask for fewer rows: a filter, or a LIMIT"))
}

/// The rows an answer was cut at, from the notices its statement said (`cut_said`).
pub fn cut_heard(heard: &[Notice]) -> Option<u64> {
    heard.iter().filter(|n| n.severity == Severity::Warning).find_map(|n| n.text.strip_prefix(CUT_WORDS)?.split(' ').next()?.parse().ok())
}

/// The rows of an answer the console is sent at once, a page, unless it asks for another number
/// (`?rows=`, its rows a page), at most `MOST`.
pub const SHOWN: usize = 10_000;
pub const MOST: usize = 100_000;

/// The console's answer (`?format=typed`, `console/console.js`): the columns with their types (Arrow's, and the one name
/// every door gives, `type_names::of_field`, which the console shows), the first `shown` rows as lists in the columns' order
/// (two columns may share a name: a join's), how many rows there were, and the id it is kept under (`pages.rs`): its other
/// pages, and every row downloaded, are read from there (`page`), not run again.
pub fn typed(batches: &[RecordBatch], shown: usize, keep: Keep<'_>) -> anyhow::Result<Vec<u8>> {
    let columns: Vec<Value> = batches.first().map(|b| b.schema().fields().iter().map(|f| j!({"name": f.name(), "type": type_name(f.data_type()), "sql": crate::type_names::of_field(f)})).collect()).unwrap_or_default();
    let mut left = shown;
    let mut written = vec![];
    for b in batches.iter().filter(|b| b.num_rows() > 0) {
        let b = b.slice(0, left.min(b.num_rows()));
        left -= b.num_rows();
        let exact: Vec<datafusion::arrow::array::ArrayRef> = b.columns().iter().map(exact).collect::<Result<_, _>>()?;
        let numbered: Vec<_> = b.schema().fields().iter().zip(&exact).enumerate().map(|(i, (f, c))| f.as_ref().clone().with_name(i.to_string()).with_data_type(c.data_type().clone())).collect(); // (unique keys)
        written.push(RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(numbered)), exact)?);
        if left == 0 {
            break;
        }
    }
    let objects: Vec<serde_json::Map<String, Value>> = serde_json::from_slice(&json(&written)?).unwrap_or_default();
    let rows: Vec<Value> = objects.into_iter().map(|mut o| Value::Array((0..columns.len()).map(|i| o.remove(&i.to_string()).unwrap_or(Value::Null)).collect())).collect();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    let pages = keep(batches);
    let mut answer = j!({"columns": columns, "rows": rows, "total": total, "pages": pages});
    if let Some(n) = batches.first().and_then(|b| cut_at(b.schema_ref())) {
        answer["cut"] = j!(n); // (`MAX_ROWS`: `cut`)
    }
    Ok(serde_json::to_vec(&answer)?)
}

// ---------------------------------------------------------------- the agent's answer
//
// `?format=agent`: what an agent pays per token for, in one JSON object: each column once, with its SQL type; the rows as
// arrays in the columns' order; the total; and `next`, the 0-based position of the first row left out, when the rows were
// cut to the budget (`SET agent_answer_bytes`, 32 KiB when the session sets none). Each value is written as `json_array`
// writes it, so a DECIMAL keeps every digit and a NULL is `null`.

/// The budget of an `agent` answer when its session sets none.
pub const AGENT_BYTES: usize = 32 << 10;

/// What an `agent` answer takes from the layers above it, as the registry's section (`Shown` is the same): the session's
/// byte budget (`set::agent_budget`: the session's `agent_answer_bytes`, read while the statement runs). The engine fills it
/// (`engine.rs`); a build without it has the default budget. A column's type is its one name (`type_names::of_field`) in every form.
#[derive(Default)]
pub struct Agent {
    budget: Option<fn() -> Option<usize>>,
}

impl crate::registry::Section for Agent {
    const NAME: &'static str = "agent answers";
}

impl Agent {
    pub fn set(&mut self, budget: fn() -> Option<usize>) { self.budget = Some(budget); }
}

/// The byte budget an `agent` answer is cut to now: the session's, else `AGENT_BYTES` (a render with no session, a page or a
/// test, has the default).
pub fn agent_budget() -> usize {
    let budget = crate::registry::get().find::<Agent>().and_then(|a| a.budget);
    budget.and_then(|budget| budget()).unwrap_or(AGENT_BYTES)
}

/// Rows as an agent reads them (`agent`), cut to the session's budget, and `with`'s fields after them: what a statement
/// printed (`notices`), a follow's `position`. A cut answer is kept for its other pages (`keep`), and says the id it is
/// kept under, `pages`. MCP's tools answer so (`mcp.rs`).
pub fn agent_answer(batches: &[RecordBatch], keep: Keep<'_>, with: &[(&str, Value)]) -> Result<String> {
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(String::from_utf8(agent_kept(&schema, batches, agent_budget(), keep, with)?)?)
}

/// `agent_answer` within `budget` bytes, the fields of `with` reserved for in full, kept for no pages.
pub fn agent_cut(batches: &[RecordBatch], budget: usize, with: &[(&str, Value)]) -> Result<String> {
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(String::from_utf8(agent_with(&schema, batches, 0, budget, with)?.0)?)
}

/// An `agent` answer that, cut to the budget, is kept (`keep`, `pages::keep` on a node) and says under which id, `pages`:
/// its other pages come from what was kept (`agent_page`), the same rows in the same order, not the query run again with
/// an OFFSET, which could skip a row or send one twice as the table changes. One too big to keep says no `pages`.
fn agent_kept(schema: &SchemaRef, batches: &[RecordBatch], budget: usize, keep: Keep<'_>, with: &[(&str, Value)]) -> Result<Vec<u8>> {
    let (out, sent) = agent_with(schema, batches, 0, budget, with)?;
    if sent == batches.iter().map(|b| b.num_rows()).sum::<usize>() {
        return Ok(out);
    }
    match keep(batches) {
        Some(id) => Ok(agent_with(schema, batches, 0, budget, &[with, &[("pages", j!(id))]].concat())?.0),
        None => Ok(out),
    }
}

/// The rows of a kept answer (`pages::page`, all of them) from row `from` on, as `agent` writes them within `budget`
/// bytes: its `total` the whole answer's, `next` where these stop, and `pages`, its id, again.
pub fn agent_page(batches: &[RecordBatch], from: usize, id: &str, budget: usize) -> Result<Vec<u8>> {
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(agent_with(&schema, batches, from, budget, &[("pages", j!(id))])?.0)
}

/// An answer as `agent` writes it: its columns, its rows as arrays while the whole answer stays within `budget` bytes (the
/// first row is always sent, even alone over it), its total, `next` when rows were left out, and `cut` when `MAX_ROWS` cut
/// the answer (`CUT`): then the total is the rows sent the user, of more.
#[cfg(test)]
fn agent(schema: &SchemaRef, batches: &[RecordBatch], budget: usize) -> Result<Vec<u8>> {
    Ok(agent_with(schema, batches, 0, budget, &[])?.0)
}

/// `agent`'s answer of `batches` from row `from` on (a page of a kept answer: positions count from its first row), with
/// `with`'s fields, and how many rows it sent.
fn agent_with(schema: &SchemaRef, batches: &[RecordBatch], from: usize, budget: usize, with: &[(&str, Value)]) -> Result<(Vec<u8>, usize)> {
    let columns: Vec<Value> = schema.fields().iter().map(|f| j!({"name": f.name(), "type": crate::type_names::of_field(f)})).collect();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut out = format!("{{\"columns\":{},\"rows\":[", serde_json::to_string(&columns)?).into_bytes();
    let mut tail = String::new(); // (`with`'s fields, after `total` and `next`)
    // (an answer `MAX_ROWS` cut says so: its `total` is the rows its user may be sent, not every row there is, and no `next`
    // reaches past them; 11-30 audit M9)
    if let Some(n) = cut_at(schema).or_else(|| batches.first().and_then(|b| cut_at(b.schema_ref()))) {
        tail.push_str(&format!(",\"cut\":{n}"));
    }
    for (k, v) in with {
        tail.push_str(&format!(",{}:{}", serde_json::to_string(k)?, serde_json::to_string(v)?));
    }
    // (what is written after the rows is reserved for in full, `next` included: a cut answer is never over the budget)
    let after = format!("],\"total\":{total},\"next\":{total}{tail}}}").len();
    let mut used = out.len() + after;
    let (mut sent, mut skip) = (0, from);
    'cut: for b in batches {
        if skip >= b.num_rows() {
            skip -= b.num_rows(); // (a page's: the rows before it)
            continue;
        }
        let (mut at, mut step) = (std::mem::take(&mut skip), 1);
        while at < b.num_rows() {
            let n = step.min(b.num_rows() - at);
            for row in agent_rows(&b.slice(at, n))? {
                let sep = usize::from(sent > 0);
                if sent > 0 && used + sep + row.len() > budget {
                    break 'cut;
                }
                if sep > 0 {
                    out.push(b',');
                }
                used += sep + row.len();
                out.extend_from_slice(&row);
                sent += 1;
            }
            at += n;
            step = (step * 2).min(1024); // (a chunk doubles while all of it fits, so few rows are encoded that are not sent)
        }
    }
    out.extend_from_slice(format!("],\"total\":{total}").as_bytes());
    if from + sent < total {
        out.extend_from_slice(format!(",\"next\":{}", from + sent).as_bytes());
    }
    out.extend_from_slice(tail.as_bytes());
    out.push(b'}');
    Ok((out, sent))
}

/// `b`'s rows as JSON arrays of their values in the columns' order, each value as `json_array` writes it (a NULL as `null`).
fn agent_rows(b: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    #[derive(serde::Deserialize)]
    struct Cell<'a> {
        #[serde(borrow)]
        v: &'a serde_json::value::RawValue,
    }
    let mut columns: Vec<Vec<Vec<u8>>> = vec![];
    for (f, c) in b.schema_ref().fields().iter().zip(b.columns()) {
        // (one column alone, named `v`: a row object whose key no other column shares, though two columns may share a name)
        let one_schema = Arc::new(Schema::new(vec![f.as_ref().clone().with_name("v")]));
        let one = RecordBatch::try_new_with_options(one_schema, vec![c.clone()], &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?;
        let bytes = json_array([&one], true)?;
        let cells: Vec<Cell> = serde_json::from_slice(&bytes)?;
        columns.push(cells.iter().map(|x| x.v.get().as_bytes().to_vec()).collect());
    }
    Ok((0..b.num_rows())
        .map(|r| {
            let mut row = vec![b'['];
            for (i, col) in columns.iter().enumerate() {
                if i > 0 {
                    row.push(b',');
                }
                row.extend_from_slice(&col[r]);
            }
            row.push(b']');
            row
        })
        .collect())
}

/// The type JavaScript can hold `c` in exactly, at any depth: text for decimals (their digits, `1.50`) and for 64-bit integers past 2^53.
fn exact_type(c: &ArrayRef) -> DataType {
    use datafusion::arrow::{array::AsArray, compute, datatypes::{Int64Type, UInt64Type}};
    const SAFE: i64 = (1 << 53) - 1;
    let of = |f: &Arc<Field>, c: &ArrayRef| Arc::new(f.as_ref().clone().with_data_type(exact_type(c)));
    match c.data_type() {
        DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..) => DataType::Utf8,
        DataType::Int64 if compute::min(c.as_primitive::<Int64Type>()).is_some_and(|m| m < -SAFE) || compute::max(c.as_primitive::<Int64Type>()).is_some_and(|m| m > SAFE) => DataType::Utf8,
        DataType::UInt64 if compute::max(c.as_primitive::<UInt64Type>()).is_some_and(|m| m > SAFE as u64) => DataType::Utf8,
        DataType::List(f) => DataType::List(of(f, c.as_list::<i32>().values())),
        DataType::LargeList(f) => DataType::LargeList(of(f, c.as_list::<i64>().values())),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(of(f, c.as_fixed_size_list().values()), *n),
        DataType::Struct(fs) => DataType::Struct(fs.iter().zip(c.as_struct().columns()).map(|(f, c)| of(f, c)).collect()),
        DataType::Map(f, sorted) => DataType::Map(of(f, &(Arc::new(c.as_map().entries().clone()) as ArrayRef)), *sorted),
        t => t.clone(),
    }
}

/// `c` as JavaScript can hold it exactly (`exact_type`); a column with nothing to change as it is.
fn exact(c: &ArrayRef) -> Result<ArrayRef> {
    fn written(c: &ArrayRef, to: &DataType) -> datafusion::common::Result<ArrayRef> {
        if c.data_type() == to { return Ok(c.clone()) }
        if to == &DataType::Utf8 { Ok(datafusion::arrow::compute::cast(c, to)?) } else { crate::nested::rebuilt(c, to, &written) }
    }
    Ok(written(c, &exact_type(c))?)
}

/// Batches as an Arrow IPC stream.
pub fn ipc(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
    let mut w = datafusion::arrow::ipc::writer::StreamWriter::try_new(Vec::new(), &schema)?;
    batches.iter().try_for_each(|b| w.write(&compact(b.clone())))?;
    w.finish()?;
    Ok(w.into_inner()?)
}

/// `b` in memory of its own, none of it shared with the arrays it came from.
pub fn owned(b: &RecordBatch) -> Result<RecordBatch> { of_columns(b, b.columns().iter().map(own_column).collect::<Result<_>>()?) }

/// `owned` of each of a table's batches, the columns copied side by side where the process has cores free (`spawns::helpers`). As many batches
/// as came: rows that come in one are read, and written, in their order (ADR-132).
pub fn all_owned(rows: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let bytes: usize = rows.iter().map(size).sum();
    if bytes < OWNED_APART {
        return rows.iter().map(owned).collect();
    }
    let columns: Vec<&ArrayRef> = rows.iter().flat_map(|b| b.columns()).collect();
    let mut copies: Vec<Option<ArrayRef>> = vec![None; columns.len()];
    crate::machine::own_work(bytes, || {
        let helpers = crate::spawns::helpers(columns.len().saturating_sub(1));
        crate::spawns::share(1 + helpers.count, columns.iter().zip(&mut copies), bytes, |(column, copy)| {
            *copy = Some(own_column(column)?);
            Ok(())
        })
    })?;
    let mut copies = copies.into_iter().flatten();
    rows.iter().map(|b| of_columns(b, copies.by_ref().take(b.num_columns()).collect())).collect()
}

/// The least bytes of a table whose copy is shared out over threads (`all_owned`, a load's `fit::joined`): a thread's start costs what copying
/// some 300 KB does.
pub const OWNED_APART: usize = 4 << 20;

/// `b` with these columns, as many rows (also with no column).
fn of_columns(b: &RecordBatch, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    let options = datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
    Ok(RecordBatch::try_new_with_options(b.schema(), columns, &options)?)
}

/// A column in memory of its own (`owned`).
fn own_column(c: &ArrayRef) -> Result<ArrayRef> {
    // (a dictionary's values and a view's strings are shared by the copy below: these go through Arrow's own stream)
    if sent_type(c.data_type()) != *c.data_type() {
        let alone = RecordBatch::try_from_iter([("c", c.clone())])?;
        let back = read_ipc(&ipc(&[alone])?)?;
        return Ok(back.first().expect("the batch written").column(0).clone());
    }
    let data = c.to_data();
    let mut copy = datafusion::arrow::array::MutableArrayData::new(vec![&data], false, data.len());
    copy.try_extend(0, 0, data.len())?;
    Ok(datafusion::arrow::array::make_array(copy.freeze()))
}

/// What a request from the program a node is in brings beside its bytes (`library::Opened::ask`, `capi/src/handed.rs`, ADR-128).
#[derive(Default)]
pub struct Handed {
    /// The rows of each table its JSON names (`"tables"`), in order, in the program's own memory.
    pub tables: Vec<Vec<RecordBatch>>,
    /// Its Arrow answer's batches are handed back as this writes each, where the answer goes in pieces (`HANDED`); none: it is an
    /// Arrow stream, as HTTP's.
    pub pieces: Option<fn(RecordBatch) -> Result<bytes::Bytes>>,
}

/// The content type of an answer whose body's pieces are batches, each the addresses of an `ArrowArray` and its `ArrowSchema`
/// (`handed::piece`). No request names it: it is given only to one that came with `Handed::pieces`.
pub const HANDED: &str = "application/vnd.pondra.arrow-c";

/// `rows`, or one batch of none where there is no batch: a table sent with no rows keeps `schema`'s columns.
pub fn with_columns(mut rows: Vec<RecordBatch>, schema: SchemaRef) -> Vec<RecordBatch> {
    if rows.is_empty() {
        rows.push(RecordBatch::new_empty(schema));
    }
    rows
}

/// A table sent as an Arrow IPC stream, its columns kept when it has no rows (`with_columns`).
pub fn read_table(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let mut stream = datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    let rows = stream.by_ref().collect::<Result<Vec<_>, _>>()?;
    Ok(with_columns(rows, stream.schema()))
}

/// An Arrow IPC stream's batches (none for no bytes).
pub fn read_ipc(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    if bytes.is_empty() {
        return Ok(vec![]);
    }
    Ok(datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)?.collect::<Result<Vec<_>, _>>()?)
}

/// The schema an answer's Arrow stream is written with, on every door: each field as Flight's encoder sends it
/// (`sent_field`), and every column nullable. The plan's nullability and the run's differ where the optimizer folds an
/// expression (`upper('x')` becomes a literal, never NULL), and where the plan says NOT NULL the run gives NULL (a scalar
/// subquery takes its inner field's nullability: `SELECT (SELECT 1 WHERE false)`); table scans are nullable anyway
/// (`schema`). Clients compare a stream's schema with the one its flight's info announced, so both say this.
pub fn arrow_schema(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|f| sent_field(f).with_nullable(true)).collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// A field as the encoder sends it (arrow-flight's `prepare_field_for_flight`, in its default, hydrated form):
/// a dictionary is its values' type, and a string or binary view its string or binary type, at any depth. Its name,
/// nullability and metadata stay as they are, with its type's names where its storage alone says it (`Shown`).
fn sent_field(f: &Field) -> Field {
    let marked = crate::registry::get().find::<Shown>().and_then(|s| s.marked).and_then(|marked| marked(f));
    let metadata = marked.as_ref().unwrap_or(f).metadata().clone();
    Field::new(f.name(), sent_type(f.data_type()), f.is_nullable()).with_metadata(metadata)
}

/// A type as the encoder sends it (`sent_field`'s). It is also how the Postgres door types a column (`pg::pg_type`).
pub fn sent_type(t: &DataType) -> DataType {
    match t {
        DataType::Dictionary(_, values) => sent_type(values),
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::List(f) => DataType::List(Arc::new(sent_field(f))),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(sent_field(f))),
        DataType::ListView(f) => DataType::ListView(Arc::new(sent_field(f))),
        DataType::LargeListView(f) => DataType::LargeListView(Arc::new(sent_field(f))),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(Arc::new(sent_field(f)), *n),
        DataType::Map(f, sorted) => DataType::Map(Arc::new(sent_field(f)), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|f| sent_field(f)).collect()),
        DataType::Union(fields, mode) => DataType::Union(fields.iter().map(|(id, f)| (id, Arc::new(sent_field(f)))).collect(), *mode),
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(run_ends.clone(), Arc::new(sent_field(values))),
        other => other.clone(),
    }
}

/// `b` taken to `schema` (an `arrow_schema`): as it is when the schema is a looser one than its own (`contains`: the same
/// fields with the same types, only nullable where the batch's may not be), else each column as it is when its type is
/// its field's, or cast to the field's type (a dictionary to its values, a view to its string), so the batch says what
/// the stream says.
pub fn arrow_batch(schema: &SchemaRef, b: RecordBatch) -> anyhow::Result<RecordBatch> {
    if schema.contains(b.schema_ref()) {
        return Ok(b.with_schema(schema.clone())?);
    }
    let columns = b
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(c, f)| match c.data_type() == f.data_type() {
            true => Ok(c.clone()),
            false => datafusion::arrow::compute::cast(c, f.data_type()),
        })
        .collect::<Result<Vec<ArrayRef>, _>>()?;
    Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?)
}

/// A batch as a door sends it in `format`, for counting before it is written: an Arrow answer's batch with a top-level
/// view taken to its `arrow_schema` (the cast copies out only its rows' strings, so nothing is left to compact), any
/// other batch `compact`ed.
pub fn as_sent(b: RecordBatch, format: Option<&str>) -> RecordBatch {
    let view = |f: &Arc<Field>| matches!(f.data_type(), DataType::Utf8View | DataType::BinaryView);
    if format != Some("arrow") || !b.schema_ref().fields().iter().any(view) {
        return compact(b);
    }
    let schema = Arc::new(arrow_schema(b.schema_ref()));
    arrow_batch(&schema, b.clone()).unwrap_or_else(|_| compact(b))
}

/// A batch whose string and binary views are copied out of buffers that mostly hold other rows'
/// strings: those a filter, a limit or a slice kept a few rows of (decoded pages, a whole
/// group's keys, the batch a shuffle cut it from). Arrow IPC sends every buffer a view points
/// into, and a batch kept in memory holds them: a 10-row answer of ClickBench's was 220 MB.
/// A buffer its views' list names more than once is named once (`lean`).
pub fn compact(b: RecordBatch) -> RecordBatch {
    leaner(b, Lean::Own)
}

/// A batch whose views name few buffers, each once: what a join hands to one that puts its batches end to end
/// (`held::LeanBuilds`). A column that names up to `FEW` is as it was, not even read. Of one that names more, short strings
/// are copied out; long ones stay in the buffers they share with other rows, or a string of a dimension that a thousand rows
/// name would be held a thousand times.
pub fn few_names(b: RecordBatch) -> RecordBatch { leaner(b, Lean::Named) }

/// A column that names no buffer but those its own strings lie in, each once; None: it is so already. For a slice of a column
/// put together of many, whose list has every buffer of the whole. (No string is copied: one that many rows name stays one.)
pub fn own_names(c: &ArrayRef) -> Option<ArrayRef> { lean_column(c, Lean::Held) }

/// The buffers a column may name in a batch before `few_names` looks at them.
const FEW: usize = 16;

/// What makes a column of views lean: only its own rows' strings (`compact`), few names (`few_names`), or no name but of a buffer
/// that holds some of them (`own_names`).
#[derive(Clone, Copy)]
enum Lean {
    Own,
    Named,
    Held,
}

/// `b` with its columns lean.
fn leaner(b: RecordBatch, how: Lean) -> RecordBatch {
    let Some(columns) = lean_columns(b.columns(), how) else { return b };
    RecordBatch::try_new_with_options(b.schema(), columns, &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows()))).unwrap_or(b)
}

/// `columns` with those that aren't lean made so; None: all are.
fn lean_columns(columns: &[ArrayRef], how: Lean) -> Option<Vec<ArrayRef>> {
    let lean: Vec<Option<ArrayRef>> = columns.iter().map(|c| lean_column(c, how)).collect();
    lean.iter().any(Option::is_some).then(|| lean.into_iter().zip(columns).map(|(l, c)| l.unwrap_or_else(|| c.clone())).collect())
}

/// Whether a column of type `t` holds views, itself or in its fields or items: what `compact` and `few_names` look at.
pub fn holds_views(t: &DataType) -> bool {
    match t {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields.iter().any(|f| holds_views(f.data_type())),
        DataType::List(item) => holds_views(item.data_type()),
        _ => false,
    }
}

/// `c` lean (`lean`), a struct by its fields and a list by its items; None: it is so already.
fn lean_column(c: &ArrayRef, how: Lean) -> Option<ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, ListArray, StructArray};
    match c.data_type() {
        DataType::Utf8View => lean(c.as_string_view(), how).map(|v| Arc::new(v) as ArrayRef),
        DataType::BinaryView => lean(c.as_binary_view(), how).map(|v| Arc::new(v) as ArrayRef),
        DataType::Struct(fields) => {
            let s = c.as_struct();
            StructArray::try_new(fields.clone(), lean_columns(s.columns(), how)?, s.nulls().cloned()).ok().map(|s| Arc::new(s) as ArrayRef)
        }
        DataType::List(item) => {
            let l = c.as_list::<i32>();
            // (a slice's items are the whole list's: left, or each slice would copy them all)
            let whole = l.offsets().first() == Some(&0) && l.offsets().last() == Some(&(l.values().len() as i32));
            let items = whole.then(|| lean_column(l.values(), how)).flatten()?;
            ListArray::try_new(item.clone(), l.offsets().clone(), items, l.nulls().cloned()).ok().map(|l| Arc::new(l) as ArrayRef)
        }
        _ => None,
    }
}

/// A column of views made lean: its own rows' strings copied out where its buffers mostly hold others' (`Lean::Own`), or
/// where they are short and in many buffers (`Lean::Named`), else each buffer named once, and only one that holds some
/// (`Lean::Held`). None: it is so already. (Batches put end to end name a buffer they share once a batch, and views read out
/// of them name them all: 25 batches, 25 times, and each join that gathers another's rows 25 times that. The fifth named
/// one page 390,000 times in each batch it handed up.)
fn lean<T: datafusion::arrow::datatypes::ByteViewType>(v: &datafusion::arrow::array::GenericByteViewArray<T>, how: Lean) -> Option<datafusion::arrow::array::GenericByteViewArray<T>> {
    use datafusion::arrow::array::{Array, ByteView, GenericByteViewArray};
    let few = match how {
        Lean::Own => 0,
        Lean::Named => FEW,
        Lean::Held => 1,
    };
    if v.data_buffers().len() <= few {
        return None;
    }
    let mut holds = vec![!matches!(how, Lean::Held); v.data_buffers().len()];
    if matches!(how, Lean::Held) {
        v.views().iter().map(|v| ByteView::from(*v)).filter(|v| v.length > 12).for_each(|v| holds[v.buffer_index as usize] = true);
    }
    let (mut once, mut places, mut seen) = (vec![], Vec::with_capacity(v.data_buffers().len()), std::collections::HashMap::new());
    for (b, holds) in v.data_buffers().iter().zip(holds) {
        if !holds {
            places.push(0); // (no view asks for it)
            continue;
        }
        places.push(*seen.entry((b.as_ptr() as usize, b.len())).or_insert_with(|| {
            once.push(b.clone());
            once.len() as u32 - 1
        }));
    }
    let used = v.total_buffer_bytes_used();
    let copied = match how {
        Lean::Own => once.iter().map(|b| b.len()).sum::<usize>() > 2 * used + (8 << 10),
        Lean::Named => once.len() > FEW && used <= 64 * v.len(),
        Lean::Held => false,
    };
    if used == 0 || copied {
        return Some(v.gc());
    }
    if once.len() == places.len() {
        return None;
    }
    let placed = |view: &u128| match ByteView::from(*view) {
        long if long.length > 12 => ByteView { buffer_index: places[long.buffer_index as usize], ..long }.as_u128(),
        _ => *view, // (a string of up to 12 bytes is in its view)
    };
    GenericByteViewArray::try_new(v.views().iter().map(placed).collect::<Vec<u128>>().into(), once, v.nulls().cloned()).ok()
}

/// The name a table's columns record a type under (what `dtype` reads back): a list as `T[]`, a fixed-size list too
/// (`fixed_name` keeps its size, where the lake records it).
pub fn type_name(t: &DataType) -> String { fixed_name(t, false) }

/// A type as a statement Pondra writes for itself names it, which a plain DataFusion session reads (`CREATE TABLE t (c …)`
/// of ALTER COLUMN … TYPE, read_csv's `types`): DataFusion's own spellings (`STRUCT<a INT>`, `TINYINT UNSIGNED`). A door
/// names a type by its one name, `type_names::name`, never by this.
/// Storage's detail goes (a string's view, a dictionary's keys, a list's width in bits); what changes values stays (a
/// decimal's precision and scale, a timestamp's unit and zone).
pub fn cast_name(d: &DataType) -> String {
    use datafusion::arrow::datatypes::{DataType as D, TimeUnit as U};
    match d {
        D::Boolean => "BOOLEAN".into(),
        D::Int8 => "TINYINT".into(),
        D::Int16 => "SMALLINT".into(),
        D::Int32 => "INT".into(),
        D::Int64 => "BIGINT".into(),
        D::UInt8 => "TINYINT UNSIGNED".into(),
        D::UInt16 => "SMALLINT UNSIGNED".into(),
        D::UInt32 => "INT UNSIGNED".into(),
        D::UInt64 => "BIGINT UNSIGNED".into(),
        D::Float16 | D::Float32 => "REAL".into(),
        D::Float64 => "DOUBLE".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "VARCHAR".into(),
        D::FixedSizeBinary(crate::type_names::INET_BYTES) => "INET".into(),
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "BYTEA".into(),
        D::Date32 | D::Date64 => "DATE".into(),
        D::Time32(_) | D::Time64(_) => "TIME".into(),
        D::Timestamp(u, tz) => {
            let p = match u { U::Second => "(0)", U::Millisecond => "(3)", U::Microsecond => "", U::Nanosecond => "(9)" };
            format!("TIMESTAMP{p}{}", if tz.is_some() { " WITH TIME ZONE" } else { "" })
        }
        D::Decimal32(p, s) | D::Decimal64(p, s) => format!("DECIMAL({p}, {s})"),
        D::Decimal128(p, s) | D::Decimal256(p, s) => format!("DECIMAL({p}, {s})"),
        D::Interval(_) | D::Duration(_) => "INTERVAL".into(),
        D::FixedSizeList(f, n) if *f.data_type() == D::Float32 => format!("VECTOR({n})"), // (REAL[n]: one spelling, pgvector's)
        D::FixedSizeList(f, n) => format!("{}[{n}]", cast_name(f.data_type())),
        D::List(f) | D::LargeList(f) | D::ListView(f) | D::LargeListView(f) => format!("{}[]", cast_name(f.data_type())),
        D::Dictionary(_, v) => cast_name(v),
        D::RunEndEncoded(_, v) => cast_name(v.data_type()),
        D::Struct(fields) => {
            let named = |n: &str| if crate::text::plain(n) { n.to_string() } else { format!("\"{}\"", n.replace('"', "\"\"")) };
            format!("STRUCT<{}>", fields.iter().map(|f| format!("{} {}", named(f.name()), cast_name(f.data_type()))).collect::<Vec<_>>().join(", "))
        }
        D::Map(entries, _) => match entries.data_type() {
            D::Struct(kv) if kv.len() == 2 => format!("MAP({}, {})", cast_name(kv[0].data_type()), cast_name(kv[1].data_type())),
            d => d.to_string(),
        },
        d => d.to_string(),
    }
}

/// An Arrow type's text (as the lake records it, `type_name`) as `cast_name` spells it; a text that isn't one stays as it is.
pub fn cast_named(t: &str) -> String { dtype(t).map_or_else(|_| t.to_string(), |d| cast_name(&d)) }

/// `type_name`, a fixed-size list of a type that isn't a list kept as one when `fixed` (`REAL[3]`, `VECTOR(3)`:
/// `FixedSizeList(3 x Float32)`, as Arrow writes and reads it): a lake at format 8 records it so (`format::FIXED`), a node
/// from before reading it as a list. Else, and below, a list.
pub fn fixed_name(t: &DataType, fixed: bool) -> String {
    match stored(t) {
        DataType::FixedSizeList(f, n) if fixed && !f.data_type().is_nested() => {
            DataType::FixedSizeList(Arc::new(Field::new_list_field(stored(f.data_type()), true)), n).to_string()
        }
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => format!("{}[]", fixed_name(f.data_type(), fixed)),
        t => unmarked(&t).to_string(),
    }
}

/// `t` without its nested fields' metadata (Parquet's field ids: an Iceberg struct's, map's), which a type's text can't
/// say: Arrow's parser reads none back (`dtype`), and a table whose column's type it named was unreadable, every column of it.
fn unmarked(t: &DataType) -> DataType {
    inner_names(t, &|n| n.to_string())
}

/// `t` with each nested field's name as `name` gives it (`unmarked`'s walk: the same types, NULLs and nesting).
fn inner_names(t: &DataType, name: &dyn Fn(&str) -> String) -> DataType {
    let field = |f: &Arc<Field>| Arc::new(Field::new(name(f.name()), inner_names(f.data_type(), name), f.is_nullable()));
    match t {
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(field).collect()),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f), *n),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        t => t.clone(),
    }
}

pub fn schema(columns: &[(String, String)]) -> Result<SchemaRef> { schema_of(columns.iter().map(|(n, t)| (n.as_str(), t.as_str()))) }

/// `schema`, of (name, Arrow type text) pairs however they are held (`TableMeta::columns`, of its list).
pub fn schema_of<'a>(columns: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<SchemaRef> {
    let fields = columns.into_iter().map(|(n, t)| Ok(Field::new(n, dtype(t)?, true)));
    Ok(Arc::new(Schema::new(fields.collect::<Result<Vec<_>>>()?)))
}

/// `schema` with `more` columns after its own (a table's rows as a write reads them, their system columns last).
pub fn schema_and(schema: &SchemaRef, more: &[(String, String)]) -> Result<SchemaRef> {
    let more = more.iter().map(|(n, t)| Ok(Arc::new(Field::new(n, dtype(t)?, true)))).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(schema.fields().iter().cloned().chain(more).collect::<Vec<_>>())))
}

/// `schema_of` as queries read it: strings as views (Utf8View), so scans don't copy them and string filters and joins
/// take their fast paths (TPC-H runs about 8% faster). Tables store plain Utf8 (`query::read_schema`).
pub fn read_schema_of<'a>(columns: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<SchemaRef> {
    let fields = columns.into_iter().map(|(n, t)| Ok(Field::new(n, match dtype(t)? { DataType::Utf8 => DataType::Utf8View, d => d }, true)));
    Ok(Arc::new(Schema::new(fields.collect::<Result<Vec<_>>>()?)))
}

/// `plan`'s columns under the names SQL knows them by: each column `shown` keeps is named as `name_of` gives it. A column
/// that keeps its name is passed as it is, never aliased to its own name, as SQL's planner does for `t.id AS id`:
/// DataFusion 55's push_down_leaf_projections, which takes a JSON or struct field down to the scan, adds `?table?.id`
/// beside such an alias's `id`, and refused the plan as ambiguous (`doc->'a'` on every keyed table, and on any table with
/// a renamed column). Used by a node's tables (`query::named`).
/// A column `sql_type` gives a type is read as that type (`relabel`): a mapped Delta table's struct, its fields' physical
/// names as SQL's.
pub fn renamed(plan: LogicalPlan, name_of: impl Fn(&str) -> String, shown: impl Fn(&str) -> bool, sql_type: impl Fn(&str) -> Option<DataType>) -> datafusion::error::Result<LogicalPlan> {
    let keep: Vec<Expr> = plan.schema().fields().iter().filter(|f| shown(f.name())).map(|f| {
        let name = name_of(f.name());
        let column = ident(f.name());
        match sql_type(f.name()) {
            Some(t) => relabel(column, t).alias(name),
            None if name == *f.name() => column,
            None => column.alias(name),
        }
    }).collect();
    LogicalPlanBuilder::from(plan).project(keep)?.build()
}

/// `a` with its type's names as `to` says them: the same values, its structs' fields (at any depth, a list's items' too)
/// under `to`'s names, with `to`'s nullability and metadata (a field's Parquet id), no value copied; each leaf keeps its
/// own type. A mapped Delta table's struct is read so, its files' physical names as SQL's (`relabel`), and written so
/// the other way (`write_outside`).
pub fn relabeled(a: &ArrayRef, to: &DataType) -> datafusion::error::Result<ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, ListArray, StructArray};
    let named = |want: &Field, c: &ArrayRef| Arc::new(Field::new(want.name(), c.data_type().clone(), want.is_nullable()).with_metadata(want.metadata().clone()));
    Ok(match (a.data_type(), to) {
        (from, to) if from == to => a.clone(),
        (DataType::Struct(have), DataType::Struct(want)) if have.len() == want.len() => {
            let s = a.as_struct();
            let columns = s.columns().iter().zip(want.iter()).map(|(c, f)| relabeled(c, f.data_type())).collect::<datafusion::error::Result<Vec<_>>>()?;
            let fields: Vec<_> = want.iter().zip(&columns).map(|(f, c)| named(f, c)).collect();
            Arc::new(StructArray::try_new(fields.into(), columns, s.nulls().cloned())?)
        }
        (DataType::List(_), DataType::List(item)) => {
            let l = a.as_list::<i32>();
            let values = relabeled(l.values(), item.data_type())?;
            Arc::new(ListArray::try_new(named(item, &values), l.offsets().clone(), values, l.nulls().cloned())?)
        }
        _ => a.clone(),
    })
}

/// The type `relabeled` makes of a `from` array.
fn relabeled_type(from: &DataType, to: &DataType) -> DataType {
    let named = |want: &Field, t: DataType| Arc::new(Field::new(want.name(), t, want.is_nullable()).with_metadata(want.metadata().clone()));
    match (from, to) {
        (DataType::Struct(have), DataType::Struct(want)) if have.len() == want.len() => {
            DataType::Struct(have.iter().zip(want.iter()).map(|(h, w)| named(w, relabeled_type(h.data_type(), w.data_type()))).collect())
        }
        (DataType::List(have), DataType::List(item)) => DataType::List(named(item, relabeled_type(have.data_type(), item.data_type()))),
        _ => from.clone(),
    }
}

/// `e` read as `to` (`relabeled`): a function made for that one type, in a plan built here (`renamed`), never named in SQL.
pub fn relabel(e: Expr, to: DataType) -> Expr {
    use datafusion::logical_expr::{expr::ScalarFunction, ScalarUDF, Signature, Volatility};
    let f = ScalarUDF::new_from_impl(Relabel { to, signature: Signature::any(1, Volatility::Immutable) });
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(f), vec![e]))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Relabel {
    to: DataType,
    signature: datafusion::logical_expr::Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for Relabel {
    fn name(&self) -> &str { "pondra_relabel" }

    fn signature(&self) -> &datafusion::logical_expr::Signature { &self.signature }

    fn return_type(&self, args: &[DataType]) -> datafusion::error::Result<DataType> { Ok(relabeled_type(&args[0], &self.to)) }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(relabeled(a, &self.to)?),
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&relabeled(&v.to_array()?, &self.to)?, 0)?),
        })
    }
}

/// `plan` with the columns `order` names in that order, in the places they hold among its columns (a table's columns in SQL's
/// order, `TableMeta::sql_order`); the others (the system columns) where they are.
pub fn reordered(plan: LogicalPlan, order: &[String]) -> datafusion::error::Result<LogicalPlan> {
    let names: Vec<String> = plan.schema().fields().iter().map(|f| f.name().clone()).collect();
    let mut next = order.iter().filter(|c| names.contains(c));
    let list: Vec<Expr> = names.iter().map(|n| if order.contains(n) { next.next().unwrap_or(n) } else { n }).map(|n| ident(n)).collect();
    LogicalPlanBuilder::from(plan).project(list)?.build()
}

/// `b` with its columns as `reordered` puts a plan's: those `order` names in that order, in the places they hold.
pub fn batch_reordered(b: &RecordBatch, order: &[String]) -> datafusion::error::Result<RecordBatch> {
    let schema = b.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut next = order.iter().filter_map(|c| names.iter().position(|n| n == c));
    let picks: Vec<usize> = names.iter().enumerate().map(|(i, n)| if order.iter().any(|c| c == n) { next.next().unwrap_or(i) } else { i }).collect();
    Ok(b.project(&picks)?)
}

/// A column's type by name: Arrow's own (`Utf8`, `Int64`, `Timestamp(Microsecond, None)`,
/// `Binary`), `T[]` for a list of T (`Float32[]`: an embedding), and `VARIANT`/`JSON` for
/// semi-structured text, which is stored as a string and read with `json_get(…)`, `->` and `->>`.
pub fn dtype(t: &str) -> Result<DataType> {
    let t = t.trim();
    Ok(match t.strip_suffix("[]") {
        Some(item) => DataType::List(Arc::new(Field::new("item", dtype(item)?, true))),
        None => match t.to_uppercase().as_str() {
            "VARIANT" | "JSON" => DataType::Utf8,
            _ if t.contains('\\') => escaped(t).ok_or_else(|| anyhow::anyhow!("unknown column type {t}"))?,
            _ => t.parse::<DataType>().map_err(|e| anyhow::anyhow!("unknown column type {t}: {e}"))?,
        },
    })
}

/// `dtype` of a text with a backslash in it. Arrow writes a nested field's name with Rust's escapes and its parser undoes none of
/// them, so they are undone first, a quote and a backslash as marks (noncharacters, which a name's text has only escaped) put back once it is read.
fn escaped(t: &str) -> Option<DataType> {
    const QUOTE: char = '\u{fdd0}'; const SLASH: char = '\u{fdd1}';
    let (mut text, mut chars) = (String::with_capacity(t.len()), t.chars());
    while let Some(c) = chars.next() {
        text.push(match c {
            '\\' => match chars.next()? {
                '"' => QUOTE, '\\' => SLASH,
                'n' => '\n', 'r' => '\r', 't' => '\t', '0' => '\0',
                'u' => {
                    let hex: String = chars.by_ref().skip(1).take_while(|c| *c != '}').collect(); // (`{301}`)
                    char::from_u32(u32::from_str_radix(&hex, 16).ok()?).filter(|c| ![QUOTE, SLASH].contains(c))?
                }
                c => c,
            },
            c => c,
        });
    }
    Some(inner_names(&text.parse::<DataType>().ok()?, &|n| n.replace(QUOTE, "\"").replace(SLASH, "\\")))
}

/// The element type a list column's stored type names: `T` of `T[]`, and of a fixed-size list
/// (`FixedSizeList(3 x Float32)`, a `VECTOR(3)`), which Iceberg and Delta keep as a list of any length.
pub fn list_item(t: &str) -> Option<String> {
    match t.strip_suffix("[]") {
        Some(item) => Some(item.to_string()),
        None if t.starts_with("FixedSizeList(") => match dtype(t) {
            Ok(DataType::FixedSizeList(f, _)) => Some(f.data_type().to_string()),
            _ => None,
        },
        None => None,
    }
}

/// How a SQL type is kept: strings as Utf8; timestamps in microseconds, as Iceberg, Delta, Spark
/// and Postgres keep them. A type that only a file or a frame gives is the one a declaration of its name gives (a DATE in
/// milliseconds, a TIME in micro- or milliseconds, a half float shown as REAL, a decimal of 32 or 64 bits), so a table made
/// from it takes and compares the values that name stands for.
pub fn stored(t: &DataType) -> DataType {
    match t {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::LargeBinary => DataType::Binary,
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Nanosecond),
        DataType::Date64 => DataType::Date32,
        DataType::Float16 => DataType::Float32,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        t => t.clone(),
    }
}

/// `t` as Parquet keeps it (`storable`): an interval as its text, at any depth.
pub fn storable_type(t: &DataType) -> DataType {
    use datafusion::arrow::datatypes::IntervalUnit;
    crate::nested::retyped(t, &|t| matches!(t, DataType::Interval(IntervalUnit::MonthDayNano)).then_some(DataType::Utf8))
}

/// `batch` as Parquet can hold it. Parquet has no type for Arrow's intervals of months, days and
/// nanoseconds (its own `INTERVAL` keeps milliseconds), so such a column is written as its text
/// (`1 mons -2 days 3.000000004 secs`), which reads cast back to the table's type exactly. Written
/// as it was, a table with an `INTERVAL` column never left the log, and its failing round stopped
/// every other table's too.
pub fn storable(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    if schema.fields().iter().all(|f| storable_type(f.data_type()) == *f.data_type()) {
        return Ok(batch.clone());
    }
    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone().with_data_type(storable_type(f.data_type()))).collect();
    let columns = batch.columns().iter().zip(&fields).map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(std::sync::Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray, StringViewArray};
    use datafusion::arrow::compute::{cast, concat_batches};
    use datafusion::arrow::datatypes::{Field, Fields};
    use datafusion::arrow::ipc::reader::StreamReader;
    use std::io::Cursor;

    /// A batch read out of batches put end to end names each buffer they share once (`lean`), and none when its strings are
    /// all short enough to be in their views; its values are the same, NULLs too.
    #[test]
    fn a_batch_names_each_buffer_of_its_strings_once() {
        use datafusion::arrow::array::{Array, AsArray, ListArray, StructArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        let batch = |texts: Vec<Option<String>>| RecordBatch::try_from_iter_with_nullable([("s", Arc::new(StringViewArray::from(texts)) as ArrayRef, true)]).unwrap();
        let buffers = |b: &RecordBatch| b.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().data_buffers().len();
        let long = |i: usize| (i % 5 != 0).then(|| format!("a text that is not in its view, {i}"));
        let (a, b) = (batch((0..400).map(long).collect()), batch((400..800).map(long).collect()));
        // (by hand: `concat` names a buffer that two of its arrays share once)
        let apart = |parts: &[&RecordBatch]| {
            let (mut views, mut buffers) = (vec![], vec![]);
            for texts in parts.iter().map(|b| b.column(0).as_string_view()) {
                let at = (buffers.len() as u128) << 64;
                views.extend(texts.views().iter().map(|v| if *v as u32 > 12 { v + at } else { *v }));
                buffers.extend(texts.data_buffers().iter().cloned());
            }
            let nulls = parts.iter().flat_map(|b| (0..b.num_rows()).map(|i| b.column(0).is_valid(i))).collect();
            RecordBatch::try_new(a.schema(), vec![Arc::new(StringViewArray::try_new(views.into(), buffers, Some(nulls)).unwrap())]).unwrap()
        };
        let shared = apart(&[&a, &b, &a, &a, &b]);
        assert_eq!(buffers(&shared), 5);
        let lean = compact(shared.clone());
        assert_eq!((buffers(&lean), &lean), (2, &shared));
        let short = batch((0..400).map(|i| Some(format!("{i}"))).chain([Some("one long text among the short ones".into())]).collect()).slice(0, 400);
        assert_eq!(buffers(&short), 1);
        assert_eq!((buffers(&compact(short.clone())), compact(short.clone())), (0, short.clone()));
        // What a join hands to another: few names are left as they are, a shared buffer is named once, short strings in many
        // buffers are copied into one, and long ones stay where they are.
        let named = |b: &RecordBatch| { let few = few_names(b.clone()); assert_eq!(&few, b); buffers(&few) };
        assert_eq!(named(&shared), 5);
        assert_eq!(named(&apart(&[&a; 20])), 1);
        let many = |wide: usize| concat_batches(&a.schema(), &(0..20).map(|i| batch(vec![Some(format!("{i:0wide$}"))])).collect::<Vec<_>>()).unwrap();
        assert_eq!((named(&many(40)), named(&many(400))), (1, 20));
        // What a slice of many put together names: its own strings' buffers, each once, none of the strings copied.
        let own = |b: &RecordBatch| own_names(b.column(0)).map(|c| { assert_eq!(&c, b.column(0)); c.as_string_view().data_buffers().len() });
        assert_eq!((own(&shared), own(&shared.slice(0, 400)), own(&many(40)), own(&many(40).slice(3, 2)), own(&short)), (Some(2), Some(1), None, Some(2), None));
        assert_eq!(own(&many(4).slice(3, 2)), None, "short strings name no buffer at all");
        // A struct's field and a list's items too; a slice of a list stays as it is.
        let inner = |b: &RecordBatch| {
            let of = |a: &ArrayRef| a.as_any().downcast_ref::<StringViewArray>().unwrap().data_buffers().len();
            (of(b.column(0).as_struct().column(0)), of(b.column(1).as_list::<i32>().values()))
        };
        let texts = shared.column(0).clone();
        let list = ListArray::new(Arc::new(Field::new_list_field(DataType::Utf8View, true)), OffsetBuffer::from_lengths(vec![2; texts.len() / 2]), texts.clone(), None);
        let half = StructArray::from(vec![(Arc::new(Field::new("s", DataType::Utf8View, true)), texts.slice(0, list.len()))]);
        let nested = RecordBatch::try_from_iter([("s", Arc::new(half) as ArrayRef), ("l", Arc::new(list) as ArrayRef)]).unwrap();
        assert_eq!((inner(&nested), inner(&compact(nested.clone()))), ((5, 5), (2, 2)));
        assert_eq!(compact(nested.clone()), nested);
        assert_eq!(inner(&compact(nested.slice(1, 900))), (2, 5));
        assert!(nested.schema().fields().iter().all(|f| holds_views(f.data_type())) && !holds_views(&DataType::Utf8));
    }

    /// A map's JSON has its every entry, one whose value is NULL as `null` (arrow-json's own left it out, from `json` and
    /// `json_lines` alike), in a list too; a map whose keys aren't text has each key's JSON as text (arrow-json refused it).
    #[test]
    fn a_maps_json_keeps_an_entry_whose_value_is_null() {
        use datafusion::arrow::array::{Int64Builder, ListArray, MapBuilder, StringBuilder};
        use datafusion::arrow::buffer::OffsetBuffer;
        let mut m = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        (m.keys().append_value("a"), m.values().append_null(), m.keys().append_value("b"), m.values().append_value(1));
        m.append(true).unwrap();
        m.append(false).unwrap();
        let maps = Arc::new(m.finish()) as ArrayRef;
        let list = ListArray::new(Arc::new(Field::new_list_field(maps.data_type().clone(), true)), OffsetBuffer::from_lengths([2, 0]), maps.clone(), None);
        let b = RecordBatch::try_from_iter([("m", maps), ("l", Arc::new(list) as ArrayRef)]).unwrap();
        let text = |v: Vec<u8>| String::from_utf8(v).unwrap();
        assert_eq!(text(json_lines([&b]).unwrap()), "{\"m\":{\"a\":null,\"b\":1},\"l\":[{\"a\":null,\"b\":1},null]}\n{\"l\":[]}\n");
        assert_eq!(text(json([&b]).unwrap()), "[{\"m\":{\"a\":null,\"b\":1},\"l\":[{\"a\":null,\"b\":1},null]},{\"l\":[]}]");
        let mut m = MapBuilder::new(None, Int64Builder::new(), StringBuilder::new());
        (m.keys().append_value(1), m.values().append_value("x\"y"), m.keys().append_value(-2), m.values().append_null());
        m.append(true).unwrap();
        let b = RecordBatch::try_from_iter([("m", Arc::new(m.finish()) as ArrayRef)]).unwrap();
        assert_eq!(text(json_lines([&b]).unwrap()), "{\"m\":{\"1\":\"x\\\"y\",\"-2\":null}}\n");
        assert_eq!(json_file(&b).unwrap(), json_lines([&b]).unwrap());
    }

    /// A file's JSON writes bytes as `\x` text and a NaN or an infinity as its text, which a reader gets back; `json_lines`
    /// keeps Arrow's own (bare hex, and a NaN as null).
    #[test]
    fn a_json_files_bytes_and_floats_read_back() {
        use datafusion::arrow::array::BinaryArray;
        let d = Float64Array::from(vec![Some(f64::NAN), Some(f64::NEG_INFINITY), Some(1.5), None]);
        let bytes = BinaryArray::from(vec![Some(&[0u8, 255][..]), Some(&[][..]), None, None]);
        let b = RecordBatch::try_from_iter([("d", Arc::new(d) as ArrayRef), ("b", Arc::new(bytes) as ArrayRef)]).unwrap();
        let file = String::from_utf8(json_file(&b).unwrap()).unwrap();
        assert_eq!(file, "{\"d\":\"NaN\",\"b\":\"\\\\x00ff\"}\n{\"d\":\"-Infinity\",\"b\":\"\\\\x\"}\n{\"d\":1.5}\n{}\n");
        assert!(!String::from_utf8(json_lines([&b]).unwrap()).unwrap().contains("NaN"));
    }

    /// An answer's parts come back whole as they went in: rows with their schema and no `said`, or a statement's `said`
    /// with no rows; and taken whole, then made an answer again, it is the same.
    #[tokio::test]
    async fn an_answer_taken_whole_is_its_rows_or_what_it_said() -> Result<()> {
        let rows = Answer::rows(vec![sample(2), sample(3)]).whole().await?;
        assert!(rows.is_rows());
        assert_eq!((rows.schema.fields().len(), rows.rows.iter().map(|b| b.num_rows()).sum::<usize>()), (sample(1).num_columns(), 5));
        let again = rows.clone().answer().whole().await?;
        assert_eq!((again.rows.len(), again.status, again.schema), (2, Status::default(), rows.schema));
        let done = Answer::done(j!({"rows": 3})).whole().await?;
        assert!(!done.is_rows() && done.rows.is_empty() && done.schema.fields().is_empty());
        assert_eq!(done.status.said, Some(j!({"rows": 3})));
        let none = Answer::rows(vec![]).whole().await?;
        assert!(none.is_rows() && none.schema.fields().is_empty(), "no batches: rows, of an empty schema");
        // (whole only with its End: one cut short, or that fails after rows, is an error, at every door)
        let parts = |p: Vec<Result<Part>>| Answer { schema: sample(1).schema(), parts: Box::pin(futures::stream::iter(p)) };
        let cut_short = parts(vec![Ok(Part::Rows(sample(2)))]).whole().await;
        assert!(cut_short.is_err_and(|e| e.to_string().contains("stopped before its end")));
        assert!(parts(vec![Ok(Part::Rows(sample(2))), Err(anyhow::anyhow!("22012"))]).whole().await.is_err());
        let json = format_id(Some("json"));
        assert_eq!((format_of(json).name, format_of(format_id(Some("csv"))).name, format_of(format_id(Some("nope"))).name), ("json", "csv", "json"));
        let bytes = |p| futures::executor::block_on(futures::TryStreamExt::try_collect::<Vec<_>>(parts(p).encoded()));
        let piece = || Ok(Part::Encoded(json, bytes::Bytes::from_static(b"[1]")));
        assert_eq!(bytes(vec![piece(), piece(), Ok(Part::End(Status::default()))])?.concat(), b"[1][1]");
        assert!(bytes(vec![piece()]).is_err(), "the door's bytes stop with an error, never as a whole answer");
        assert!(parts(vec![piece(), Ok(Part::End(Status::default()))]).whole().await.is_err(), "encoded bytes are no rows");
        Ok(())
    }

    /// An answer says what its statement was, and its count, from its `End` (`kinded`): the outer kind wins, and rows pass
    /// as they come.
    #[tokio::test]
    async fn an_answer_says_what_its_statement_was() -> Result<()> {
        let said = Answer::done(j!({"rows": 3})).kinded(Kind::new("INSERT"), None).whole().await?;
        assert_eq!((said.status.kind, said.status.rows, said.status.said), (Some(Kind::new("INSERT")), None, Some(j!({"rows": 3}))));
        let moved = Answer::done(j!({"rows": 2})).kinded(Kind::new("MOVE"), Some(2)).whole().await?;
        assert_eq!(moved.status.rows, Some(2));
        let outer = Answer::done(j!({"rows": 1})).kinded(Kind::new("INSERT"), None).kinded(Kind::new("CALL"), None).whole().await?;
        assert_eq!(outer.status.kind, Some(Kind::new("CALL")), "a CALL to its caller, whatever its body said");
        let fetched = Answer::rows(vec![sample(2)]).kinded(Kind::new("FETCH"), None).whole().await?;
        assert_eq!((fetched.rows.len(), fetched.rows[0].num_rows(), fetched.status.kind), (1, 2, Some(Kind::new("FETCH"))));
        Ok(())
    }

    /// An answer cut at n rows (`MAX_ROWS`) keeps its first n, across batches, and its schema says where it was cut, as its
    /// Arrow stream, its typed form and the agent's do; one of n rows or fewer is as it was.
    #[test]
    fn a_cut_answer_keeps_its_first_rows_and_says_where() -> Result<()> {
        let (whole, cut_off) = cut(vec![sample(2), sample(3)], 5)?;
        assert!(!cut_off && whole.iter().all(|b| cut_at(b.schema_ref()).is_none()), "5 rows of 5: whole");
        let (some, cut_off) = cut(vec![sample(2), sample(3)], 4)?;
        assert!(cut_off);
        assert_eq!(some.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), vec![2, 2]);
        assert!(some.iter().all(|b| cut_at(b.schema_ref()) == Some(4)));
        let read = StreamReader::try_new(Cursor::new(ipc(&some)?), None)?;
        assert_eq!(read.schema().metadata().get(CUT).map(String::as_str), Some("4"), "an Arrow stream says it");
        let typed: Value = serde_json::from_slice(&typed(&some, SHOWN, &|_| None)?)?;
        assert_eq!((typed["cut"].as_u64(), typed["total"].as_u64()), (Some(4), Some(4)));
        let told: Value = serde_json::from_slice(&agent(&some[0].schema(), &some, AGENT_BYTES)?)?;
        assert_eq!((told["cut"].as_u64(), told["total"].as_u64(), told.get("next")), (Some(4), Some(4), None), "an agent is told too (11-30 audit M9)");
        let told: Value = serde_json::from_slice(&agent(&whole[0].schema(), &whole, AGENT_BYTES)?)?;
        assert!(told.get("cut").is_none(), "a whole answer says nothing of a cut");
        assert_eq!(cut_heard(&[Notice::notice("a procedure's line"), cut_said(4)]), Some(4));
        assert_eq!(cut_heard(&[Notice::notice(cut_said(4).text)]), None, "a procedure that prints the words cuts nothing");
        assert_eq!(cut_said(4).severity, Severity::Warning, "Postgres's door sends it as a WARNING");
        assert!(cut_said(4).to_string().starts_with("WARNING: the answer is cut at 4 rows"), "the line HTTP and MCP show");
        assert_eq!(Notice::printed("WARNING: low on disk".into()), Notice::warning("low on disk"), "a printed line can warn");
        assert_eq!(Notice::printed("said 1".into()).to_string(), "said 1");
        Ok(())
    }

    /// The console's answer names each column's type twice: Arrow's (what its values are read as) and its one name, the
    /// words every door gives (`type_names::name`), which the console shows.
    #[test]
    fn the_consoles_answer_names_each_type_by_its_one_name() -> Result<()> {
        let typed: Value = serde_json::from_slice(&typed(&[sample(2)], SHOWN, &|_| None)?)?;
        let columns: Vec<(&str, &str, &str)> = typed["columns"].as_array().unwrap().iter().map(|c| (c["name"].as_str().unwrap(), c["type"].as_str().unwrap(), c["sql"].as_str().unwrap())).collect();
        assert_eq!(columns, vec![("n", "Int64", "bigint"), ("s", "Utf8", "text"), ("f", "Float64", "double precision")]);
        Ok(())
    }

    /// A number inside a list, a struct or a map comes exact as the column does (`exact_type`, finding 17): a decimal as its
    /// digits, an integer past 2^53 as text; a NULL row stays NULLs.
    #[test]
    fn the_consoles_answer_keeps_inner_numbers_exact() -> Result<()> {
        use datafusion::arrow::array::{new_null_array, Decimal128Array, Int64Builder, ListArray, MapBuilder, StringBuilder, StructArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::datatypes::Int64Type;
        let decimals = Decimal128Array::from(vec![99_999_999_999_999_999_999i128]).with_precision_and_scale(38, 3)?;
        let decimal_list = ListArray::new(Arc::new(Field::new_list_field(DataType::Decimal128(38, 3), true)), OffsetBuffer::from_lengths([1]), Arc::new(decimals) as ArrayRef, None);
        let big_list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(9007199254740993i64)])]);
        let struct_x = StructArray::try_from(vec![("x", Arc::new(Decimal128Array::from(vec![110i128]).with_precision_and_scale(9, 2)?) as ArrayRef)])?;
        let mut m = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        (m.keys().append_value("a"), m.values().append_value(9007199254740993));
        m.append(true)?;
        let small_list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1), Some(2)])]);
        let row = RecordBatch::try_from_iter_with_nullable([
            ("d", Arc::new(decimal_list) as ArrayRef, true), ("b", Arc::new(big_list) as ArrayRef, true), ("s", Arc::new(struct_x) as ArrayRef, true),
            ("m", Arc::new(m.finish()) as ArrayRef, true), ("l", Arc::new(small_list) as ArrayRef, true),
        ])?;
        let nulls = RecordBatch::try_new(row.schema(), row.columns().iter().map(|c| new_null_array(c.data_type(), 1)).collect())?;
        let answer: Value = serde_json::from_slice(&typed(&[row, nulls], SHOWN, &|_| None)?)?;
        assert_eq!(answer["rows"], j!([[["99999999999999999.999"], ["9007199254740993"], {"x": "1.10"}, {"a": "9007199254740993"}, [1, 2]], [null, null, null, null, null]]));
        Ok(())
    }

    /// `rows` rows: an integer, a text (one value with a comma and a quote in it), a float with a null.
    fn sample(rows: usize) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
            Field::new("f", DataType::Float64, true),
        ]);
        let ints = Int64Array::from_iter_values(0..rows as i64);
        let texts = StringViewArray::from_iter((0..rows).map(|i| Some(if i % 7 == 0 { "a, \"quoted\"" } else { "plain" })));
        let floats = Float64Array::from_iter((0..rows).map(|i| (i % 5 != 0).then_some(i as f64 / 4.0)));
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(ints) as ArrayRef, Arc::new(texts) as ArrayRef, Arc::new(floats) as ArrayRef]).unwrap()
    }

    /// `KeptRows` keeps the Arrow answer `Takes::Format { format: Some("arrow") }` keeps, and reads its rows back; the
    /// Arrow answer kept is one body, with no rows to take whole.
    #[tokio::test]
    async fn kept_rows_share_the_arrow_answer() -> Result<()> {
        assert_eq!(Takes::KeptRows.kept_as(), Takes::Format { format: Some("arrow"), rows: None }.kept_as());
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("s", DataType::Utf8View, true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef, Arc::new(StringViewArray::from(vec!["a", "bc"])) as ArrayRef])?;
        let body = render(&[batch.clone()], Some("arrow"), &|_| None)?;
        let kept = Remembered::new(body);
        let rows = Takes::KeptRows.kept(kept.clone())?.whole().await?.rows;
        assert_eq!(pretty_format_batches(&rows)?.to_string(), pretty_format_batches(&[batch])?.to_string());
        assert!(Takes::Format { format: Some("arrow"), rows: None }.kept(kept.clone())?.whole().await.is_err());
        // (the same remembered answer, taken again: its Arrow was read once, so both asks share its arrays)
        let again = Takes::KeptRows.kept(kept)?.whole().await?.rows;
        assert!(Arc::ptr_eq(rows[0].column(0), again[0].column(0)), "read once");
        Ok(())
    }

    /// The pieces of an answer, written one by one, as `stream` writes them.
    fn written(f: Option<&str>, parts: &[RecordBatch]) -> Vec<u8> {
        let mut enc = Encoding::new(f);
        let mut out: Vec<u8> = parts.iter().flat_map(|p| enc.step(Some(p)).unwrap()).collect();
        out.extend(enc.step(None).unwrap());
        out
    }

    #[test]
    fn kind_tags_are_postgres_command_tags() {
        assert_eq!(Kind::new("INSERT").tag(Some(3)), "INSERT 0 3");
        assert_eq!(Kind::new("UPDATE").tag(Some(2)), "UPDATE 2");
        assert_eq!(Kind::new("SELECT").tag(Some(5)), "SELECT 5");
        assert_eq!(Kind::new("MOVE").tag(Some(4)), "MOVE 4");
        assert_eq!(Kind::new("CREATE TABLE").tag(Some(1)), "CREATE TABLE");
        assert_eq!(Kind::new("BEGIN").tag(None), "BEGIN");
        assert_eq!(Kind::new(String::from("INSERT")).prefix(), "INSERT 0");
        assert_eq!(Kind::new("FETCH").prefix(), "FETCH");
    }

    #[test]
    fn pieces_are_the_whole() {
        let batch = sample(400_000);
        for f in FORMATS.iter().filter(|f| f.shape.is_some()).map(|f| Some(f.name)).chain([None]) {
            // (cut as a door cuts them: the batch as its format sends it, in `pieces`)
            let parts = pieces([Encoding::new(f).lean(batch.clone())]);
            assert!(parts.len() > 1, "{f:?}: a piece is about PIECE of Arrow: {} pieces", parts.len());
            let whole = render(&[batch.clone()], f, &|_| None).unwrap();
            assert!(written(f, &parts) == whole.as_ref(), "{f:?}: the pieces are not the answer render writes");
        }
        // Arrow: the pieces and the whole decode to the rows as they are sent (a view as its string).
        let sent = as_sent(batch.clone(), Some("arrow"));
        let decoded = |bytes: &[u8]| -> Vec<RecordBatch> { StreamReader::try_new(Cursor::new(bytes), None).unwrap().map(|b| b.unwrap()).collect() };
        let same = |bs: &[RecordBatch]| concat_batches(&sent.schema(), bs).unwrap();
        let whole = render(&[batch.clone()], Some("arrow"), &|_| None).unwrap();
        assert_eq!(same(&decoded(&written(Some("arrow"), &pieces([sent.clone()])))), sent);
        assert_eq!(same(&decoded(&whole)), sent);
        // An empty batch: JSON's [] and CSV's header alone, whole or in pieces.
        let empty = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)])));
        assert_eq!(render(&[empty.clone()], None, &|_| None).unwrap().as_ref(), b"[]");
        assert_eq!(render(&[empty.clone()], Some("csv"), &|_| None).unwrap().as_ref(), b"a,b\n");
        assert_eq!(written(None, &piece_rows(&empty)), b"[]");
        assert_eq!(written(Some("csv"), &piece_rows(&empty)), b"a,b\n");
    }

    /// A CSV is arrow-csv's but for an empty string (`""`) and bytes (`\x00ff`): the same quoting, the same lines.
    #[test]
    fn a_csv_is_arrows_but_for_an_empty_string_and_bytes() {
        use datafusion::arrow::array::{BinaryArray, ListArray};
        use datafusion::arrow::datatypes::Int64Type;
        let arrow = |b: &RecordBatch, d: u8| {
            let mut out = vec![];
            datafusion::arrow::csv::WriterBuilder::new().with_delimiter(d).build(&mut out).write(b).unwrap();
            out
        };
        let texts = StringArray::from(vec![Some("x,y"), Some("say \"hi\""), Some("c\rd"), Some("e\nf"), Some(" g "), Some("# h"), Some("t\tu"), None]);
        let ints = Int64Array::from(vec![Some(1), None, Some(3), Some(4), Some(5), Some(6), Some(7), Some(8)]);
        let quoted = RecordBatch::try_from_iter([("a,b", Arc::new(texts) as ArrayRef), ("n", Arc::new(ints) as ArrayRef)]).unwrap();
        for d in [b',', b'\t', b';'] {
            assert_eq!(csv(&[sample(20)], d).unwrap(), arrow(&sample(20), d));
            assert_eq!(csv(&[quoted.clone()], d).unwrap(), arrow(&quoted, d));
        }
        let one = RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(vec![None, Some("a")])) as ArrayRef)]).unwrap();
        assert_eq!(csv(&[one], b',').unwrap(), b"s\n\"\"\na\n");
        let both = RecordBatch::try_from_iter([
            ("s", Arc::new(StringArray::from(vec![Some("a"), Some(""), None])) as ArrayRef),
            ("b", Arc::new(BinaryArray::from(vec![Some(&[0u8, 255][..]), Some(&[][..]), None])) as ArrayRef),
        ])
        .unwrap();
        assert_eq!(csv(&[both], b',').unwrap(), b"s,b\na,\\x00ff\n\"\",\\x\n,\n");
        let list = RecordBatch::try_from_iter([("l", Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])])) as ArrayRef)]).unwrap();
        assert!(csv(&[list], b',').unwrap_err().to_string().contains("is not supported in CSV"));
    }

    fn dictionary() -> DataType { DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)) }

    #[test]
    fn arrow_schema_maps_dictionaries_to_their_values_at_any_depth() {
        let dict = dictionary();
        let schema = Schema::new(vec![
            Field::new("d", dict.clone(), false),
            Field::new("l", DataType::List(Arc::new(Field::new("item", dict.clone(), false))), false),
            Field::new("s", DataType::Struct(Fields::from(vec![Field::new("k", dict.clone(), true)])), false),
            Field::new("v", DataType::Utf8View, true),
            Field::new("b", DataType::BinaryView, true),
        ]);
        let out = arrow_schema(&schema);
        assert_eq!(out.field(0), &Field::new("d", DataType::Utf8, true));
        assert_eq!(out.field(1), &Field::new("l", DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))), true));
        assert_eq!(out.field(2), &Field::new("s", DataType::Struct(Fields::from(vec![Field::new("k", DataType::Utf8, true)])), true));
        assert_eq!(out.field(3), &Field::new("v", DataType::Utf8, true));
        assert_eq!(out.field(4), &Field::new("b", DataType::Binary, true));
    }

    #[test]
    fn arrow_schema_keeps_names_metadata_and_the_schema_metadata() {
        let field = Field::new("a", DataType::Int64, false).with_metadata([("k".to_string(), "v".to_string())].into());
        let schema = Schema::new_with_metadata(vec![field], [("s".to_string(), "t".to_string())].into());
        let out = arrow_schema(&schema);
        assert_eq!(out.field(0), &Field::new("a", DataType::Int64, true).with_metadata([("k".to_string(), "v".to_string())].into()));
        assert_eq!(out.metadata(), schema.metadata());
    }

    #[test]
    fn arrow_batch_takes_a_dictionary_batch_to_its_schema() -> anyhow::Result<()> {
        let dict = dictionary();
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("d", dict.clone(), false)])), vec![cast(&strings, &dict)?])?;
        let schema = Arc::new(arrow_schema(&batch.schema()));
        let out = arrow_batch(&schema, batch)?;
        assert_eq!(out.schema().as_ref(), schema.as_ref());
        assert_eq!(out.column(0).data_type(), &DataType::Utf8);
        Ok(())
    }

    #[test]
    fn arrow_batch_keeps_the_columns_it_need_not_cast_and_sends_a_view_as_its_string() -> anyhow::Result<()> {
        let batch = sample(10);
        let schema = Arc::new(arrow_schema(&batch.schema()));
        let out = arrow_batch(&schema, batch.clone())?;
        assert_eq!(out.schema().as_ref(), schema.as_ref());
        for (a, b) in out.columns().iter().zip(batch.columns()) {
            match b.data_type() {
                DataType::Utf8View => assert_eq!(a.as_ref(), cast(b, &DataType::Utf8)?.as_ref()),
                _ => assert!(Arc::ptr_eq(a, b)),
            }
        }
        Ok(())
    }

    #[test]
    fn small_batches_go_together_and_big_ones_are_cut() {
        let small: Vec<RecordBatch> = (0..10).map(|_| sample(8_192)).collect();
        let together = pieces(small.clone());
        assert_eq!(together, vec![concat_batches(&small[0].schema(), &small).unwrap()], "ten batches of 8,192 rows are one piece");
        let big = sample(400_000);
        let cut = pieces([sample(10), big.clone()]);
        assert!(cut.len() > 2, "a batch of {} MB is cut: {} pieces", big.get_array_memory_size() >> 20, cut.len());
        assert_eq!(concat_batches(&big.schema(), &cut).unwrap().num_rows(), 400_010);
        let apart = pieces([sample(10), sample(10).project(&[0]).unwrap()]);
        assert_eq!(apart.len(), 2, "batches of two schemas stay apart");
        let handed = pieces_to(PIECE / 8, small.iter().cloned().chain([big.clone()]));
        assert!(handed.len() > together.len() + cut.len() - 1 && handed.iter().all(|b| size(b) <= PIECE + PIECE / 8), "{} pieces", handed.len());
        // (a batch read out of a bigger one is weighed by its own rows, not by the buffers it shares: a table asked for whole
        // went in pieces of 200 rows)
        let read = pieces((0..400_000).step_by(8_192).map(|at| big.slice(at, 8_192.min(400_000 - at))));
        assert!(read.len() <= cut.len() + 1, "{} pieces, where the batch itself makes {}", read.len(), cut.len());
    }

    /// 12-22 hunt F1: a string view's slice size is its 16 bytes, whatever it points to: a shuffle's bucket of 8,192
    /// strings of 2,000 bytes counted 128 KB for the 16 MB it held.
    #[test]
    fn a_batchs_size_counts_the_strings_its_views_point_to() {
        use datafusion::arrow::array::{Array, ListArray, StringArray, StringViewArray, StructArray};
        let text = |i: usize| format!("{i:02000}");
        let views: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..100).map(text)));
        let own = values_size(&views);
        assert!((200_000..=200_000 + 100 * 16 + 100).contains(&own), "{own}");
        let plain: ArrayRef = Arc::new(StringArray::from_iter_values((0..100).map(text)));
        assert!(values_size(&plain).abs_diff(own) < 2_000, "as a plain string's: {}", values_size(&plain));
        assert_eq!(values_size(&views.slice(10, 1)), 2_016, "a slice counts its own rows");
        let short: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..100).map(|i| i.to_string())));
        assert_eq!(values_size(&short), 1_600, "a short one is in its view");
        let one = StringViewArray::from_iter_values([text(0)]);
        let shared: ArrayRef = Arc::new(StringViewArray::try_new(vec![one.views()[0]; 100].into(), one.data_buffers().to_vec(), None).unwrap());
        assert_eq!(values_size(&shared), 2_000 + 1_600, "a value the rows share is there once");
        let field = Arc::new(Field::new("s", DataType::Utf8View, true));
        let inside: ArrayRef = Arc::new(StructArray::from(vec![(field.clone(), views.clone())]));
        assert_eq!(values_size(&inside), own);
        let list: ArrayRef = Arc::new(ListArray::new(field, datafusion::arrow::buffer::OffsetBuffer::from_lengths([1; 100]), views, None));
        assert_eq!(values_size(&list), own + 101 * 4);
        assert_eq!(values_size(&list.slice(10, 1)), 2_016 + 2 * 4, "and a list's its rows' own items");
    }

    #[test]
    fn a_one_row_batch_is_one_piece_whatever_its_size() {
        let text = "x".repeat(PIECE + (1 << 20));
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef]).unwrap();
        assert_eq!(piece_rows(&batch), vec![batch.clone()]);
    }

    /// `(id BIGINT, item VARCHAR)` of `rows` rows: the id is the row's number from 1, the item is `item`'s for its row.
    fn id_item(rows: usize, item: impl Fn(usize) -> Option<String>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("item", DataType::Utf8, true)]);
        let items: Vec<Option<String>> = (0..rows).map(item).collect();
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(1..=rows as i64)), Arc::new(StringArray::from(items))];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// The answer `agent` writes for `batches` in the budget, as JSON.
    fn agent_of(batches: &[RecordBatch], budget: usize) -> Value {
        let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
        serde_json::from_slice(&agent(&schema, batches, budget).unwrap()).unwrap()
    }

    /// A type as Pondra's own statements cast to it (`cast_name`): storage's detail goes (a view, a dictionary's keys, a
    /// large list), what changes values stays (precision and scale, a timestamp's unit and zone); a struct's field names
    /// are quoted where SQL needs it; a text that isn't an Arrow type's reads as it is.
    #[test]
    fn a_type_has_one_cast_name() {
        use DataType as D;
        let field = |n: &str, t: D| Arc::new(Field::new(n, t, true));
        let cases = [
            (D::Utf8View, "VARCHAR"),
            (D::Dictionary(Box::new(D::Int32), Box::new(D::Utf8)), "VARCHAR"),
            (D::LargeList(field("item", D::Int64)), "BIGINT[]"),
            (D::Decimal128(10, 2), "DECIMAL(10, 2)"),
            (D::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), "TIMESTAMP(3) WITH TIME ZONE"),
            (D::FixedSizeList(field("item", D::Float32), 3), "VECTOR(3)"),
            (D::Struct(vec![field("a", D::Int32), field("Big name", D::Utf8)].into()), "STRUCT<a INT, \"Big name\" VARCHAR>"),
            (D::Map(Arc::new(Field::new("entries", D::Struct(vec![Field::new("key", D::Utf8, false), Field::new("value", D::Int64, true)].into()), false)), false), "MAP(VARCHAR, BIGINT)"),
        ];
        for (t, name) in cases {
            assert_eq!(cast_name(&t), name, "{t}");
            assert_eq!(cast_named(&t.to_string()), name, "{t}, as the lake records it");
        }
        assert_eq!(cast_named("VARCHAR"), "VARCHAR");
    }

    #[test]
    fn agent_answers_columns_with_sql_types_rows_as_arrays_and_the_total() -> Result<()> {
        let b = id_item(2, |i| (i == 0).then(|| "tea".to_string()));
        let out = agent(&b.schema(), &[b.clone()], AGENT_BYTES)?;
        assert_eq!(
            String::from_utf8(out)?,
            r#"{"columns":[{"name":"id","type":"bigint"},{"name":"item","type":"text"}],"rows":[[1,"tea"],[2,null]],"total":2}"#
        );
        assert_eq!((format(Some("agent")).name, streams(Some("agent")), content_type(Some("agent"))), ("agent", false, "application/json"));
        let none = agent_of(&[], AGENT_BYTES);
        assert_eq!(none, j!({"columns": [], "rows": [], "total": 0}), "no columns, no rows: a statement that is DDL");
        let empty = RecordBatch::new_empty(b.schema());
        assert_eq!(agent_of(&[empty], AGENT_BYTES), j!({"columns": [{"name": "id", "type": "bigint"}, {"name": "item", "type": "text"}], "rows": [], "total": 0}));
        Ok(())
    }

    #[test]
    fn agent_writes_a_decimal_with_every_digit() -> Result<()> {
        let digits = 12_345_678_901_234_567_890_123_456_781_234_567_890i128; // 38 digits: 28 before the point, 10 after
        let amounts = Decimal128Array::from(vec![Some(digits), None]).with_precision_and_scale(38, 10)?;
        let b = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("amount", DataType::Decimal128(38, 10), true)])), vec![Arc::new(amounts) as ArrayRef])?;
        let out = String::from_utf8(agent(&b.schema(), &[b.clone()], AGENT_BYTES)?)?;
        assert!(out.contains(r#""columns":[{"name":"amount","type":"numeric(38,10)"}]"#), "{out}");
        assert!(out.contains(r#""rows":[[1234567890123456789012345678.1234567890],[null]]"#), "{out}");
        Ok(())
    }

    #[test]
    fn agent_cuts_rows_to_the_budget_and_says_where_they_stop() -> Result<()> {
        let b = id_item(100, |_| Some("xxxxxxxxxx".to_string()));
        let budget = 400;
        let out = agent(&b.schema(), &[b.clone()], budget)?;
        let v: Value = serde_json::from_slice(&out)?;
        let rows = v["rows"].as_array().expect("rows");
        assert!(rows.len() > 1 && rows.len() < 100, "{} rows fit", rows.len());
        assert_eq!((v["total"].as_u64(), v["next"].as_u64()), (Some(100), Some(rows.len() as u64)), "the first row left out is next");
        assert_eq!((rows[0][0].as_u64(), rows[rows.len() - 1][0].as_u64()), (Some(1), Some(rows.len() as u64)), "the first rows, in order");
        assert!(out.len() <= budget, "{} bytes over a budget of {budget}", out.len());
        let all = agent_of(&[b.clone()], 1 << 20);
        assert!(all.get("next").is_none(), "every row fits: no next");
        assert_eq!((all["rows"].as_array().map(Vec::len), all["total"].as_u64()), (Some(100), Some(100)));
        Ok(())
    }

    /// A cut answer is kept and says under which id (`pages`); its pages from each `next` on are its rows in order, once
    /// each, every page within the budget and the last with no `next`; across two batches and past the end too. A whole
    /// answer is kept for none.
    #[test]
    fn a_cut_agent_answer_is_kept_and_paged_from_its_next() -> Result<()> {
        let (b, budget) = (id_item(100, |_| Some("xxxxxxxxxx".to_string())), 400);
        let batches = [b.slice(0, 37), b.slice(37, 63)];
        let kept = std::sync::Mutex::new(0);
        let keep = |_: &[RecordBatch]| {
            *kept.lock().unwrap() += 1;
            Some("k1".to_string())
        };
        let first = agent_kept(&b.schema(), &batches, budget, &keep, &[])?;
        let v: Value = serde_json::from_slice(&first)?;
        assert!(first.len() <= budget && v["pages"] == "k1" && *kept.lock().unwrap() == 1, "{v}");
        let ids = |v: &Value| v["rows"].as_array().unwrap().iter().map(|r| r[0].as_i64().unwrap()).collect::<Vec<_>>();
        let (mut all, mut next, mut pages) = (ids(&v), v["next"].as_u64(), 0);
        while let Some(n) = next {
            let out = agent_page(&batches, n as usize, "k1", budget)?;
            let page: Value = serde_json::from_slice(&out)?;
            assert!(out.len() <= budget && page["total"] == 100 && page["pages"] == "k1", "{page}");
            all.extend(ids(&page));
            (next, pages) = (page["next"].as_u64(), pages + 1);
        }
        assert!(pages > 1, "{pages} pages");
        assert_eq!(all, (1..=100).collect::<Vec<_>>(), "every row once, in order");
        let past: Value = serde_json::from_slice(&agent_page(&batches, 500, "k1", budget)?)?;
        assert_eq!((past["rows"].as_array().map(Vec::len), past["total"].as_u64(), past.get("next")), (Some(0), Some(100), None));
        let whole: Value = serde_json::from_slice(&agent_kept(&b.schema(), &batches, 1 << 20, &keep, &[])?)?;
        assert!(whole.get("pages").is_none() && *kept.lock().unwrap() == 1, "a whole answer is kept for none");
        Ok(())
    }

    #[test]
    fn agent_sends_a_row_bigger_than_the_budget_and_says_one_more_is_there() {
        let big = "y".repeat(10_000);
        let three = agent_of(&[id_item(3, |_| Some(big.clone()))], 100);
        assert_eq!(three["rows"].as_array().map(Vec::len), Some(1), "the first row, alone, over the budget");
        assert_eq!((three["next"].as_u64(), three["total"].as_u64()), (Some(1), Some(3)));
        assert_eq!(three["rows"][0][1].as_str().map(str::len), Some(10_000));
        let one = agent_of(&[id_item(1, |_| Some(big.clone()))], 100);
        assert!(one.get("next").is_none(), "one row, and it is all of the answer");
        assert_eq!(one["rows"].as_array().map(Vec::len), Some(1));
    }

    #[test]
    fn agent_writes_nulls_as_null_in_every_type() -> Result<()> {
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("f", DataType::Float64, true), Field::new("b", DataType::Boolean, true)])),
            vec![
                Arc::new(Int64Array::from(vec![None, Some(2)])) as ArrayRef,
                Arc::new(Float64Array::from(vec![Some(1.5), None])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![None, Some(true)])) as ArrayRef,
            ],
        )?;
        let v = agent_of(&[b], AGENT_BYTES);
        assert_eq!(v["rows"], j!([[null, 1.5, null], [2, null, true]]));
        Ok(())
    }

    /// The rows a statement wrote, as every door counts them (12-14 audit M9): a write's own count, else a RETURNING's rows
    /// written (a bare one's or a writing WITH's: its End's `rows`), else none (a query, a CALL).
    #[test]
    fn a_statements_rows_written_are_its_own_count_else_its_tags() {
        let said = |n: u64| Some(j!({"rows": n}));
        assert_eq!(Status { said: said(4), ..Default::default() }.written(), Some(4), "a write's own count");
        assert_eq!(Status { rows: Some(10), ..Default::default() }.written(), Some(10), "a RETURNING's rows written, not the rows sent");
        assert_eq!(Status { said: said(4), rows: Some(10), ..Default::default() }.written(), Some(4), "a write's count first");
        assert_eq!(Status { said: Some(j!({"job": "x"})), ..Default::default() }.written(), None, "said, but no rows");
        assert_eq!(Status::default().written(), None, "a query, a CALL");
    }

    /// A type only a file or a frame gives is recorded as the one its name declares, in a list too.
    #[test]
    fn a_files_own_type_is_kept_as_the_one_its_name_declares() {
        use TimeUnit::*;
        for (t, kept) in [
            (DataType::Time32(Second), "Time64(ns)"), (DataType::Time32(Millisecond), "Time64(ns)"), (DataType::Time64(Microsecond), "Time64(ns)"), (DataType::Date64, "Date32"),
            (DataType::Float16, "Float32"), (DataType::Decimal32(9, 2), "Decimal128(9, 2)"), (DataType::Decimal64(18, 0), "Decimal128(18, 0)"), (DataType::LargeBinary, "Binary"),
            (DataType::LargeUtf8, "Utf8"), (DataType::Timestamp(Nanosecond, None), "Timestamp(µs)"),
        ] {
            assert_eq!(type_name(&t), kept, "{t}");
            assert_eq!(type_name(&DataType::List(Arc::new(Field::new_list_field(t.clone(), true)))), format!("{kept}[]"), "{t}");
            assert_eq!(dtype(kept).unwrap(), stored(&t), "{t}");
        }
    }

    /// A field's name with a quote or a backslash in it reads back as it was (`escaped`): Arrow writes the name with Rust's
    /// escapes, and every type that holds it reads back as the type it was.
    #[test]
    fn a_field_name_with_a_quote_or_a_backslash_reads_back() {
        for name in ["q\"t", "a\\b", "\\", "ends\\", "\\\"", "x'y", "a, b): c", "a\tb", "a\nb", "a\0b", "é", "\"\u{301}x\""] {
            let inner = DataType::Struct(Fields::from(vec![Field::new(name, DataType::Int64, true), Field::new("b", DataType::Struct(Fields::from(vec![Field::new(name, DataType::Utf8, true)])), true)]));
            let list = DataType::List(Arc::new(Field::new("item", inner.clone(), true)));
            let entries = Field::new("key_value", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", inner.clone(), true)])), false);
            for t in [inner.clone(), list, DataType::Map(Arc::new(entries), false)] {
                assert_eq!(dtype(&type_name(&t)).unwrap(), t, "{name:?}: {}", type_name(&t));
            }
        }
    }

    /// A nested field's metadata (an Iceberg struct's and map's field ids, as Parquet carries them) is left out of a type's
    /// text, which `dtype` reads back: the type it names, its fields' names, types and NULLs as they were.
    #[test]
    fn a_type_name_reads_back_without_its_fields_ids() {
        let id = |f: Field, n: &str| f.with_metadata([("PARQUET:field_id".to_string(), n.to_string())].into());
        let point = DataType::Struct(Fields::from(vec![id(Field::new("lat", DataType::Float64, false), "5"), id(Field::new("lon", DataType::Float64, false), "6")]));
        let entries = Field::new("key_value", DataType::Struct(Fields::from(vec![id(Field::new("key", DataType::Utf8, false), "8"), id(Field::new("value", DataType::Int32, true), "9")])), false);
        for t in [point, DataType::Map(Arc::new(entries), false)] {
            let back = dtype(&type_name(&t)).unwrap();
            assert_eq!(back, unmarked(&t), "{t}");
            assert!(!type_name(&t).contains("metadata"), "{}", type_name(&t));
        }
    }

    /// A map of intervals is written as text, its values as `storable` writes an interval, and reads back as the map.
    #[test]
    fn a_map_of_intervals_is_stored_as_text() {
        use datafusion::arrow::array::{Array, IntervalMonthDayNanoBuilder, MapBuilder, StringBuilder};
        use datafusion::arrow::datatypes::IntervalMonthDayNano;
        let mut m = MapBuilder::new(None, StringBuilder::new(), IntervalMonthDayNanoBuilder::new());
        m.keys().append_value("a");
        m.values().append_value(IntervalMonthDayNano::new(14, -2, 3_000_000_004));
        m.append(true).unwrap();
        m.append(false).unwrap(); // (a NULL map)
        let original = m.finish();
        let original_type = original.data_type().clone();
        let b = RecordBatch::try_from_iter(vec![("m", std::sync::Arc::new(original) as ArrayRef)]).unwrap();
        let s = storable(&b).unwrap();
        assert_eq!(s.column(0).data_type(), &storable_type(&original_type));
        assert_ne!(s.column(0).data_type(), &original_type);
        assert_eq!(cast(s.column(0), &original_type).unwrap().to_data(), b.column(0).to_data());
    }

    /// A copy names none of the memory it was made from, at any depth and in any layout (a dictionary's values, a view's strings),
    /// and is the same batch: its types, NULLs and rows, a slice's too.
    #[test]
    fn a_copy_shares_no_memory_with_what_it_was_made_from() {
        use datafusion::arrow::array::{Array, ArrayData, DictionaryArray, ListArray, StructArray};
        use datafusion::arrow::datatypes::Int32Type;
        fn starts(d: &ArrayData) -> Vec<usize> {
            let own = d.buffers().iter().chain(d.nulls().map(|n| n.buffer())).filter(|b| !b.is_empty()).map(|b| b.as_ptr() as usize);
            own.chain(d.child_data().iter().flat_map(starts)).collect()
        }
        let long = "a string too long to be in its view";
        let words: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::from_iter([Some("p"), None, Some("q"), Some("p")]));
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), None]), None, Some(vec![]), Some(vec![Some(4)])]);
        let b = RecordBatch::try_from_iter([
            ("n", Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])) as ArrayRef),
            ("flag", Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]))),
            ("text", Arc::new(StringArray::from(vec![Some("a"), None, Some(long), Some("")]))),
            ("view", Arc::new(StringViewArray::from(vec![Some("a"), None, Some(long), Some("")]))),
            ("list", Arc::new(lists)),
            ("row", Arc::new(StructArray::from(vec![(Arc::new(Field::new("word", words.data_type().clone(), true)), words.clone())]))),
            ("word", words),
        ])
        .unwrap();
        for b in [b.clone(), b.slice(1, 2), b.slice(4, 0), b.project(&[]).unwrap()] {
            let copy = owned(&b).unwrap();
            assert_eq!((copy.schema(), copy.num_rows()), (b.schema(), b.num_rows()));
            for (one, other) in copy.columns().iter().zip(b.columns()) {
                assert_eq!(one, other);
                let theirs = starts(&other.to_data());
                assert!(starts(&one.to_data()).iter().all(|at| !theirs.contains(at)), "{}", other.data_type());
            }
        }
    }

    /// A table copied on several threads is the table: as many batches, each with its rows, its columns in their places, one with no rows
    /// and one with no columns too.
    #[test]
    fn a_table_copied_on_several_threads_is_the_same_table() {
        let n = 400_000;
        let b = RecordBatch::try_from_iter([
            ("n", Arc::new(Int64Array::from_iter((0..n).map(|i| (i % 7 != 0).then_some(i)))) as ArrayRef),
            ("text", Arc::new(StringViewArray::from_iter((0..n).map(|i| (i % 5 != 0).then(|| format!("a text of row {i}")))))),
            ("m", Arc::new(Int64Array::from_iter_values(0..n))),
        ])
        .unwrap();
        assert!(size(&b) > OWNED_APART);
        let none = b.project(&[]).unwrap();
        for rows in [vec![b.clone()], vec![b.slice(3, 0), b.slice(1, 300_000), b.slice(300_001, 10)], vec![none.clone(), none], vec![]] {
            assert_eq!(all_owned(&rows).unwrap(), rows);
        }
    }

    /// A table sent with no rows is one of its columns, not of none.
    #[test]
    fn a_table_of_no_rows_keeps_its_columns() {
        let b = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
        let mut none = vec![];
        datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut none, &b.schema()).unwrap().finish().unwrap();
        let read = read_table(&none).unwrap();
        assert_eq!(read.iter().map(|b| (b.schema(), b.num_rows())).collect::<Vec<_>>(), [(b.schema(), 0)]);
        assert_eq!(read_table(&ipc(&[b.clone()]).unwrap()).unwrap(), [b]);
    }
}
