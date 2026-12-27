//! JSON rows as a table's columns.
use crate::query::strict;
use anyhow::{bail, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder, Decimal128Array, PrimitiveArray, StringViewArray};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::cast_utils::parse_decimal;
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Decimal128Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Schema, SchemaRef, UInt16Type, UInt32Type, UInt64Type, UInt8Type};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

/// Rows a door was sent, one JSON object after another, as `schema`'s columns, and for each of `defaults` the rows whose object hasn't
/// the key, where any hasn't: they take its DEFAULT, and a null stays one. `known`: a key `schema` has no column for (or no field, inside a
/// STRUCT) is an error, whose name `unknown_key` reads; else it is left out.
///
/// A JSON number is text, as SQL's literals are. An integer column is read as a double, which arrow reads fast, and a double gives a whole
/// number exactly below 2^52 (`exact_whole`). A batch with a value a double can't give exactly is read again with that column as text, and
/// the column stays text from then on: `text_column` works its numbers out, rounded as SQL rounds them (invariant 293). A number or a
/// boolean in a text column is its text, as SQL's `INSERT … VALUES (5)` makes it. Every other value is the one INSERT makes of its text
/// (`given_as`, invariant 663).
///
/// A big body is read in parts, one for each core that the process has free, cut between two rows (`parts`). What a part refuses is read
/// again whole, so the words are always the ones of one reading.
pub fn sent(body: &[u8], schema: &SchemaRef, defaults: &[&str], known: bool) -> Result<(RecordBatch, HashMap<String, BooleanArray>)> {
    let read = |part: &[u8]| -> Result<Part> {
        let rows = json_rows(part, schema, JSON_ROWS, known)?.0;
        Ok(Part { absent: absent(&rows, part, defaults), rows })
    };
    let helpers = crate::spawns::helpers(if body.len() < crate::answer::OWNED_APART { 0 } else { crate::env::cores() - 1 });
    let parts = parts(body, 1 + helpers.count);
    let mut done: Vec<Option<Part>> = parts.iter().map(|_| None).collect();
    let shared = crate::spawns::share(parts.len(), parts.iter().zip(&mut done), body.len(), |(part, done)| {
        *done = Some(read(part)?);
        Ok(())
    });
    drop(helpers);
    match shared {
        Err(_) if parts.len() > 1 => done = vec![Some(read(body)?)],
        shared => shared?,
    }
    let mut left_out = HashMap::new();
    for (i, name) in defaults.iter().enumerate().filter(|(i, _)| done.iter().flatten().any(|p| p.absent[*i].is_some())) {
        let mut mask = BooleanBufferBuilder::new(0);
        for part in done.iter().flatten() {
            match &part.absent[i] {
                Some(rows) => mask.append_buffer(rows),
                None => mask.append_n(part.rows.iter().map(|b| b.num_rows()).sum(), false),
            }
        }
        left_out.insert(name.to_string(), BooleanArray::new(mask.finish(), None));
    }
    let rows = done.into_iter().flatten().flat_map(|p| p.rows).collect();
    Ok((crate::rules::fit::joined(schema, rows, schema, body.len())?, left_out))
}

/// What one part of a body gave: its rows, and for each name asked for the rows without the key (None: every row has it).
struct Part {
    rows: Vec<RecordBatch>,
    absent: Vec<Option<BooleanBuffer>>,
}

/// `body` cut into at most `most` parts of about the same size, each of whole rows: at the end of a line that ends an object, where the next
/// one starts another. (A text that holds such an end has a line's end in it, which JSON doesn't allow: that part's row isn't whole, and
/// `sent` reads the body as one.)
fn parts(body: &[u8], most: usize) -> Vec<&[u8]> {
    let (mut parts, mut from, mut at) = (vec![], 0, 0);
    while parts.len() + 1 < most {
        at = at.max(body.len() / most * (parts.len() + 1));
        let Some(end) = memchr::memchr(b'\n', &body[at..]) else { break };
        let line = at + end + 1;
        at = body.len() - body[line..].trim_ascii_start().len(); // (the next row's start: blank lines are passed once)
        if body.get(at) == Some(&b'{') && body[..line].trim_ascii_end().ends_with(b"}") {
            parts.push(&body[from..at]);
            from = at;
        }
    }
    parts.push(&body[from..]);
    parts
}

/// For each of `names`, the rows of `text` that don't have the key, `rows` being what was read from it: None where each has it, as where each
/// gave a value. A key that the text never says is one that no row has. What is left is found in one pass over the text (`keys_of`).
pub(crate) fn absent(rows: &[RecordBatch], text: &[u8], names: &[&str]) -> Vec<Option<BooleanBuffer>> {
    let len = rows.iter().map(|b| b.num_rows()).sum();
    let mut absent: Vec<Option<BooleanBuffer>> = vec![None; names.len()];
    let held = |name: &str| rows.iter().all(|b| b.column_by_name(name).is_some_and(|c| c.null_count() == 0));
    let mut ask: Vec<usize> = (0..names.len()).filter(|&i| !held(names[i])).collect();
    if ask.len() <= LOOKED_FOR {
        let escaped = std::cell::LazyCell::new(|| memchr::memmem::find(text, b"\\u").is_some());
        ask.retain(|&i| {
            let said = says(text, names[i]) || *escaped;
            if !said {
                absent[i] = Some(BooleanBuffer::new_set(len));
            }
            said
        });
    }
    if !ask.is_empty() {
        let keys = keys_of(text, &ask.iter().map(|&i| names[i]).collect::<Vec<_>>());
        for (i, keys) in ask.into_iter().zip(keys) {
            absent[i] = Some(keys.iter().map(|k| *k == Key::None).collect());
        }
    }
    absent
}

/// How many names `absent` looks for one after another in the text, before one pass over its rows is the quicker way.
const LOOKED_FOR: usize = 16;

/// Does `text` hold `name` as a key written in its own letters, or may JSON write the name with a short escape? (Any letter may also be
/// `\u` and its number: `absent` looks for one.)
fn says(text: &[u8], name: &str) -> bool {
    name.contains(|c: char| matches!(c, '"' | '\\' | '/') || c.is_control()) || memchr::memmem::find(text, format!("\"{name}\"").as_bytes()).is_some()
}

/// `sent`'s rows alone, a key with no column left out.
#[cfg(test)]
pub fn from_json(body: &[u8], schema: &SchemaRef) -> Result<RecordBatch> { Ok(sent(body, schema, &[], false)?.0) }

/// `sent`'s rows alone, a key with no column an error.
#[cfg(test)]
fn from_json_known(body: &[u8], schema: &SchemaRef) -> Result<RecordBatch> { Ok(sent(body, schema, &[], true)?.0) }

/// The key `sent` met no column or field for, when that is what `e` says (arrow's strict reader's words).
pub fn unknown_key(e: &anyhow::Error) -> Option<&str> {
    match e.downcast_ref::<ArrowError>()? {
        // (a STRUCT's key after where it is: "whilst decoding field 's': column 'b' missing from schema")
        ArrowError::JsonError(said) => Some(said.strip_suffix("' missing from schema")?.rsplit_once("column '")?.1),
        _ => None,
    }
}

/// arrow's default number of rows in a batch.
const JSON_ROWS: usize = 1024;

/// `sent`'s rows, `rows` to a batch, and the integer columns that ended up read as text (`true`). A batch that
/// doesn't decode with its integer columns as doubles is read again with all of them as text: the text read says what
/// each value is, or refuses it by its own words. One that still doesn't is read with every column that has its own
/// spellings as text too (`given_as`: a DATE's `2 Jan 2024`, a BOOLEAN's `t`), which arrow's decoder knows few of. So is one that gave an
/// Infinity, which arrow makes of `1e400` too.
/// `strict`: a key with no column or field is an error.
fn json_rows(body: &[u8], schema: &SchemaRef, rows: usize, strict: bool) -> Result<(Vec<RecordBatch>, Vec<bool>)> {
    let mut text = vec![false; schema.fields().len()];
    let mut spelled = Spelled::Own;
    let mut decoder = json_decoder(schema, &text, spelled, rows, strict)?;
    let mut batches = Vec::new();
    let mut at = 0;
    while at < body.len() {
        // (decode stops at a row's end, so the bytes it used are where the next batch starts)
        let decoded = decoder.decode(&body[at..]).and_then(|used| Ok((used, decoder.flush()?)));
        let (used, batch) = match decoded {
            Ok(decoded) => decoded,
            Err(_) if schema.fields().iter().zip(&text).any(|(f, &t)| f.data_type().is_integer() && !t) => {
                for (t, f) in text.iter_mut().zip(schema.fields()) {
                    *t |= f.data_type().is_integer();
                }
                decoder = json_decoder(schema, &text, spelled, rows, strict)?;
                continue;
            }
            Err(_) if spelled != Spelled::All && schema.fields().iter().any(|f| given_as(f.data_type(), Spelled::All) != given_as(f.data_type(), spelled)) => {
                spelled = Spelled::All;
                decoder = json_decoder(schema, &text, spelled, rows, strict)?;
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        let Some(batch) = batch else {
            at += used;
            continue;
        };
        if spelled == Spelled::Own && batch.columns().iter().any(|c| pondra_base::nested::holds(c.data_type(), &DataType::is_floating) && infinite(&c.to_data())) {
            spelled = Spelled::Numbers; // (a number past a DOUBLE's range, which INSERT refuses, or an Infinity by name: their texts say which)
            decoder = json_decoder(schema, &text, spelled, rows, strict)?;
            continue;
        }
        match whole_batch(&batch, schema, &mut text, spelled, &body[at..at + used])? {
            Some(batch) => {
                batches.push(batch);
                at += used;
            }
            // (a column that a double can't hold is text now: the same rows are read again)
            None => decoder = json_decoder(schema, &text, spelled, rows, strict)?,
        }
    }
    Ok((batches, text))
}

/// Is there an Infinity among the numbers of `of`, at any depth?
fn infinite(of: &datafusion::arrow::array::ArrayData) -> bool {
    match of.data_type() {
        DataType::Float32 => of.buffer::<f32>(0)[..of.len()].iter().any(|v| v.is_infinite()),
        DataType::Float64 => of.buffer::<f64>(0)[..of.len()].iter().any(|v| v.is_infinite()),
        _ => of.child_data().iter().any(infinite),
    }
}

/// A decoder for `schema`'s rows, `rows` to a batch, with each integer column read as text where `text` says so and as
/// a double elsewhere, and any other column as `given_as` says of it and `spelled`.
fn json_decoder(schema: &SchemaRef, text: &[bool], spelled: Spelled, rows: usize, strict: bool) -> Result<datafusion::arrow::json::reader::Decoder> {
    let fields = schema.fields().iter().zip(text).map(|(f, &t)| match (f.data_type().is_integer(), t) {
        (true, true) => Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View)),
        (true, false) => Arc::new(f.as_ref().clone().with_data_type(DataType::Float64)),
        // (a TIMESTAMP's, a DECIMAL's, a BYTEA's …, as its text: `whole_batch` reads it as INSERT does)
        (false, _) => given_as(f.data_type(), spelled).map_or_else(|| f.clone(), |t| Arc::new(f.as_ref().clone().with_data_type(t))),
    });
    let read = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    Ok(datafusion::arrow::json::ReaderBuilder::new(read).with_coerce_primitive(true).with_strict_mode(strict).with_batch_size(rows).build_decoder()?)
}

/// A batch of rows, read as `json_decoder` reads them, as `schema`'s columns with each integer column whole: the doubles'
/// whole numbers or the text's. A double column with a value it can't give exactly, or a value that doesn't fit its
/// type, is flagged as text in `text`, and None is returned: the batch is read again. `rows_json` is the JSON the batch was read from.
fn whole_batch(batch: &RecordBatch, schema: &SchemaRef, text: &mut [bool], spelled: Spelled, rows_json: &[u8]) -> Result<Option<RecordBatch>> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    let mut flagged = false;
    // (a TIMESTAMP's column, or another whose numbers are counts, with an all-digit text: which rows gave it as a JSON string, every such column's in one pass)
    let digits: Vec<&str> = schema.fields().iter().zip(batch.columns())
        .filter(|(f, c)| counted(f.data_type()) && c.data_type() == &DataType::Utf8 && c.as_string::<i32>().iter().flatten().any(|s| count(s, f.data_type()).is_some()))
        .map(|(f, _)| f.name().as_str()).collect();
    let strings = (!digits.is_empty()).then(|| keys_of(rows_json, &digits));
    let inside = |t: &DataType| t.is_nested() && pondra_base::nested::holds(t, &|t| counted(t) && by_text(t, spelled));
    for (i, (f, c)) in schema.fields().iter().zip(batch.columns()).enumerate() {
        let t = f.data_type();
        let column = match (t.is_integer(), text[i]) {
            (false, _) if inside(t) => inserted(&told(rows_json, f, batch.num_rows(), spelled)?, f, spelled, None)?,
            (false, _) if given_as(t, spelled).is_some_and(|given| given == *c.data_type()) => inserted(c, f, spelled, strings.as_ref().and_then(|s| digits.iter().position(|n| n == f.name()).map(|i| &s[i])))?,
            (false, _) => crate::column_types::parsed(c, f).transpose()?.unwrap_or_else(|| c.clone()), // (an INET's text: its bytes)
            (true, true) => text_column(c.as_string_view(), t)?,
            (true, false) => match doubles(c.as_primitive::<Float64Type>(), t) {
                Some(whole) => whole,
                None => {
                    text[i] = true;
                    flagged = true;
                    continue;
                }
            },
        };
        columns.push(column);
    }
    if flagged {
        return Ok(None);
    }
    Ok(Some(RecordBatch::try_new(schema.clone(), columns)?))
}

/// The type arrow reads a column's JSON values as, for `inserted` to make `t`'s of them: text, or a list of texts; None
/// where arrow's own reading of a `t` is INSERT's. A TIMESTAMP with no zone is its text, the wall-clock time it writes
/// (12-09 audit M5: arrow kept an offset's instant). So is an INTERVAL, as Postgres reads one, an INET, a DECIMAL, which
/// arrow cuts where INSERT rounds, a TIME, whose digits in a string it counts (`"093000"` was 93 milliseconds past midnight), and a
/// BYTEA, whose odd last digit it made a byte of: those inside a list, a struct or a map too. As `spelled` asks, so is a DOUBLE, or
/// every type whose texts arrow knows fewer of than INSERT does: a date, a TIMESTAMPTZ, a boolean, a DOUBLE.
fn given_as(t: &DataType, spelled: Spelled) -> Option<DataType> {
    use pondra_base::nested::{holds, retyped};
    match t {
        DataType::Timestamp(_, None) => Some(DataType::Utf8),
        t => holds(t, &|t| by_text(t, spelled)).then(|| retyped(t, &|t| by_text(t, spelled).then_some(DataType::Utf8))),
    }
}

/// Whether `given_as` has a value of type `t`, at any depth, as its text.
fn by_text(t: &DataType, spelled: Spelled) -> bool {
    let own = matches!(t, DataType::Interval(_) | DataType::Time64(_)) || t.is_decimal() || is_bytes(t) || crate::column_types::own(t).is_some();
    own || match spelled {
        Spelled::Own => false,
        Spelled::Numbers => t.is_floating(),
        Spelled::All => t == &DataType::Boolean || t.is_temporal() || t.is_floating(),
    }
}

/// Which columns are read as their texts, for INSERT to make their values: those of the types that arrow reads another way (`by_text`'s
/// own), a DOUBLE's and a REAL's too (a number was past the range), or those of every type whose texts arrow knows few of (a row was
/// refused).
#[derive(Clone, Copy, PartialEq)]
enum Spelled {
    Own,
    Numbers,
    All,
}

fn is_bytes(t: &DataType) -> bool { matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) }

/// Whether a JSON number for a `t` is a count: a TIMESTAMP's of its unit since 1970, a DATE's of days, a TIME's of its unit
/// since midnight (Kafka's rows).
fn counted(t: &DataType) -> bool { matches!(t, DataType::Timestamp(..) | DataType::Date32 | DataType::Time64(_)) }

/// The count of a `t` that a JSON number is, `1.7e15` too: a whole one, of an INT's range for a DATE and of one day for a TIME. Any
/// other is no moment, and refused as INSERT refuses its text.
fn count(number: &str, t: &DataType) -> Option<i64> {
    let number = Some(number).filter(|s| s.starts_with(|c: char| c == '-' || c.is_ascii_digit()))?;
    let whole = |n: f64| (n.fract() == 0.0 && n.abs() < i64::MAX as f64).then_some(n as i64);
    let n = number.parse().ok().or_else(|| number.parse().ok().and_then(whole))?;
    let takes = match t {
        DataType::Date32 => i32::try_from(n).is_ok(),
        DataType::Time64(u) => (0..=if *u == datafusion::arrow::datatypes::TimeUnit::Nanosecond { 86_400_000_000_000 } else { 86_400_000_000 }).contains(&n),
        _ => true,
    };
    takes.then_some(n)
}

/// `f`'s values in the `rows` rows of `rows_json`, read as `spelled` says, for a list, a STRUCT or a MAP that holds moments: a number
/// for one is a count there too, so each is put in the text as the moment it counts.
fn told(rows_json: &[u8], f: &datafusion::arrow::datatypes::Field, rows: usize, spelled: Spelled) -> Result<ArrayRef> {
    let mut text = vec![];
    for (_, row) in Held::rows(rows_json) {
        text.extend(b"{\"v\": ");
        match Held::of(row).filter(|(key, _)| *spoken(key) == *f.name().as_bytes()).last() {
            Some((_, value)) => tell(value, f.data_type(), &mut text)?,
            None => text.extend(b"null"),
        }
        text.extend(b"}\n");
    }
    let one = Arc::new(Schema::new(vec![f.clone().with_name("v").with_nullable(true)]));
    let mut decoder = json_decoder(&one, &[false], spelled, rows, false)?;
    decoder.decode(&text)?;
    match decoder.flush()? {
        Some(read) if read.num_rows() == rows => Ok(read.column(0).clone()),
        _ => bail!("the rows of JSON aren't those that were read"),
    }
}

/// Puts a JSON value for a `t` after `out`, each count of a moment in it as that moment's text.
fn tell(value: &[u8], t: &DataType, out: &mut Vec<u8>) -> Result<()> {
    let number = || std::str::from_utf8(value).ok().and_then(|s| count(s, t));
    let of = |key: &[u8]| match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type()),
        DataType::Struct(fields) => fields.iter().find(|f| *f.name().as_bytes() == *spoken(key)).map(|f| f.data_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields.get(1).map(|f| f.data_type()),
            _ => None,
        },
        _ => None,
    };
    match (value[0], if counted(t) { number() } else { None }) {
        (_, Some(count)) => {
            let count: ScalarValue = if t == &DataType::Date32 { (count as i32).into() } else { count.into() }; // (its days are an INT)
            write!(out, "\"{}\"", count.cast_to(t)?.cast_to(&DataType::Utf8)?)?;
        }
        (open @ (b'[' | b'{'), _) if t.is_nested() => {
            out.push(open);
            for (i, (key, value)) in Held::of(value).enumerate() {
                out.extend(if i == 0 { &b""[..] } else { b"," });
                if !key.is_empty() {
                    out.extend(key);
                    out.push(b':');
                }
                match of(key) {
                    Some(t) => tell(value, t, out)?,
                    None => out.extend(value),
                }
            }
            out.push(open + 2); // (`]` and `}` are two past their openers)
        }
        _ => out.extend(value),
    }
    Ok(())
}

/// Text JSON gave for a column `given_as` names, as INSERT reads it (`fit::strict_to`), but for a BYTEA's, which is its bytes'
/// hexadecimal digits (`hexed`). A JSON number for a type `counted` holds of is its count, as arrow reads it (Kafka's rows:
/// their microseconds). A JSON string is its text, as INSERT reads it, digits too (`'20240102'`, 12-10 audit L4): `strings`
/// says which rows gave a string (`keys_of`; None: none did).
fn inserted(c: &ArrayRef, f: &datafusion::arrow::datatypes::Field, spelled: Spelled, strings: Option<&Vec<Key>>) -> Result<ArrayRef> {
    let t = f.data_type();
    if pondra_base::nested::holds(t, &is_bytes) {
        // (the bytes first, everything beside them still the text it was)
        let read = pondra_base::nested::retyped(t, &|t| if is_bytes(t) { Some(t.clone()) } else { by_text(t, spelled).then_some(DataType::Utf8) });
        return crate::rules::fit::strict_to(&hexed(c, &read)?, f);
    }
    if !counted(t) {
        return crate::rules::fit::strict_to(c, f);
    }
    let texts = c.as_string::<i32>();
    if !texts.iter().flatten().any(|s| count(s, t).is_some()) {
        return crate::rules::fit::strict_to(c, f);
    }
    let string = |i: usize| strings.is_some_and(|s| s[i] == Key::String);
    let counts: ArrayRef = Arc::new(texts.iter().enumerate().map(|(i, s)| s.and_then(|s| count(s, t)).filter(|_| !string(i))).collect::<datafusion::arrow::array::Int64Array>());
    let rest: ArrayRef = Arc::new(texts.iter().enumerate().map(|(i, s)| s.filter(|s| string(i) || count(s, t).is_none())).collect::<datafusion::arrow::array::StringArray>());
    let counts = match t {
        DataType::Date32 => strict(&counts, &DataType::Int32)?, // (its days are an INT, which arrow's cast starts from)
        _ => counts,
    };
    let counts = datafusion::arrow::compute::cast(&counts, t)?;
    let read = crate::rules::fit::strict_to(&rest, f)?;
    Ok(datafusion::arrow::compute::kernels::zip::zip(&datafusion::arrow::compute::is_not_null(&counts)?, &counts, &read)?)
}

/// `c`'s texts of bytes as the bytes `to` has in their places, at any depth: a BYTEA in JSON is its bytes in hexadecimal, as
/// the clients send it and Kafka's rows hold it, with Postgres's `\x` before them or not.
fn hexed(c: &ArrayRef, to: &DataType) -> datafusion::common::Result<ArrayRef> {
    if !is_bytes(to) {
        return pondra_base::nested::rebuilt(c, to, &hexed);
    }
    let texts = c.as_string::<i32>();
    let mut bytes = datafusion::arrow::array::BinaryBuilder::with_capacity(texts.len(), texts.values().len() / 2);
    for s in texts {
        let read = s.map(|s| crate::pg_bytea::unhex(s.strip_prefix("\\x").unwrap_or(s))).transpose();
        bytes.append_option(read.map_err(|e| datafusion::error::DataFusionError::Plan(format!("{e} (a BYTEA in JSON is its bytes in hexadecimal, as 616263 is abc)")))?);
    }
    Ok(datafusion::arrow::compute::cast(&(Arc::new(bytes.finish()) as ArrayRef), to)?)
}

/// For each of `names`, what each of the rows of `rows_json` gives it: one pass over the text that builds nothing of the rows
/// (12-11 audit M6: it parsed the whole batch into a tree once for each column).
fn keys_of(rows_json: &[u8], names: &[&str]) -> Vec<Vec<Key>> {
    let mut keys = vec![vec![]; names.len()];
    let mut sorted: Vec<(&[u8], usize)> = names.iter().enumerate().map(|(i, n)| (n.as_bytes(), i)).collect();
    sorted.sort_unstable();
    for (_, row) in Held::rows(rows_json) {
        keys.iter_mut().for_each(|keys| keys.push(Key::None));
        for (key, value) in Held::of(row) {
            if let Ok(at) = sorted.binary_search_by(|(n, _)| (*n).cmp(&spoken(key))) {
                *keys[sorted[at].1].last_mut().expect("this row's") = if value[0] == b'"' { Key::String } else { Key::Other };
            }
        }
    }
    keys
}

/// What a row gives a column: nothing (the row hasn't the key), a JSON string, or another value.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Key {
    None,
    String,
    Other,
}

/// What a JSON object or list holds, one after another, or a text of rows: each value as it is written, after its key in an object. The
/// text is one that arrow has read, and it is read as loosely as arrow reads it (a tab in a string, a comma after the last value).
struct Held<'a> {
    text: &'a [u8],
    at: usize,
    keyed: bool,
}

impl<'a> Held<'a> {
    fn rows(text: &'a [u8]) -> Held<'a> { Held { text, at: 0, keyed: false } }

    fn of(value: &'a [u8]) -> Held<'a> { Held { text: value, at: 1, keyed: value.first() == Some(&b'{') } }

    /// The key or the value that comes next. (A number, true, false or null ends where another value or a key starts, as arrow reads
    /// `{"a": 1"b": 2}`.)
    fn next_text(&mut self) -> Option<&'a [u8]> {
        let ends = |b: u8| b.is_ascii_whitespace() || matches!(b, b',' | b':');
        self.at += self.text[self.at..].iter().take_while(|b| ends(**b)).count();
        let (from, mut depth) = (self.at, 0);
        while let Some(&b) = self.text.get(self.at) {
            match b {
                b'}' | b']' if depth == 0 => break, // (of the object or the list itself)
                b if depth == 0 && (ends(b) || self.at > from && matches!(b, b'"' | b'{' | b'[')) => break,
                b'"' => self.at = string_end(self.text, self.at),
                b'{' | b'[' => depth += 1,
                b'}' | b']' => depth -= 1,
                _ => {}
            }
            self.at += 1;
            if depth == 0 && matches!(b, b'"' | b'}' | b']') {
                break;
            }
        }
        (self.at > from).then(|| &self.text[from..self.at])
    }
}

impl<'a> Iterator for Held<'a> {
    type Item = (&'a [u8], &'a [u8]);
    fn next(&mut self) -> Option<Self::Item> {
        let key = if self.keyed { self.next_text()? } else { &[] };
        Some((key, self.next_text()?))
    }
}

/// Where the JSON string that starts at `at` has its last quote.
fn string_end(text: &[u8], mut at: usize) -> usize {
    loop {
        at += 1;
        match text.get(at..).and_then(|rest| memchr::memchr2(b'"', b'\\', rest)) {
            Some(n) if text[at + n] == b'"' => return at + n,
            Some(n) => at += n + 1,
            None => return text.len() - 1,
        }
    }
}

/// A JSON string's own text.
fn spoken(string: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    // (a control character as itself, which arrow takes in a string, as its escape)
    let escaped = |out: String, c: char| if c.is_ascii_control() { out + &format!("\\u{:04x}", c as u32) } else { out + c.encode_utf8(&mut [0; 4]) };
    let read = |s: &[u8]| serde_json::from_str::<String>(&std::str::from_utf8(s).ok()?.chars().fold(String::new(), escaped)).ok();
    match string.contains(&b'\\').then(|| read(string)) {
        Some(Some(text)) => text.into_bytes().into(),
        _ => string.get(1..string.len() - 1).unwrap_or_default().into(),
    }
}

/// Doubles at and above 2^52 are not all whole, and below it a double holds a whole number exactly (`exact_whole`).
const TWO_52: f64 = 4_503_599_627_370_496.0;

/// The least and greatest of `values`, and whether every one is whole and below 2^52. One pass with no branch per value
/// (the comparisons are selects), so it vectorizes.
fn span(values: &[f64]) -> (f64, f64, bool) {
    let (mut least, mut greatest, mut whole) = (f64::INFINITY, f64::NEG_INFINITY, true);
    for &v in values {
        whole &= (v.trunc() == v) & (v.abs() < TWO_52);
        least = if v < least { v } else { least };
        greatest = if v > greatest { v } else { greatest };
    }
    (least, greatest, whole)
}

/// `$d`'s values as `$t` (whose native type is `$n`) by one cast per value, when `$ok` says every value is whole and fits;
/// otherwise value by value, as `doubles_as` reads them (rounding, the ties to text, the refusals).
macro_rules! typed {
    ($d:expr, $ok:expr, $t:ty, $n:ty) => {
        if $ok {
            let values: Vec<$n> = $d.values().iter().map(|&v| v as $n).collect();
            Some(Arc::new(PrimitiveArray::<$t>::new(values.into(), $d.nulls().cloned())) as ArrayRef)
        } else {
            doubles_as::<$t>($d).map(|a| Arc::new(a) as ArrayRef)
        }
    };
}

/// A double column as the whole numbers of `t`, or None when a value can't be given exactly or doesn't fit `t`. The
/// common case is the cast: when every value is whole and the least and greatest fit `t`, each value is one cast.
fn doubles(d: &PrimitiveArray<Float64Type>, t: &DataType) -> Option<ArrayRef> {
    let (least, greatest, whole) = span(d.values());
    let fits = |min: f64, max: f64| whole && least >= min && greatest <= max;
    match t {
        DataType::Int8 => typed!(d, fits(i8::MIN as f64, i8::MAX as f64), Int8Type, i8),
        DataType::Int16 => typed!(d, fits(i16::MIN as f64, i16::MAX as f64), Int16Type, i16),
        DataType::Int32 => typed!(d, fits(i32::MIN as f64, i32::MAX as f64), Int32Type, i32),
        DataType::Int64 => typed!(d, fits(i64::MIN as f64, i64::MAX as f64), Int64Type, i64),
        DataType::UInt8 => typed!(d, fits(0.0, u8::MAX as f64), UInt8Type, u8),
        DataType::UInt16 => typed!(d, fits(0.0, u16::MAX as f64), UInt16Type, u16),
        DataType::UInt32 => typed!(d, fits(0.0, u32::MAX as f64), UInt32Type, u32),
        DataType::UInt64 => typed!(d, fits(0.0, u64::MAX as f64), UInt64Type, u64),
        _ => None,
    }
}

fn doubles_as<T>(d: &PrimitiveArray<Float64Type>) -> Option<PrimitiveArray<T>>
where
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i64>,
{
    let mut values = Vec::with_capacity(d.len());
    for v in d.iter() {
        values.push(match v {
            Some(v) => T::Native::try_from(exact_whole(v)?).ok()?,
            None => T::Native::default(),
        });
    }
    Some(PrimitiveArray::new(values.into(), d.nulls().cloned()))
}

/// A double as the whole number its text meant, when the double shows it. Below 2^52 a double is within a quarter of
/// its text's value, so a whole double is that text's whole number, and a fraction that isn't near a half rounds as the
/// text does, half away from zero. A tie or a near one is None (2.4999999999999999999 is the double 2.5 too, and the
/// text rounds down), and so is anything from 2^52 up, where a double can't hold a fraction.
fn exact_whole(v: f64) -> Option<i64> {
    let a = v.abs();
    if !(a < TWO_52) {
        return None;
    }
    let fraction = a.fract();
    if fraction != 0.0 && (fraction - 0.5).abs() <= a * f64::EPSILON {
        return None;
    }
    Some(v.round() as i64)
}

/// An integer column's text as `t`'s whole numbers, with its nulls kept. Each value goes in tenths, exactly: an integer
/// is its value times ten, and any other number is parsed to a scale of 1, which cuts its digits past the tenth.
/// `strict` then rounds half away from zero and casts, so a value `t` can't hold is refused, naming it.
fn text_column(text: &StringViewArray, t: &DataType) -> Result<ArrayRef> {
    // (cut to a tenth and then rounded is rounding the exact value: 2.45 → 2.4 → 2, and 2.55 → 2.5 → 3)
    let tenths = text
        .iter()
        .map(|v| -> Result<Option<i128>> {
            let Some(v) = v.map(str::trim) else { return Ok(None) };
            Ok(Some(match v.parse::<i64>() {
                Ok(n) => i128::from(n) * 10,
                Err(_) if too_long(v) => bail!("{v} is too long, or has too large an exponent, to read as {t}"),
                Err(_) => match parse_decimal::<Decimal128Type>(v, 38, 1) {
                    Ok(n) if v.trim_start_matches(['+', '-', '.']).starts_with(|c: char| c.is_ascii_digit()) => n, // (arrow takes `e1` for 0)
                    _ => datafusion::arrow::compute::cast(&strict(&(Arc::new(StringViewArray::from(vec![v])) as ArrayRef), t)?, &DataType::Decimal128(38, 0))?.as_primitive::<Decimal128Type>().value(0) * 10, // (`0x10`, `1_000`, or a refusal in INSERT's words)
                },
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let array = Decimal128Array::from(tenths).with_precision_and_scale(38, 1)?;
    strict(&(Arc::new(array) as ArrayRef), t)
}

/// arrow's parser keeps a number's digits in an i128 (exact to 38 digits) and counts them in a u8, and counts an
/// exponent in an i16: a longer text, or one with a five-digit exponent, wraps and comes out wrong (1e65536 came out
/// as 1). Those are refused.
fn too_long(text: &str) -> bool {
    let exponent = text.split(['e', 'E']).nth(1).unwrap_or("").trim_start_matches(['+', '-']);
    text.len() > 38 || exponent.len() > 4
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::util::display::array_value_to_string;

    /// A schema of nullable columns: `(name, type)` each.
    fn table_of(columns: &[(&str, DataType)]) -> SchemaRef {
        Arc::new(Schema::new(columns.iter().map(|(name, t)| Field::new(*name, t.clone(), true)).collect::<Vec<_>>()))
    }

    fn lines(rows: &[&str]) -> Vec<u8> {
        rows.iter().flat_map(|r| format!("{r}\n").into_bytes()).collect()
    }

    #[test]
    fn a_key_with_no_column_is_named_or_left_out() {
        let inner = DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into());
        let s = table_of(&[("i", DataType::Int64), ("s", inner)]);
        // (the integer column is first read as doubles, then as text: the key is named by either read)
        for (row, key) in [(r#"{"i": 1, "typo": 5}"#, "typo"), (r#"{"i": 9007199254740993, "it's": null}"#, "it's"), (r#"{"s": {"a": 1, "b": 2}}"#, "b")] {
            let body = lines(&[r#"{"i": 1}"#, row]);
            let e = from_json_known(&body, &s).unwrap_err();
            assert_eq!(unknown_key(&e), Some(key), "{row}: {e}");
            assert_eq!(from_json(&body, &s).unwrap().num_rows(), 2, "{row}");
        }
        let e = from_json_known(&lines(&[r#"{"i": "column 'x' missing from schema"}"#]), &s).unwrap_err();
        assert_eq!(unknown_key(&e), None, "a value's own text: {e}");
    }

    #[test]
    fn json_ties_and_near_ties_round_as_the_text_says() {
        // 2.5 is a tie, which rounds away from zero. 2.4999999999999999999 is the double 2.5 too, but its text rounds down.
        let s = table_of(&[("i", DataType::Int32)]);
        let b = from_json(&lines(&[r#"{"i": 2.5}"#, r#"{"i": -2.5}"#, r#"{"i": 2.4999999999999999999}"#]), &s).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), [Some(3), Some(-3), Some(2)]);
    }

    #[test]
    fn json_integers_from_2_52_up_are_exact() {
        // (a number in a string may have spaces about it, whatever the rows beside it, and a text that is none is refused as INSERT refuses it)
        let one = table_of(&[("b", DataType::Int64)]);
        let read = from_json(&lines(&[r#"{"b": " 8 "}"#, r#"{"b": 2.5}"#, r#"{"b": "0x10"}"#, r#"{"b": "1_000"}"#]), &one).unwrap();
        assert_eq!(read.column(0).as_primitive::<Int64Type>().values(), &[8, 3, 16, 1000]);
        for none in ["abc", "e1", ".", ""] {
            let refused = from_json(&lines(&[&format!(r#"{{"b": "{none}"}}"#)]), &one).unwrap_err();
            assert_eq!(crate::codes::of(&refused), "22P02", "{refused:#}");
        }
        // A double holds no fraction from 2^52 up, so these are read as text: 9007199254740993 is not 9007199254740992.
        let s = table_of(&[("b", DataType::Int64), ("u", DataType::UInt64)]);
        let body = lines(&[r#"{"b": 9007199254740993, "u": 18446744073709551615}"#, r#"{"b": 4503599627370496, "u": 9007199254740993}"#,
                           r#"{"b": -9007199254740993}"#]);
        let b = from_json(&body, &s).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
                   [Some(9007199254740993), Some(4503599627370496), Some(-9007199254740993)]);
        assert_eq!(b.column(1).as_primitive::<UInt64Type>().iter().collect::<Vec<_>>(), [Some(u64::MAX), Some(9007199254740993), None]);
    }

    #[test]
    fn json_a_column_that_turns_to_text_in_a_later_batch_keeps_its_rows() {
        // Two rows to a batch: the first batch reads as doubles; the second holds a value a double can't hold (in b) and a
        // fraction (in i), so both are read again as text, and the third batch is read as text from its start.
        let s = table_of(&[("b", DataType::Int64), ("i", DataType::Int32)]);
        let body = lines(&[r#"{"b": 1, "i": 1}"#, r#"{"b": 2, "i": 2}"#, r#"{"b": 9007199254740993, "i": 3}"#,
                           r#"{"b": 4, "i": 2.5}"#, r#"{"b": 5, "i": 6}"#]);
        let (b, flags) = json_rows(&body, &s, 2, false).unwrap();
        let b = datafusion::arrow::compute::concat_batches(&s, &b).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(), [Some(1), Some(2), Some(9007199254740993), Some(4), Some(5)]);
        assert_eq!(b.column(1).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), [Some(1), Some(2), Some(3), Some(3), Some(6)]);
        assert_eq!(flags, [true, true]);
    }

    #[test]
    fn json_a_text_column_and_an_integer_column_in_one_schema() {
        let s = table_of(&[("i", DataType::Int32), ("s", DataType::Utf8)]);
        let body = lines(&[r#"{"i": 2.5, "s": 5}"#, r#"{"i": "7", "s": "x"}"#, r#"{"i": 3, "s": null}"#]);
        let b = from_json(&body, &s).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), [Some(3), Some(7), Some(3)]);
        assert_eq!(b.column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("5"), Some("x"), None]);
    }

    #[test]
    fn json_every_integer_width_takes_its_halves_and_refuses_what_is_out() {
        // (type, a half that rounds to the largest value, the largest value, a value past it: a TINYINT refuses 300)
        let widths = [
            (DataType::Int8, "126.5", "127", "300"),
            (DataType::Int16, "32766.5", "32767", "70000"),
            (DataType::Int32, "2147483646.5", "2147483647", "2147483648"),
            (DataType::Int64, "9223372036854775806.5", "9223372036854775807", "9223372036854775808"),
            (DataType::UInt8, "254.5", "255", "256"),
            (DataType::UInt16, "65534.5", "65535", "65536"),
            (DataType::UInt32, "4294967294.5", "4294967295", "4294967296"),
            (DataType::UInt64, "18446744073709551614.5", "18446744073709551615", "18446744073709551616"),
        ];
        for (t, half, max, over) in widths {
            let s = table_of(&[("x", t.clone())]);
            let b = from_json(format!("{{\"x\": {half}}}\n{{\"x\": 2.5}}\n").as_bytes(), &s).unwrap();
            let got = (0..2).map(|row| array_value_to_string(b.column(0), row).unwrap()).collect::<Vec<_>>();
            assert_eq!(got, [max, "3"], "{t}");
            let err = from_json(format!("{{\"x\": {over}}}\n").as_bytes(), &s).unwrap_err();
            let words = match t {
                DataType::Int16 => "smallint out of range".to_string(),
                DataType::Int32 => "integer out of range".to_string(),
                DataType::Int64 => "bigint out of range".to_string(),
                _ => format!("value of {over} is out of range {t}"), // (a width Postgres has no type for: Arrow's words)
            };
            assert!(format!("{err:#}").contains(&words), "{t}: {err:#}");
        }
        // 300 is out of a TINYINT, and in a SMALLINT
        let b = from_json(b"{\"x\": 300}\n", &table_of(&[("x", DataType::Int16)])).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int16Type>().value(0), 300);
    }

    #[test]
    fn json_nulls_in_a_whole_column_and_in_a_text_column() {
        // i stays whole (read as doubles and cast), b holds a value a double can't (so it is text), s is text. Each keeps its nulls.
        let s = table_of(&[("i", DataType::Int32), ("b", DataType::Int64), ("s", DataType::Utf8)]);
        let body = lines(&[r#"{"i": 5, "b": 9007199254740993, "s": null}"#, r#"{"i": null, "b": null, "s": "x"}"#, "{}"]);
        let b = from_json(&body, &s).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), [Some(5), None, None]);
        assert_eq!(b.column(1).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(), [Some(9007199254740993), None, None]);
        assert_eq!(b.column(2).as_string::<i32>().iter().collect::<Vec<_>>(), [None, Some("x"), None]);
    }

    #[test]
    fn json_timestamp_and_interval_text_reads_as_insert_does() {
        // (12-09 audit M5: a TIMESTAMP's text is the wall-clock time it writes, an offset dropped, as INSERT's; a JSON number its
        // microseconds; an INTERVAL's text as Postgres reads it)
        use datafusion::arrow::datatypes::{IntervalUnit, TimeUnit};
        let ts = DataType::Timestamp(TimeUnit::Microsecond, None);
        let iv = DataType::Interval(IntervalUnit::MonthDayNano);
        let s = Arc::new(Schema::new(vec![Field::new("ts", ts.clone(), true), Field::new("i", iv.clone(), true)]));
        let b = from_json(b"{\"ts\":\"2024-01-02 03:04:05+02\",\"i\":\"1 day 02:00:00\"}\n{\"ts\":1704164645000000,\"i\":\"1 mon 2 days\"}\n{\"ts\":null,\"i\":null}\n", &s).unwrap();
        let micros = b.column(0).as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>();
        assert_eq!((micros.value(0), micros.value(1), micros.is_null(2)), (1704164645000000, 1704164645000000, true));
        let text: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec![Some("1 day 02:00:00"), Some("1 mon 2 days"), None]));
        assert_eq!(b.column(1).as_ref(), crate::rules::fit::strict(&text, &iv).unwrap().as_ref(), "as INSERT reads them");
    }

    /// Every type's values are the ones INSERT makes of their texts (invariant 663): a DECIMAL rounded, not cut, with an
    /// exponent of any size read or refused; a date, a time, a boolean and an instant by every spelling, beside the counts
    /// Kafka's rows give, whichever of them comes first; inside a list and a struct too.
    #[test]
    fn rows_sent_as_json_are_read_as_insert_reads_them() {
        use datafusion::arrow::datatypes::TimeUnit;
        let struct_of = |t: DataType| DataType::Struct(vec![Field::new("x", t, true)].into());
        let list_of = |t: DataType| DataType::List(Arc::new(Field::new("item", t, true)));
        let money = DataType::Decimal128(9, 2);
        let instant = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let same = |t: &DataType, texts: &[&str]| {
            let texts: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(texts.to_vec()));
            crate::rules::fit::strict(&texts, t).unwrap()
        };
        for (t, texts) in [
            (&money, vec!["1.255", "1.256", "-0.005", "1.2549", "1e2", "7"]),
            (&DataType::Decimal128(38, 2), vec!["1.255", "123456789012345678901234567890123456.789"]),
            (&DataType::Date32, vec!["2024-01-02", "2 Jan 2024", "20240102", "January 2, 2024"]),
            (&DataType::Time64(TimeUnit::Microsecond), vec!["10:00", "10:00:00.5", "3:04 PM", "093000"]),
            (&DataType::Boolean, vec!["true", "t", "no", "off", "1"]),
            (&instant, vec!["2024-01-02 10:00", "2024-01-02 10:00+02", "2024-01-02T10:00:00Z"]),
            (&DataType::Float64, vec!["1.5", " 2.5 ", "NaN", "-Infinity"]),
        ] {
            let want = same(t, &texts);
            let body = |texts: &[&str]| texts.iter().map(|v| format!("{{\"v\": \"{v}\"}}\n")).collect::<String>();
            let read = from_json(body(&texts).as_bytes(), &table_of(&[("v", t.clone())])).unwrap();
            assert_eq!(read.column(0), &want, "{t}");
            let turned: Vec<&str> = texts.iter().rev().copied().collect();
            assert_eq!(from_json(body(&turned).as_bytes(), &table_of(&[("v", t.clone())])).unwrap().column(0), &same(t, &turned), "{t}, last first");
            // (inside a struct and a list: each value alone)
            let one = |to: DataType, row: String| from_json(row.as_bytes(), &table_of(&[("v", to)])).unwrap().column(0).clone();
            for (i, v) in texts.iter().enumerate() {
                assert_eq!(one(struct_of(t.clone()), format!("{{\"v\": {{\"x\": \"{v}\"}}}}")).as_struct().column(0), &want.slice(i, 1), "{t} in a struct: {v}");
                assert_eq!(&one(list_of(t.clone()), format!("{{\"v\": [\"{v}\"]}}")).as_list::<i32>().value(0), &want.slice(i, 1), "{t} in a list: {v}");
            }
        }
        // Numbers: a decimal's own digits, a DATE's days and a TIME's microseconds beside texts, a boolean's 1.
        let s = table_of(&[("d", money), ("day", DataType::Date32), ("at", DataType::Time64(TimeUnit::Microsecond)), ("b", DataType::Boolean)]);
        let b = from_json(&lines(&[r#"{"d": 1.255, "day": 19724, "at": 36000000000, "b": true}"#, r#"{"d": -1.005, "day": "2 Jan 2024", "at": "10:00", "b": "t"}"#]), &s).unwrap();
        for (i, texts) in [["1.26", "-1.01"], ["2024-01-02"; 2], ["10:00"; 2], ["t"; 2]].iter().enumerate() {
            assert_eq!(b.column(i), &same(s.field(i).data_type(), texts), "column {i}");
        }
        // What INSERT refuses is refused: too large for its column, and an exponent arrow's own count of it came round from.
        for (t, v) in [(DataType::Decimal128(3, 2), "10"), (DataType::Decimal128(38, 0), "1e65536"), (DataType::Date32, "\"2024-02-30\""), (DataType::Boolean, "\"maybe\"")] {
            assert!(from_json(format!("{{\"v\": {v}}}").as_bytes(), &table_of(&[("v", t.clone())])).is_err(), "{v} as {t}");
        }
    }

    /// A BYTEA is its bytes in hexadecimal, `\x` before them or not, in a list and beside an INTERVAL in a struct too; any
    /// other text is refused, never cut into bytes.
    #[test]
    fn rows_sent_as_json_hold_bytes_in_hexadecimal() {
        use datafusion::arrow::datatypes::IntervalUnit;
        let bytes = || Field::new("x", DataType::Binary, true);
        let both = DataType::Struct(vec![bytes(), Field::new("i", DataType::Interval(IntervalUnit::MonthDayNano), true)].into());
        let s = table_of(&[("b", DataType::Binary), ("l", DataType::List(Arc::new(bytes()))), ("s", both)]);
        let b = from_json(&lines(&[r#"{"b": "616263", "l": ["\\x00ff", null, ""], "s": {"x": "7A", "i": "1 day"}}"#, r#"{"b": "\\x616263"}"#, r#"{"b": null}"#]), &s).unwrap();
        assert_eq!(b.column(0).as_binary::<i32>().iter().collect::<Vec<_>>(), [Some(&b"abc"[..]), Some(b"abc"), None]);
        assert_eq!(b.column(1).as_list::<i32>().value(0).as_binary::<i32>().iter().collect::<Vec<_>>(), [Some(&[0, 255][..]), None, Some(b"")]);
        assert_eq!(b.column(2).as_struct().column(0).as_binary::<i32>().value(0), b"z");
        assert!(b.column(2).as_struct().column(1).is_valid(0));
        for bad in ["abc", "hello", "6162 6"] {
            let e = from_json(format!("{{\"b\": \"{bad}\"}}").as_bytes(), &table_of(&[("b", DataType::Binary)])).unwrap_err();
            assert!(format!("{e:#}").contains("in hexadecimal"), "{bad}: {e:#}");
        }
    }

    /// A body is cut only between two rows, whatever its lines look like, and nothing of it is lost.
    #[test]
    fn a_body_is_cut_between_its_rows() {
        let pretty = "{\n  \"a\": [\n    {\"b\": 1},\n    {\"b\": 2}\n  ]\n}\n".repeat(9);
        let blank = "{\"a\": 1}\r\n \n\n{\"a\": 2}\n\n".repeat(20);
        let (spaced, ended) = ("{\"a\": 1} {\"a\": 2}".repeat(30), format!("{{\"a\": 1}}{}", "\n".repeat(500)));
        for (body, some) in [(pretty.as_str(), true), (blank.as_str(), true), (spaced.as_str(), false), (ended.as_str(), false), ("", false)] {
            for most in [1, 2, 4, 7] {
                let cut = parts(body.as_bytes(), most);
                assert_eq!(cut.concat(), body.as_bytes());
                assert!(cut.len() <= most && (cut.len() > 1) == (some && most > 1), "{} parts of {body}", cut.len());
                for part in cut {
                    serde_json::Deserializer::from_slice(part).into_iter::<serde_json::Value>().for_each(|row| assert!(row.is_ok(), "{most}: {row:?}"));
                }
            }
        }
    }

    /// A big body, read in parts where the process has cores free, gives the rows, the missing keys and the errors that small ones give.
    #[test]
    fn a_big_body_is_read_as_small_ones_are() {
        let s = table_of(&[("id", DataType::Int64), ("big", DataType::Int64), ("t", DataType::Utf8), ("day", DataType::Date32), ("none", DataType::Int32), ("caf\u{e9}", DataType::Utf8)]);
        let names = ["id", "t", "day", "none", "caf\u{e9}"];
        let row = |i: usize| {
            let mut row = format!("{{\"id\": {i}, \"big\": {}", if i % 40_000 == 39_999 { "9007199254740993".to_string() } else { (i * 7).to_string() });
            match i % 5 {
                0 => {}
                1 => row += ", \"t\": null",
                _ => row += &format!(", \"t\": \"a }}\\n{{ text {i} {}\"", "x".repeat(30)),
            }
            if i % 3 == 0 {
                row += ", \"day\": \"2024-02-29\"";
            }
            if i > 60_000 && i % 2 == 0 {
                row += ", \"caf\\u00e9\": \"y\"";
            }
            row + "}\n"
        };
        let rows: Vec<String> = (0..80_000).map(row).collect();
        let body = rows.concat();
        assert!(body.len() > crate::answer::OWNED_APART);
        let (batch, absent) = sent(body.as_bytes(), &s, &names, true).unwrap();
        let small: Vec<_> = rows.chunks(9_000).map(|r| sent(r.concat().as_bytes(), &s, &names, true).unwrap()).collect();
        assert_eq!(batch, datafusion::arrow::compute::concat_batches(&s, small.iter().map(|(b, _)| b)).unwrap());
        let told: Vec<&str> = names.into_iter().filter(|n| absent.contains_key(*n)).collect();
        assert_eq!(told, ["t", "day", "none", "caf\u{e9}"], "a column that every row gives isn't told");
        for (name, has) in [("t", (|i| i % 5 != 0) as fn(usize) -> bool), ("day", |i| i % 3 == 0), ("none", |_| false), ("caf\u{e9}", |i| i > 60_000 && i % 2 == 0)] {
            assert!((0..rows.len()).all(|i| absent[name].value(i) != has(i)), "{name}");
        }
        for bad in ["{\"id\": 1.5e300}\n", "{\"id\": 1, \"day\": \"31 Feb 2024\"}\n", "{\"id\": 1, \"misspelt\": 1}\n", "{\"id\": \n"] {
            let error = |body: &str| sent(body.as_bytes(), &s, &names, true).unwrap_err().to_string();
            assert_eq!(error(&(body.clone() + bad)), error(&(rows[..200].concat() + bad)), "{bad}");
        }
        let (all, _) = sent((body + "{\"id\": 1, \"misspelt\": 1}\n").as_bytes(), &s, &names, false).unwrap();
        assert_eq!(all.num_rows(), 80_001);
    }

    /// A number past a REAL's or a DOUBLE's range is refused as INSERT refuses it, not kept as an Infinity, which is one by its name.
    #[test]
    fn a_number_past_its_types_range_is_no_infinity() {
        let list = DataType::List(Arc::new(datafusion::arrow::datatypes::Field::new_list_field(DataType::Float64, true)));
        for (t, v) in [(DataType::Float64, "1e400"), (DataType::Float64, "\"-1e400\""), (DataType::Float32, "1e39"), (list, "[1, 1e400]")] {
            let e = from_json(format!("{{}}\n{{\"v\": {v}}}\n").as_bytes(), &table_of(&[("v", t.clone())])).unwrap_err();
            assert_eq!(crate::codes::of(&e), "22003", "{v} as {t}: {e}");
        }
        // (an Infinity by its name changes nothing for the columns beside it: a count of days, or of microseconds inside a STRUCT)
        let at = DataType::Struct(vec![datafusion::arrow::datatypes::Field::new("at", DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None), true)].into());
        let s = table_of(&[("v", DataType::Float64), ("day", DataType::Date32), ("s", at)]);
        let row = |v: &str| from_json(format!("{{\"v\": {v}, \"day\": 19723.0, \"s\": {{\"at\": 1700000000000000}}}}\n").as_bytes(), &s).unwrap();
        assert_eq!(row("\"Infinity\"").columns()[1..], row("1").columns()[1..]);
        let b = from_json(b"{\"v\": \"Infinity\"}\n{\"v\": \"-inf\"}\n{\"v\": 1.5}\n{}\n", &table_of(&[("v", DataType::Float64)])).unwrap();
        assert_eq!(b.column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>(), [Some(f64::INFINITY), Some(f64::NEG_INFINITY), Some(1.5), None]);
    }

    /// A number is a moment's count inside a list, a STRUCT and a MAP too, whether or not another row had its columns read as texts.
    #[test]
    fn a_count_inside_a_value_is_one_whatever_the_rows_beside_it() {
        use datafusion::arrow::datatypes::{Field, TimeUnit};
        let days = DataType::List(Arc::new(Field::new_list_field(DataType::Date32, true)));
        let at = |tz: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, tz.map(Into::into));
        let held = DataType::Struct(vec![Field::new("at", at(None), true), Field::new("z", at(Some("UTC")), true), Field::new("n", DataType::Float64, true), Field::new("days", days.clone(), true)].into());
        let s = table_of(&[("day", DataType::Date32), ("t", DataType::Time64(TimeUnit::Microsecond)), ("s", held), ("days", days)]);
        let row = r#"{"day": 1.9723e4, "t": 34200000000, "s": {"n": 19723, "at": 1.7e15, "z": 1700000000000001, "days": [19723.0, null]}, "days": [19723, "2024-01-02"]}"#;
        let none = r#"{"day": null, "s": {"at": null}}"#;
        let alone = from_json(&lines(&[row, none]), &s).unwrap();
        let beside = from_json(&lines(&[row, none, r#"{"day": "2 Jan 2024", "days": ["2 Jan 2024"]}"#]), &s).unwrap();
        assert_eq!(beside.slice(0, 2), alone);
        assert_eq!((beside.column(0).null_count(), alone.column(3).as_list::<i32>().value(0).null_count()), (1, 0));
        // (a number that counts no moment is refused, alone and beside a row that has the others read as texts: 1e30 was a TIME that no query could show)
        for odd in [r#"{"day": 19723.7}"#, r#"{"day": 99999999999}"#, r#"{"t": 1.5}"#, r#"{"t": 1e30}"#, r#"{"t": 86400000001}"#, r#"{"t": -1}"#, r#"{"s": {"at": 1e400}}"#, r#"{"days": [1.5]}"#] {
            assert!(from_json(&lines(&[odd]), &s).is_err(), "{odd}");
            assert!(from_json(&lines(&[odd, r#"{"day": "2 Jan 2024", "days": ["2 Jan 2024"]}"#]), &s).is_err(), "{odd} beside");
        }
        assert!(from_json(&lines(&[r#"{"t": 86400000000}"#]), &s).is_ok(), "midnight at a day's end");
    }

    /// What each row gives a column, a JSON string, another value or nothing, every column's in the one pass, past nested values and other keys.
    #[test]
    fn what_each_row_gives_is_told_in_one_pass() {
        let rows = br#"{"a": 1, "x": {"a": "in"}, "b": "2"} {"b": 3, "a": "4", "y": [1, "a"]}
{"a": null}"#;
        let [no, string, other] = [Key::None, Key::String, Key::Other];
        assert_eq!(keys_of(rows, &["a", "b"]), vec![vec![other, string, other], vec![string, other, no]]);
        assert_eq!(keys_of(rows, &["c"]), vec![vec![no; 3]]);
        // (as loosely as arrow reads: a tab in a string, zeros before a number, a comma after the last; and a key's escapes)
        let loose = b"{\"a\": \"x\ty\", \"b\": 007,}{\"\\u0061\" : [\"}\", {\"b\": \"\\\\\"}] ,\"b\":\"\\\"\"}\n{}";
        assert_eq!(keys_of(loose, &["a", "b"]), vec![vec![string, other, no], vec![other, string, no]]);
        let joined = b"{\"x\": 1\"a\": \"2\", \"y\": null\"b\": 3}{\"x\": \"s\"\"a\": [1]\"\t\\u0062\": 1}";
        assert_eq!(keys_of(joined, &["a", "b", "\tb"]), vec![vec![string, other], vec![other, no], vec![no, other]]);
        // (each of many names, which are looked for in one pass, gives what it gives alone)
        let many: Vec<String> = (0..LOOKED_FOR + 4).rev().map(|i| format!("c{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        let text: String = (1..9).map(|r| {
            let row = many.iter().enumerate().filter(|(i, _)| i % r == 0).map(|(i, n)| format!("\"{n}\": {}", if i % 5 == 0 { "null" } else { "\"x\"" }));
            format!("{{{}}}\n", row.collect::<Vec<_>>().join(", "))
        }).collect();
        let read = [from_json(text.as_bytes(), &table_of(&many.iter().map(|n| (*n, DataType::Utf8)).collect::<Vec<_>>())).unwrap()];
        for (i, (name, absent)) in many.iter().zip(super::absent(&read, text.as_bytes(), &many)).enumerate() {
            let left: Vec<bool> = (1..9).map(|r| i % r != 0).collect();
            assert_eq!(absent.map_or(vec![false; 8], |a| a.iter().collect()), left, "{name}");
            assert_eq!(super::absent(&read, text.as_bytes(), &[name])[0].as_ref().map_or(vec![false; 8], |a| a.iter().collect::<Vec<_>>()), left, "{name} alone");
        }
    }

    #[test]
    fn a_string_of_digits_is_text_not_a_count() {
        // (a JSON number is its count of microseconds since 1970; a JSON string is its text, as INSERT reads it)
        use datafusion::arrow::datatypes::{TimeUnit, TimestampMicrosecondType};
        let s = table_of(&[("ts", DataType::Timestamp(TimeUnit::Microsecond, None))]);
        let want = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap().and_hms_opt(3, 4, 5).unwrap().and_utc().timestamp_micros();
        let b = from_json(&lines(&[r#"{"ts": 1704153600000000}"#, r#"{"ts": "2024-01-02 03:04:05"}"#]), &s).unwrap();
        let micros = b.column(0).as_primitive::<TimestampMicrosecondType>();
        assert_eq!((micros.value(0), micros.value(1)), (1704153600000000, want));
        // "20240102" is text: INSERT either refuses it or reads it as a date, never as 20240102 microseconds after 1970
        match from_json(&lines(&[r#"{"ts": 1704153600000000}"#, r#"{"ts": "20240102"}"#]), &s) {
            Err(_) => {}
            Ok(b) => {
                let micros = b.column(0).as_primitive::<TimestampMicrosecondType>();
                assert_eq!(micros.value(0), 1704153600000000);
                assert_ne!(micros.value(1), 20240102);
            }
        }
    }

    #[test]
    fn json_a_number_in_a_string_column_is_its_text() {
        let s = table_of(&[("s", DataType::Utf8)]);
        let body = lines(&[r#"{"s": 5}"#, r#"{"s": true}"#, r#"{"s": 2.50}"#, r#"{"s": 1e3}"#, r#"{"s": null}"#, r#"{"s": "x"}"#]);
        let b = from_json(&body, &s).unwrap();
        assert_eq!(b.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("5"), Some("true"), Some("2.50"), Some("1e3"), None, Some("x")]);
    }

    /// An object or a list goes into a column of text, as JSON's columns are, as its JSON text.
    #[test]
    fn json_an_object_in_a_string_column_is_its_text() {
        let s = table_of(&[("s", DataType::Utf8View)]);
        let body = lines(&[r#"{"s": {"b":1, "a": [1,{"x":null}], "a":"é\n"}}"#, r#"{"s": [ ]}"#, r#"{"s": "{\"a\":1}"}"#]);
        let b = from_json(&body, &s).unwrap();
        assert_eq!(b.column(0).as_string_view().iter().collect::<Vec<_>>(), [Some(r#"{"b": 1, "a": [1, {"x": null}], "a": "é\n"}"#), Some("[]"), Some(r#"{"a":1}"#)]);
    }

    #[test]
    fn json_refusals_name_what_they_refuse() {
        // A body that isn't JSON is refused in arrow's own words.
        let s = table_of(&[("i", DataType::Int32)]);
        let err = from_json(b"not json\n", &s).unwrap_err();
        assert!(format!("{err:#}").contains("Json error"), "{err:#}");
        // A value that isn't a number is refused by its text, and so is one too long to read.
        for (line, word) in [(r#"{"i": "abc"}"#, "abc"), (r#"{"i": 1e65536}"#, "1e65536")] {
            let err = from_json(&lines(&[line]), &s).unwrap_err();
            assert!(format!("{err:#}").contains(word), "{err:#}");
        }
    }

    /// The speed of the JSON door, in memory (run with `--ignored --nocapture`): 1,000,000 NDJSON rows of four integers and
    /// a string, twice: small integers, and `a` near 10^18, which a double can't hold, so that column is read as text. Three
    /// rounds, each figure the best of five: arrow's `ReaderBuilder` with the table's schema (concatenated as `append_rows`
    /// does), `from_json`, and `from_json`'s two parts with the columns as the body left them: the decoding, and the
    /// conversion of its batches. The two readings must give the same batch.
    #[test]
    #[ignore]
    fn json_speed_in_memory() {
        let schema = table_of(&[("a", DataType::Int64), ("b", DataType::Int32), ("c", DataType::Int64), ("d", DataType::Int32), ("s", DataType::Utf8)]);
        for (name, near) in [("small", false), ("a near 1e18", true)] {
            let body = speed_body(near);
            let body = body.as_bytes();
            let old = || {
                let batches = datafusion::arrow::json::ReaderBuilder::new(schema.clone()).build(body).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
                datafusion::arrow::compute::concat_batches(&schema, &batches).unwrap()
            };
            let new = || from_json(body, &schema).unwrap();
            let (_, text) = json_rows(body, &schema, JSON_ROWS, false).unwrap();
            let decoded = || decode_all(body, &schema, &text);
            let batches = decoded();
            assert_eq!(old(), new(), "from_json and ReaderBuilder must give the same batch for {name}");
            println!("{name}: integer columns read as text {text:?}");
            for round in 1..=3 {
                let (before, after) = (best_of_five(&old), best_of_five(&new));
                let decode = best_of_five(&decoded);
                let kernel = best_of_five(|| batches.iter().map(|b| whole_batch(b, &schema, &mut text.clone(), Spelled::Own, &[]).unwrap()).count());
                let change = 100.0 * (after.as_secs_f64() / before.as_secs_f64() - 1.0);
                println!("{name}, round {round}: main's path {before:?}, from_json {after:?} ({change:+.1}%), decode {decode:?}, kernel {kernel:?}");
            }
        }
    }

    /// `rows` NDJSON rows of random integers, with `a` near 10^18 when `near`, and a word.
    fn speed_body(near: bool) -> String {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let letters = b"eeeabcdfghijklmnopqrstuvwxyz"; // (some e's, as the words of a sentence have)
        let mut body = String::new();
        for _ in 0..1_000_000 {
            let a = if near { 1_000_000_000_000_000_000 + (next() % 1_000_000_000) as i64 } else { (next() % 1_000_000) as i64 - 500_000 };
            let b = (next() % 2_000_000_000) as i64 - 1_000_000_000;
            let c = (next() % 1_000_000_000_000) as i64;
            let d = (next() % 2_000_000_000) as i64 - 1_000_000_000;
            let n = 8 + (next() % 13) as usize;
            let word: String = (0..n).map(|_| letters[(next() % letters.len() as u64) as usize] as char).collect();
            body += &format!("{{\"a\": {a}, \"b\": {b}, \"c\": {c}, \"d\": {d}, \"s\": \"{word}\"}}\n");
        }
        body
    }

    /// The batches of `body` as `text` says its integer columns are read, with no conversion: the decoding alone.
    fn decode_all(body: &[u8], schema: &SchemaRef, text: &[bool]) -> Vec<RecordBatch> {
        let mut decoder = json_decoder(schema, text, Spelled::Own, JSON_ROWS, false).unwrap();
        let (mut at, mut batches) = (0, Vec::new());
        while at < body.len() {
            let used = decoder.decode(&body[at..]).unwrap();
            batches.extend(decoder.flush().unwrap());
            at += used;
        }
        batches
    }

    /// The fastest of five runs of `read`.
    fn best_of_five<R>(mut read: impl FnMut() -> R) -> std::time::Duration {
        (0..5)
            .map(|_| {
                let start = datafusion::common::instant::Instant::now();
                std::hint::black_box(read());
                start.elapsed()
            })
            .min()
            .unwrap()
    }
}
