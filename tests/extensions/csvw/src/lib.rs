//! `csvw`: the file format the host's tests and the harness's `formats` part load (step 15-6). A file ending in `.csvw` is read
//! and written as CSV by arrow-csv inside the extension, so its rows and types are what Pondra's built-in CSV reader gives.
//! Built for `wasm32-unknown-unknown` and made a component (tools/extension_fixture.sh), so it imports nothing.
use arrow_array::{ArrayRef, RecordBatch, new_empty_array};
use arrow_csv::reader::{Decoder, Format};
use arrow_csv::{ReaderBuilder, WriterBuilder};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde_json::{Map, Value};
use std::cell::RefCell;
use std::sync::Arc;

wit_bindgen::generate!({ path: "../../../wit", world: "extension-with-file-formats", generate_all });

struct Csvw;

const DESCRIBE: &str = r#"{"name": "csvw", "version": "0.1", "functions": [], "file_formats": [{"name": "csvw", "suffixes": ["csvw"], "options": ["delim", "header", "quote", "escape", "comment", "all_varchar"], "about": "CSV, read and written by arrow-csv inside an extension"}]}"#;

const FORMAT: &str = "csvw";

/// The head `infer` reads is at most this long: a head of exactly this length may end inside a row.
const HEAD: usize = 1 << 20;

/// One read of a file: the decoder takes whole rows only, `carry` holds the bytes after the last whole row, and `scanner`
/// finds the row ends (it has seen `carry` already).
struct Read {
    decoder: Decoder,
    scanner: csv_core::Reader,
    carry: Vec<u8>,
    schema: SchemaRef,
}

/// One write of a file: each batch is written as its own piece, with the header on the first.
struct Write {
    header: bool,
    delim: u8,
    quote: u8,
    escape: Option<u8>,
    schema: SchemaRef,
    started: bool,
}

thread_local! {
    static READS: RefCell<Vec<Option<Read>>> = const { RefCell::new(Vec::new()) };
    static WRITES: RefCell<Vec<Option<Write>>> = const { RefCell::new(Vec::new()) };
}

/// The options a caller gave, checked: each byte one byte long, `header` and `all_varchar` as flags.
struct Options {
    delim: u8,
    quote: u8,
    escape: Option<u8>,
    comment: Option<u8>,
    header: bool,
    all_varchar: bool,
}

impl Options {
    fn parse(options: &str) -> Result<Options, String> {
        let map: Map<String, Value> = serde_json::from_str(options).map_err(|e| format!("csvw options are not a JSON object: {e}"))?;
        let mut out = Options { delim: b',', quote: b'"', escape: None, comment: None, header: true, all_varchar: false };
        for (k, v) in &map {
            let v = v.as_str().ok_or_else(|| format!("csvw option {k} is not a string"))?;
            match k.as_str() {
                "delim" => out.delim = one_byte(k, v)?,
                "quote" => out.quote = one_byte(k, v)?,
                "escape" => out.escape = Some(one_byte(k, v)?),
                "comment" => out.comment = Some(one_byte(k, v)?),
                "header" => out.header = v != "false",
                "all_varchar" => out.all_varchar = v != "false",
                _ => return Err(format!("csvw has no option {k}")),
            }
        }
        Ok(out)
    }
}

fn one_byte(k: &str, v: &str) -> Result<u8, String> {
    match v.as_bytes() {
        [b] => Ok(*b),
        _ => Err(format!("{k} is one character, not {v:?}")),
    }
}

fn check_format(format: &str) -> Result<(), String> {
    if format == FORMAT { Ok(()) } else { Err(format!("csvw has no file format {format}")) }
}

/// A file's columns as JSON (`[{"name": "a", "type": "Int64"}, …]`) to the fields they name, all nullable.
fn parse_columns(columns: &str) -> Result<SchemaRef, String> {
    let list: Vec<Value> = serde_json::from_str(columns).map_err(|e| format!("csvw columns are not a JSON array: {e}"))?;
    let fields = list
        .iter()
        .map(|column| {
            let name = column.get("name").and_then(Value::as_str).ok_or("a csvw column has no name")?;
            let ty = column.get("type").and_then(Value::as_str).ok_or_else(|| format!("csvw column {name} has no type"))?;
            let ty: DataType = ty.parse().map_err(|e: arrow_schema::ArrowError| e.to_string())?;
            Ok(Field::new(name, ty, true))
        })
        .collect::<Result<Vec<Field>, String>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn format_for(options: &Options) -> Format {
    let mut format = Format::default().with_header(options.header).with_delimiter(options.delim).with_quote(options.quote);
    if let Some(e) = options.escape {
        format = format.with_escape(e);
    }
    if let Some(c) = options.comment {
        format = format.with_comment(c);
    }
    format
}

fn ipc_bytes(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, String> {
    let mut out = vec![];
    let mut writer = StreamWriter::try_new(&mut out, schema).map_err(|e| e.to_string())?;
    for batch in batches {
        writer.write(batch).map_err(|e| e.to_string())?;
    }
    writer.finish().map_err(|e| e.to_string())?;
    drop(writer);
    Ok(out)
}

fn ipc_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    StreamReader::try_new(bytes, None)
        .map_err(|e| e.to_string())?
        .map(|batch| batch.map_err(|e| e.to_string()))
        .collect()
}

/// Puts a read or a write in a free slot, or a new one, and answers its handle.
fn slot<T>(slots: &RefCell<Vec<Option<T>>>, value: T) -> u32 {
    let mut slots = slots.borrow_mut();
    match slots.iter().position(Option::is_none) {
        Some(i) => {
            slots[i] = Some(value);
            i as u32
        }
        None => {
            slots.push(Some(value));
            (slots.len() - 1) as u32
        }
    }
}

/// Feeds a read one piece of the file: the whole rows in it (and in `carry`) go to the decoder, and the rest waits in `carry`.
fn read_piece(read: &mut Read, bytes: &[u8], last: bool) -> Result<Vec<RecordBatch>, String> {
    let mut data = std::mem::take(&mut read.carry);
    let seen = data.len();
    data.extend_from_slice(bytes);

    let whole = if last {
        data.len()
    } else {
        let mut whole = seen;
        let mut out = vec![0u8; 64 * 1024];
        let mut ends = vec![0usize; 1024];
        let mut consumed = seen;
        let mut input = bytes;
        while !input.is_empty() {
            let (result, nin, _, _) = read.scanner.read_record(input, &mut out, &mut ends);
            input = &input[nin..];
            consumed += nin;
            match result {
                csv_core::ReadRecordResult::Record => whole = consumed,
                csv_core::ReadRecordResult::OutputFull | csv_core::ReadRecordResult::OutputEndsFull => {}
                csv_core::ReadRecordResult::InputEmpty | csv_core::ReadRecordResult::End => break,
            }
        }
        whole
    };

    let mut batches = vec![];
    let mut rest = &data[..whole];
    while !rest.is_empty() {
        let n = read.decoder.decode(rest).map_err(|e| e.to_string())?;
        rest = &rest[n..];
        if read.decoder.capacity() == 0 {
            batches.extend(read.decoder.flush().map_err(|e| e.to_string())?);
        }
    }
    if last {
        read.decoder.decode(&[]).map_err(|e| e.to_string())?;
    }
    batches.extend(read.decoder.flush().map_err(|e| e.to_string())?);

    read.carry = data[whole..].to_vec();
    Ok(batches)
}

impl Guest for Csvw {
    fn describe() -> String {
        DESCRIBE.to_string()
    }

    fn call(name: String, _batch: Vec<u8>) -> Result<Vec<u8>, String> {
        Err(format!("csvw has no function {name}"))
    }

    fn infer(format: String, head: Vec<u8>, options: String) -> Result<String, String> {
        check_format(&format)?;
        let options = Options::parse(&options)?;
        // A head of the full length may end inside a row: keep whole rows only.
        let head: &[u8] = if head.len() == HEAD {
            match head.iter().rposition(|b| *b == b'\n') {
                Some(end) => &head[..=end],
                None => &head,
            }
        } else {
            &head
        };
        let (schema, _) = format_for(&options).infer_schema(std::io::Cursor::new(head), Some(1000)).map_err(|e| e.to_string())?;
        let fields: Vec<Value> = schema
            .fields()
            .iter()
            .map(|field| {
                // (a column with no value in the head is Null, as the built-in reader infers it: a header-only file's)
                let ty = match (options.all_varchar, field.data_type()) {
                    (true, _) => DataType::Utf8,
                    (_, ty) => ty.clone(),
                };
                serde_json::json!({"name": field.name(), "type": ty.to_string()})
            })
            .collect();
        Ok(Value::Array(fields).to_string())
    }

    fn read_open(format: String, columns: String, options: String) -> Result<u32, String> {
        check_format(&format)?;
        let schema = parse_columns(&columns)?;
        let options = Options::parse(&options)?;
        let mut builder = ReaderBuilder::new(schema.clone())
            .with_header(options.header)
            .with_delimiter(options.delim)
            .with_quote(options.quote)
            .with_batch_size(65536);
        if let Some(e) = options.escape {
            builder = builder.with_escape(e);
        }
        if let Some(c) = options.comment {
            builder = builder.with_comment(c);
        }
        let mut scanner = csv_core::ReaderBuilder::new();
        scanner.delimiter(options.delim).quote(options.quote).escape(options.escape).comment(options.comment);
        let read = Read { decoder: builder.build_decoder(), scanner: scanner.build(), carry: vec![], schema };
        Ok(READS.with(|reads| slot(reads, read)))
    }

    fn read_chunk(handle: u32, bytes: Vec<u8>, last: bool) -> Result<Vec<u8>, String> {
        READS.with(|reads| {
            let mut reads = reads.borrow_mut();
            let read = reads.get_mut(handle as usize).and_then(Option::as_mut).ok_or_else(|| format!("csvw has no read {handle}"))?;
            let batches = read_piece(read, &bytes, last)?;
            if batches.is_empty() {
                return Ok(vec![]);
            }
            ipc_bytes(&read.schema, &batches)
        })
    }

    fn read_close(handle: u32) {
        READS.with(|reads| {
            if let Some(slot) = reads.borrow_mut().get_mut(handle as usize) {
                *slot = None;
            }
        });
    }

    fn write_open(format: String, columns: String, options: String) -> Result<u32, String> {
        check_format(&format)?;
        let schema = parse_columns(&columns)?;
        let options = Options::parse(&options)?;
        let write = Write { header: options.header, delim: options.delim, quote: options.quote, escape: options.escape, schema, started: false };
        Ok(WRITES.with(|writes| slot(writes, write)))
    }

    fn write_batch(handle: u32, batch: Vec<u8>) -> Result<Vec<u8>, String> {
        WRITES.with(|writes| {
            let mut writes = writes.borrow_mut();
            let write = writes.get_mut(handle as usize).and_then(Option::as_mut).ok_or_else(|| format!("csvw has no write {handle}"))?;
            let mut out = vec![];
            for batch in ipc_batches(&batch)? {
                let mut builder = WriterBuilder::new().with_header(write.header && !write.started).with_delimiter(write.delim).with_quote(write.quote);
                if let Some(e) = write.escape {
                    builder = builder.with_escape(e);
                }
                let mut writer = builder.build(Vec::new());
                writer.write(&batch).map_err(|e| e.to_string())?;
                out.extend(writer.into_inner());
                write.started = true;
            }
            Ok(out)
        })
    }

    fn write_finish(handle: u32) -> Result<Vec<u8>, String> {
        let write = WRITES
            .with(|writes| writes.borrow_mut().get_mut(handle as usize).and_then(Option::take))
            .ok_or_else(|| format!("csvw has no write {handle}"))?;
        if write.started || !write.header {
            return Ok(vec![]);
        }
        // Nothing was written: the header line alone, from an empty batch of the columns.
        let columns: Vec<ArrayRef> = write.schema.fields().iter().map(|f| new_empty_array(f.data_type())).collect();
        let empty = RecordBatch::try_new(write.schema.clone(), columns).map_err(|e| e.to_string())?;
        let mut builder = WriterBuilder::new().with_header(true).with_delimiter(write.delim).with_quote(write.quote);
        if let Some(e) = write.escape {
            builder = builder.with_escape(e);
        }
        let mut writer = builder.build(Vec::new());
        writer.write(&empty).map_err(|e| e.to_string())?;
        Ok(writer.into_inner())
    }
}

export!(Csvw);

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};

    /// One line per row, the cells as text (`NULL` for a NULL), so two reads compare by their rows.
    fn cells(batches: &[RecordBatch]) -> Vec<String> {
        let mut out = vec![];
        for batch in batches {
            for r in 0..batch.num_rows() {
                let row: Vec<String> = batch.columns().iter().map(|c| cell(c, r)).collect();
                out.push(row.join("|"));
            }
        }
        out
    }

    fn cell(c: &ArrayRef, r: usize) -> String {
        if c.is_null(r) {
            return "NULL".into();
        }
        let any = c.as_any();
        match c.data_type() {
            DataType::Int64 => any.downcast_ref::<Int64Array>().unwrap().value(r).to_string(),
            DataType::Float64 => any.downcast_ref::<Float64Array>().unwrap().value(r).to_string(),
            DataType::Utf8 => any.downcast_ref::<StringArray>().unwrap().value(r).to_string(),
            DataType::Boolean => any.downcast_ref::<BooleanArray>().unwrap().value(r).to_string(),
            other => panic!("no test cell for {other}"),
        }
    }

    /// A read's answer: no bytes when it completes no rows, else one IPC stream.
    fn rows(bytes: &[u8]) -> Vec<RecordBatch> {
        if bytes.is_empty() { vec![] } else { ipc_batches(bytes).unwrap() }
    }

    const CSV: &[u8] = b"id,price,name,note,flag\n1,1.5,apple,\"a, b\nc\",true\n2,2.25,pear,,false\n3,,plum,\"q \"\"x\"\"\",true\n4,4.0,\"\",z,false";
    const COLUMNS: &str = r#"[{"name":"id","type":"Int64"},{"name":"price","type":"Float64"},{"name":"name","type":"Utf8"},{"name":"note","type":"Utf8"},{"name":"flag","type":"Boolean"}]"#;

    fn read_all(chunks: &[(&[u8], bool)]) -> Vec<RecordBatch> {
        let handle = Csvw::read_open(FORMAT.into(), COLUMNS.into(), "{}".into()).unwrap();
        let mut out = vec![];
        for (bytes, last) in chunks {
            out.extend(rows(&Csvw::read_chunk(handle, bytes.to_vec(), *last).unwrap()));
        }
        Csvw::read_close(handle);
        out
    }

    #[test]
    fn chunking_does_not_change_rows() {
        let whole = cells(&read_all(&[(CSV, true)]));
        assert_eq!(whole.len(), 4, "{whole:?}");
        assert!(whole[0].starts_with("1|1.5|apple|a, b\nc|true"), "{whole:?}");
        assert_eq!(whole[2], "3|NULL|plum|q \"x\"|true");
        for cut in 0..=CSV.len() {
            let split = cells(&read_all(&[(&CSV[..cut], false), (&CSV[cut..], true)]));
            assert_eq!(split, whole, "split at {cut}");
        }
        let bytes: Vec<(&[u8], bool)> = (0..CSV.len()).map(|i| (&CSV[i..i + 1], i + 1 == CSV.len())).collect();
        assert_eq!(cells(&read_all(&bytes)), whole, "one-byte chunks");
    }

    #[test]
    fn infer_types_and_names() {
        let json = Csvw::infer(FORMAT.into(), CSV.to_vec(), "{}".into()).unwrap();
        assert_eq!(
            json,
            r#"[{"name":"id","type":"Int64"},{"name":"price","type":"Float64"},{"name":"name","type":"Utf8"},{"name":"note","type":"Utf8"},{"name":"flag","type":"Boolean"}]"#
        );
    }

    #[test]
    fn infer_without_header_and_all_varchar() {
        let json = Csvw::infer(FORMAT.into(), b"1,x\n2,y\n".to_vec(), r#"{"header": "false"}"#.into()).unwrap();
        assert_eq!(json, r#"[{"name":"column_1","type":"Int64"},{"name":"column_2","type":"Utf8"}]"#);
        let json = Csvw::infer(FORMAT.into(), CSV.to_vec(), r#"{"all_varchar": "yes"}"#.into()).unwrap();
        assert_eq!(json.matches("\"Utf8\"").count(), 5, "{json}");
    }

    #[test]
    fn write_two_batches_then_read_back() {
        let whole = read_all(&[(CSV, true)]);
        let (first, second) = (whole[0].slice(0, 2), whole[0].slice(2, 2));
        let handle = Csvw::write_open(FORMAT.into(), COLUMNS.into(), "{}".into()).unwrap();
        let mut file = vec![];
        for batch in [first, second] {
            let mut piece = vec![];
            let mut w = StreamWriter::try_new(&mut piece, &batch.schema()).unwrap();
            w.write(&batch).unwrap();
            w.finish().unwrap();
            drop(w);
            file.extend(Csvw::write_batch(handle, piece).unwrap());
        }
        file.extend(Csvw::write_finish(handle).unwrap());
        assert_eq!(String::from_utf8_lossy(&file).lines().next(), Some("id,price,name,note,flag"));
        assert_eq!(cells(&read_all(&[(&file, true)])), cells(&whole));
    }

    #[test]
    fn write_finish_without_batches_gives_header() {
        let handle = Csvw::write_open(FORMAT.into(), COLUMNS.into(), r#"{"delim": ";"}"#.into()).unwrap();
        let bytes = Csvw::write_finish(handle).unwrap();
        assert_eq!(String::from_utf8(bytes).unwrap(), "id;price;name;note;flag\n");
    }

    #[test]
    fn refusals() {
        let e = Csvw::infer(FORMAT.into(), CSV.to_vec(), r#"{"skip": "1"}"#.into()).unwrap_err();
        assert_eq!(e, "csvw has no option skip");
        let e = Csvw::infer(FORMAT.into(), CSV.to_vec(), r#"{"delim": "||"}"#.into()).unwrap_err();
        assert_eq!(e, r#"delim is one character, not "||""#);
        let e = Csvw::read_open("json".into(), COLUMNS.into(), "{}".into()).unwrap_err();
        assert_eq!(e, "csvw has no file format json");
        let e = Csvw::write_open("json".into(), COLUMNS.into(), "{}".into()).unwrap_err();
        assert_eq!(e, "csvw has no file format json");
        assert_eq!(Csvw::call("f".into(), vec![]).unwrap_err(), "csvw has no function f");
    }
}
