//! `fetched`: the extension the host's tests load for requests (`pondra:http`, step 15-4). `fetched(url)` GETs each URL and
//! `posted(url, body)` POSTs each body with the header `x-said: posted`; each answers `<status> <body>`, or `error: <why>`
//! when the request got no answer. Its `describe()` asks to reach `example.com`, and calls both deterministic: the host makes
//! them volatile, since the part imports `http`.
use arrow_array::{cast::AsArray, Array, ArrayRef, RecordBatch, StringArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{Field, Schema};
use std::sync::Arc;

wit_bindgen::generate!({ path: "../../../wit", world: "extension", generate_all });

use pondra::http::http::{self, Error, Request};

struct Fetched;

const DESCRIBE: &str = r#"{"name": "fetched", "version": "0.1", "network": ["example.com"], "functions": [
  {"name": "fetched", "arguments": ["Utf8"], "returns": "Utf8", "volatile": false},
  {"name": "posted", "arguments": ["Utf8", "Utf8"], "returns": "Utf8", "volatile": false}
]}"#;

impl Guest for Fetched {
    fn describe() -> String {
        DESCRIBE.to_string()
    }

    fn call(name: String, batch: Vec<u8>) -> Result<Vec<u8>, String> {
        let batch = read(&batch)?;
        let urls = batch.columns().first().ok_or("a call has one column per argument")?.as_string::<i32>().clone();
        let out: Vec<Option<String>> = match name.as_str() {
            "fetched" => urls.iter().map(|u| u.map(|u| said(Request { method: "GET".into(), url: u.into(), headers: vec![], body: vec![] }))).collect(),
            "posted" => {
                let bodies = batch.columns().get(1).ok_or("posted has two arguments")?.as_string::<i32>().clone();
                urls.iter()
                    .zip(bodies.iter())
                    .map(|(u, b)| {
                        let headers = vec![("x-said".to_string(), "posted".to_string())];
                        u.map(|u| said(Request { method: "POST".into(), url: u.into(), headers, body: b.unwrap_or_default().as_bytes().to_vec() }))
                    })
                    .collect()
            }
            _ => return Err(format!("fetched has no function {name}")),
        };
        write(Arc::new(StringArray::from(out)))
    }
}

/// A request's answer as a line: `<status> <body>`, or `error: <why>`.
fn said(request: Request) -> String {
    match http::fetch(&request) {
        Ok(r) => format!("{} {}", r.status, String::from_utf8_lossy(&r.body)),
        Err(Error::NotGranted(why)) => format!("error: not granted: {why}"),
        Err(Error::Refused(why)) => format!("error: refused: {why}"),
        Err(Error::TimedOut) => "error: timed out".to_string(),
        Err(Error::TooBig(room)) => format!("error: too big: {room}"),
        Err(Error::Failed(why)) => format!("error: failed: {why}"),
    }
}

fn read(bytes: &[u8]) -> Result<RecordBatch, String> {
    let mut reader = StreamReader::try_new(bytes, None).map_err(|e| e.to_string())?;
    reader.next().ok_or("an empty batch")?.map_err(|e| e.to_string())
}

fn write(column: ArrayRef) -> Result<Vec<u8>, String> {
    let schema = Arc::new(Schema::new(vec![Field::new("out", column.data_type().clone(), true)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![column]).map_err(|e| e.to_string())?;
    let mut out = vec![];
    let mut writer = StreamWriter::try_new(&mut out, &schema).map_err(|e| e.to_string())?;
    writer.write(&batch).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    drop(writer);
    Ok(out)
}

export!(Fetched);
