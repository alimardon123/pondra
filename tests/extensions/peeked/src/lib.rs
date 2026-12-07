//! `peeked`: the extension the host's tests load for files (`pondra:files`, step 15-4), written with the kit. It reads files
//! under `s3://peek/open/`, which its INSTALL grants: `peek(url)` is a file's first 64 bytes as text, or why it can't be read;
//! `peek_at(url, offset, length)` is a range of it; `sized(url)` its size.
//!
//! ```sql
//! INSTALL peeked FROM 'peeked-0.1.wasm' WITH (files = 's3://peek/open/');
//! SELECT peek('s3://peek/open/a.txt'), sized('s3://peek/open/a.txt');  -- its text, its size
//! SELECT peek('s3://peek/shut/b.txt');                               -- 'not granted: peeked may read s3://peek/open/, …'
//! ```
use pondra_extension::{file_size, read_file, Extension};

fn peeked() -> Extension {
    Extension::new("peeked", "0.1")
        .files(["s3://peek/open/"])
        .scalar("peek", |url: String| match file_size(&url).and_then(|n| read_file(&url, 0, n.min(64))) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(e) => e,
        })
        .scalar("peek_at", |url: String, offset: i64, length: i64| -> Result<String, String> {
            let bytes = read_file(&url, offset.max(0) as u64, length.max(0) as u64)?;
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        })
        .scalar("sized", |url: String| -> Result<i64, String> { Ok(file_size(&url)? as i64) })
}

pondra_extension::export!(peeked);
