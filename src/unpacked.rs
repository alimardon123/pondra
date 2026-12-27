//! A compressed CSV or JSON file's bytes as its reader takes them (`unpacked`), for every reader and in every form. gzip and zstd are read
//! here, by the decoders that Parquet needs anyway, so a page reads them too and a broken file is refused by its name. bzip2 and xz are
//! DataFusion's to read, where the server is built (`ext_names::compression`).
use std::io::{Error, ErrorKind, Result as Decoded, Write};

use bytes::Bytes;
use datafusion::common::parsers::CompressionTypeVariant as Variant;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::error::{DataFusionError, Result};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use zstd::stream::raw::{Decoder, InBuffer, Operation, OutBuffer};

/// The most compressed bytes decoded in one step: a file's bytes may come all at once, and its text is many times as long.
const STEP: usize = 64 << 10;

/// The most of a file's text a zstd decoder gives at once (its own block).
const BLOCK: usize = 128 << 10;

/// Can every form read `by`?
pub fn anywhere(by: Variant) -> bool { matches!(by, Variant::UNCOMPRESSED | Variant::GZIP | Variant::ZSTD) }

/// A decoder in the middle of a file: of one gzip member or zstd frame after another, as `cat a.gz b.gz` makes them.
enum Packed {
    Gzip(Box<flate2::write::MultiGzDecoder<Vec<u8>>>),
    /// With whether a frame is begun and not at its end.
    Zstd(Decoder<'static>, bool),
}

impl Packed {
    /// What the next bytes of the file, `part`, give.
    fn more(&mut self, part: &[u8]) -> Decoded<Vec<u8>> {
        match self {
            Packed::Gzip(decoder) => {
                decoder.write_all(part)?;
                Ok(std::mem::take(decoder.get_mut()))
            }
            Packed::Zstd(decoder, open) => {
                let (mut given, mut text) = (InBuffer::around(part), Vec::new());
                loop {
                    let had = text.len();
                    text.reserve(BLOCK);
                    let mut into = OutBuffer::around_pos(&mut text, had);
                    *open = decoder.run(&mut given, &mut into)? != 0;
                    let full = into.pos() == into.capacity();
                    if given.pos() == part.len() && !(*open && full) {
                        return Ok(text);
                    }
                }
            }
        }
    }

    /// What is left once the file's bytes are all in, which are refused where they end in the middle.
    fn end(&mut self) -> Decoded<Vec<u8>> {
        match self {
            Packed::Gzip(decoder) => {
                decoder.try_finish().map_err(|_| Error::other("it ends too early, or its end is damaged"))?;
                Ok(std::mem::take(decoder.get_mut()))
            }
            Packed::Zstd(_, true) => Err(ErrorKind::UnexpectedEof.into()),
            Packed::Zstd(..) => Ok(vec![]),
        }
    }
}

/// File `name`'s bytes, `stored` as `by` compressed them, as they were before.
pub fn unpacked(by: FileCompressionType, stored: BoxStream<'static, Result<Bytes>>, name: &str) -> Result<BoxStream<'static, Result<Bytes>>> {
    let packed = match by.get_variant() {
        Variant::GZIP => Packed::Gzip(Box::new(flate2::write::MultiGzDecoder::new(vec![]))),
        Variant::ZSTD => Packed::Zstd(Decoder::new()?, false),
        _ => return by.convert_stream(stored),
    };
    let (kind, name) = (by.get_variant().to_string().to_lowercase(), name.to_string());
    let refused = move |e: Error| {
        let why = if e.kind() == ErrorKind::UnexpectedEof { "it ends too early".to_string() } else { e.to_string() };
        DataFusionError::External(crate::codes::coded("22P04", format!("{name} isn't a whole {kind} file: {why}")).into())
    };
    Ok(stream::try_unfold((stored, Some(packed), Bytes::new()), move |(mut stored, mut packed, mut chunk)| {
        let refused = refused.clone();
        async move {
            while let Some(decoder) = &mut packed {
                let text = if chunk.is_empty() {
                    if let Some(next) = stored.try_next().await? {
                        chunk = next;
                        continue;
                    }
                    let last = decoder.end();
                    packed = None;
                    last
                } else {
                    decoder.more(&chunk.split_to(chunk.len().min(STEP)))
                };
                let text = text.map_err(&refused)?;
                if !text.is_empty() {
                    return Ok(Some((Bytes::from(text), (stored, packed, chunk))));
                }
            }
            Ok(None)
        }
    }).boxed())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gzip(text: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        e.write_all(text).unwrap();
        e.finish().unwrap()
    }

    async fn read(by: FileCompressionType, file: &[u8], chunk: usize) -> Result<Vec<u8>> {
        let chunks: Vec<Result<Bytes>> = file.chunks(chunk).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
        Ok(unpacked(by, stream::iter(chunks).boxed(), "a.csv.gz")?.try_collect::<Vec<_>>().await?.concat())
    }

    /// A file of one part or several is read to its end however its bytes come, and one that is cut or isn't compressed so is refused.
    #[tokio::test]
    async fn a_file_is_read_whole_however_its_bytes_come() {
        let long: Vec<u8> = (0..100_000u32).flat_map(|i| (i % 977).to_string().into_bytes()).collect();
        let texts: [&[u8]; 4] = [b"", b"id\n1\n", &long, &[7; 3_000_000]];
        for (by, pack) in [(FileCompressionType::GZIP, gzip as fn(&[u8]) -> Vec<u8>), (FileCompressionType::ZSTD, |t: &[u8]| zstd::encode_all(t, 1).unwrap())] {
            for text in texts {
                let one = pack(text);
                let two = [one.clone(), pack(b"2\n")].concat();
                for chunk in [1, 13, 4096, usize::MAX] {
                    if chunk > 1 || one.len() < 100_000 {
                        assert!(read(by, &one, chunk).await.unwrap() == text, "{} bytes, {chunk} at a time", text.len());
                        assert!(read(by, &two, chunk).await.unwrap() == [text, b"2\n"].concat(), "two parts, {chunk} at a time");
                    }
                }
                let cut = read(by, &one[..one.len() - 1], 4096).await.unwrap_err();
                assert_eq!(crate::codes::of(&cut.into()), "22P04");
            }
            let e = read(by, b"id,name\n1,ada\n", 4096).await.unwrap_err();
            assert!(e.to_string().contains("a.csv.gz isn't a whole "), "{e}");
        }
        assert_eq!(read(FileCompressionType::UNCOMPRESSED, b"id\n", 1).await.unwrap(), b"id\n");
    }
}
