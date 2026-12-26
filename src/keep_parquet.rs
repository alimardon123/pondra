//! A Parquet file kept as it was written (designs/l2-load-keeps-parquet.md, K1): its row groups' column chunks are
//! copied, undecoded, into files of ours, which take our footer. A chunk in another codec than ours has each page
//! recompressed in ours (`squeeze`): its values, levels and dictionary stay as the source wrote them, and its encodings too, but
//! that plain numbers are bit-packed where a written file's would be (`packed`, ADR-129). The kept file is in the one codec the
//! lake's files are: every engine reading the table reads it (Trino can't read an LZ4_RAW chunk), and it reads as a written file
//! does (a Snappy chunk decoded slower than an LZ4 one: TPC-H from files ran 22% slower, when LZ4 was ours). On a page and in
//! memory a Snappy chunk stays as it is (`Packing`). `plan` cuts a file's row
//! groups into kept files, or says why the file isn't kept (in words; the file is then written as today, and no error
//! reaches the user). `copy` writes one cut as one file. `keep` does both for a whole file in memory, for the tests.

use crate::adopt::same;
use crate::file_formats::parquet;
use crate::text::{CREATED, NAMES, ROW_ID, UPDATED};
use anyhow::{ensure, Context, Result};
use bytes::{Buf, Bytes};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::{ColumnOrder, Compression, Encoding, EncodingMask, LogicalType, Repetition, SortOrder, TimeUnit, Type as Physical};
use datafusion::parquet::data_type::{DataType as Number, Int32Type, Int64Type};
use datafusion::parquet::schema::types::ColumnPath;
use datafusion::parquet::column::page::{CompressedPage, Page, PageReader, PageWriter};
use datafusion::parquet::column::writer::ColumnCloseResult;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
#[cfg(test)]
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::file::reader::{ChunkReader, Length};
use datafusion::parquet::file::serialized_reader::SerializedPageReader;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
use datafusion::parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
use datafusion::parquet::schema::types::{ColumnDescPtr, ColumnDescriptor, SchemaDescriptor, Type as Node, TypePtr};
use std::ops::Range;
use std::sync::Arc;

/// What a kept file may hold: `tier::FILE_BYTES` and `file_formats::parquet::ROW_GROUP_BYTES` (the tests: small).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub file: usize,
    pub group: usize,
}

/// How a kept file's chunks are packed: each in the lake's codec, `to`, and one that is in it already (ZSTD at any level), or that is
/// Snappy where `snappy` says so, as the source packed it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Packing {
    to: Compression,
    snappy: bool,
}

impl Packing {
    /// `lake`'s. A Snappy chunk, which every engine reads, stays as it is where packing it again costs more than the bytes it saves:
    ///
    /// - on a page, whose only loop a load holds. TPC-H SF1's Snappy files loaded in 4.8-5.4 s kept as they are and 8.2-9.6 s recompressed
    ///   in ZSTD, the queries the same either way, the page holding about 15% more memory after the load (12-20, ADR-081);
    /// - in a lake in this process's memory, whose files no bucket is asked for: 1.2 s and 3.1 CPU seconds, not 2.7 and 6.6, for the same
    ///   files on 4 cores, the queries the same, 398 MB held after the load, not 305 (ADR-127).
    ///
    /// A node's compressor is cheap, and its files go to buckets, which read fewer bytes faster: it packs them again.
    pub(crate) fn of(lake: &crate::store::Lake) -> Packing {
        Packing { to: crate::file_formats::parquet::codec(), snappy: crate::memory_lake::in_memory(&lake.url) || crate::machine::process().one_loop() }
    }

    /// Whether a chunk in `codec` is copied as it is.
    fn keeps(self, codec: Compression) -> bool { std::mem::discriminant(&codec) == std::mem::discriminant(&self.to) || (self.snappy && codec == Compression::SNAPPY) }

    /// About the bytes a chunk takes in a kept file: its own, or once recompressed, at most its uncompressed bytes (ZSTD at level 1
    /// squeezes more than Snappy or LZ4, and less than GZIP or Brotli: up to a third less than a high level of Brotli, so those are taken
    /// at twice their bytes; LZ4 a little less than Snappy, and much less than ZSTD, GZIP or Brotli).
    fn size(self, c: &ColumnChunkMetaData) -> u64 {
        let (packed, whole) = (c.compressed_size().max(0) as u64, c.uncompressed_size().max(0) as u64);
        if self.keeps(c.compression()) {
            return packed;
        }
        let grown = match (c.compression(), self.to) {
            (Compression::UNCOMPRESSED, _) | (Compression::SNAPPY | Compression::LZ4_RAW, Compression::ZSTD(_)) => packed,
            (Compression::SNAPPY | Compression::LZ4_RAW, _) => packed + packed / 8,
            _ => packed * 2,
        };
        if self.to == Compression::UNCOMPRESSED { whole } else { grown.min(whole + whole / 64 + 4096) }
    }
}

/// The row groups of one kept file, and the source's bytes they are: from the first chunk's first byte to the last
/// chunk's last byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cut {
    pub groups: Range<usize>,
    pub bytes: Range<u64>,
}

impl Cut {
    /// Its chunks, each a row group and a column, in the order they are written.
    pub(crate) fn chunks(&self, md: &ParquetMetaData) -> Vec<(usize, usize)> { self.groups.clone().flat_map(|g| (0..md.row_group(g).num_columns()).map(move |i| (g, i))).collect() }

    /// `piece`, the source's bytes of `bytes`, read at the source's own offsets.
    pub(crate) fn reader(&self, piece: Bytes) -> Arc<Piece> { Arc::new(Piece { from: self.bytes.start, bytes: piece }) }
}

/// One kept file: its bytes, its footer (ours, not the source's), and its rows.
#[derive(Debug)]
pub(crate) struct Kept {
    pub bytes: Bytes,
    pub footer: ParquetMetaData,
    pub rows: u64,
}

/// The room a file keeps for its footer and page indexes, out of `file` bytes.
fn room(file: usize) -> usize { file / 64 + (64 << 10) }

/// The cuts a file's row groups make, or why the file isn't kept. The table's columns are `table`: stored names and
/// types, as `answer::schema` gives them.
pub(crate) fn plan(md: &ParquetMetaData, table: &Schema, limits: &Limits, packing: Packing) -> Result<Vec<Cut>, String> {
    if md.num_row_groups() == 0 {
        return Err("it has no row groups".into());
    }
    if md.file_metadata().num_rows() == 0 {
        return Err("it has no rows".into());
    }
    let descr = md.file_metadata().schema_descr();
    let fields = descr.root_schema().get_fields();
    let names: Vec<&str> = fields.iter().map(|f| f.name()).collect();
    let wanted: Vec<&str> = table.fields().iter().map(|f| f.name().as_str()).collect();
    if names != wanted {
        return Err(format!("its columns ({}) aren't the table's ({}), by name and in order", names.join(", "), wanted.join(", ")));
    }
    if fields.is_empty() {
        return Err("it has no columns".into());
    }
    if let Some(f) = fields.iter().find(|f| !f.is_primitive()) {
        return Err(format!("column {} is nested (a list, struct or map), which isn't kept yet", f.name()));
    }
    let arrow = parquet_to_arrow_schema(descr, None).map_err(|e| format!("its schema doesn't read: {e}"))?;
    for (i, f) in fields.iter().enumerate() {
        if descr.column(i).physical_type() == Physical::INT96 {
            return Err(format!("column {} is INT96, which the table's types don't hold", f.name()));
        }
        let (got, want) = (arrow.field(i).data_type(), table.field(i).data_type());
        if !same(got, want) {
            return Err(format!("column {} is {got} in the file and {want} in the table", f.name()));
        }
        if matches!(descr.column(i).physical_type(), Physical::FIXED_LEN_BYTE_ARRAY | Physical::BYTE_ARRAY) && matches!(want, DataType::Decimal128(p, _) if *p <= 18) {
            return Err(format!("column {} is a decimal the file holds as bytes, which reads slower than the integers a written file holds", f.name()));
        }
    }
    let to = packing.to;
    let budget = limits.file.saturating_sub(room(limits.file)) as u64;
    let mut spans = Vec::with_capacity(md.num_row_groups());
    for (g, rg) in md.row_groups().iter().enumerate() {
        if rg.total_byte_size() as u64 > limits.group as u64 {
            return Err(format!("row group {g} is {} bytes uncompressed, over the {} a row group may be", rg.total_byte_size(), limits.group));
        }
        let (mut lo, mut hi, mut size) = (u64::MAX, 0u64, 0u64);
        for (c, chunk) in rg.columns().iter().enumerate() {
            let name = fields[c].name();
            let codec = chunk.compression();
            if !matches!(codec, Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::GZIP(_) | Compression::BROTLI(_) | Compression::ZSTD(_) | Compression::LZ4_RAW) {
                return Err(format!("column {name} in row group {g} is {codec:?}, a codec that isn't kept"));
            }
            if !packing.keeps(codec) && !squeezes(to) {
                return Err(format!("column {name} in row group {g} is {codec:?}, and kept files are {to:?}, which a page isn't recompressed into here"));
            }
            let (a, b) = chunk_bytes(chunk).map_err(|why| format!("column {name} in row group {g} {why}"))?;
            (lo, hi, size) = (lo.min(a), hi.max(b), size + packing.size(chunk));
        }
        if size > budget {
            return Err(format!("row group {g} comes to about {size} bytes, more than a kept file holds ({budget})"));
        }
        spans.push((lo, hi, size));
    }
    let mut cuts = Vec::new();
    let mut g = 0;
    while g < spans.len() {
        let first = g;
        let (mut lo, mut hi, mut size) = spans[g];
        g += 1;
        while g < spans.len() && size + spans[g].2 <= budget {
            (lo, hi, size) = (lo.min(spans[g].0), hi.max(spans[g].1), size + spans[g].2);
            g += 1;
        }
        cuts.push(Cut { groups: first..g, bytes: lo..hi });
    }
    Ok(cuts)
}

/// Whether a page is recompressed into `to` here (`squeeze`): ZSTD (ours by default), LZ4_RAW or none. A kept file in
/// another codec (`PONDRA_CODEC=snappy`) takes only chunks already in it.
fn squeezes(to: Compression) -> bool { matches!(to, Compression::ZSTD(_) | Compression::LZ4_RAW | Compression::UNCOMPRESSED) }

/// A chunk's bytes in the source, or why they can't be copied as they are: a chunk in another file, or whose first
/// page isn't where its offsets say (old writers', which `append_column` would copy from the wrong place).
fn chunk_bytes(c: &ColumnChunkMetaData) -> std::result::Result<(u64, u64), String> {
    if c.file_path().is_some() {
        return Err("is in another file".into());
    }
    let start = c.dictionary_page_offset().unwrap_or(c.data_page_offset());
    if start < 4 || c.data_page_offset() < 4 || c.compressed_size() < 0 || c.dictionary_page_offset().is_some_and(|d| d >= c.data_page_offset()) {
        return Err(format!("starts at offset {start}, not where its pages are"));
    }
    Ok((start as u64, start as u64 + c.compressed_size() as u64))
}

/// The system columns a written file of a bulk INSERT carries (`sys::stamp_new`), for one cut's rows: ids from `first`
/// on, and the commit number and time (µs) the writer reserved. With them a kept file is a plain file, read as a written
/// one is (no lineage: `hot::plain_file`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sys {
    pub first: i64,
    pub version: i64,
    pub at_us: i64,
}

/// Whether a kept file has a page index: its source has one, and rows can be counted as levels, which a leaf with repetition doesn't
/// have a row each of (a file with such a leaf keeps none, as a file written without one).
fn indexed(md: &ParquetMetaData) -> bool {
    let descr = md.file_metadata().schema_descr();
    md.offset_index().is_some() && (0..descr.num_columns()).all(|i| descr.column(i).max_rep_level() == 0)
}

/// A chunk packed again and where its pages are (`squeeze`), or None: it stays as the source packed it.
pub(crate) type Packed = Option<(Bytes, Moved)>;

/// Chunk `i` of row group `g`, of the cut that `reader` reads, packed again unless `packing` keeps it.
pub(crate) fn pack(md: &ParquetMetaData, (g, i): (usize, usize), reader: &Arc<Piece>, packing: Packing) -> Result<Packed> {
    let chunk = md.row_group(g).column(i);
    if packing.keeps(chunk.compression()) { Ok(None) } else { squeeze(md, g, i, chunk, reader.clone(), packing, indexed(md)).map(Some) }
}

/// Writes one cut as one file of ours: its row groups' chunks copied as they are, under our schema (the table's names,
/// types as the source's, field ids 1..n), then, with `sys`, the four system columns encoded as `file_formats::parquet::writer` encodes
/// them. `piece` is the source's bytes of `cut.bytes`, `packed` its chunks from `pack` where the caller packed them, a row group's
/// after another's; else each is packed as it is written. Err if a chunk doesn't start with a page (encrypted, or a bad
/// cut), or if the file comes out over what `plan` leaves room for.
pub(crate) fn copy(md: &ParquetMetaData, table: &Schema, cut: &Cut, piece: Bytes, sys: Option<Sys>, packing: Packing, packed: Option<Vec<Packed>>) -> Result<Kept> {
    let descr = md.file_metadata().schema_descr();
    let fields = descr.root_schema().get_fields();
    ensure!(table.fields().len() == fields.len(), "the table has {} columns, the file {}", table.fields().len(), fields.len());
    let len = piece.len();
    ensure!(len as u64 == cut.bytes.end - cut.bytes.start, "the piece is {len} bytes, the cut {}", cut.bytes.end - cut.bytes.start);
    let mut ours: Vec<TypePtr> = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter().enumerate() {
        let info = f.get_basic_info();
        let field = Node::primitive_type_builder(table.field(i).name(), f.get_physical_type())
            .with_repetition(info.repetition())
            .with_logical_type(info.logical_type_ref().cloned())
            .with_converted_type(info.converted_type())
            .with_length(descr.column(i).type_length())
            .with_precision(f.get_precision())
            .with_scale(f.get_scale())
            .with_id(Some(i as i32 + 1))
            .build()?;
        ours.push(Arc::new(field));
    }
    let to = packing.to;
    let mut props = WriterProperties::builder().set_compression(to);
    // A source's offset index says where each page starts, in bytes and in rows, and a reader skipping pages goes by it:
    // a page said to start 20 rows early is read 20 rows off its neighbours (11-06 audit M1). A chunk's pages written
    // again (`squeeze`) get an index of their own, each at the offset it's written at and starting at the rows the pages
    // before it hold; a chunk copied as it is keeps the source's only once each page is where it says (`as_indexed`).
    let indexed = indexed(md);
    if !indexed {
        // (a file's chunks all have an offset index or none do: a source with none, the system columns with none, and
        // ranges per chunk, not per page, which would ask for one)
        props = props.set_offset_index_disabled(true).set_statistics_enabled(EnabledStatistics::Chunk);
    }
    if sys.is_some() {
        // (as `file_formats::parquet::writer` writes them, with the ids `tier::field_ids` gives them)
        for (k, name) in NAMES.iter().enumerate() {
            let mut b = Node::primitive_type_builder(name, Physical::INT64).with_repetition(Repetition::OPTIONAL).with_id(Some(1_000_001 + k as i32));
            if *name == CREATED || *name == UPDATED {
                b = b.with_logical_type(Some(LogicalType::timestamp(true, TimeUnit::MICROS)));
            }
            ours.push(Arc::new(b.build()?));
            let path: ColumnPath = (*name).into();
            let encoding = match *name {
                ROW_ID => Encoding::DELTA_BINARY_PACKED,
                crate::text::VERSION => crate::file_formats::parquet::versions(sys.as_ref().map(|s| s.version)),
                _ => Encoding::PLAIN,
            };
            props = props.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, encoding);
        }
    }
    let root: TypePtr = Arc::new(Node::group_type_builder("schema").with_fields(ours).build()?);
    let our_descr = SchemaDescriptor::new(root.clone());
    let reader = cut.reader(piece);
    let mut packed = packed.map(Vec::into_iter);
    // (recompressed chunks: about `Packing::size`; the system columns: ids of a few bits each, versions and times one value a
    // column, squeezed by the codec)
    let size = (cut.groups.clone().flat_map(|g| md.row_group(g).columns().iter().map(|c| packing.size(c))).sum::<u64>() as usize).max(len);
    let all: usize = cut.groups.clone().map(|g| md.row_group(g).num_rows() as usize).sum();
    let sys_room = if sys.is_some() { all / 4 + (64 << 10) } else { 0 };
    let cap = size + size / 8 + room(size) + sys_room;
    let mut w = SerializedFileWriter::new(Vec::with_capacity(size + room(size) + sys_room), root, Arc::new(props.build()))?;
    let mut rows = 0u64;
    for g in cut.groups.clone() {
        let rg = md.row_group(g);
        let mut out = w.next_row_group()?;
        for (i, chunk) in rg.columns().iter().enumerate() {
            let packed = match &mut packed {
                Some(all) => all.next().context("a chunk not packed")?,
                None => pack(md, (g, i), &reader, packing)?,
            };
            match packed {
                Some((bytes, moved)) => out.append_column(&bytes, column_close(md, g, i, chunk, our_descr.column(i), Some(moved), indexed)?)?,
                None => {
                    if indexed {
                        as_indexed(md, g, i, chunk, reader.clone())?;
                    } else {
                        SerializedPageReader::new(reader.clone(), chunk, rg.num_rows() as usize, None)?.peek_next_page()?;
                    }
                    out.append_column(reader.as_ref(), column_close(md, g, i, chunk, our_descr.column(i), None, indexed)?)?
                }
            };
        }
        if let Some(s) = sys {
            let n = rg.num_rows() as usize;
            let (defs, from) = (vec![1i16; n], s.first + rows as i64);
            let columns: [Vec<i64>; 4] = [(from..from + n as i64).collect(), vec![s.version; n], vec![s.at_us; n], vec![s.at_us; n]];
            for values in columns {
                let mut c = out.next_column()?.context("a system column")?;
                c.typed::<Int64Type>().write_batch(&values, Some(&defs), None)?;
                c.close()?;
            }
        }
        rows += rg.num_rows() as u64;
        out.close()?;
    }
    let footer = w.finish()?;
    let bytes = std::mem::take(w.inner_mut());
    ensure!(bytes.len() <= cap, "the kept file is {} bytes, over the {cap} its {len} bytes leave room for", bytes.len());
    Ok(Kept { bytes: Bytes::from(fit(bytes)), footer, rows })
}

/// A file's bytes in an allocation of their own size. A buffer that grew past its first guess holds up to twice its
/// bytes, and a lake in memory keeps a file's `Bytes` as they come, allocation and all: a page's wasm32 memory, whose
/// 4 GB the pages it never touched count toward too. (TPC-H SF1's Snappy cuts come out 1.3 to 1.8 MB bigger in LZ4
/// with their system columns: past the old guess of their own size and 1 MB, so each buffer doubled.)
fn fit(mut bytes: Vec<u8>) -> Vec<u8> {
    if bytes.capacity() - bytes.len() > bytes.len() / 64 {
        bytes.shrink_to_fit();
    }
    bytes
}

/// Every cut of a whole file that `plan` allows, copied (tests, and a file already in memory). `Ok(Err(why))` when the
/// file isn't kept; `Err` only when a chunk can't be read (`copy`).
#[cfg(test)]
pub(crate) fn keep(file: Bytes, table: &Schema, limits: &Limits) -> Result<Result<Vec<Kept>, String>> {
    let packing = Packing { to: crate::file_formats::parquet::codec(), snappy: false };
    let md = match ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&file) {
        Ok(md) => md,
        Err(_) if file.ends_with(b"PARE") => return Ok(Err("its footer is encrypted, which this build doesn't read".into())),
        Err(e) => return Ok(Err(format!("its footer doesn't open: {e}"))),
    };
    let cuts = match plan(&md, table, limits, packing) {
        Ok(cuts) => cuts,
        Err(why) => return Ok(Err(why)),
    };
    let mut kept = Vec::with_capacity(cuts.len());
    for cut in &cuts {
        let k = copy(&md, table, cut, file.slice(cut.bytes.start as usize..cut.bytes.end as usize), None, packing, None)?;
        if k.bytes.len() > limits.file {
            return Ok(Err(format!("a kept file came out at {} bytes, over the {}", k.bytes.len(), limits.file)));
        }
        kept.push(k);
    }
    Ok(Ok(kept))
}

/// A chunk's pages as `squeeze` wrote them: their codec, sizes and offsets (from 0, in its own bytes) and offset index.
pub(crate) struct Moved {
    codec: Compression,
    compressed: i64,
    uncompressed: i64,
    data_page: i64,
    dictionary_page: Option<i64>,
    offset_index: Option<OffsetIndexMetaData>,
    /// Its pages' encodings, where some were changed.
    encodings: Option<EncodingMask>,
}

/// A page of plain numbers with them bit-packed (DELTA_BINARY_PACKED), where a column that begins with them is better held so: a
/// written file's rule (`packs_page`), asked of a chunk's first such page and kept for the others in `packs`. Any other page as it is.
/// The levels before the numbers say which rows are NULL, and stay.
fn packed(page: Page, column: &ColumnDescriptor, packs: &mut Option<bool>) -> Result<Page> {
    let (buf, levels) = match &page {
        Page::DataPage { buf, encoding: Encoding::PLAIN, def_level_encoding: Encoding::RLE, .. } if column.max_rep_level() == 0 => {
            let length = || Some(4 + u32::from_le_bytes(buf.get(..4)?.try_into().ok()?) as usize);
            (buf, if column.max_def_level() == 0 { Some(0) } else { length() })
        }
        Page::DataPageV2 { buf, encoding: Encoding::PLAIN, def_levels_byte_len, rep_levels_byte_len, .. } => (buf, Some((def_levels_byte_len + rep_levels_byte_len) as usize)),
        _ => return Ok(page),
    };
    let Some((levels, plain)) = levels.and_then(|n| buf.split_at_checked(n)).filter(|(_, plain)| !plain.is_empty()) else { return Ok(page) };
    let numbers = column.physical_type();
    if !*packs.get_or_insert_with(|| parquet::packs_page(plain, numbers)) {
        return Ok(page);
    }
    let new = match numbers {
        Physical::INT32 => bits::<Int32Type>(plain.chunks_exact(4).map(|v| i32::from_le_bytes(v.try_into().unwrap())).collect())?,
        _ => bits::<Int64Type>(plain.chunks_exact(8).map(|v| i64::from_le_bytes(v.try_into().unwrap())).collect())?,
    };
    if new.len() >= plain.len() {
        return Ok(page);
    }
    let new = Bytes::from([levels, &new].concat());
    Ok(match page {
        Page::DataPage { num_values, def_level_encoding, rep_level_encoding, statistics, .. } => {
            Page::DataPage { buf: new, num_values, encoding: Encoding::DELTA_BINARY_PACKED, def_level_encoding, rep_level_encoding, statistics }
        }
        Page::DataPageV2 { num_values, num_nulls, num_rows, def_levels_byte_len, rep_levels_byte_len, is_compressed, statistics, .. } => {
            Page::DataPageV2 { buf: new, num_values, encoding: Encoding::DELTA_BINARY_PACKED, num_nulls, num_rows, def_levels_byte_len, rep_levels_byte_len, is_compressed, statistics }
        }
        page => page,
    })
}

/// `numbers` as a page holds them bit-packed. (Parquet keeps its encoder to itself: a file of one column and one page is written, and the
/// page read back.)
fn bits<T: Number>(numbers: Vec<T::T>) -> Result<Bytes> {
    let column = Node::primitive_type_builder("numbers", T::get_physical_type()).with_repetition(Repetition::REQUIRED).build()?;
    let root = Node::group_type_builder("page").with_fields(vec![Arc::new(column)]).build()?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::DELTA_BINARY_PACKED)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_write_batch_size(numbers.len())
        .set_data_page_size_limit(usize::MAX)
        .set_data_page_row_count_limit(usize::MAX);
    let mut file = SerializedFileWriter::new(Vec::with_capacity(numbers.len() * 4), Arc::new(root), Arc::new(props.build()))?;
    let mut group = file.next_row_group()?;
    let mut column = group.next_column()?.context("a file's one column")?;
    column.typed::<T>().write_batch(&numbers, None, None)?;
    column.close()?;
    let group = group.close()?;
    let mut pages = SerializedPageReader::new(Arc::new(Bytes::from(file.into_inner()?)), group.column(0), numbers.len(), None)?;
    let page = pages.get_next_page()?.context("a column's one page")?;
    ensure!(page.num_values() as usize == numbers.len(), "a page of {} numbers, not {}", page.num_values(), numbers.len());
    Ok(page.buffer().clone())
}

/// One chunk's pages, decompressed and compressed again in the codec of `packing` (`squeezes`), each written as it was otherwise
/// (plain numbers aside: `packed`): its values, levels, encoding, NULL and row counts and statistics as the source has them. The chunk's bytes from
/// offset 0, and where its pages are in them; with `indexed`, an offset index of its pages at the new offsets, each
/// starting at the rows the pages before it hold (its leaf has no repetition: a level a row), not where the source's
/// says.
fn squeeze(md: &ParquetMetaData, g: usize, i: usize, src: &ColumnChunkMetaData, reader: Arc<Piece>, packing: Packing, indexed: bool) -> Result<(Bytes, Moved)> {
    let to = packing.to;
    // (one ZSTD context for the chunk's pages, as the Parquet writer keeps one a column)
    let mut zstd = match to {
        Compression::ZSTD(level) => Some(zstd::bulk::Compressor::new(level.compression_level())?),
        _ => None,
    };
    let mut pack = |raw: &[u8]| -> Result<Bytes> {
        Ok(match (to, zstd.as_mut()) {
            (Compression::UNCOMPRESSED, _) => Bytes::copy_from_slice(raw),
            (_, Some(z)) => Bytes::from(z.compress(raw).map_err(|e| anyhow::anyhow!("ZSTD: {e}"))?),
            _ => {
                let mut out = vec![0u8; lz4_flex::block::get_maximum_output_size(raw.len())];
                let n = lz4_flex::block::compress_into(raw, &mut out).map_err(|e| anyhow::anyhow!("LZ4: {e}"))?;
                out.truncate(n);
                Bytes::from(out)
            }
        })
    };
    let mut pages = SerializedPageReader::new(reader, src, md.row_group(g).num_rows() as usize, None)?;
    let mut sink = TrackedWrite::new(Vec::with_capacity(packing.size(src) as usize + (64 << 10)));
    let (mut specs, mut levels, mut packs, mut encodings) = (Vec::new(), Vec::new(), None, Vec::new());
    {
        let mut w = SerializedPageWriter::new(&mut sink);
        while let Some(page) = pages.get_next_page()? {
            let page = packed(page, md.file_metadata().schema_descr().column(i).as_ref(), &mut packs)?;
            encodings.push(page.encoding());
            let whole = page.buffer().len();
            if !matches!(page, Page::DictionaryPage { .. }) {
                levels.push(page.num_values() as i64);
            }
            let page = match page {
                Page::DictionaryPage { buf, num_values, encoding, is_sorted } => Page::DictionaryPage { buf: pack(&buf)?, num_values, encoding, is_sorted },
                Page::DataPage { buf, num_values, encoding, def_level_encoding, rep_level_encoding, statistics } => {
                    Page::DataPage { buf: pack(&buf)?, num_values, encoding, def_level_encoding, rep_level_encoding, statistics }
                }
                Page::DataPageV2 { buf, num_values, encoding, num_nulls, num_rows, def_levels_byte_len, rep_levels_byte_len, is_compressed: _, statistics } => {
                    // (a v2 page's levels are never compressed: only its values)
                    let levels = (def_levels_byte_len + rep_levels_byte_len) as usize;
                    ensure!(levels <= buf.len(), "a page's levels run past it");
                    let mut out = buf[..levels].to_vec();
                    out.extend_from_slice(&pack(&buf[levels..])?);
                    Page::DataPageV2 { buf: out.into(), num_values, encoding, num_nulls, num_rows, def_levels_byte_len, rep_levels_byte_len, is_compressed: to != Compression::UNCOMPRESSED, statistics }
                }
            };
            let dictionary = matches!(page, Page::DictionaryPage { .. });
            specs.push((dictionary, w.write_page(CompressedPage::new(page, whole))?));
        }
        w.close()?;
    }
    let bytes = Bytes::from(sink.into_inner()?);
    let data: Vec<_> = specs.iter().filter(|(d, _)| !d).map(|(_, s)| s).collect();
    let first = data.first().context("a chunk with no data page")?;
    let offset_index = match md.offset_index().and_then(|oi| oi.get(g)).and_then(|row| row.get(i)).filter(|_| indexed) {
        Some(was) => {
            ensure!(was.page_locations.len() == data.len(), "the offset index has {} pages, the chunk {}", was.page_locations.len(), data.len());
            let mut first = 0i64;
            let page_locations = data.iter().zip(&levels).map(|(s, n)| {
                let p = PageLocation { offset: s.offset as i64, compressed_page_size: s.bytes_written as i32, first_row_index: first };
                first += n;
                p
            });
            let page_locations = page_locations.collect();
            let rows = md.row_group(g).num_rows();
            ensure!(first == rows, "the pages of column {i} in row group {g} hold {first} rows, the row group {rows}");
            Some(OffsetIndexMetaData { page_locations, unencoded_byte_array_data_bytes: was.unencoded_byte_array_data_bytes.clone() })
        }
        None => None,
    };
    let moved = Moved {
        codec: to,
        compressed: bytes.len() as i64,
        uncompressed: specs.iter().map(|(_, s)| s.uncompressed_size as i64).sum(),
        data_page: first.offset as i64,
        dictionary_page: specs.first().filter(|(d, _)| *d).map(|(_, s)| s.offset as i64),
        offset_index,
        // (and the levels', which the source's say)
        encodings: (packs == Some(true)).then(|| EncodingMask::new_from_encodings(src.encodings().filter(|e| *e == Encoding::RLE).chain(encodings).collect::<Vec<_>>().iter())),
    };
    Ok((bytes, moved))
}

/// Whether a chunk copied as it is has its pages where the source's offset index says: each page at the byte and of the
/// size it says, and starting at the rows the pages before it hold (a leaf with no repetition has a row a level). Err
/// when one isn't, and the load is written as today (`keep_load`). Only the pages' headers are read: a reader going
/// through a chunk in order starts a read at each page's header (`Noted`), and skips its values.
fn as_indexed(md: &ParquetMetaData, g: usize, i: usize, src: &ColumnChunkMetaData, reader: Arc<Piece>) -> Result<()> {
    let rows = md.row_group(g).num_rows();
    let says = &md.offset_index().and_then(|oi| oi.get(g)).and_then(|row| row.get(i)).context("no offset index")?.page_locations;
    let noted = Arc::new(Noted { piece: reader, starts: Default::default() });
    let mut pages = SerializedPageReader::new(noted.clone(), src, rows as usize, None)?;
    let mut found = vec![]; // (each page's first byte, and its rows: None for a dictionary page)
    while let Some(page) = pages.peek_next_page()? {
        let at = noted.starts.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last().copied().context("a page read from nowhere")?;
        found.push((at, if page.is_dict { None } else { Some(page.num_rows.or(page.num_levels).context("a data page with no count")?) }));
        pages.skip_next_page()?;
    }
    let (start, len) = src.byte_range();
    let ends = found.iter().skip(1).map(|p| p.0).chain([start + len]);
    let (mut k, mut first) = (0, 0i64);
    for (&(at, n), end) in found.iter().zip(ends) {
        let Some(n) = n else { continue };
        let p = says.get(k).with_context(|| format!("column {i} in row group {g} has more pages than its offset index says ({})", says.len()))?;
        let size = end.saturating_sub(at) as i64;
        ensure!(
            (p.offset, p.compressed_page_size as i64, p.first_row_index) == (at as i64, size, first),
            "column {i} in row group {g}: its page {k} isn't where its offset index says: byte {at}, {size} bytes, from row {first}; it says byte {}, {} bytes, from row {}",
            p.offset,
            p.compressed_page_size,
            p.first_row_index
        );
        (first, k) = (first + n as i64, k + 1);
    }
    ensure!(k == says.len(), "column {i} in row group {g} has {k} pages, its offset index {}", says.len());
    ensure!(first == rows, "the pages of column {i} in row group {g} hold {first} rows, the row group {rows}");
    Ok(())
}

/// A piece that notes where each read of it starts: `as_indexed`'s reader starts one at each page's header.
struct Noted {
    piece: Arc<Piece>,
    starts: std::sync::Mutex<Vec<u64>>,
}

impl Length for Noted {
    fn len(&self) -> u64 { self.piece.len() }
}

impl ChunkReader for Noted {
    type T = <Piece as ChunkReader>::T;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        self.starts.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(start);
        self.piece.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<Bytes> { self.piece.get_bytes(start, length) }
}

/// The close result of a source chunk: its metadata under our descriptor, its statistics only where they are trusted
/// (`trusted`), else their NULL count alone; with `indexed`, its offset index (`squeeze`'s, else the source's, which
/// `as_indexed` checked) and its column index where its statistics are trusted. `moved`: its pages as `squeeze` wrote
/// them, else where the source has them.
fn column_close(md: &ParquetMetaData, g: usize, i: usize, src: &ColumnChunkMetaData, ours: ColumnDescPtr, moved: Option<Moved>, indexed: bool) -> Result<ColumnCloseResult> {
    let (stats, column_index) = match src.statistics() {
        Some(s) if trusted(md, i, s) => (Some(s.clone()), md.column_index().and_then(|ci| ci.get(g)).and_then(|row| row.get(i)).filter(|_| indexed).cloned()),
        Some(s) => (nulls_only(s), None),
        None => (None, None),
    };
    let changed = moved.as_ref().and_then(|m| m.encodings);
    let mut b = ColumnChunkMetaData::builder(ours).set_encodings_mask(changed.unwrap_or(*src.encodings_mask())).set_num_values(src.num_values());
    let (offset_index, total) = match moved {
        Some(m) => {
            b = b.set_compression(m.codec).set_total_compressed_size(m.compressed).set_total_uncompressed_size(m.uncompressed).set_data_page_offset(m.data_page).set_dictionary_page_offset(m.dictionary_page);
            (m.offset_index, m.compressed as u64)
        }
        None => {
            b = b.set_compression_codec(src.compression_codec()).set_total_compressed_size(src.compressed_size()).set_total_uncompressed_size(src.uncompressed_size()).set_data_page_offset(src.data_page_offset()).set_dictionary_page_offset(src.dictionary_page_offset());
            (md.offset_index().and_then(|oi| oi.get(g)).and_then(|row| row.get(i)).filter(|_| indexed).cloned(), src.compressed_size() as u64)
        }
    };
    b = b
        .set_unencoded_byte_array_data_bytes(src.unencoded_byte_array_data_bytes())
        .set_repetition_level_histogram(src.repetition_level_histogram().cloned())
        .set_definition_level_histogram(src.definition_level_histogram().cloned());
    if let Some(s) = stats {
        b = b.set_statistics(s);
    }
    if changed.is_some() {
        // (the source counts its pages by the encodings it gave them)
    } else if let Some(p) = src.page_encoding_stats() {
        b = b.set_page_encoding_stats(p.clone());
    } else if let Some(m) = src.page_encoding_stats_mask() {
        b = b.set_page_encoding_stats_mask(*m);
    }
    Ok(ColumnCloseResult {
        bytes_written: total,
        rows_written: md.row_group(g).num_rows() as u64,
        metadata: b.build()?,
        bloom_filter: None,
        column_index,
        offset_index,
    })
}

/// Whether a column's min and max may be kept. Our footer says every column is TYPE_DEFINED_ORDER, so a pair the
/// source doesn't order by its type (no column order, or an undefined sort order) or that is only in the deprecated
/// `min` and `max` fields (signed bytes, wrong for unsigned values) would be read as trusted.
fn trusted(md: &ParquetMetaData, i: usize, s: &Statistics) -> bool {
    let ordered = matches!(md.file_metadata().column_order(i), ColumnOrder::TYPE_DEFINED_ORDER(order) if !matches!(order, SortOrder::UNDEFINED));
    ordered && !s.is_min_max_deprecated()
}

/// The NULL count of a column's statistics, as statistics of its type with no min and max.
fn nulls_only(s: &Statistics) -> Option<Statistics> {
    let n = s.null_count_opt()?;
    Some(match s {
        Statistics::Boolean(_) => Statistics::boolean(None, None, None, Some(n), false),
        Statistics::Int32(_) => Statistics::int32(None, None, None, Some(n), false),
        Statistics::Int64(_) => Statistics::int64(None, None, None, Some(n), false),
        Statistics::Int96(_) => Statistics::int96(None, None, None, Some(n), false),
        Statistics::Float(_) => Statistics::float(None, None, None, Some(n), false),
        Statistics::Double(_) => Statistics::double(None, None, None, Some(n), false),
        Statistics::ByteArray(_) => Statistics::byte_array(None, None, None, Some(n), false),
        Statistics::FixedLenByteArray(_) => Statistics::fixed_len_byte_array(None, None, None, Some(n), false),
    })
}

/// A cut's source bytes, read at the source's own offsets: `append_column` reads each chunk where the source has it.
pub(crate) struct Piece {
    from: u64,
    bytes: Bytes,
}

impl Piece {
    fn at(&self, start: u64) -> datafusion::parquet::errors::Result<usize> {
        start
            .checked_sub(self.from)
            .filter(|&a| a <= self.bytes.len() as u64)
            .map(|a| a as usize)
            .ok_or_else(|| ParquetError::General(format!("offset {start} isn't in the piece, which starts at {}", self.from)))
    }
}

impl Length for Piece {
    fn len(&self) -> u64 { self.from + self.bytes.len() as u64 }
}

impl ChunkReader for Piece {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        Ok(self.bytes.slice(self.at(start)?..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<Bytes> {
        let at = self.at(start)?;
        if at + length > self.bytes.len() {
            return Err(ParquetError::General(format!("{length} bytes at offset {start} run past the piece")));
        }
        Ok(self.bytes.slice(at..at + length))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tier;
    use datafusion::arrow::array::{ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array, ListArray, StringArray, StringViewArray, TimestampNanosecondArray};
    use datafusion::arrow::compute::{cast, concat_batches};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, TimeUnit};
    use datafusion::arrow::record_batch::{RecordBatch, RecordBatchReader};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::basic::Repetition;
    use datafusion::parquet::data_type::{Int96, Int96Type};
    use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterVersion};
    use std::collections::HashMap;

    const BIG: Limits = Limits { file: 1 << 30, group: 1 << 30 };

    /// A node's, for its files in a bucket or a folder.
    fn packing() -> Packing { Packing { to: crate::file_formats::parquet::codec(), snappy: false } }

    fn limits() -> Limits { Limits { file: tier::FILE_BYTES, group: crate::file_formats::parquet::ROW_GROUP_BYTES } }

    /// The file's rows, read with no schema hint, as one batch; Utf8View as Utf8, so a source that carries Arrow's
    /// schema and a kept file that doesn't compare equal.
    fn rows(file: &Bytes) -> RecordBatch {
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap().build().unwrap();
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
        let batch = concat_batches(&schema, &batches).unwrap();
        let fields: Vec<Field> = batch.schema().fields().iter().map(|f| f.as_ref().clone().with_data_type(match f.data_type() {
            DataType::Utf8View => DataType::Utf8,
            t => t.clone(),
        })).collect();
        let columns: Vec<ArrayRef> = batch.columns().iter().zip(&fields).map(|(c, f)| cast(c, f.data_type()).unwrap()).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    fn assert_same_rows(kept: &Bytes, source: &Bytes) {
        let (a, b) = (rows(kept), rows(source));
        assert_eq!(a.num_rows(), b.num_rows(), "rows");
        for (i, (x, y)) in a.schema().fields().iter().zip(b.schema().fields()).enumerate() {
            assert_eq!((x.name(), x.data_type()), (y.name(), y.data_type()), "column {i}");
            assert_eq!(a.column(i).to_data(), b.column(i).to_data(), "column {}", x.name());
        }
    }

    /// What every kept file keeps: within `limits.file`, no Arrow schema, our field ids 1..n, no sorting columns.
    fn check_kept(k: &Kept, limits: &Limits) {
        assert!(k.bytes.len() <= limits.file, "{} bytes over {}", k.bytes.len(), limits.file);
        let file = k.footer.file_metadata();
        assert!(file.key_value_metadata().is_none_or(|kv| kv.iter().all(|e| e.key != "ARROW:schema")), "an ARROW:schema key");
        let ids: Vec<i32> = file.schema_descr().root_schema().get_fields().iter().map(|f| f.get_basic_info().id()).collect();
        assert_eq!(ids, (1..=ids.len() as i32).collect::<Vec<_>>());
        assert!(k.footer.row_groups().iter().all(|rg| rg.sorting_columns().is_none()), "sorting columns");
    }

    fn footer_of(file: &Bytes) -> ParquetMetaData {
        ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(file).unwrap()
    }

    /// Our own writer's file: three row groups (flushed batch by batch), with ints, strings, a date, a decimal, a
    /// double and NULLs.
    #[test]
    fn our_own_file_is_kept_and_reads_the_same() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("d", DataType::Date32, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("f", DataType::Float64, true),
        ]));
        let batch = |from: i64| {
            let n = from..from + 1000;
            RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from_iter(n.clone().map(|v| (v % 7 != 3).then_some(v)))),
                Arc::new(StringArray::from_iter(n.clone().map(|v| (v % 5 != 0).then(|| format!("s{v}"))))),
                Arc::new(Date32Array::from_iter(n.clone().map(|v| Some(v as i32)))),
                Arc::new(Decimal128Array::from_iter(n.clone().map(|v| Some(v as i128 * 3 - 900))).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(Float64Array::from_iter(n.map(|v| (v % 11 != 0).then_some(v as f64 * 0.5)))),
            ]).unwrap()
        };
        let mut w = crate::file_formats::parquet::writer(schema.clone(), &[], &[]).unwrap();
        for from in [0, 1000, 2000] {
            w.write(&batch(from)).unwrap();
            w.flush().unwrap();
        }
        let file = Bytes::from(w.into_inner().unwrap());
        let source = footer_of(&file);
        assert_eq!(source.num_row_groups(), 3);

        let kept = keep(file.clone(), &schema, &limits()).unwrap().unwrap();
        assert_eq!(kept.len(), 1);
        check_kept(&kept[0], &limits());
        assert_eq!(kept[0].rows, 3000);
        assert_eq!(kept[0].footer.num_row_groups(), 3);
        assert_same_rows(&kept[0].bytes, &file);
        for g in 0..3 {
            for c in 0..5 {
                let (a, b) = (source.row_group(g).column(c).statistics().unwrap(), kept[0].footer.row_group(g).column(c).statistics().unwrap());
                assert_eq!((a.min_bytes_opt(), a.max_bytes_opt(), a.null_count_opt()), (b.min_bytes_opt(), b.max_bytes_opt(), b.null_count_opt()), "row group {g} column {c}");
            }
        }
    }

    /// Another writer's plain numbers come out bit-packed where a written file's would be: keys in order, prices, times and wide
    /// numbers, with NULLs and without, in both kinds of pages, alone or after a dictionary that was given up. A few values drawn again
    /// and again, hashes and doubles stay as they are. The rows are the same, read whole or a stretch here and there by the page index,
    /// and a chunk that stays has the encodings its source had.
    #[test]
    fn another_writers_plain_numbers_are_packed() {
        use datafusion::arrow::array::{Int32Array, TimestampMicrosecondArray};
        use datafusion::parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
        const ROWS: i64 = 50_000;
        let hash = |v: i64| { let h = (v as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15); (h ^ h >> 31).wrapping_mul(0xBF58_476D_1CE4_E5B9) as i64 };
        let drawn = |v: i64, of: u64| ((hash(v) as u64 >> 20) % of) as i64;
        let long = |f: &dyn Fn(i64) -> Option<i64>| Arc::new(Int64Array::from_iter((0..ROWS).map(f))) as ArrayRef;
        let columns: Vec<(&str, bool, ArrayRef)> = vec![
            ("key", true, long(&|v| Some(v * 4 - 77))),
            ("some", true, long(&|v| (v % 5 != 0).then_some(v))),
            ("price", true, Arc::new(Decimal128Array::from_iter((0..ROWS).map(|v| (v % 9 != 0).then_some(drawn(v, 10_000_000) as i128 - 900))).with_precision_and_scale(15, 2).unwrap())),
            ("at", true, Arc::new(TimestampMicrosecondArray::from_iter_values((0..ROWS).map(|v| 1_700_000_000_000_000 + v * 1000 + drawn(v, 5000))))),
            ("wide", true, Arc::new(Int32Array::from_iter_values((0..ROWS).map(|v| drawn(v, 5_000_000) as i32 - 9)))),
            ("few", false, long(&|v| Some(drawn(v, 20)))),
            ("none", false, long(&|_| None)),
            ("hash", false, long(&|v| Some(hash(v)))),
            ("real", false, Arc::new(Float64Array::from_iter_values((0..ROWS).map(|v| v as f64)))),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(columns.iter().map(|(name, _, a)| (*name, a.clone(), a.null_count() > 0))).unwrap();
        for (version, dictionary) in [(WriterVersion::PARQUET_1_0, false), (WriterVersion::PARQUET_1_0, true), (WriterVersion::PARQUET_2_0, false)] {
            let props = WriterProperties::builder().set_compression(Compression::SNAPPY).set_writer_version(version).set_encoding(Encoding::PLAIN)
                .set_dictionary_enabled(dictionary).set_dictionary_page_size_limit(20_000).set_data_page_row_count_limit(7000).set_write_batch_size(500)
                .set_max_row_group_row_count(Some(30_000)).build();
            let mut w = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
            w.write(&batch).unwrap();
            let file = Bytes::from(w.into_inner().unwrap());
            let (source, kept) = (footer_of(&file), keep(file.clone(), &batch.schema(), &BIG).unwrap().unwrap().remove(0));
            assert_same_rows(&kept.bytes, &file);
            let ours = footer_of(&kept.bytes);
            for (i, (name, packs, _)) in columns.iter().enumerate() {
                for g in 0..2 {
                    let (was, now) = (source.row_group(g).column(i), ours.row_group(g).column(i));
                    let encodings = |c: &ColumnChunkMetaData| c.encodings().collect::<Vec<_>>();
                    assert_eq!(encodings(now).contains(&Encoding::DELTA_BINARY_PACKED), *packs, "{name}, {version:?}, dictionary {dictionary}: {:?}", encodings(now));
                    assert!(*packs || encodings(was) == encodings(now), "{name}: {:?}, not {:?}", encodings(now), encodings(was));
                    assert!(!packs || now.uncompressed_size() < was.uncompressed_size() * 9 / 10, "{name}: {} bytes of {}", now.uncompressed_size(), was.uncompressed_size());
                    let rows = |md: &ParquetMetaData| md.offset_index().unwrap()[g][i].page_locations.iter().map(|p| p.first_row_index).collect::<Vec<_>>();
                    assert_eq!(rows(&ours), rows(&source), "{name}'s pages");
                }
            }
            let stretches = |file: &Bytes| {
                let some = RowSelection::from(vec![RowSelector::skip(9_100), RowSelector::select(50), RowSelector::skip(12_000), RowSelector::select(9_000), RowSelector::skip(15_000), RowSelector::select(4_850)]);
                let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required).with_skip_arrow_metadata(true);
                let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file.clone(), options).unwrap().with_row_selection(some).build().unwrap();
                let schema = reader.schema();
                concat_batches(&schema, &reader.map(|b| b.unwrap()).collect::<Vec<_>>()).unwrap()
            };
            let (now, was) = (stretches(&kept.bytes), stretches(&file));
            assert_eq!(now.num_rows(), 13_900);
            assert_eq!(now.columns(), was.columns());
        }
    }

    /// With `sys`, a kept file carries its rows' system columns as a written file of a bulk INSERT does
    /// (`sys::stamp_new`, `file_formats::parquet::writer`): ids counting up from `first` across its row groups, the commit number and time,
    /// the same types, field ids and encodings. The table's own columns are copied as they are.
    #[test]
    fn a_kept_file_carries_its_rows_system_columns() {
        use crate::text::VERSION;
        use datafusion::arrow::array::AsArray;
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let batch = |from: i64| RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter_values(from..from + 1000)) as ArrayRef,
            Arc::new(StringArray::from_iter((from..from + 1000).map(|v| Some(format!("s{}", v % 13))))),
        ]).unwrap();
        let mut w = crate::file_formats::parquet::writer(schema.clone(), &[], &[]).unwrap();
        for from in [0, 1000, 2000] {
            w.write(&batch(from)).unwrap();
            w.flush().unwrap();
        }
        let file = Bytes::from(w.into_inner().unwrap());
        let md = footer_of(&file);
        let cuts = plan(&md, &schema, &limits(), packing()).unwrap();
        assert_eq!(cuts.len(), 1);
        let reserved = crate::log::Reserved { version: 41, ms: 1_700_000_000_123, block: 5 };
        let sys = Sys { first: (5 << 32) + 7, version: 41, at_us: 1_700_000_000_123_000 };
        let k = copy(&md, &schema, &cuts[0], file.slice(cuts[0].bytes.start as usize..cuts[0].bytes.end as usize), Some(sys), packing(), None).unwrap();
        assert_eq!(k.rows, 3000);
        let ids: Vec<i32> = k.footer.file_metadata().schema_descr().root_schema().get_fields().iter().map(|f| f.get_basic_info().id()).collect();
        assert_eq!(ids, vec![1, 2, 1_000_001, 1_000_002, 1_000_003, 1_000_004]);

        // What a written file of the same rows, stamped, reads as.
        let stamped: Vec<RecordBatch> = [0i64, 1000, 2000].iter().map(|&from| crate::row_stamps::stamp_new(&batch(from), sys.first + from, reserved).unwrap()).collect();
        let mut w = crate::file_formats::parquet::writer(stamped[0].schema(), &[], &[]).unwrap();
        for b in &stamped {
            w.write(b).unwrap();
        }
        let written = Bytes::from(w.into_inner().unwrap());
        assert_same_rows(&k.bytes, &written);
        let got = rows(&k.bytes);
        let ids = got.column_by_name(ROW_ID).unwrap().as_primitive::<Int64Type>();
        assert_eq!((ids.value(0), ids.value(2999)), (sys.first, sys.first + 2999));
        assert_eq!(got.column_by_name(VERSION).unwrap().as_primitive::<Int64Type>().value(1500), 41);
        // The system columns' chunks encoded as the writer's: no dictionary, row ids as deltas.
        for rg in k.footer.row_groups() {
            let encodings = |c: usize| rg.column(c).encodings().collect::<Vec<_>>();
            assert!(encodings(2).contains(&Encoding::DELTA_BINARY_PACKED), "{:?}", encodings(2));
            for c in 2..6 {
                assert!(!encodings(c).contains(&Encoding::RLE_DICTIONARY), "column {c}: {:?}", encodings(c));
                assert!(rg.column(c).statistics().is_some_and(|s| s.min_bytes_opt().is_some()), "column {c}'s range");
            }
        }
    }

    #[test]
    fn a_kept_file_holds_no_more_memory_than_its_bytes() {
        // (a buffer that grew past its guess: twice its bytes, until `fit`)
        let mut grown = Vec::with_capacity(1000);
        grown.extend(std::iter::repeat_n(7u8, 1001));
        assert!(grown.capacity() >= 2000);
        let fitted = fit(grown);
        assert_eq!((fitted.len(), fitted.capacity()), (1001, 1001));
        // (a little slack is left alone: no copy for it)
        let mut close = Vec::with_capacity(1010);
        close.extend(std::iter::repeat_n(7u8, 1000));
        assert_eq!(fit(close).capacity(), 1010);
    }

    /// A source with no offset index (pyarrow's default): its kept file has none either, the system columns' included
    /// (a file's chunks all have one or none do), and reads with them.
    #[test]
    fn a_file_with_no_offset_index_takes_system_columns_with_none() {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)]));
        let props = WriterProperties::builder().set_offset_index_disabled(true).set_statistics_enabled(EnabledStatistics::Chunk).build();
        let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        for from in [0i64, 500] {
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from..from + 500))]).unwrap()).unwrap();
            w.flush().unwrap();
        }
        let file = Bytes::from(w.into_inner().unwrap());
        let md = footer_of(&file);
        assert!(md.offset_index().is_none(), "the source has no offset index");
        let cuts = plan(&md, &schema, &limits(), packing()).unwrap();
        let sys = Sys { first: 1 << 32, version: 3, at_us: 9 };
        let k = copy(&md, &schema, &cuts[0], file.slice(cuts[0].bytes.start as usize..cuts[0].bytes.end as usize), Some(sys), packing(), None).unwrap();
        assert_eq!((k.rows, k.footer.num_row_groups()), (1000, 2));
        assert!(footer_of(&k.bytes).offset_index().is_none());
        let got = rows(&k.bytes);
        assert_eq!(got.num_columns(), 5);
        assert_eq!(got.column(0).to_data(), rows(&file).column(0).to_data());
        assert!(k.footer.row_groups().iter().all(|rg| (1..5).all(|c| rg.column(c).statistics().is_some_and(|s| s.min_bytes_opt().is_some()))), "the system columns' ranges");
    }

    /// Another writer's file: parquet-rs's ArrowWriter with SNAPPY, dictionary pages, data page v2, page indexes, an
    /// ARROW:schema with Utf8View, and field ids 7, 3, 9 (kept as 1, 2, 3).
    #[test]
    fn another_writers_file_is_kept_with_our_field_ids() {
        let with_id = |name: &str, t: DataType, id: &str| Field::new(name, t, true).with_metadata(HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]));
        let schema = Arc::new(Schema::new(vec![with_id("a", DataType::Int64, "7"), with_id("b", DataType::Utf8View, "3"), with_id("c", DataType::Float64, "9")]));
        let batch = |from: i64| {
            let n = from..from + 900;
            RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from_iter(n.clone().map(|v| (v % 13 != 0).then_some(v % 40)))),
                Arc::new(StringViewArray::from_iter(n.clone().map(|v| (v % 9 != 0).then(|| format!("word{}", v % 25))))),
                Arc::new(Float64Array::from_iter(n.map(|v| Some(v as f64 / 4.0)))),
            ]).unwrap()
        };
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(true)
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        for from in [0, 900, 1800] {
            w.write(&batch(from)).unwrap();
            w.flush().unwrap();
        }
        let file = Bytes::from(w.into_inner().unwrap());

        let source = footer_of(&file);
        let chunk = source.row_group(0).column(1);
        assert!(matches!(chunk.compression(), Compression::SNAPPY));
        assert!(chunk.dictionary_page_offset().is_some(), "a dictionary page");
        assert!(source.column_index().is_some(), "page indexes");
        assert!(source.file_metadata().key_value_metadata().is_some_and(|kv| kv.iter().any(|e| e.key == "ARROW:schema")));

        let kept = keep(file.clone(), &schema, &limits()).unwrap().unwrap();
        assert_eq!(kept.len(), 1);
        check_kept(&kept[0], &limits());
        assert_eq!(kept[0].rows, 2700);
        assert_same_rows(&kept[0].bytes, &file);
    }

    /// pyarrow's files. Its decimals are bytes (FIXED_LEN_BYTE_ARRAY), which read slower than the integers a written file
    /// holds: not kept. Without them, one in Snappy with dictionary pages, v1 pages and page indexes, and one in ZSTD with
    /// v2 pages and none: kept in our codec (ZSTD: the Snappy pages recompressed, `squeeze`), and the rows, values, encodings,
    /// statistics and page index as the source's; a read that skips pages by the offset index reads the same rows.
    #[test]
    fn pyarrow_files_are_kept_in_our_codec() {
        use datafusion::parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
        let file = Bytes::from_static(include_bytes!("../tests/fixtures/parquet/pyarrow-26.parquet"));
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Decimal128(12, 2), true),
        ]);
        let why = keep(file, &schema, &limits()).unwrap().unwrap_err();
        assert!(why.contains("decimal the file holds as bytes"), "{why}");

        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("name", DataType::Utf8, true), Field::new("amount", DataType::Float64, true)]);
        let some = |file: &Bytes| -> Vec<datafusion::arrow::array::ArrayData> {
            let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
            let selection = RowSelection::from(vec![RowSelector::skip(500), RowSelector::select(20), RowSelector::skip(600), RowSelector::select(3)]);
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file.clone(), options).unwrap().with_row_selection(selection).build().unwrap();
            let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
            let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
            batch.columns().iter().map(|c| cast(c, &match c.data_type() {
                DataType::Utf8View => DataType::Utf8,
                t => t.clone(),
            }).unwrap().to_data()).collect()
        };
        let fixtures: [(&str, &[u8]); 2] = [("v1", include_bytes!("../tests/fixtures/parquet/pyarrow-26-v1.parquet")), ("v2", include_bytes!("../tests/fixtures/parquet/pyarrow-26-v2.parquet"))];
        for (name, bytes) in fixtures {
            let file = Bytes::from_static(bytes);
            let source = footer_of(&file);
            assert_eq!(source.num_row_groups(), 3, "{name}");
            assert_eq!(source.offset_index().is_some(), name == "v1", "{name}: page indexes");
            let kept = keep(file.clone(), &schema, &limits()).unwrap().unwrap();
            assert_eq!(kept.len(), 1, "{name}");
            check_kept(&kept[0], &limits());
            assert_eq!(kept[0].rows, 1200);
            assert_same_rows(&kept[0].bytes, &file);
            let got = footer_of(&kept[0].bytes);
            assert_eq!(got.offset_index().is_some(), source.offset_index().is_some(), "{name}: an offset index as the source's");
            for g in 0..3 {
                for c in 0..3 {
                    let (a, b) = (source.row_group(g).column(c), got.row_group(g).column(c));
                    assert_eq!(b.compression(), crate::file_formats::parquet::codec(), "{name} row group {g} column {c}");
                    assert_eq!((a.num_values(), a.encodings().collect::<Vec<_>>()), (b.num_values(), b.encodings().collect::<Vec<_>>()));
                    assert_eq!(a.dictionary_page_offset().is_some(), b.dictionary_page_offset().is_some());
                    let (x, y) = (a.statistics().unwrap(), b.statistics().unwrap());
                    assert_eq!((x.min_bytes_opt(), x.max_bytes_opt(), x.null_count_opt()), (y.min_bytes_opt(), y.max_bytes_opt(), y.null_count_opt()));
                    if let (Some(was), Some(now)) = (source.offset_index(), got.offset_index()) {
                        let (was, now) = (&was[g][c].page_locations, &now[g][c].page_locations);
                        assert!(c != 0 || was.len() > 1, "{name}: pages to skip");
                        assert_eq!(was.iter().map(|p| p.first_row_index).collect::<Vec<_>>(), now.iter().map(|p| p.first_row_index).collect::<Vec<_>>());
                    }
                }
            }
            assert_eq!(some(&kept[0].bytes), some(&file), "{name}: rows read by the offset index");
        }
    }

    /// A file in LZ4_RAW (which Trino can't read) with v2 data pages: kept, every page recompressed in our codec (a v2
    /// page's levels as they are, its values recompressed: `squeeze`), and the same rows.
    #[test]
    fn an_lz4_files_v2_pages_are_kept_in_our_codec() {
        use datafusion::parquet::file::properties::WriterVersion;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter((0..3000).map(|v| (v % 7 != 3).then_some(v)))) as ArrayRef,
            Arc::new(StringArray::from_iter((0..3000).map(|v| (v % 5 != 0).then(|| format!("s{}", v % 40))))),
        ]).unwrap();
        let props = WriterProperties::builder().set_compression(Compression::LZ4_RAW).set_writer_version(WriterVersion::PARQUET_2_0)
            .set_data_page_row_count_limit(1000).set_write_batch_size(1000).build();
        let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        let mut pages = SerializedFileReader::new(file.clone()).unwrap().get_row_group(0).unwrap().get_column_page_reader(1).unwrap();
        assert!(std::iter::from_fn(|| pages.get_next_page().unwrap()).any(|p| matches!(p, Page::DataPageV2 { .. })), "v2 pages");

        let kept = keep(file.clone(), &schema, &limits()).unwrap().unwrap();
        assert_eq!(kept.len(), 1);
        check_kept(&kept[0], &limits());
        assert_same_rows(&kept[0].bytes, &file);
        for c in kept[0].footer.row_group(0).columns() {
            assert_eq!(c.compression(), crate::file_formats::parquet::codec(), "{}", c.column_path());
        }
    }

    /// A file whose offset index says a page starts 20 rows early, or is where another page is (11-06 audit M1): a reader
    /// skipping pages by it reads the column off its neighbours. Its pages written again (Snappy, `squeeze`): kept, with
    /// an offset index of where they are and the rows they hold, which a read that skips pages goes by. Copied as they
    /// are (in our codec): not kept, since `as_indexed` finds the page isn't where it says. Told the truth, both are kept with
    /// the source's starts, and read the same by skipping pages.
    #[test]
    fn a_lying_offset_index_isnt_kept() {
        use datafusion::arrow::array::AsArray;
        use datafusion::parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false), Field::new("s", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter_values(0..3000)) as ArrayRef,
            Arc::new(StringArray::from_iter((0..3000).map(|v| (v % 7 != 0).then(|| format!("s{}", v % 50))))),
        ]).unwrap();
        let starts = |md: &ParquetMetaData, c: usize| md.offset_index().unwrap()[0][c].page_locations.iter().map(|p| p.first_row_index).collect::<Vec<_>>();
        let lie = |md: &ParquetMetaData, how: fn(&mut Vec<PageLocation>)| {
            let mut b = md.clone().into_builder();
            let mut oi = b.take_offset_index().unwrap();
            how(&mut oi[0][0].page_locations);
            b.set_offset_index(Some(oi)).build()
        };
        // (rows 1010 to 1029 of column i, read by skipping pages)
        let skipping = |file: &Bytes| -> Vec<i64> {
            let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
            let selection = RowSelection::from(vec![RowSelector::skip(1010), RowSelector::select(20)]);
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file.clone(), options).unwrap().with_row_selection(selection).build().unwrap();
            reader.flat_map(|b| b.unwrap().column(0).as_primitive::<Int64Type>().values().to_vec()).collect()
        };
        for (codec, snappy) in [(Compression::SNAPPY, false), (Compression::SNAPPY, true), (crate::file_formats::parquet::codec(), false)] {
            let packing = Packing { snappy, ..packing() };
            let props = WriterProperties::builder().set_compression(codec).set_data_page_row_count_limit(1000).set_write_batch_size(1000).build();
            let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
            w.write(&batch).unwrap();
            let file = Bytes::from(w.into_inner().unwrap());
            let md = footer_of(&file);
            assert_eq!(starts(&md, 0), [0, 1000, 2000], "{codec:?}: three pages");
            assert!(md.row_group(0).column(0).dictionary_page_offset().is_some(), "{codec:?}: a dictionary page");
            let cuts = plan(&md, &schema, &limits(), packing).unwrap();
            let piece = file.slice(cuts[0].bytes.start as usize..cuts[0].bytes.end as usize);

            let k = copy(&md, &schema, &cuts[0], piece.clone(), None, packing, None).unwrap();
            assert_eq!(footer_of(&k.bytes).row_group(0).column(0).compression(), if snappy { codec } else { crate::file_formats::parquet::codec() });
            assert_eq!(starts(&footer_of(&k.bytes), 0), [0, 1000, 2000], "{codec:?}");
            let ahead = cuts[0].chunks(&md).into_iter().map(|at| pack(&md, at, &cuts[0].reader(piece.clone()), packing).unwrap()).collect();
            assert_eq!(copy(&md, &schema, &cuts[0], piece.clone(), None, packing, Some(ahead)).unwrap().bytes, k.bytes, "{codec:?}: packed ahead, the same file");
            assert_eq!(skipping(&k.bytes), (1010..1030).collect::<Vec<_>>(), "{codec:?}");

            let early = lie(&md, |p| p[1].first_row_index -= 20);
            let moved = lie(&md, |p| (p[1].offset, p[1].compressed_page_size) = (p[2].offset, p[2].compressed_page_size));
            let outside = lie(&md, |p| p[0].offset = 0);
            for (how, md) in [("early", &early), ("moved", &moved), ("outside", &outside)] {
                let got = copy(md, &schema, &cuts[0], piece.clone(), None, packing, None);
                if !packing.keeps(codec) {
                    let k = got.unwrap();
                    let footer = footer_of(&k.bytes);
                    assert_eq!((starts(&footer, 0), starts(&footer, 1)), (vec![0, 1000, 2000], starts(&md, 1)), "{how}");
                    assert_same_rows(&k.bytes, &file);
                    assert_eq!(skipping(&k.bytes), (1010..1030).collect::<Vec<_>>(), "{how}");
                } else {
                    let why = format!("{:#}", got.unwrap_err());
                    let want = match how {
                        "early" => "its page 1 isn't where its offset index says: byte",
                        "moved" => "its page 1 isn't where its offset index says: byte",
                        _ => "its page 0 isn't where its offset index says: byte",
                    };
                    assert!(why.contains(want), "{how}: {why}");
                    assert!(how != "early" || why.ends_with("from row 980"), "{why}");
                }
            }
        }
    }

    /// The same file made again through `append_column`, with the string chunk's statistics replaced by deprecated
    /// min and max (signed bytes, wrong for unsigned order), its column index left as it was. Kept: that chunk has no
    /// min, no max and no column index, but its NULL count; the ints keep theirs.
    #[test]
    fn old_style_statistics_are_dropped_and_the_nulls_kept() {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        let n = 0..5000i64;
        w.write(&RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter(n.clone().map(|v| (v % 6 != 1).then_some(v)))),
            Arc::new(StringArray::from_iter(n.map(|v| (v % 4 != 2).then(|| format!("é{}", v % 300))))),
        ]).unwrap()).unwrap();
        let original = Bytes::from(w.into_inner().unwrap());
        let md = footer_of(&original);

        let mut out = SerializedFileWriter::new(Vec::new(), md.file_metadata().schema_descr_ptr().root_schema_ptr(), Arc::new(WriterProperties::builder().build())).unwrap();
        let old = Statistics::byte_array(Some("é".into()), Some("z".into()), None, Some(0), true);
        let mut rg_out = out.next_row_group().unwrap();
        for (c, chunk) in md.row_group(0).columns().iter().enumerate() {
            let metadata = if c == 1 { chunk.clone().into_builder().set_statistics(old.clone()).build().unwrap() } else { chunk.clone() };
            let column_index = md.column_index().and_then(|ci| ci[0].get(c)).cloned();
            let offset_index = md.offset_index().and_then(|oi| oi[0].get(c)).cloned();
            rg_out.append_column(&original, ColumnCloseResult { bytes_written: chunk.compressed_size() as u64, rows_written: 5000, metadata, bloom_filter: None, column_index, offset_index }).unwrap();
        }
        rg_out.close().unwrap();
        let file = Bytes::from(out.into_inner().unwrap());
        let made = footer_of(&file);
        assert!(made.row_group(0).column(1).statistics().unwrap().is_min_max_deprecated());

        let kept = keep(file.clone(), &schema, &limits()).unwrap().unwrap();
        check_kept(&kept[0], &limits());
        assert_same_rows(&kept[0].bytes, &file);
        let footer = &kept[0].footer;
        let s = footer.row_group(0).column(1).statistics().unwrap();
        assert_eq!((s.min_bytes_opt(), s.max_bytes_opt()), (None, None));
        assert_eq!(s.null_count_opt(), made.row_group(0).column(1).statistics().unwrap().null_count_opt());
        let index = footer.column_index().expect("the ints' column index");
        assert!(matches!(index[0][1], ColumnIndexMetaData::NONE), "the string chunk's column index");
        assert!(!matches!(index[0][0], ColumnIndexMetaData::NONE), "the ints' column index");
        let i = footer.row_group(0).column(0).statistics().unwrap();
        let source_i = made.row_group(0).column(0).statistics().unwrap();
        assert_eq!((i.min_bytes_opt(), i.max_bytes_opt()), (source_i.min_bytes_opt(), source_i.max_bytes_opt()));
    }

    /// Over three row groups of 16K random-looking ints (128 KB each), in a file of about 1 MB: 256 KB limits give
    /// several kept files, which read back as the source's rows in order.
    #[test]
    fn a_file_over_the_limit_is_split_in_row_group_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let props = WriterProperties::builder().set_dictionary_enabled(false).build();
        let mut w = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        for g in 0..8i64 {
            let vals = (0..16_384i64).map(|v| (g * 16_384 + v).wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407));
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(vals))]).unwrap()).unwrap();
            w.flush().unwrap();
        }
        let file = Bytes::from(w.into_inner().unwrap());
        assert!(file.len() > 900 << 10 && file.len() < 1200 << 10, "{} bytes", file.len());
        assert_eq!(footer_of(&file).num_row_groups(), 8);

        let small = Limits { file: 256 << 10, group: crate::file_formats::parquet::ROW_GROUP_BYTES };
        let kept = keep(file.clone(), &schema, &small).unwrap().unwrap();
        assert!(kept.len() >= 2, "{} kept files", kept.len());
        for k in &kept {
            check_kept(k, &small);
        }
        assert_eq!(kept.iter().map(|k| k.rows).sum::<u64>(), 8 * 16_384);
        let parts: Vec<RecordBatch> = kept.iter().map(|k| rows(&k.bytes)).collect();
        let joined = concat_batches(&parts[0].schema(), &parts).unwrap();
        assert_eq!(joined.column(0).to_data(), rows(&file).column(0).to_data());
    }

    /// The reasons for not keeping a file, each one parquet-rs can make.
    #[test]
    fn a_file_parquet_rs_makes_that_isnt_kept_says_why() {
        let table_of = |name: &str, t: DataType| Schema::new(vec![Field::new(name, t, true)]);
        let int_schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)]));
        let ints = |n: i64| RecordBatch::try_new(int_schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..n))]).unwrap();
        let as_ints = table_of("i", DataType::Int64);

        // INT96, from the low-level writer.
        let node = Arc::new(Node::group_type_builder("schema").with_fields(vec![Arc::new(
            Node::primitive_type_builder("t", Physical::INT96).with_repetition(Repetition::REQUIRED).build().unwrap(),
        )]).build().unwrap());
        let mut w = SerializedFileWriter::new(Vec::new(), node, Arc::new(WriterProperties::builder().build())).unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        col.typed::<Int96Type>().write_batch(&[Int96::from(vec![1, 2, 3])], None, None).unwrap();
        col.close().unwrap();
        rg.close().unwrap();
        let int96 = Bytes::from(w.into_inner().unwrap());
        let why = keep(int96, &table_of("t", DataType::Timestamp(TimeUnit::Microsecond, None)), &BIG).unwrap().unwrap_err();
        assert!(why.contains("INT96"), "{why}");

        // Not a Parquet file at all.
        assert!(keep(Bytes::from_static(b"not parquet"), &as_ints, &BIG).unwrap().is_err());

        // A nanosecond timestamp.
        let ns = Arc::new(Schema::new(vec![Field::new("t", DataType::Timestamp(TimeUnit::Nanosecond, None), true)]));
        let mut w = ArrowWriter::try_new(Vec::new(), ns.clone(), None).unwrap();
        w.write(&RecordBatch::try_new(ns, vec![Arc::new(TimestampNanosecondArray::from_iter_values(0..10i64))]).unwrap()).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        let why = keep(file, &table_of("t", DataType::Timestamp(TimeUnit::Microsecond, None)), &BIG).unwrap().unwrap_err();
        assert!(why.contains("Timestamp(ns)"), "{why}");

        // A list.
        let list_t = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let lists = Arc::new(Schema::new(vec![Field::new("xs", list_t.clone(), true)]));
        let mut w = ArrowWriter::try_new(Vec::new(), lists.clone(), None).unwrap();
        let xs = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)]), None]);
        w.write(&RecordBatch::try_new(lists, vec![Arc::new(xs)]).unwrap()).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        let why = keep(file, &table_of("xs", list_t), &BIG).unwrap().unwrap_err();
        assert!(why.contains("nested"), "{why}");

        // A row group over the group limit, and a field named otherwise.
        let mut w = ArrowWriter::try_new(Vec::new(), int_schema.clone(), None).unwrap();
        w.write(&ints(5000)).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        let small_group = Limits { file: 1 << 30, group: 1000 };
        let why = keep(file.clone(), &as_ints, &small_group).unwrap().unwrap_err();
        assert!(why.starts_with("row group 0 is"), "{why}");
        let why = keep(file, &table_of("x", DataType::Int64), &BIG).unwrap().unwrap_err();
        assert!(why.contains("aren't the table's"), "{why}");

        // No rows at all: no row groups.
        let w = ArrowWriter::try_new(Vec::new(), int_schema.clone(), None).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        assert_eq!(keep(file, &as_ints, &BIG).unwrap().unwrap_err(), "it has no row groups");

        // A PARE tail: the footer is encrypted, and is not read.
        let mut w = ArrowWriter::try_new(Vec::new(), int_schema.clone(), None).unwrap();
        w.write(&ints(10)).unwrap();
        let mut bytes = w.into_inner().unwrap();
        let end = bytes.len();
        bytes[end - 4..].copy_from_slice(b"PARE");
        let why = keep(Bytes::from(bytes), &as_ints, &BIG).unwrap().unwrap_err();
        assert!(why.contains("encrypted"), "{why}");
    }

    /// A chunk whose first page header is zeroed doesn't start with a page: `copy` is an `Err`, not a reason.
    #[test]
    fn a_chunk_whose_first_page_header_is_zeroed_is_an_error() {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)]));
        let mut w = crate::file_formats::parquet::writer(schema.clone(), &[], &[]).unwrap();
        w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..5000))]).unwrap()).unwrap();
        let mut bytes = w.into_inner().unwrap();
        let md = footer_of(&Bytes::from(bytes.clone()));
        let at = md.row_group(0).column(0).byte_range().0 as usize;
        bytes[at..at + 16].fill(0);
        assert!(keep(Bytes::from(bytes), &schema, &limits()).is_err());
    }

    /// A chunk already in our codec is copied as it is, ZSTD at any level; on a page and in a lake in memory a Snappy one is too, which a
    /// node recompresses; and an LZ4_RAW or GZIP one is recompressed there as anywhere (Trino doesn't read LZ4_RAW, and GZIP decodes
    /// slowly).
    #[test]
    fn a_snappy_chunk_stays_as_it_is_where_no_bucket_is_asked_for_it() {
        use datafusion::parquet::basic::{GzipLevel, ZstdLevel};
        for snappy in [false, true] {
            let ours = Packing { to: Compression::ZSTD(ZstdLevel::try_new(1).unwrap()), snappy };
            assert!(ours.keeps(Compression::ZSTD(ZstdLevel::try_new(3).unwrap())));
            assert_eq!(ours.keeps(Compression::SNAPPY), snappy);
            assert!([Compression::LZ4_RAW, Compression::GZIP(GzipLevel::default()), Compression::UNCOMPRESSED].iter().all(|c| !ours.keeps(*c)));
        }
    }
}
