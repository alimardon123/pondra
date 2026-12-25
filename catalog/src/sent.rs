//! The rows of an Arrow IPC stream that a program sends (HTTP's `/append`), read as the stream comes. A long one's columns are each
//! written once, in the place they stay: joined from its batches, they were held twice, and what the batches had lain in stayed with
//! the allocator for each thread that had read one.

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use datafusion::arrow::array::builder::{GenericByteBuilder, NullBufferBuilder};
use datafusion::arrow::array::{make_array, Array, ArrayData, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::buffer::{Buffer, MutableBuffer};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{BinaryType, ByteArrayType, DataType, LargeBinaryType, LargeUtf8Type, SchemaRef, Utf8Type};
use datafusion::arrow::ipc::reader::{StreamDecoder, StreamReader};
use datafusion::arrow::ipc::root_as_message;
use std::collections::VecDeque;
use std::io::Cursor;
use std::sync::Arc;

/// What Arrow messages say their columns take, added up before one is read. A compressed buffer begins with its length unpacked, and
/// Arrow's reader sets that much memory aside before it unpacks a byte; a column of no values has no buffer to check its rows by,
/// and a table's own column is made as long. A few hundred bytes that said 2^50 bytes, or 2^40 rows, stopped the whole process. So
/// every reader of what others send, a door's or an extension's, has its messages pass here first, and one that says more than
/// there is room for is refused by name (54000).
pub struct Unpacked {
    most: usize,
    /// Every message together, as they are held (else each alone, as it is let go before the next).
    together: bool,
    sum: usize,
    /// Of the message that comes: where in its body a buffer's length is, and that length's bytes so far, in order.
    lengths: VecDeque<(usize, [u8; 8])>,
    at: usize,
    /// Of a stream: a message's head as far as it has come, and its body's bytes to come.
    head: Vec<u8>,
    left: usize,
}

impl Unpacked {
    /// Messages that may take `most` bytes, all of them together.
    pub fn within(most: usize) -> Self { Self { most, together: true, sum: 0, lengths: VecDeque::new(), at: 0, head: vec![], left: 0 } }

    /// Messages of rows for a table: the queries' memory at most, all of them together.
    pub fn rows() -> Self { Self::within(crate::store::memory_limit()) }

    /// The same, each message alone.
    pub fn each(self) -> Self { Self { together: false, ..self } }

    pub fn most(&self) -> usize { self.most }

    /// A message that is here whole.
    pub fn message(&mut self, head: &[u8], body: &[u8]) -> Result<()> {
        self.begins(head)?;
        self.body(body)
    }

    /// The next piece of a stream of messages.
    pub fn stream(&mut self, mut piece: &[u8]) -> Result<()> {
        while !piece.is_empty() {
            if self.left > 0 {
                let (here, after) = piece.split_at(self.left.min(piece.len()));
                self.body(here)?;
                (self.left, piece) = (self.left - here.len(), after);
                continue;
            }
            // (its head: a mark, which older streams leave out, its length, and its words)
            let words = if self.head.starts_with(&[0xff; 4]) { 8 } else { 4 };
            let end = words + self.head.get(words - 4..words).map_or(0, |n| u32::from_le_bytes([n[0], n[1], n[2], n[3]]) as usize);
            let (here, after) = piece.split_at((end - self.head.len()).min(piece.len()));
            self.head.extend_from_slice(here);
            piece = after;
            if self.head.len() == end && end == words && self.head.ends_with(&[0; 4]) {
                return Ok(()); // (no words: the stream's end, past which Arrow's reader takes nothing)
            }
            if self.head.len() == end && end > words {
                let head = std::mem::take(&mut self.head);
                self.left = self.begins(&head[words..])?;
            }
        }
        Ok(())
    }

    /// A message whose words are `head` begins. Its body's bytes, as it says.
    fn begins(&mut self, head: &[u8]) -> Result<usize> {
        let message = root_as_message(head).map_err(|e| anyhow!("not an Arrow message: {e}"))?;
        let columns = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch()?.data());
        let packed = columns.filter(|c| c.compression().is_some()).and_then(|c| c.buffers());
        self.lengths = packed.iter().flatten().filter(|b| b.length() > 0).map(|b| (b.offset() as usize, [0; 8])).collect();
        self.lengths.make_contiguous().sort_unstable();
        self.at = 0;
        if !self.together {
            self.sum = 0;
        }
        // (its rows, or a list's values where they are more, at 8 bytes each: what a table's column takes)
        let nodes = columns.and_then(|c| c.nodes());
        let rows = columns.iter().map(|c| c.length()).chain(nodes.iter().flatten().map(|n| n.length()));
        let rows = rows.map(usize::try_from).try_fold(0, |most, n| n.map(|n| most.max(n)));
        self.add(rows.map_err(|_| crate::codes::coded("22P02", "an Arrow message that says it has fewer than no rows"))?.saturating_mul(8))?;
        Ok(usize::try_from(message.bodyLength())?)
    }

    /// The next bytes of the message's body.
    fn body(&mut self, bytes: &[u8]) -> Result<()> {
        let (from, to) = (self.at, self.at + bytes.len());
        for (at, length) in self.lengths.iter_mut().take_while(|(at, _)| *at < to) {
            let (a, b) = (from.max(*at), to.min(*at + 8));
            length[a - *at..b - *at].copy_from_slice(&bytes[a - from..b - from]);
        }
        while let Some((_, length)) = self.lengths.pop_front_if(|(at, _)| at.saturating_add(8) <= to) {
            // (-1: a buffer sent as it is; less, which is none: Arrow's reader says so)
            self.add(usize::try_from(i64::from_le_bytes(length)).unwrap_or(0))?;
        }
        self.at = to;
        Ok(())
    }

    fn add(&mut self, bytes: usize) -> Result<()> {
        self.sum = self.sum.saturating_add(bytes);
        if self.sum > self.most {
            let most = self.most >> 20;
            return Err(crate::codes::coded("54000", format!("columns that say they take {} bytes, more than the {most} MB there is room for: send fewer rows at once", self.sum)));
        }
        Ok(())
    }
}

/// The batches of a stream that is here whole, `ipc`, which may take `most` bytes.
pub fn batches(ipc: &[u8], most: usize) -> Result<StreamReader<Cursor<&[u8]>>> {
    Unpacked::within(most).stream(ipc)?;
    Ok(StreamReader::try_new(Cursor::new(ipc), None)?)
}

/// The stream's batches as they come.
pub struct SentReader {
    stream: StreamDecoder,
    unpacked: Unpacked,
    /// The stream's bytes as its sender says (0: it doesn't), and those read.
    size: usize,
    read: usize,
    /// Its rows are joined from this many bytes on, which tell how long its columns will be.
    from: usize,
    batches: Vec<RecordBatch>,
    /// Every batch before `batches`, joined.
    columns: Option<Vec<Box<dyn Growing>>>,
    rows: usize,
}

impl SentReader {
    /// Reads a stream of `size` bytes as it comes.
    pub fn of(size: usize) -> Self { Self { size, from: 4 << 20, ..Self::new() } }

    fn new() -> Self {
        Self { stream: StreamDecoder::new(), unpacked: Unpacked::rows(), size: 0, read: 0, from: usize::MAX, batches: vec![], columns: None, rows: 0 }
    }

    /// Reads a stream that is here whole, `ipc`, where it lies: its batches are of its memory, and nothing is copied out.
    pub fn whole(ipc: Bytes) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let mut r = Self::new();
        r.push(ipc)?;
        r.end()
    }

    pub fn push(&mut self, piece: Bytes) -> Result<()> {
        self.unpacked.stream(&piece)?;
        let mut piece = Buffer::from(piece);
        let end = self.read + piece.len();
        while let Some(b) = self.stream.decode(&mut piece)? {
            self.read = end - piece.len();
            self.take(b)?;
        }
        self.read = end;
        Ok(())
    }

    /// (a stream of one batch is copied nowhere)
    fn take(&mut self, b: RecordBatch) -> Result<()> {
        self.rows += b.num_rows();
        self.batches.push(b);
        if self.columns.is_none() && (self.batches.len() < 2 || self.read < self.from) {
            return Ok(());
        }
        let columns = self.columns.get_or_insert_with(|| begun(&self.batches, self.size, self.read));
        for b in self.batches.drain(..) {
            columns.iter_mut().zip(b.columns()).try_for_each(|(to, c)| to.push(c))?;
        }
        Ok(())
    }

    /// The stream's schema and its batches, as one where it was long. Refuses one cut short.
    pub fn end(mut self) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        if self.stream.finish().is_err() {
            // (a stream with no end mark, whose last batch has no bytes of its own, waits for the next message's: the mark's, which
            // it must leave as they are)
            let mut mark = Buffer::from([0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
            match self.stream.decode(&mut mark)? {
                Some(b) if mark.len() == 8 => self.take(b)?,
                Some(_) => anyhow::bail!("the stream is cut short"),
                None => self.stream.finish()?,
            }
        }
        let schema = self.stream.schema().context("a stream with no schema")?;
        if let Some(columns) = self.columns {
            let columns = columns.into_iter().map(|c| c.end()).collect::<Result<_>>()?;
            let rows = RecordBatchOptions::new().with_row_count(Some(self.rows));
            self.batches.push(RecordBatch::try_new_with_options(schema.clone(), columns, &rows)?);
        }
        Ok((schema, self.batches))
    }
}

/// A column that its batches' pieces are written into, each once.
trait Growing: Send {
    fn push(&mut self, piece: &ArrayRef) -> Result<()>;
    fn end(self: Box<Self>) -> Result<ArrayRef>;
}

/// The columns that `batches`, the first `read` of a stream's `size` bytes, begin.
fn begun(batches: &[RecordBatch], size: usize, read: usize) -> Vec<Box<dyn Growing>> {
    let held: usize = batches.iter().flat_map(|b| b.columns()).map(|c| c.to_data().get_slice_memory_size().unwrap_or(0)).sum();
    let room = |n| room(n, size, read.max(held));
    let rows = room(batches.iter().map(|b| b.num_rows()).sum());
    let schema = batches[0].schema();
    let of = schema.fields().iter().enumerate().map(|(i, f)| match f.data_type() {
        DataType::Utf8 => text::<Utf8Type>(batches, i, rows, room),
        DataType::LargeUtf8 => text::<LargeUtf8Type>(batches, i, rows, room),
        DataType::Binary => text::<BinaryType>(batches, i, rows, room),
        DataType::LargeBinary => text::<LargeBinaryType>(batches, i, rows, room),
        t => match t.primitive_width() {
            Some(width) => Box::new(Wide { of: t.clone(), width, values: MutableBuffer::new(rows * width), nulls: NullBufferBuilder::new(rows) }),
            None => Box::new(Pieces(vec![])) as Box<dyn Growing>,
        },
    });
    of.collect()
}

/// The room for what is `n` after `told` of a stream's `size` bytes, a little over: past it a column is copied to grow. `told` is no
/// less than the rows' own bytes, so what a packed stream begins with doesn't ask for more than the stream has.
fn room(n: usize, size: usize, told: usize) -> usize { n.max((n as f64 * size as f64 / told.max(1) as f64 * 1.03) as usize) }

fn text<T: ByteArrayType>(batches: &[RecordBatch], i: usize, rows: usize, room: impl Fn(usize) -> usize) -> Box<dyn Growing> {
    let bytes = |b: &RecordBatch| b.column(i).as_bytes::<T>().offsets().lengths().sum::<usize>();
    Box::new(GenericByteBuilder::<T>::with_capacity(rows, room(batches.iter().map(bytes).sum())))
}

impl<T: ByteArrayType> Growing for GenericByteBuilder<T> {
    fn push(&mut self, piece: &ArrayRef) -> Result<()> { Ok(self.append_array(piece.as_bytes())?) }
    fn end(mut self: Box<Self>) -> Result<ArrayRef> { Ok(fitted(Arc::new(self.finish()))) }
}

/// A column of values of one width: numbers, times, decimals.
struct Wide {
    of: DataType,
    width: usize,
    values: MutableBuffer,
    nulls: NullBufferBuilder,
}

impl Growing for Wide {
    fn push(&mut self, piece: &ArrayRef) -> Result<()> {
        let piece = piece.to_data();
        let at = piece.offset() * self.width;
        self.values.extend_from_slice(&piece.buffers()[0][at..at + piece.len() * self.width]);
        match piece.nulls() {
            Some(n) => self.nulls.append_buffer(n),
            None => self.nulls.append_n_non_nulls(piece.len()),
        }
        Ok(())
    }

    fn end(mut self: Box<Self>) -> Result<ArrayRef> {
        let rows = self.nulls.len();
        let nulls = self.nulls.finish();
        Ok(fitted(make_array(ArrayData::builder(self.of).len(rows).add_buffer(self.values.into()).nulls(nulls).build()?)))
    }
}

/// A column of any other type, joined at its end.
struct Pieces(Vec<ArrayRef>);

impl Growing for Pieces {
    /// (copied out of its batch, whose columns lie in one piece of memory: that goes now)
    fn push(&mut self, piece: &ArrayRef) -> Result<()> {
        self.0.push(concat(&[&**piece, &*piece.slice(0, 0)])?);
        Ok(())
    }

    fn end(self: Box<Self>) -> Result<ArrayRef> { Ok(concat(&self.0.iter().map(|c| &**c).collect::<Vec<_>>())?) }
}

/// The room it didn't need given back, where it lies.
fn fitted(mut c: ArrayRef) -> ArrayRef {
    if let Some(c) = Arc::get_mut(&mut c) {
        c.shrink_to_fit();
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, FixedSizeBinaryArray, Int64Array, LargeListArray, LargeStringArray, ListArray, NullArray, StringArray, StringViewArray,
        TimestampMicrosecondArray,
    };
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
    use datafusion::arrow::ipc::CompressionType;

    fn sent(batches: &[RecordBatch], how: IpcWriteOptions) -> Bytes {
        let mut w = StreamWriter::try_new_with_options(vec![], &batches[0].schema(), how).unwrap();
        batches.iter().for_each(|b| w.write(b).unwrap());
        w.into_inner().unwrap().into()
    }

    fn packed() -> IpcWriteOptions { IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD)).unwrap() }

    fn read(mut r: SentReader, sent: &Bytes, piece: usize) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        (0..sent.len()).step_by(piece).try_for_each(|at| r.push(sent.slice(at..sent.len().min(at + piece))))?;
        r.end()
    }

    /// A stream a program sends gives its rows whatever pieces it comes in, compressed or not, with an end mark or without; one cut
    /// short, or with bytes after its end, is refused.
    #[test]
    fn a_sent_stream_is_read_as_it_comes() {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..90_000));
        let names: ArrayRef = Arc::new(StringArray::from_iter((0..90_000).map(|i| (i % 7 > 0).then(|| format!("name {i}")))));
        let b = RecordBatch::try_from_iter([("id", ids.clone()), ("name", names), ("again", ids)]).unwrap();
        let nulls = RecordBatch::try_from_iter([("n", Arc::new(NullArray::new(90_000)) as ArrayRef)]).unwrap();
        for (b, how, joined) in [(&b, IpcWriteOptions::default(), true), (&b, packed(), false), (&nulls, IpcWriteOptions::default(), false)] {
            let batches = vec![b.clone(), b.slice(5, 80_000), b.slice(0, 3)];
            let all = if joined { vec![concat_batches(&b.schema(), &batches).unwrap()] } else { batches.clone() };
            let sent = sent(&batches, how);
            for piece in [sent.len(), 400_000, 4_093, 61].into_iter().filter(|&p| p > 100 || sent.len() < 100_000) {
                let read = |sent: &Bytes| read(SentReader::of(sent.len()), sent, piece);
                assert_eq!(read(&sent).unwrap(), (b.schema(), all.clone()), "in pieces of {piece}");
                assert_eq!(read(&sent.slice(..sent.len() - 8)).unwrap().1, all, "no end mark");
                for cut in [1, 4, 7, 9, 12, 16, sent.len() / 2] {
                    assert!(read(&sent.slice(..sent.len() - cut)).is_err(), "cut short by {cut}, in pieces of {piece}");
                }
            }
            assert_eq!(SentReader::whole(sent.clone()).unwrap(), (b.schema(), batches));
            assert!(read(SentReader::of(sent.len()), &Bytes::from([&sent[..], &sent[..]].concat()), 4_096).is_err(), "another stream after it: not left out unsaid");
        }
    }

    /// A stream whose compressed columns say they unpack to more than there is room for is refused before memory is set aside for
    /// it, whatever pieces it comes in: a length no column has, in a batch or in a dictionary, stopped the process. Lengths that
    /// are true count together over a stream, and a message alone where each goes on as it comes.
    #[test]
    fn a_stream_that_would_not_fit_unpacked_is_refused_before_it_is() {
        let code = |r: Result<(SchemaRef, Vec<RecordBatch>)>| r.map_err(|e| crate::codes::of(&e)).map(|(_, b)| b.len());
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
        let kinds: Vec<String> = (0..10).map(|i| format!("{}{i}", "kind ".repeat(50))).collect();
        let kinds: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::from_iter((0..1_000).map(|i| kinds[i % 10].as_str())));
        let b = RecordBatch::try_from_iter([("id", ids), ("kind", kinds)]).unwrap();
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let how = || IpcWriteOptions::default().try_with_compression(Some(codec)).unwrap();
            let honest = sent(&[b.clone(), b.clone()], how());
            // (its lengths: the ids' 8,000 bytes, the dictionary's keys' 4,000 and its texts' 2,510)
            for (length, told) in [(8_000i64, 1i64 << 50), (4_000, i64::MAX), (2_510, 1 << 50)] {
                let at = honest.windows(8).rposition(|w| w == length.to_le_bytes()).expect("the length, before its column");
                let mut lie = honest.to_vec();
                lie[at..at + 8].copy_from_slice(&told.to_le_bytes());
                let lie = Bytes::from(lie);
                for piece in [lie.len(), 400, 61, 7, 1] {
                    assert_eq!(code(read(SentReader::of(lie.len()), &lie, piece)), Err("54000"), "{length} as {told}, in pieces of {piece}");
                }
                assert_eq!(code(SentReader::whole(lie.clone())), Err("54000"));
                assert_eq!(batches(&lie, 1 << 20).err().map(|e| crate::codes::of(&e)), Some("54000"));
            }
            assert_eq!(code(SentReader::whole(honest.clone())), Ok(2));
            let weigh = |mut u: Unpacked| u.stream(&honest).is_ok();
            assert_eq!([50_000, 30_000].map(|most| weigh(Unpacked::within(most))), [true, false], "two batches of 12,000 bytes and 1,000 rows, and a dictionary");
            assert!(weigh(Unpacked::within(30_000).each()));
        }
    }

    /// A column of no values has no buffer that its rows could be checked by: a stream that says more of them than there is room for,
    /// in a batch or in a list, is refused, and one that says fewer than none.
    #[test]
    fn rows_that_no_buffer_holds_are_counted_as_a_table_would() {
        let said = 1_234_567;
        let none: ArrayRef = Arc::new(NullArray::new(said));
        let field = Arc::new(datafusion::arrow::datatypes::Field::new("item", DataType::Null, true));
        let list = LargeListArray::new(field, datafusion::arrow::buffer::OffsetBuffer::from_lengths([said]), none.clone(), None);
        for column in [none, Arc::new(list)] {
            let honest = sent(&[RecordBatch::try_from_iter([("n", column)]).unwrap()], IpcWriteOptions::default());
            assert!(SentReader::whole(honest.clone()).is_ok());
            for (told, code) in [(1i64 << 40, "54000"), (-1, "22P02")] {
                let mut lie = honest.to_vec();
                while let Some(at) = lie.windows(8).position(|w| w == (said as i64).to_le_bytes()) {
                    lie[at..at + 8].copy_from_slice(&told.to_le_bytes());
                }
                assert_eq!(SentReader::whole(lie.into()).err().map(|e| crate::codes::of(&e)), Some(code), "{told} rows");
            }
        }
    }

    /// A long stream's columns, of whatever type, are its batches' joined, whatever size its sender says it has; each holds its own
    /// bytes and no more.
    #[test]
    fn a_long_streams_columns_are_its_batches_joined() {
        let n = 1_000;
        let some = |i: i64| i % 5 > 0;
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("whole", Arc::new(Int64Array::from_iter_values(0..n))),
            ("time", Arc::new(TimestampMicrosecondArray::from_iter((0..n).map(|i| some(i).then_some(i))).with_timezone("UTC"))),
            ("money", Arc::new(Decimal128Array::from_iter((0..n).map(|i| some(i).then_some(i as i128))).with_precision_and_scale(12, 2).unwrap())),
            ("text", Arc::new(StringArray::from_iter((0..n).map(|i| some(i).then(|| "é".repeat(i as usize % 9)))))),
            ("long", Arc::new(LargeStringArray::from_iter_values((0..n).map(|i| i.to_string())))),
            ("bytes", Arc::new(BinaryArray::from_iter((0..n).map(|i| some(i).then(|| vec![i as u8; i as usize % 4]))))),
            ("view", Arc::new(StringViewArray::from_iter((0..n).map(|i| some(i).then(|| format!("a text past twelve bytes {i}")))))),
            ("flag", Arc::new(BooleanArray::from_iter((0..n).map(|i| some(i).then_some(i % 3 == 0))))),
            ("fixed", Arc::new(FixedSizeBinaryArray::try_from_iter((0..n).map(|i| [i as u8; 3])).unwrap())),
            ("list", Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>((0..n).map(|i| some(i).then(|| vec![Some(i as i32), None]))))),
            ("word", Arc::new((0..n).map(|i| some(i).then_some(["a", "b"][i as usize % 2])).collect::<DictionaryArray<Int32Type>>())),
            ("none", Arc::new(NullArray::new(n as usize))),
        ];
        let b = RecordBatch::try_from_iter(columns).unwrap();
        let batches = [b.slice(0, 300), b.slice(11, 700), b.slice(0, 0), b.slice(999, 1), b.clone()];
        let all = concat_batches(&b.schema(), &batches).unwrap();
        for how in [IpcWriteOptions::default(), packed()] {
            let sent = sent(&batches, how);
            for size in [0, 1, sent.len(), 20 * sent.len()] {
                let got = read(SentReader { from: 0, ..SentReader::of(size) }, &sent, 999).unwrap().1;
                assert_eq!(got, [all.clone()], "said to be of {size} bytes");
                for name in ["whole", "time", "money", "text", "long", "bytes"] {
                    let c = got[0].column_by_name(name).unwrap().to_data();
                    let (has, holds) = (c.get_slice_memory_size().unwrap(), c.get_buffer_memory_size());
                    assert!(holds < has + 256, "{name} holds {holds} for {has} bytes, said to be of {size}");
                }
            }
        }
    }

    /// The room a column begins with is what the stream's size says, and never more than the stream has.
    #[test]
    fn a_columns_room_is_what_the_stream_says() {
        assert_eq!(room(1_000, 100_000, 10_000), 10_300);
        assert_eq!([room(1_000, 0, 10_000), room(1_000, 10_000, 10_000), room(0, 10_000, 0)], [1_000, 1_030, 0]);
        // (zeros, packed: 8 MB of rows in a few hundred bytes of a stream that says it has 1 GiB)
        let zeros = RecordBatch::try_from_iter([("z", Arc::new(Int64Array::from(vec![0; 1 << 20])) as ArrayRef)]).unwrap();
        assert!(room(1 << 20, 1 << 30, 500.max(zeros.column(0).to_data().get_slice_memory_size().unwrap())) * 8 < (1 << 30) * 104 / 100);
    }
}
