//! Rows that cross between the node and the program it is in as they lie in memory, by Arrow's C data interface, in place of an
//! Arrow stream one side writes and the other reads (ADR-128): the tables of a request from the host (`tables`), and an
//! answer's batches to it (`piece`).
use anyhow::{Context, Result};
use bytes::Bytes;
use pondra::answer;
use pondra::library::arrow::array::{Array, RecordBatch, RecordBatchReader, StructArray};
use pondra::library::arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use pondra::library::arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};

/// The rows of each stream, in the host's own memory. Every stream is taken, whatever fails: its `release` is null after.
///
/// # Safety
/// Each pointer is null or an `ArrowArrayStream`'s, valid to write to, whose arrays are what its schema says (Arrow's C stream
/// interface: nothing here can check a producer's buffers).
pub unsafe fn tables(streams: &[*mut FFI_ArrowArrayStream]) -> Result<Vec<Vec<RecordBatch>>> {
    let taken: Vec<_> = streams.iter().map(|s| (!s.is_null()).then(|| FFI_ArrowArrayStream::from_raw(*s))).collect();
    let table = |s: Option<FFI_ArrowArrayStream>| {
        let reader = ArrowArrayStreamReader::try_new(s.context("a table's stream is null")?)?;
        let schema = reader.schema();
        let mut rows = vec![];
        for batch in reader {
            rows.push(batch?);
        }
        Ok(answer::with_columns(rows, schema))
    };
    taken.into_iter().map(table).collect()
}

/// A batch as a piece of an answer's body: the addresses of its `ArrowArray` and `ArrowSchema`, which the host takes by moving
/// from them (their `release` null after) while it holds the piece. The piece releases what the host didn't take.
pub fn piece(b: RecordBatch) -> Result<Bytes> {
    let schema = FFI_ArrowSchema::try_from(b.schema_ref().as_ref())?;
    let array = FFI_ArrowArray::new(&StructArray::from(b).into_data());
    Ok(Bytes::from_owner(Piece::of(array, schema)))
}

/// `piece`, of a copy: an answer to a request that brought rows of its own may hold the host's memory, which it may change.
pub fn copied(b: RecordBatch) -> Result<Bytes> { piece(answer::owned(&b)?) }

struct Piece {
    array: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    addresses: [[u8; size_of::<usize>()]; 2],
}

// SAFETY: the two structs are the piece's alone (made in `of`, freed in `drop`), and both are `Send`.
unsafe impl Send for Piece {}

impl Piece {
    fn of(array: FFI_ArrowArray, schema: FFI_ArrowSchema) -> Piece {
        let (array, schema) = (Box::into_raw(Box::new(array)), Box::into_raw(Box::new(schema)));
        Piece { array, schema, addresses: [(array as usize).to_ne_bytes(), (schema as usize).to_ne_bytes()] }
    }
}

impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] { self.addresses.as_flattened() }
}

impl Drop for Piece {
    fn drop(&mut self) {
        // SAFETY: `of` made both from boxes, and nothing else frees them. (Their own drop releases what the host left.)
        unsafe {
            drop(Box::from_raw(self.array));
            drop(Box::from_raw(self.schema));
        }
    }
}
