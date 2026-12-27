"""Arrow's batches in this process's memory, as its C interface lays them out: what the node in this process answers with, and what a
pyarrow Table holds (`columns.Answer`)."""
import ctypes

from .columns import Column, Field, marked, read_here


class Array(ctypes.Structure):
    pass


class Schema(ctypes.Structure):
    pass


Array._fields_ = [("length", ctypes.c_int64), ("nulls", ctypes.c_int64), ("offset", ctypes.c_int64), ("n_buffers", ctypes.c_int64),
                   ("n_children", ctypes.c_int64), ("buffers", ctypes.POINTER(ctypes.c_void_p)), ("children", ctypes.POINTER(ctypes.POINTER(Array))),
                   ("dictionary", ctypes.POINTER(Array)), ("release", ctypes.CFUNCTYPE(None, ctypes.c_void_p)), ("private", ctypes.c_void_p)]
Schema._fields_ = [("format", ctypes.c_char_p), ("name", ctypes.c_char_p), ("metadata", ctypes.c_void_p), ("flags", ctypes.c_int64),
                    ("n_children", ctypes.c_int64), ("children", ctypes.POINTER(ctypes.POINTER(Schema))), ("dictionary", ctypes.POINTER(Schema)),
                    ("release", ctypes.CFUNCTYPE(None, ctypes.c_void_p)), ("private", ctypes.c_void_p)]


class Batch:
    """A batch that lies in this process's memory: its `ArrowArray` and `ArrowSchema`, moved here from their addresses, and let go with it."""

    def __init__(self, array, schema):
        self.array, self.schema = Array(), Schema()
        for mine, at in ((self.array, array), (self.schema, schema)):
            ctypes.memmove(ctypes.byref(mine), at, ctypes.sizeof(mine))
            ctypes.c_void_p.from_address(at + type(mine).release.offset).value = None  # (moved: its first place lets nothing go)

    def imported(self):
        """It as pyarrow's batch, whose memory it is from here."""
        import pyarrow as pa
        return pa.RecordBatch._import_from_c(ctypes.addressof(self.array), ctypes.addressof(self.schema))

    def __del__(self):
        for mine in (self.array, self.schema):
            if mine.release:
                mine.release(ctypes.addressof(mine))


def exported(table):
    """A pyarrow Table's batches, over the memory it holds: one at least, which says its columns."""
    import pyarrow as pa
    if table is None:
        return []
    out = []
    for b in table.to_batches() or [pa.RecordBatch.from_arrays([pa.array([], f.type) for f in table.schema], schema=table.schema)]:
        array, schema = Array(), Schema()
        b._export_to_c(ctypes.addressof(array), ctypes.addressof(schema))
        out.append(Batch(ctypes.addressof(array), ctypes.addressof(schema)))
    return out


def _pairs(at):
    """A field's metadata: a count, then each key and value after its length."""
    if not at:
        return {}
    texts, at = [], at + 4
    for _ in range(2 * ctypes.c_int32.from_address(at - 4).value):
        size = ctypes.c_int32.from_address(at).value
        texts.append(ctypes.string_at(at + 4, size).decode(errors="replace"))
        at += 4 + size
    return dict(zip(texts[::2], texts[1::2]))


def _in_memory(array, schema):
    def buffer(i, size):
        at = array.buffers[i]
        if size is None:  # (a buffer of views': its size is in the last one)
            size = ctypes.c_int64.from_address(array.buffers[array.n_buffers - 1] + 8 * (i - 2)).value
        return memoryview((ctypes.c_char * size).from_address(at)).cast("B") if at else None

    children = [(schema.children[i].contents.name.decode(), _in_memory(array.children[i].contents, schema.children[i].contents)) for i in range(array.n_children)]
    words = _in_memory(array.dictionary.contents, schema.dictionary.contents) if array.dictionary else None
    return Column(read_here(schema.format.decode()), marked(_pairs(schema.metadata)), array.length, array.offset, array.nulls, buffer, children, words)


def in_batches(batches):
    """What `Answer._parts` reads of batches in this process's memory."""
    fields, parts = [], []
    for b in batches:
        whole = _in_memory(b.array, b.schema)
        if not fields:
            kinds = [b.schema.children[i].contents for i in range(b.schema.n_children)]
            fields = [Field(name, (kind.dictionary.contents if kind.dictionary else kind).format.decode(), c.marked, bool(kind.flags & 2))
                      for (name, c), kind in zip(whole.children, kinds)]
        parts.append((whole.length, [c.part(whole.offset, whole.length) for _, c in whole.children]))
    return fields, parts
