"""Arrow's columns as Python's values, read where Arrow laid them out: in the memory of the node in this process, or in the bytes of a
stream. It needs no pyarrow, which takes longer to import than most answers take to come, and which a machine may
not have; and it makes a column at a time, most of it in C, where pyarrow makes a value at a time.

A column's type is named as Arrow's C interface names it (`l`, `u`, `tsu:UTC`, `d:12,2`). Its values are Python's own: a decimal a
`Decimal`, a date and a time `datetime`'s (which hold microseconds: nanoseconds are cut), an interval a `timedelta` (a `Span` where it has
months, which have no fixed length), a UUID a `UUID`, a struct and a map a dict, and an address (INET) its text, as every other answer
gives it."""
import collections
import datetime
import decimal
import ipaddress
import itertools
import socket
import struct
import sys
import uuid

_AT_ONCE = 10_000  # the rows made at a time: what a cursor that fetches a few holds of an answer


class Unknown(Exception):
    """A type, or a way to lay it out, that isn't read here (pyarrow's `to_pylist` reads it, where it is installed)."""


Span = collections.namedtuple("Span", "months days nanoseconds")  # an interval with months (as pyarrow's MonthDayNano)


class Column:
    """One column of a batch. `buffer(i, size)` is the first `size` bytes of its buffer `i`, or None: it has none."""
    __slots__ = ("format", "marked", "length", "offset", "nulls", "buffer", "children", "words")

    def __init__(self, format, marked, length, offset, nulls, buffer, children=(), words=None):
        self.format, self.marked, self.length, self.offset, self.nulls = format, marked, length, offset, nulls
        self.buffer, self.children, self.words = buffer, children, words  # (`children`: [(name, Column)]; `words`: a dictionary's)

    def part(self, start, length):
        """Its `length` values from `start`."""
        return Column(self.format, self.marked, length, self.offset + start, self.nulls, self.buffer, self.children, self.words)


def _numbers(c, code, each=1):
    """The numbers of buffer 1 for the column's rows, `each` a row."""
    size = struct.calcsize(code)
    first, last = c.offset * each, (c.offset + c.length) * each
    return c.buffer(1, last * size)[first * size:].cast(code) if last > first else memoryview(b"")


def _bits(c, i):
    """Buffer `i`'s bit for each row, the lowest of a byte first: a text of 0s and 1s."""
    last = c.offset + c.length
    return bin(int.from_bytes(c.buffer(i, (last + 7) // 8), "little") | 1 << last + 8)[:2:-1][c.offset:last]


def _known(c, seen):
    """Which of the column's values are there, a text of 0s and 1s, or None: all are. `seen` says so of the structs or lists they are in."""
    if not c.nulls or not c.length or c.buffer(0, 1) is None:
        return seen
    known = _bits(c, 0)
    if seen is not None:
        return "".join(map(min, known, seen))
    return known if "0" in known else None


def _spans(c, code):
    """Where each row's part of a longer buffer begins, and the last one's end."""
    size = struct.calcsize(code)
    return c.buffer(1, (c.offset + c.length + 1) * size)[c.offset * size:].cast(code).tolist() if c.length else [0]


def _texts(c):
    spans = _spans(c, "i" if c.format in "uz" else "q")
    first, last = spans[0], spans[-1]
    held = bytes(c.buffer(2, last)[first:]) if last > first else b""
    if first:
        spans = [at - first for at in spans]
    if c.format in "zZ":
        return [held[a:b] for a, b in zip(spans, spans[1:])]
    text = held.decode()
    if len(text) == len(held):  # (one byte a character: cut as text)
        return [text[a:b] for a, b in zip(spans, spans[1:])]
    return [held[a:b].decode() for a, b in zip(spans, spans[1:])]


def _views(c, known):
    """Texts or bytes each of which says where it lies: 16 bytes, its length first, then itself or its buffer and place there."""
    at = bytes(c.buffer(1, (c.offset + c.length) * 16)[c.offset * 16:]) if c.length else b""
    said, held, out = memoryview(at).cast("i").tolist(), {}, []
    for i, there in zip(range(0, len(said), 4), known or itertools.repeat("1")):
        size, _, which, start = said[i:i + 4]
        if there == "0":
            out.append(b"")
        elif size <= 12:
            out.append(at[i * 4 + 4:i * 4 + 4 + size])
        else:
            if which not in held:
                held[which] = c.buffer(2 + which, None)
            out.append(bytes(held[which][start:start + size]))
    return out if c.format == "vz" else [v.decode() for v in out]


def _wide(c, bits):
    """Whole numbers of `bits`, signed."""
    if bits <= 64:
        return _numbers(c, "i" if bits == 32 else "q").tolist()
    if bits == 128:
        halves = _numbers(c, "q", 2)
        low, high = halves[::2].tolist(), halves[1::2].tolist()
        return [a if b == a >> 63 else b << 64 | a & 0xFFFF_FFFF_FFFF_FFFF for a, b in zip(low, high)]
    size, held = bits // 8, _numbers(c, "B", bits // 8)
    return [int.from_bytes(held[i:i + size], "little", signed=True) for i in range(0, len(held), size)]


_EXACT = decimal.Context(prec=100)
_NATIVE = {"c": "b", "C": "B", "s": "h", "S": "H", "i": "i", "I": "I", "l": "q", "L": "Q", "f": "f", "g": "d"}
_MICRO = {"s": 1_000_000, "m": 1_000, "u": 1}  # a unit's microseconds
_1970, _UTC = datetime.datetime(1970, 1, 1), datetime.timezone.utc
_span = datetime.timedelta(microseconds=1).__mul__  # (some microseconds as a timedelta: the quickest way Python has)


def _micros(values, unit):
    """Times counted in `unit` (`s`, `m`, `u`, `n`) in microseconds."""
    return [v // 1000 for v in values] if unit == "n" else values if unit == "u" else [v * _MICRO[unit] for v in values]


def _zone(name):
    if name.upper() in ("UTC", "Z", "+00:00", "ETC/UTC", "GMT"):
        return _UTC
    if name[0] in "+-":
        ahead = datetime.timedelta(hours=int(name[1:3]), minutes=int(name[-2:]))
        return datetime.timezone(-ahead if name[0] == "-" else ahead)
    import zoneinfo
    return zoneinfo.ZoneInfo(name)


def _moments(micros, zone):
    numpy = not zone and len(micros) > 1000 and sys.modules.get("numpy")  # (nine times as fast, where the program has it loaded)
    if numpy and max(micros) < 253_402_300_800_000_000 and min(micros) >= -62_135_596_800_000_000:  # (it gives a number for a year Python has none for)
        return numpy.array(micros, "i8").view("M8[us]").tolist()
    first = _1970.replace(tzinfo=_UTC) if zone else _1970
    made = list(map(first.__add__, map(_span, micros)))
    zone = zone and _zone(zone)
    return made if not zone or zone is _UTC else [v.astimezone(zone) for v in made]


def _days(values):
    first = _1970.toordinal()
    made = {day: datetime.date.fromordinal(first + day) for day in set(values)}  # (a column has few days, however many rows)
    return list(map(made.__getitem__, values))


def _interval(months, days, nanoseconds):
    return Span(months, days, nanoseconds) if months else datetime.timedelta(days, 0, nanoseconds // 1000)


def _address(v):
    """An address as its text: 17 bytes, the family (4 or 6), then 16 (an IPv4 one in the last 4)."""
    if v[0] == 4:
        return socket.inet_ntop(socket.AF_INET, v[13:])
    ip = ipaddress.IPv6Address(v[1:])
    return f"::ffff:{ip.ipv4_mapped}" if ip.ipv4_mapped else str(ip)  # (Python before 3.13 writes a mapped one in hex)


_MARKS = {"pondra.inet": _address, "arrow.uuid": lambda v: uuid.UUID(bytes=v)}  # what a column of bytes stands for (`ARROW:extension:name`)


def _map(pairs):
    try:
        return dict(pairs)
    except TypeError:  # (a key that is a list or a struct is no dict's: its pairs)
        return [tuple(pair) for pair in pairs]


def _raw(c, known):
    """The column's values as they lie, its NULLs' places too, and what makes Python's of a list of them (None: they are)."""
    f, n = c.format, c.length
    if f in _NATIVE:
        return _numbers(c, _NATIVE[f]).tolist(), None
    if f in ("u", "z", "U", "Z"):
        return _texts(c), None
    if f in ("vu", "vz"):
        return _views(c, known), None
    if f == "b":
        return list(map("1".__eq__, _bits(c, 1))) if n else [], None
    if f[:2] == "d:":
        _, scale, bits = (*map(int, f[2:].split(",")), 128)[:3]
        return _wide(c, bits), lambda whole: list(map(_EXACT.scaleb, whole, itertools.repeat(-scale)))
    if f == "tdD":
        return _numbers(c, "i").tolist(), _days
    if f == "tdm":
        return _numbers(c, "q").tolist(), lambda v: _days([ms // 86_400_000 for ms in v])
    if f[:2] == "ts":
        return _numbers(c, "q").tolist(), lambda v: _moments(_micros(v, f[2]), f[4:])
    if f[:2] == "tt":
        return _numbers(c, "i" if f[2] in "sm" else "q").tolist(), lambda v: [(_1970 + _span(m)).time() for m in _micros(v, f[2])]
    if f[:2] == "tD":
        return _numbers(c, "q").tolist(), lambda v: list(map(_span, _micros(v, f[2])))
    if f == "tin":
        return list(struct.iter_unpack("=iiq", _numbers(c, "B", 16))), lambda v: [_interval(*i) for i in v]
    if f[:2] == "w:":
        size = int(f[2:])
        held = bytes(_numbers(c, "B", size))
        return [held[i:i + size] for i in range(0, len(held), size)] if size else [b""] * n, None
    if f in ("+l", "+L", "+m"):
        spans = _spans(c, "q" if f == "+L" else "i")
        inside = values(c.children[0][1].part(spans[0], spans[-1] - spans[0]))
        if first := spans[0]:
            spans = [at - first for at in spans]
        if f == "+m":
            return [_map([pair.values() for pair in inside[a:b]]) for a, b in zip(spans, spans[1:])], None
        return [inside[a:b] for a, b in zip(spans, spans[1:])], None
    if f[:3] == "+w:":
        size = int(f[3:])
        inside = values(c.children[0][1].part(c.offset * size, n * size), known and "".join(there * size for there in known))
        return [inside[i * size:(i + 1) * size] for i in range(n)], None
    if f == "+s":
        names = [name for name, _ in c.children]
        return [dict(zip(names, row)) for row in _across([values(child.part(c.offset, n), known) for _, child in c.children], n)], None
    raise Unknown(f"a column of Arrow's type {f}")  # (`read_here` says so first)


def _across(columns, count):
    """Columns' values as rows: a tuple each."""
    return zip(*columns) if columns else itertools.repeat((), count)


def values(c, seen=None):
    """A column's values as Python's, a list. `seen`: which of the structs or lists they are in are there (`_known`), for in one that
    isn't may lie anything."""
    if isinstance(c, _Made):
        return c
    if c.format == "n" or not c.length:
        return [None] * c.length
    if c.words is not None:  # (a dictionary's: each row a number among its words)
        words = c.words if isinstance(c.words, list) else values(c.words)
        return [None if i is None else words[i] for i in values(Column(c.format, None, c.length, c.offset, c.nulls, c.buffer), seen)]
    known = _known(c, seen)
    made, make = _raw(c, known)
    if mark := _MARKS.get(c.marked):
        make = lambda v: list(map(mark, v))
    if known is None:
        return make(made) if make else made
    if make is None:
        return [v if there == "1" else None for v, there in zip(made, known)]
    rest = iter(make(list(itertools.compress(made, map("1".__eq__, known)))))  # (what lies at a NULL's place may be no date at all)
    return [next(rest) if there == "1" else None for there in known]


Field = collections.namedtuple("Field", "name format marked nullable")  # a column of an answer, its type as the C interface names it


class _Made(list):
    """A column's values, made already."""

    def part(self, start, length):
        return _Made(self[start:start + length])


class Answer:
    """A query's answer in Arrow: a stream's bytes, the batches that the node in this process gave (each a `memory.Batch`), or a pyarrow Table.
    `table()` is pyarrow's table of it; its rows as Python's values are read from it where it lies."""

    def __init__(self, stream=b"", batches=None, table=None):
        self._stream, self._batches, self._table, self._read = stream, batches, table, None

    def table(self):
        """It as a pyarrow Table, over the memory it lies in."""
        import pyarrow as pa
        if self._table is None:
            if self._batches:
                self._table = pa.Table.from_batches([pa.RecordBatch._import_from_c(*b.places()) for b in self._batches])
            else:
                self._table = pa.ipc.open_stream(self._stream).read_all() if self._stream else pa.table({})
            self._batches = self._read = None  # (the memory is the table's from here)
        return self._table

    def _parts(self):
        """Its columns' fields, and of each batch how many rows and which columns."""
        if self._read is None:
            try:
                if self._table is not None and self._batches is None:
                    self._batches = _memory().exported(self._table)  # (kept: what is read lies in them)
                self._read = _in_stream(self._stream) if self._batches is None else _memory().in_batches(self._batches)
            except Unknown as e:  # (as pyarrow reads it, where it is installed)
                from .frame import _installed, _shown
                _installed("pyarrow", str(e))
                t = _shown(self.table())
                self._read = [Field(f.name, str(f.type), None, f.nullable) for f in t.schema], [(t.num_rows, [_Made(c.to_pylist()) for c in t.columns])]
        return self._read

    @property
    def fields(self):
        return self._parts()[0]

    @property
    def names(self):
        return [f.name for f in self.fields]

    def __len__(self):
        return sum(count for count, _ in self._parts()[1])

    def tuples(self):
        """Its rows, a tuple each, made as they are taken, some thousands at a time."""
        def pieces():
            for count, columns in self._parts()[1]:
                for at in range(0, count, _AT_ONCE):
                    n = min(_AT_ONCE, count - at)
                    yield _across([values(c.part(at, n)) for c in columns], n)
        return itertools.chain.from_iterable(pieces())

    def columns(self):
        """Its columns, each the list of its values."""
        fields, parts = self._parts()
        return [list(itertools.chain.from_iterable(values(columns[i]) for _, columns in parts)) for i in range(len(fields))]

    def dicts(self):
        """Its rows, a dict each."""
        names = self.names
        if len(self) < 1000 or not names:
            return [dict(zip(names, row)) for row in self.tuples()]
        row = ", ".join(f"v{i}" for i in range(len(names)))  # (a dict written out with its names is made in a third of the time)
        return eval(f"lambda rows: [{{{', '.join(f'{name!r}: v{i}' for i, name in enumerate(names))}}} for {row}, in rows]")(self.tuples())


def read_here(format):
    """`format`, where this file reads its type."""
    if format in _NATIVE or format in _WHOLE or format[:2] in _BEGUN:
        return format
    raise Unknown(f"a column of Arrow's type {format}")


_WHOLE = {"n", "b", "u", "U", "vu", "z", "Z", "vz", "tdD", "tdm", "tin", "+l", "+L", "+m", "+s"}
_BEGUN = {"d:", "ts", "tt", "tD", "w:", "+w"}


def _memory():
    from . import memory  # (Arrow's C interface, for who asks a node in this process, or hands over a pyarrow Table)
    return memory


def marked(metadata):
    """The type that a column's metadata says its bytes stand for."""
    return metadata.get("ARROW:extension:name")


# ---- a stream's bytes, as Arrow's IPC format lays them out: messages, each a flatbuffer that says what its body holds

class _Flat:
    """A table of a flatbuffer: its fields by their numbers in Arrow's schema files."""
    __slots__ = ("held", "at", "slots")

    def __init__(self, held, at):
        self.held, self.at = held, at
        slots = at - struct.unpack_from("<i", held, at)[0]
        self.slots = struct.unpack_from(f"<{struct.unpack_from('<H', held, slots)[0] // 2}H", held, slots)[2:]

    def _place(self, i):
        return self.at + self.slots[i] if i < len(self.slots) and self.slots[i] else None

    def _to(self, i):
        at = self._place(i)
        return at and at + struct.unpack_from("<I", self.held, at)[0]

    def number(self, i, code="<i", default=0):
        at = self._place(i)
        return default if at is None else struct.unpack_from(code, self.held, at)[0]

    def table(self, i):
        at = self._to(i)
        return at and _Flat(self.held, at)

    def text(self, i):
        at = self._to(i)
        return "" if at is None else bytes(self.held[at + 4:at + 4 + struct.unpack_from("<I", self.held, at)[0]]).decode()

    def tables(self, i):
        at = self._to(i)
        places = () if at is None else range(at + 4, at + 4 + 4 * struct.unpack_from("<I", self.held, at)[0], 4)
        return [_Flat(self.held, p + struct.unpack_from("<I", self.held, p)[0]) for p in places]

    def structs(self, i, code):
        at = self._to(i)
        return [] if at is None else list(itertools.islice(struct.iter_unpack(code, self.held[at + 4:at + 4 + struct.calcsize(code) * struct.unpack_from("<I", self.held, at)[0]]), None))


def _stream_format(kind, t):
    """A type of a stream's schema as the C interface names it."""
    unit = lambda default=0: "smun"[t.number(0, "<h", default)]
    if kind == 2:  # Int
        return {8: "Cc", 16: "Ss", 32: "Ii", 64: "Ll"}[t.number(0)][t.number(1, "<?", False)]
    if kind == 3:  # FloatingPoint
        return "efg"[t.number(0, "<h")]
    if kind == 7:  # Decimal
        return f"d:{t.number(0)},{t.number(1)},{t.number(2, default=128)}"
    if kind == 8:  # Date
        return "tdm" if t.number(0, "<h", 1) else "tdD"
    if kind == 9:  # Time
        return "tt" + unit(1)
    if kind == 10:  # Timestamp
        return f"ts{unit()}:{t.text(1)}"
    if kind == 11:  # Interval
        return ("tiM", "tiD", "tin")[t.number(0, "<h")]
    if kind == 15:  # FixedSizeBinary
        return f"w:{t.number(0)}"
    if kind == 16:  # FixedSizeList
        return f"+w:{t.number(0)}"
    if kind == 18:  # Duration
        return "tD" + unit(1)
    return {1: "n", 4: "z", 5: "u", 6: "b", 12: "+l", 13: "+s", 17: "+m", 19: "Z", 20: "U", 21: "+L", 23: "vz", 24: "vu"}.get(kind, f"{kind}")


class _Field:
    """A field of a stream's schema: its name, how it is laid out, and its dictionary's number."""

    def __init__(self, f):
        self.name, self.nullable = f.text(0), f.number(1, "<?", False)
        self.format = read_here(_stream_format(f.number(2, "<B"), f.table(3)))
        self.children = [_Field(c) for c in f.tables(5)]
        self.marked = marked({pair.text(0): pair.text(1) for pair in f.tables(6)})
        said = f.table(4)
        self.words = None if said is None else said.number(0, "<q")
        if said is not None:
            index = said.table(1)
            self.of, self.format = self.format, "i" if index is None else _stream_format(2, index)


def _messages(held):
    at = 0
    while at + 8 <= len(held):
        size, = struct.unpack_from("<i", held, at)
        at += 4
        if size == -1:
            size, = struct.unpack_from("<i", held, at)
            at += 4
        if not size:
            return
        message = _Flat(held[at:at + size], struct.unpack_from("<I", held, at)[0])
        body = at + size
        at = body + message.number(3, "<q")
        yield message.number(1, "<B"), message.table(2), held[body:at]


def _of_message(fields, batch, body, words):
    """A record batch's columns, in the order its nodes and buffers come: a column's own, then its children's."""
    if batch.table(3) is not None:
        raise Unknown("a stream whose batches are compressed")
    nodes, buffers = iter(batch.structs(1, "<qq")), iter(batch.structs(2, "<qq"))
    more = iter(batch.structs(4, "<q"))

    def column(field):
        f = field.format
        length, nulls = next(nodes)
        count = 0 if f == "n" else 1 if f[:2] in ("+s", "+w") else 2 + next(more)[0] if f in ("vu", "vz") else 3 if f in ("u", "z", "U", "Z") else 2
        mine = [body[at:at + size] for at, size in itertools.islice(buffers, count)]

        def buffer(i, size):
            return (mine[i] if size is None else mine[i][:size]) if len(mine[i]) else None
        if field.words is not None:  # (its words came before, in a message of their own)
            return Column(f, field.marked, length, 0, nulls, buffer, words=words.get(field.words, []))
        return Column(f, field.marked, length, 0, nulls, buffer, [(c.name, column(c)) for c in field.children])

    return [column(f) for f in fields]


def _in_stream(held):
    """What `Answer._parts` reads of a stream's bytes."""
    fields, batches, words, named = [], [], {}, {}

    def name(field):
        if field.words is not None:
            named[field.words] = field
        for c in field.children:
            name(c)

    for kind, said, body in _messages(memoryview(held)):
        if kind == 1:  # Schema
            fields = [_Field(f) for f in said.tables(1)]
            for f in fields:
                name(f)
        elif kind == 2:  # DictionaryBatch
            number, whole = said.number(0, "<q"), named[said.number(0, "<q")]
            alone = _Field.__new__(_Field)
            alone.__dict__.update(whole.__dict__, format=whole.of, words=None)
            made = values(_of_message([alone], said.table(1), body, words)[0])
            words[number] = words.get(number, []) + made if said.number(2, "<?", False) else made
        elif kind == 3:  # RecordBatch
            batches.append((said.number(0, "<q"), _of_message(fields, said, body, words)))
        else:
            raise Unknown(f"a stream's message of kind {kind}")
    return [Field(f.name, f.format if f.words is None else f.of, f.marked, f.nullable) for f in fields], batches
