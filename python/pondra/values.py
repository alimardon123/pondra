"""Arrow's values as Python's. pyarrow makes a date or a time through several Python calls a value, a microsecond or two; NumPy, where it
is installed, makes a column of them in C, some twenty times faster. Everything else is pyarrow's."""
import datetime


def _times(column):
    """The dates or times of a `pyarrow.ChunkedArray` as `to_pylist` gives them, made by NumPy; None where it can't make them."""
    import pyarrow as pa
    t = column.type
    if not (pa.types.is_date32(t) or pa.types.is_timestamp(t) and t.unit != "ns"):  # (a datetime holds no nanoseconds)
        return None
    try:
        import numpy as np
    except ImportError:
        return None
    a = column.to_numpy()  # (a time with a zone as UTC's; a NULL as NaT, which `astype(object)` makes None)
    if a.dtype.kind != "M" or not len(a) or not (np.fmin.reduce(a) >= np.datetime64("0001-01-02") and np.fmax.reduce(a) < np.datetime64("9999-12-31")):
        return None  # (nor a year Python has no date for: pyarrow says so)
    out = a.astype(object).tolist()
    if pa.types.is_date32(t) or not t.tz:
        return out
    zone = pa.lib.string_to_tzinfo(t.tz)
    if zone.utcoffset(None) == datetime.timedelta(0):
        return [None if v is None else v.replace(tzinfo=zone) for v in out]
    return [None if v is None else zone.fromutc(v.replace(tzinfo=zone)) for v in out]


def pylist(column):
    """`column.to_pylist()`."""
    times = _times(column)
    return column.to_pylist() if times is None else times


def dicts(table):
    """`table.to_pylist()`: a dict a row."""
    import pyarrow as pa
    names = table.column_names
    times = {i: made for i, column in enumerate(table.columns) if len(set(names)) == len(names) and (made := _times(column)) is not None}
    for i in times:
        table = table.set_column(i, names[i], pa.nulls(table.num_rows))  # (its key in its place)
    rows = table.to_pylist()
    for i, made in times.items():
        name = names[i]
        for row, value in zip(rows, made):
            row[name] = value
    return rows
