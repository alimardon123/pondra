"""An Iceberg table whose nested fields were renamed after its file was written, made with pyiceberg 0.12:
tests/forms/iceberg_nested_ids.slt reads it on every form. Its struct `loc`'s `lat` is renamed `latitude`, its `lon`
dropped and a new `lon` added; the struct in the list `pts` and the map `byname` each have `label` renamed `name`.
A reader that matches nested fields by name reads NULL for the renamed ones, and the old `lon`'s values for the new.

  python3 make.py <empty folder>   (then copy <folder>/wh/n/t's data/ and metadata/ here)"""
import os, sys
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, ListType, LongType, MapType, NestedField, StringType, StructType

w = sys.argv[1]
os.makedirs(w, exist_ok=True)
cat = SqlCatalog("c", uri=f"sqlite:///{w}/c.db", warehouse=f"file://{w}/wh")
cat.create_namespace("n")
point = lambda a, b: StructType(NestedField(a, "x", DoubleType(), required=False), NestedField(b, "label", StringType(), required=False))
schema = Schema(NestedField(1, "id", LongType(), required=True),
                NestedField(2, "loc", StructType(NestedField(20, "lat", DoubleType(), required=False), NestedField(21, "lon", DoubleType(), required=False)), required=False),
                NestedField(3, "pts", ListType(30, point(31, 32), element_required=False), required=False),
                NestedField(4, "byname", MapType(40, StringType(), 41, point(42, 43), value_required=False), required=False))
t = cat.create_table("n.t", schema=schema)
t.append(pa.Table.from_pylist([
    {"id": 1, "loc": {"lat": 40.5, "lon": -74.0}, "pts": [{"x": 1.5, "label": "a"}, {"x": 2.5, "label": "b"}], "byname": [("k", {"x": 9.0, "label": "m"})]},
    {"id": 2, "loc": None, "pts": [{"x": None, "label": "c"}], "byname": [("j", {"x": 7.0, "label": None})]},
], schema=t.schema().as_arrow()))
with t.update_schema() as u:
    u.rename_column("loc.lat", "latitude")
    u.delete_column("loc.lon")
    u.rename_column("pts.element.label", "name")
    u.rename_column("byname.value.label", "name")
with t.update_schema() as u:
    u.add_column(("loc", "lon"), DoubleType())
print(cat.load_table("n.t").schema())
