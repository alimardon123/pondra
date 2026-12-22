"""Iceberg tables that ask for a rule of the spec beyond a plain read, made with pyiceberg 0.12 (its deletes by hand:
it writes no equality deletes): tests/forms/iceberg_rules.slt reads them on every form.

  python3 make.py <empty folder>   (then copy the tables it leaves in <folder>/tables here)"""
import json, os, shutil, sys, time, uuid
import pyarrow as pa, pyarrow.parquet as pq
from pyiceberg import manifest as M
from pyiceberg.avro.file import AvroOutputFile
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import DoubleType, IntegerType, ListType, LongType, MapType, NestedField, StringType, StructType

w = sys.argv[1]
os.makedirs(w + "/tables")
cat = SqlCatalog("c", uri=f"sqlite:///{w}/c.db", warehouse=f"file://{w}/wh")
cat.create_namespace("n")
IO = PyArrowFileIO()
o = lambda i, n, t: NestedField(i, n, t, required=False)
fid = lambda n, t, i: pa.field(n, t, True, {"PARQUET:field_id": str(i)})
latest = {}  # table -> its newest metadata file


def table(name, *fields, rows=(), **kw):
    t = cat.create_table("n." + name, schema=Schema(*fields), **kw)
    for r in rows:
        t.append(pa.Table.from_pylist(r, schema=t.schema().as_arrow()))
    return t


def change(t, *steps):
    for s in steps:
        with t.update_schema() as u:
            s(u)


def data_file(path, content, rows, partition, eq=None):
    return M.DataFile.from_args(_table_format_version=2, content=content, file_path="file://" + path, file_format=M.FileFormat.PARQUET, partition=partition, record_count=rows, file_size_in_bytes=os.path.getsize(path),
                                column_sizes={}, value_counts={}, null_value_counts={}, nan_value_counts={}, lower_bounds={}, upper_bounds={}, key_metadata=None, split_offsets=None, equality_ids=eq, sort_order_id=None)


class Deletes(M.ManifestWriterV2):
    content = lambda self: M.ManifestContent.DELETES
    _meta = property(lambda self: {**super()._meta, "content": "deletes"})


def equality_deletes(name, *deletes):
    """A snapshot after `name`'s current one with these equality deletes: (rows, the ids they go by, spec id, partition)."""
    t = cat.load_table("n." + name)
    md, at, meta = t.metadata, t.metadata_location.replace("file://", ""), json.load(open(t.metadata_location.replace("file://", "")))
    here, snap, sid, seq = md.location.replace("file://", ""), md.current_snapshot(), md.current_snapshot().snapshot_id // 2, md.last_sequence_number + 1
    manifests = []
    for rows, ids, spec, partition in deletes:
        p = f"{here}/data/eq-{uuid.uuid4()}.parquet"
        pq.write_table(rows, p)
        f = data_file(p, M.DataFileContent.EQUALITY_DELETES, rows.num_rows, partition, ids)
        f.spec_id = spec
        with Deletes(md.specs()[spec], md.schema(), IO.new_output(f"{md.location}/metadata/{uuid.uuid4()}-m0.avro"), sid, "deflate") as mw:
            mw.add_entry(M.ManifestEntry.from_args(status=M.ManifestEntryStatus.ADDED, snapshot_id=sid, sequence_number=None, file_sequence_number=None, data_file=f))
        manifests.append(mw.to_manifest_file())
    lp = f"{md.location}/metadata/snap-{sid}-0-{uuid.uuid4()}.avro"
    with M.write_manifest_list(format_version=2, output_file=IO.new_output(lp), snapshot_id=sid, parent_snapshot_id=snap.snapshot_id, sequence_number=seq, avro_compression="deflate") as lw:
        lw.add_manifests(snap.manifests(IO) + manifests)
    now = max(int(time.time() * 1000), meta["last-updated-ms"] + 1)
    meta["snapshots"].append({"snapshot-id": sid, "parent-snapshot-id": snap.snapshot_id, "sequence-number": seq, "timestamp-ms": now, "manifest-list": lp, "summary": {"operation": "overwrite"}, "schema-id": meta["current-schema-id"]})
    meta.update({"current-snapshot-id": sid, "last-sequence-number": seq, "last-updated-ms": now, "refs": {"main": {"snapshot-id": sid, "type": "branch"}}})
    new = f"{os.path.dirname(at)}/{int(os.path.basename(at).split('-')[0]) + 1:05}-{uuid.uuid4()}.metadata.json"
    return meta, new


def write(name, made, edit=lambda meta: None):
    meta, new = made
    edit(meta)
    json.dump(meta, open(new, "w"))
    latest[name] = new


# An identity partition's column that no data file holds (a table brought from Hive): p is 1, 2 and NULL.
t = table("hive", o(1, "id", LongType()), o(2, "p", IntegerType()), partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p")))
os.makedirs(w + "/wh/n/hive/data", exist_ok=True)
with t.transaction() as tx, tx.update_snapshot().fast_append() as fa:
    for i, p in ((1, 1), (2, 2), (3, None)):
        f = f"{w}/wh/n/hive/data/{i}.parquet"
        pq.write_table(pa.table({"id": pa.array([i], pa.int64())}, schema=pa.schema([fid("id", pa.int64(), 1)])), f)
        d = data_file(f, M.DataFileContent.DATA, 1, Record(p))
        d.spec_id = 0
        fa.append_data_file(d)

# Partitioned by b since its second spec: an equality delete `a = 'x'` in partition p, and one `a = 'z'` of the first
# spec, which has no partitions, so everywhere.
row = lambda i, a, b: {"id": i, "a": a, "b": b}
abc = [o(1, "id", LongType()), o(2, "a", StringType()), o(3, "b", StringType())]
t = table("parts", *abc, properties={"write.object-storage.enabled": "true", "write.object-storage.partitioned-paths": "false"})  # (no `b=p` in its files' paths)
with t.update_spec() as u:
    u.add_field("b", IdentityTransform(), "b")
t.append(pa.Table.from_pylist([row(1, "x", "p"), row(2, "x", "q"), row(3, "y", "p"), row(4, "z", "q"), row(5, "z", "p")], schema=t.schema().as_arrow()))
a_is = lambda v: pa.table({"a": [v]}, schema=pa.schema([fid("a", pa.string(), 2)]))
write("parts", equality_deletes("parts", (a_is("x"), [2], 1, Record("p")), (a_is("z"), [2], 0, Record())))

# An equality delete `a = 'x' AND b = 'p'` (row 1), then a and b swapped their names.
table("swapped", *abc, rows=[[row(1, "x", "p"), row(2, "p", "x"), row(3, "y", "y")]])
swap = {"a": "b", "b": "a"}


def swapped(meta):  # (a schema after the current one, as an engine's two renames leave it)
    old = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    new = json.loads(json.dumps(old))
    new["schema-id"] = old["schema-id"] + 1
    for f in new["fields"]:
        f["name"] = swap.get(f["name"], f["name"])
    meta["schemas"].append(new)
    meta["current-schema-id"] = new["schema-id"]


write("swapped", equality_deletes("swapped", (pa.table({"a": ["x"], "b": ["p"]}, schema=pa.schema([fid("a", pa.string(), 2), fid("b", pa.string(), 3)])), [2, 3], 0, Record())), swapped)

# Structs in a list, in a map and alone, changed after their file was written: in the list a and b swap names, in the map
# a is dropped and another a added, and the one alone has only a field added since.
two = lambda a, b: StructType(o(a, "a", IntegerType()), o(b, "b", IntegerType()))
t = table("nested", o(1, "id", LongType()), o(2, "ls", ListType(30, two(20, 21), element_required=False)), o(3, "m", MapType(40, StringType(), 41, two(42, 43), value_required=False)), o(4, "s", StructType(o(50, "a", IntegerType()))),
          rows=[[{"id": 1, "ls": [{"a": 1, "b": 2}], "m": [("k", {"a": 3, "b": 4})], "s": {"a": 5}}, {"id": 2, "ls": None, "m": None, "s": None}]])
change(t, lambda u: u.rename_column("ls.element.a", "t"), lambda u: u.rename_column("ls.element.b", "a"), lambda u: u.rename_column("ls.element.t", "b"),
       lambda u: u.delete_column("m.value.a"), lambda u: u.add_column(("m", "value", "a"), StringType()), lambda u: u.add_column(("s", "c"), StringType()), lambda u: u.delete_column("s.a"))
now = cat.load_table("n.nested")
now.append(pa.Table.from_pylist([{"id": 3, "ls": [{"b": 10, "a": 20}], "m": [("j", {"b": 30, "a": "new"})], "s": {"c": "c"}}], schema=now.schema().as_arrow()))

# A file written without field ids, taken in by a name mapping (`add_files`); then a field of its struct renamed.
xy = lambda x, y: StructType(o(x, "x", IntegerType()), o(y, "y", StringType()))
t = table("mapped", o(1, "id", LongType()), o(2, "s", xy(10, 11)), o(3, "ls", ListType(12, xy(13, 14), element_required=False)), o(4, "m", MapType(15, StringType(), 16, xy(17, 18), value_required=False)))
st = pa.struct([("x", pa.int32()), ("y", pa.string())])
os.makedirs(w + "/wh/n/mapped/data", exist_ok=True)
pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "s": pa.array([{"x": 1, "y": "one"}, None], st), "ls": pa.array([[{"x": 2, "y": "two"}], []], pa.list_(st)), "m": pa.array([[("k", {"x": 3, "y": "three"})], None], pa.map_(pa.string(), st))}), w + "/wh/n/mapped/data/raw.parquet")
t.add_files([f"file://{w}/wh/n/mapped/data/raw.parquet"])
change(t, lambda u: u.rename_column("s.x", "xx"), lambda u: u.rename_column("ls.element.y", "yy"))

# Sixteen columns and more (a top-N of it filters as it decodes), and a struct whose fields changed after its file was
# written: one renamed, one no longer required, one added, a struct in it with a field renamed, and a map.
t = table("wide", o(1, "id", LongType()), *(o(i, f"c{i}", IntegerType()) for i in range(2, 17)),
          o(17, "loc", StructType(o(20, "lat", DoubleType()), NestedField(21, "lon", DoubleType(), required=True), o(22, "at", StructType(o(23, "zone", StringType()))), o(24, "tags", MapType(25, StringType(), 26, IntegerType(), value_required=False)))))
place = lambda lat, lon, zone, k: {"lat": lat, "lon": lon, "at": {"zone": zone}, "tags": [("k", k)]}
t.append(pa.Table.from_pylist([{"id": i, **{f"c{n}": i for n in range(2, 17)}, "loc": loc} for i, loc in enumerate([place(52.5, 13.4, "CET", 1), None, place(-33.9, 151.2, "AEST", 2), place(48.9, 2.4, "CET", 2)], 1)], schema=t.schema().as_arrow()))
change(t, lambda u: u.rename_column("loc.lat", "latitude"), lambda u: u.make_column_optional("loc.lon"), lambda u: u.add_column(("loc", "alt"), DoubleType()), lambda u: u.rename_column("loc.at.zone", "tz"))

# A table made v3 after its first rows (pyiceberg writes no v3: its manifest list by hand): id 7's file is of a manifest with
# no first row id, from before; ids 1 and 2's was deleted, its entry still in the manifest of ids 3 to 5's, whose first row
# id is 10; id 6's manifest has 13.
t = table("upgraded", abc[0], rows=[[{"id": i} for i in ids] for ids in ((7,), (1, 2), (3, 4, 5), (6,))])
md, snap = t.metadata, t.metadata.current_snapshot()
manifests = {f.data_file.record_count if f.data_file.record_count > 1 else m.sequence_number * 10: (m, f) for m in snap.manifests(IO) for f in m.fetch_manifest_entry(IO)}


def of_entries(sequence, *entries):
    with M.ManifestWriterV2(md.specs()[0], md.schema(), IO.new_output(f"{md.location}/metadata/{uuid.uuid4()}-m0.avro"), snap.snapshot_id, "deflate") as mw:
        for status, e in entries:
            mw.add_entry(M.ManifestEntry.from_args(status=status, snapshot_id=e.snapshot_id, sequence_number=e.sequence_number, file_sequence_number=e.sequence_number, data_file=e.data_file))
    m = mw.to_manifest_file()
    m.sequence_number = sequence
    return m


kept = of_entries(4, (M.ManifestEntryStatus.DELETED, manifests[2][1]), (M.ManifestEntryStatus.EXISTING, manifests[3][1]))
listed = [(manifests[10][0], None), (kept, 10), (manifests[40][0], 13)]
v3 = Schema(*M.MANIFEST_LIST_FILE_SCHEMAS[2].fields, o(520, "first_row_id", LongType()))
lp = f"{md.location}/metadata/snap-{snap.snapshot_id}-1-{uuid.uuid4()}.avro"
with AvroOutputFile(IO.new_output(lp), v3, "manifest_file", metadata={"format-version": "3"}) as out:
    out.write_block([Record(*(getattr(m, f.name) for f in v3.fields[:-1]), first) for m, first in listed])
meta = json.load(open(t.metadata_location.replace("file://", "")))
meta.update({"format-version": 3, "next-row-id": 14})
next(s for s in meta["snapshots"] if s["snapshot-id"] == snap.snapshot_id).update({"manifest-list": lp, "first-row-id": 10, "added-rows": 1})
write("upgraded", (meta, t.metadata_location.replace("file://", "").replace("/00004-", "/00005-")))

# Each table with its newest metadata file alone, and what its snapshot names.
for name in ("hive", "parts", "swapped", "nested", "mapped", "wide", "upgraded"):
    at = latest.get(name) or cat.load_table("n." + name).metadata_location.replace("file://", "")
    meta = json.load(open(at))
    snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    meta["snapshots"], meta["metadata-log"], meta["snapshot-log"] = [snap], [], []
    to = f"{w}/tables/{name}"
    os.makedirs(to + "/metadata")
    json.dump(meta, open(f"{to}/metadata/{os.path.basename(at)}", "w"))
    lists = [snap["manifest-list"]]
    manifests = [m.manifest_path for m in M.read_manifest_list(IO.new_input(lists[0]))]
    for p in lists + manifests:
        shutil.copy(p.replace("file://", ""), to + "/metadata/")
    shutil.copytree(f"{w}/wh/n/{name}/data", to + "/data")
    if name not in latest:
        print(name, cat.load_table("n." + name).scan().to_arrow().to_pylist())
