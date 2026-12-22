# iceberg-rules

Iceberg tables whose reading takes a rule of the spec beyond a plain read, made by `make.py` with pyiceberg 0.12 (the
equality deletes by hand: it writes none), each with its newest metadata file alone. `tests/forms/iceberg_rules.slt`
reads them on every form; DuckDB reads each as that file expects.

- `hive`: partitioned by identity(`p`), and no data file holds `p` (a table brought from Hive): its value is in the manifest.
- `parts`: partitioned by `b` since its second spec. An equality delete `a = 'x'` in partition `p`, and one `a = 'z'` of
  the first spec, which has no partitions: it is for every file.
- `swapped`: an equality delete by `a` and `b`, which have swapped names since.
- `nested`: structs in a list (their two fields' names swapped), in a map (`a` dropped, another `a` added) and alone (all of
  its fields replaced) since the first file. pyiceberg's Arrow schema makes the lists `LargeList` in the files.
- `mapped`: a file written without field ids, taken in by the table's name mapping, two nested fields renamed since.
- `wide`: sixteen columns and more, and a struct whose fields changed after its file was written: one renamed, one no
  longer required, one added, a struct in it with a field renamed; and a map in it.
- `upgraded`: made v3 after its first rows (its manifest list by hand: pyiceberg writes no v3), one file of before with no
  row ids, and a manifest that still lists a deleted file before one whose rows have the ids it would have had.
