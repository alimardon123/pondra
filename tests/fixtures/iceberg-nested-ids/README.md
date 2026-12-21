# iceberg-nested-ids

An Iceberg table whose nested fields were renamed after its one data file was written, made by `make.py` with
pyiceberg 0.12 (its SQL catalog, then the table's `data/` and `metadata/` copied here). `tests/forms/iceberg_nested_ids.slt`
reads it on every form.

- The struct `loc`: its `lat` is renamed `latitude`; its `lon` is dropped and a new `lon` (another field id) added.
- The struct in the list `pts` and the one in the map `byname`: each has its `label` renamed `name`.

A reader that matches nested fields by name reads NULL for the renamed fields, and the dropped `lon`'s values for the
new one. Read by their field ids (`scan::nested_fields`), they answer as the table's current schema says.
