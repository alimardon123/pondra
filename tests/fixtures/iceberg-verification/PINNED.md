# apache/iceberg-verification, pinned

A copy of [apache/iceberg-verification](https://github.com/apache/iceberg-verification) at commit
`1ef6b840ed5a967718b79f3c8e38403471d9da06` (Apache-2.0: its `LICENSE` and `NOTICE` beside this file): its
`reference-tables/` (without `GenerateTables.java`, which wrote them) and `table-spec/partition-transforms/`, unchanged.

- `node::tests::the_iceberg_reference_tables_read_as_their_expected_rows` reads every snapshot of every reference table
  with `iceberg_scan(…, allow_moved_paths => true)` (Iceberg Java wrote them under `/tmp/iceberg-verification`) and
  compares its rows with the table's `expected/scan.json` by field id.
- `write_iceberg::tests::the_iceberg_partition_transform_cases_give_their_values` runs every partition transform case
  through a write into an Iceberg table and, for bucket and truncate, through PARTITION BY.

To take a newer commit: copy the same two folders over these, change the commit here, and run both tests.
