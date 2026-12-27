# Types and values

The invariants to read before changing enum, VARCHAR(n), uuid and JSON columns, casts, a value its column can't take (`types.rs`, `casts.rs`, `pg_json*.rs`, `defaults.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

242. **An enum column holds text, and every door checks its labels** (`types.rs`): a table keeps its
   enum columns' labels (`TableMeta::enums`, by stored name), so `defaults::check` (every door,
   invariant 130) refuses a value they don't list without reading anything else (22P02, a
   `Violation`, so a group's appends are checked one by one). `ALTER TYPE … ADD VALUE` adds the label
   to every table using the type in the type's own commit; a label is never renamed or taken away,
   since files are never rewritten. Casts to a type and `enum_range` become text where SQL comes in
   (`types::rewrite`, after the macros). `harness.py enums`.
293. **A cast to an integer rounds a fraction as Postgres and DuckDB do** (`casts.rs`): a decimal half
   away from zero (`CAST(2.5 AS INT)` is 3, -2.5 is -3), a float half to even (`2.5::DOUBLE::INT`
   is 2, 3.5 is 4); Arrow's cast drops it. `casts::Rounds`, an analyzer rule after type coercion,
   puts `pondra_whole` in every `CAST`, `::`, `TRY_CAST` and `arrow_cast` of a decimal with places
   or a float to an integer type, the casts coercion adds included, so every node, view and door
   plans it alike; a value written into an integer column is rounded the same way (`casts::into`, through
   `query::strict`: an UPDATE's and a MERGE's rows too, `change::part`, a folded constant and `setval`; JSON rows
   at `/append` and from a topic, `json_rows`, exact past 2^53), so a key an `ON CONFLICT` or a MERGE checks is
   the key written. Spark's and Polars' names cut it toward zero, as those tools do: a session in Spark's
   dialect (`Rounds` puts `pondra_truncate` there instead), `spark_sql('…')`'s casts and `DIV` (`sparksql`),
   and the frames' casts to an integer (`_cast_sql`, `castSql`: Python's and JavaScript's write the same
   text). `harness.py found`: "a cast of a decimal to an integer rounds…"; `pkey`: "a MERGE that
   compares a key in another type…" (a MERGE wrote 7002.5 as 7002, an INSERT as 7003); `sparksql`: the
   casts that cut; `frames_check.py`: a frame's casts == Polars.
298. **A VARCHAR(n) holds at most n characters, and every door checks it** (`types.rs`,
   `TableMeta::sql_types`: `varchar(n)` by stored name, as a uuid is kept; ADD COLUMN and `LIKE`
   keep it): `defaults::check` refuses a longer value with Postgres's 22001, but for trailing
   spaces, cut to n as Postgres cuts them (`rules::typed::as_held`), so the Postgres port's typmod n + 4
   holds for every value (`pg::typmod`; a named enum column goes as its type's oid). A moment held as its places (`timestamp(p)`, `timestamptz(p)`, `time(p)`, p 0 to 6; `type_names::places`) has each value rounded (`type_names::rounded_to`: a timestamp of 6 is as its storage) to p digits as it is written (`rules::typed::rounded`, in `as_held`; `interval_math::in_places`, half up for a TIME and never to 24:00:00), at every door, before its keys are looked up or locked (MERGE's key lookup is skipped for such a key: `change::compared_as_keys`). Its storage is the plain type's, and `ALTER … TYPE` with fewer digits looks at the rows as a shorter length does (`ddl::narrowed`; 22008).
   A longer length is taken at once (`ALTER
   COLUMN … TYPE VARCHAR(m)`, m ≥ n, or to text, which drops it); a shorter one, or a first one on text, is taken once its rows
   fit it, and `ddl::rows_fit` counts those that don't (22001, the entry kept as it was): the rows are looked at as SET NOT
   NULL's are (`constraints::held_from_now`), and a transaction's ALTER of it runs at once (`txn::alter_kept`). `CREATE OR ALTER
   TABLE` does the same (`objects.rs`); a text column never becomes a uuid, JSON or jsonb (42804). `CHAR(n)` is still plain text. `harness.py ddlgaps`:
   "VARCHAR(n): a longer value refused (22001) by INSERT, Postgres, UPDATE, MERGE, COPY, an append and
   an added column…".
396. **A uuid column holds one spelling, and every door checks it** (`types.rs`,
   `TableMeta::sql_types`): lower case with hyphens, so it compares, sorts and joins as text;
   `defaults::check` refuses anything else (22P02). SQL reads the other spellings Postgres takes as it
   does, found by their place in the statement, never by their text (`pg_types::rewrite`: a cast, a
   string compared with a uuid or written into one), and so do key lookups (`serve::point`), the
   Postgres port's COPY (`types::spelled`) and every other door's rows (`typed::as_held`). A column becomes a uuid only when made (42804 after): its
   rows were never checked. The Postgres port sends a column it traces to a uuid as Postgres's `uuid`
   (`pg_types::typed`, oid 2950), and Describe and the answer agree. `harness.py uuids`: "SQL reads
   upper case, braces and no hyphens as Postgres does…" (a key lookup found nothing before
   `serve::point` read its key so), "what isn't a uuid … is refused 22P02 by every write door…".
663. **A row is the same row by whichever door it comes** (`json_rows.rs`, `rules/typed.rs`): `/append`'s JSON, Kafka's
   rows and COPY INTO read a value as INSERT reads its text (`fit::strict_to`). arrow's JSON decoder does so for some types
   alone: it cuts a DECIMAL where INSERT rounds, makes a byte of a BYTEA's odd last digit and knows few spellings of a
   date, a time, an instant and a boolean, so `given_as` says which columns it reads as text, those of the last kind only
   once a batch is refused. A BYTEA in JSON is its bytes in hexadecimal; a number in a moment's column is its count. A
   uuid is written the one way from any of Postgres's spellings by `typed::as_held`, a delete marker's too.
   `cargo test --lib json_rows:: rows_by_any_door`.
402. **A JSON or JSONB column holds the text as written, and every write door checks it** (22P02). The
   Postgres port types it 114 or 3802. Postgres's JSON operators and functions answer as Postgres 16 does,
   refusals by SQLSTATE; they are planned ahead of datafusion-functions-json's, and only for text
   (`pg_json.rs`, `pg_json_make.rs`, `pg_json_edit.rs`, `pg_json_sets.rs`). `harness.py jsons`,
   `jsonedits`, `jsonfns`.
433. **A value its column can't take is refused with Postgres's words and code, at every door** (`casts::into`,
   `write::cast_given`): text that doesn't parse is 22P02 `invalid input syntax for type integer: "abc"`, text out of
   range 22003 `value "…" is out of range for type integer`, a number out of range 22003 `integer out of range`
   (`smallint`, `bigint`; `numeric field overflow` for a decimal); never a quiet NULL, never Arrow's words. INSERT, a
   bulk INSERT, COPY INTO, the Postgres port's COPY, setval and a DEFAULT's check all cast through `casts::into`, and
   a new write path does too. A value of a CSV or JSON file that its column doesn't take is refused where the file is read
   (`file_refusals`), so a query of the file says the same words, with the file, the column and, where the column's type is
   the guess of the first rows, the option that names another. `cargo test --lib casts:: codes:: file_refusals::`, harness
   `loads`, `found`.
654. **A row door refuses a name the table lacks, and never drops a value without a word** (`Writer::left_out`, `Writer::read_sent`,
   ADR-177): `/append` (a node's, a page's) and DoPut answer 42703 in INSERT's words (`rules::rows::no_column`) for a column, or a
   STRUCT's field however deep, that the table hasn't, and write nothing of the batch. They look at the table as it is now first
   (`Writer::as_now`): a column added through another node may not be here yet. Only `ignore_unknown` leaves the name out.
   Kafka's records and COPY INTO's JSON files leave it out, as said there.
   `cargo test --lib a_key_with_no_column`, `a_field_a_cast_would_leave_out`; harness `alter`, `flight`, `followers`.
667. **A STRUCT's fields go by their names wherever one STRUCT becomes another** (`leaves::places`, for a query's cast, `rules::fit::strict`'s
   and `left_out`): as written, else in any letters' case; one the value lacks is NULL; by position only where they are as many
   and no name is in both, or the value is a ROW, whose fields are c0, c1, … inside; else 42846. Arrow's kernel pairs them by position as soon as one is lacking, and
   DataFusion's cast by name: `placed` puts the fields where they go first, so both agree. Never hand a STRUCT to either without it.
   Two STRUCTs made one type (a UNION, a list, CASE, an argument, a comparison) have the first's fields and then the other's:
   `struct_coercion` in the changed `datafusion-expr-common`. Ask `nested_struct::can_cast` whether a value has a cast, not Arrow's
   `can_cast_types`.
   `cargo test --lib a_structs_fields_go_where`; `tests/forms/struct_by_name.slt`, `struct_union.slt`.
