//! Pondra: a streamhouse in one binary (see ADR-002 to ADR-005).
//! Object storage — a local dir or s3://bucket/prefix (S3, R2, MinIO) — is the only state.
#![recursion_limit = "256"] // (the Send check of a query's future, many awaits deep)

// On a page, `tokio` is the stand-in in `web/tokio`, under its own name in Cargo.toml: this makes it `tokio` for every
// module, as the native build's dependency is.
#[cfg(target_arch = "wasm32")]
extern crate pondra_tokio_web as tokio;

// The parts every build has, a browser's too (feature `server` off): SQL's functions and
// rewrites that need no lake.
pub mod finish;
pub use pondra_base::env;
pub use pondra_base::lifecycle;
pub use pondra_base::machine;
pub use pondra_base::clock;
#[cfg(any(feature = "spark", feature = "doors"))] use pondra_base::cipher; // (Spark SQL's AES and the node's install: `sparksql::aes`, `node/run.rs`)
// The sim (redesign step 3): a cluster's members in one process, on a test's paused time, with faults placed on purpose.
#[cfg(all(feature = "doors", any(test, feature = "sim")))] pub mod sim;
#[cfg(feature = "lake")] pub use pondra_base::net;
#[cfg(feature = "lake")] pub use pondra_base::scratch;
pub use pondra_base::node_state;
pub use pondra_base::registry;
pub use pondra_base::settings;
use pondra_base::store_says;
pub use pondra_base::lists;
pub mod fsum;
pub mod fvar;
pub mod avg;
mod hll;
mod held_states;
mod quantile_sketch;
mod string_agg;
mod ordered_aggs;
mod own_order;
mod distinct;
pub mod casts;
pub mod intervals;
pub mod xlsx;
pub use pondra_base::answer;
use pondra_base::from_json;
pub mod engine;
pub mod in_task;
#[cfg(feature = "lake")] pub mod page; // (a page is a member on the core's lake, one per module)
pub mod request_body;
pub use pondra_base::text;
#[cfg(feature = "lake")] pub(crate) use pondra_base::alike;
pub use pondra_base::hashes;
use pondra_base::hll_registers;
use pondra_base::words;
use pondra_base::ledger;
pub use pondra_base::reaches;
use pondra_base::lake_state;
pub use pondra_base::column;
pub use pondra_base::memo;
use pondra_base::walk;
use pondra_base::grouping;
use pondra_base::{array_query, balanced, extremes, interval_math, interval_text, order_keys, row_values, united};
// The statements 1.1 brings, refused by name in every form (`page.rs` and the node read the same list).
mod kept;
mod kept_order;
// The statements refused by their words, each with what to write instead: the registry's refusals section.
mod refusals;
pub mod extension;
#[cfg_attr(not(feature = "wasm-host"), allow(dead_code))] mod ext_requires; // (what an installed extension requires of the others, P2: INSTALL and UNINSTALL check it)
#[cfg(feature = "lake")] mod pg_crypto; // (gen_random_bytes and hmac: the host's crypto, its own set of functions)
pub mod built_in_already; // (Postgres's built-in extensions and OWNER TO notices: set.rs asks it, as it asks `extension`)
pub mod ext_names;
mod file_shape;
mod file_types;
mod file_numbers;
mod file_refusals;
mod json_guess;
mod json_lines;
mod unpacked;
use pondra_base::ext_spec;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its entries are the lake's extensions')
mod table_formats;
use pondra_catalog::column_types;
// How SQL reaches a column type whose storage isn't its text: the engine's planners over the catalog's `column_types`.
mod collations; // (COLLATE: taken where it is the order text has, else noticed or refused)
mod column_sql;
use pondra_catalog::file_formats;
pub use pondra_catalog::lake_files;
pub use pondra_catalog::sketch;
mod asof;
mod correlated;
mod outer_rows;
mod outer_totals; // (an outer query's total inside a subquery, refused by name: `planned_in` asks and checks)
mod pushed;
mod sifted;
mod star_names; // (an item named as a column a `*` beside it gives)
mod steady;
mod explain;
#[cfg(feature = "lake")] mod explain_view;
mod multiply;
mod one_set; // (counts of one column under several FILTERs share one set: `count_distinct_by`)
mod divide;
mod shifts; // (what stands in for a row lead and lag don't find, and a constant default's type)
mod div;
mod stamp_text;
mod time_text;
mod letter_case;
mod rounds;
mod radix;
#[cfg(feature = "spark")]
mod sparksql;
use pondra_base::parsed;
use pondra_base::context;
use pondra_base::mentioned;
use pondra_base::languages;
use pondra_base::dialect;
use pondra_base::passes;
mod past_names;
mod change_feed;
mod decimal_text; // (a column of DECIMALs written as text at once)
mod diff;
mod redirect;
mod diff_steps;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
mod expander;
mod front;
mod beside_rows;
mod twins;
mod headings;
use pondra_base::codes;
use pondra_base::needs;
mod dialect_fns;
mod duck_json;
mod duck_dates;
mod duck_structs;
mod duck_math;
mod date_bins;
mod days;
mod quantiles;
mod modes; // (mode(x): each value counted once for its group, in one table of all the groups')
mod duck_aggs;
mod duck_names;
mod duck_scalars;
mod duck_lists;
mod series; // (a series' moments, counted in microseconds)
mod duck_list_aggs;
mod duck_misc;
mod dialect_stmts;
mod duck_text;
mod duck_types;
mod asks;
mod friendly;
mod function_texts;
mod sort_names;
mod mixed;
mod moment_format; // (a format of digits, names and plain text: read once, a column written or read by it)
mod moment_text; // (a column of timestamps or times written as text at once)
mod meant;
mod series_rows;
mod matcher;
mod pattern;
mod lateral;
mod unnest_deep;
mod brackets; // (`(id)::text`: a name read without the brackets round it, before a pass looks for a column)
mod dotted_keys; // (`payload.userId`: a key read by a dot kept as it is written, before a name is folded)
mod folded; // (a name written without quotes read in lower case, before a pass compares it)
mod using; // (the one column a join by names makes, `USING (k)`: the front's pass)
mod scopes; // (the walk of a statement's scopes, a query at a time: `Scopes`, which `using` implements)
mod untyped; // (texts of no type yet, where Postgres gives them one: a FROM's function's arguments, VALUES, CASE, UNION)
mod quoted_numbers; // (a quoted number where a number belongs: a LIMIT's or a window's offset by a rule, a call's once refused)
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's rewrites, as friendly.rs calls them: a node's statements)
mod leaves;
mod narrowed;
mod quantified;
mod quoted;
mod tried;
mod list_reduce;
mod sort_by;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the one writer of a measures query: the front's pass and a node's doors call it)
mod measure_query;
mod measure_views;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
mod measures;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a measure at a changed context, AT (…): the front's pass)
mod at;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the checks on a query's SQL, an aggregate across a join and a hand-computed measure: the front's pass)
mod agent_checks;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a query of a table reads a view kept in its commits, the front's pass: S2)
mod rollups;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the rows behind a number, written by the front's pass)
mod behind;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (views with measures joined to each other: drill-across, the front's pass)
mod across;
#[cfg(feature = "lake")] mod publish; // (a schema as a diagram or a model file: SHOW CREATE's publishers)
#[cfg(feature = "lake")] mod ossie; // (Apache Ossie's semantic model, written by the publisher `ossie`)
mod about;
mod questions;
// Postgres's JSON and text functions: every session has them (the `postgres` extension: `pg_functions::POSTGRES`), a page's too.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_formats;
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_functions;
mod pg_column_types;
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_json;
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_json_make;
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_json_edit;
mod pg_json_sets;
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
mod pg_text;
mod pg_casts;
mod pg_trace;
pub mod pg_bytea;
mod lifted;
use pondra_base::type_names; // (one name for each type, `base/src/type_names.rs`: its SqlNames lays them over DataFusion's tables of columns)
mod one_row;
mod long_cases; // (a long CASE of one column's values, as one lookup)
mod long_lists; // (a long list written out, as the one text its type reads)
mod short_lists; // (an alias's or a WITH's list of names, shorter than what it names)
mod true_keys;
mod whole_groups; // (a GROUP BY's plain keys beside ROLLUP and its like, a set of their own before DataFusion plans it)
mod dropped_clauses; // (a FILTER, DISTINCT or OVER beside a function that takes none, refused before DataFusion plans it without)
mod whole_windows; // (each window call's whole window, written out before DataFusion plans it)
mod whole_rows; // (a FROM item's name as its row, where the planner refuses it: Postgres's; `planned_in`)
mod whole_table; // (`TABLE t`, a query of all a table's rows: `SELECT * FROM t` before a parse)
mod unnest_rows; // (a volatile item beside an unnest drawn for each row it makes, as Postgres draws it: `optimize::analyzer_rules_with`)
#[cfg(feature = "lake")] mod numbers_in_turn;
#[cfg(feature = "lake")] mod numbers_in_order;
#[cfg(feature = "lake")] mod slices;
mod set_all;
mod checked;
mod decimal_sums;
mod bound; // (a statement's parameters put into its plan)
mod undecided; // (an AND's and an OR's parts, each worked out on the rows the others leave)
mod optimize;
mod or_ranges;
mod by_days; // (a filter on a moment's date asked of the moment: a range of a column)
mod shown;
mod in_turn;
mod unread;
mod few_groups;
mod batch_sums; // (what a batch gives each group, added up once for all its aggregates)
mod few_values; // (a `count(DISTINCT x)` of few values in one grouping, not two)
mod places; // (a row's group by where its keys' values lie)
mod texts; // (a key column's texts as words of 128 bits)
mod sets_once; // (a ROLLUP's few groups found once, by all its keys)
mod range_join; // (a join by a comparison: the rows a row meets are looked up, not compared one by one)
mod packed_sort; // (a sort whose keys are packed into one number a row)
mod window_frames; // (an aggregate over a frame of the rows around each, for `windows_by_batch`)
mod windows_whole; // (a window whose functions read whole groups, answered many groups at a time)
mod first_values; // (`first_value` and `last_value` of each group by packed keys: `arg_max`)
mod windows_by_batch; // (a window over rows sorted by group, answered a batch at a time: DataFusion's stays for the rest)
mod best_rows; // (each group's best few rows held before the sort of a `row_number() … <= 3`: beside `first_rows`)
mod any_groups; // (the groups a LIMIT with no ORDER BY gives, picked before they are made)
mod first_rows; // (each group's first row held before the sort of a `row_number() … = 1`)
mod nans;
mod true_orders;
mod csv_guess;
mod cut_first; // (a LIMIT's and an OFFSET's rows are cut before another order sorts them: where `true_orders` has the sorts placed)
mod merge_joins; // (a sort-merge join's condition reads the columns it names: a query run again when memory ran out has them)
mod struct_nulls;
mod zeros_in;
mod sql_order;
mod jsonb_order;
mod zones;
mod similar_to;
mod pg_regex; // (Postgres's regex escapes the regex crate refuses, as its patterns and SIMILAR TO's)
mod held;
mod keys_once; // (the side of a semi join hands each key on about once)
mod keys_below;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (as `narrow`: the scan it asks is the lake's)
mod kept_keys;
mod left_out;
mod row_keys;
mod keys_first;
mod best_pages;
#[cfg(feature = "lake")] mod word_lists; // (a scan of files asks their word lists what its filter asks: ADR-138)
mod same_names;
mod same_values; // (whether a plan whose select lists were moved still gives the values it gave)
mod another_value;
mod apart;
mod late_rows;
mod eager;
mod pivoted; // (a pivot of CASEs summed once by what its conditions read, then turned)
mod from_last; // (a top-N's first batch from its last row, where the newest came last)
mod page_first; // (a page of a LEFT JOIN's rows, taken before the join)
#[cfg(feature = "lake")]
mod linked; // (a page's JOIN by an enforced FOREIGN KEY, as the LEFT JOIN it is)
mod morsels;
mod median;
mod nested_rows; // (the side a nested loop join holds is read once, in memory or on disk)
mod reuse;
mod named_once;
mod stays; // (the conditions that don't go below a step)
use pondra_catalog::bounds;
use pondra_catalog::data_file;
use pondra_catalog::scan;
use pondra_catalog::narrow;
use pondra_catalog::lanes;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page reads with it from step 4i-3)
mod reach;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page reads with it from step 4i-3)
mod read_delta;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a write's rules: a node makes its table from its entry; a page's come with `shape`)
mod rules;
use pondra_catalog::table_record;

// A node: the catalog in the bucket, the doors, the cluster and the command line (`cli.rs`).
// Feature `server`, on by default; every module the node is made of is one of these.
#[cfg(feature = "doors")] pub mod cli;
#[cfg(feature = "doors")] use pondra_platform::os; // (the native machine: the program's and a library's process install it)
#[cfg(feature = "doors")] pub use pondra_platform::folders; // (a machine's folders: `hosted.rs` installs them)
#[cfg(feature = "lake")] mod adopt;
#[cfg(feature = "lake")] mod agent;
#[cfg(feature = "lake")] mod app;
#[cfg(feature = "lake")] mod audit;
#[cfg(feature = "lake")] mod authored;
#[cfg(feature = "lake")] mod ai;
#[cfg(feature = "lake")] mod avro;
#[cfg(feature = "lake")] mod backup;
#[cfg(feature = "lake")] mod branch;
#[cfg(feature = "lake")] use pondra_catalog::bridge;
#[cfg(feature = "lake")] mod rerun;
#[cfg(feature = "lake")] mod view_clauses;
#[cfg(feature = "lake")] mod time_steps;
#[cfg(feature = "lake")] mod together; // (writes that wait for the lake's lock, checked side by side and landed in one commit)
#[cfg(feature = "lake")] mod top;
#[cfg(feature = "lake")] mod rules_of_change; // (how each kind of plan node takes a change, and a view's way from its plan: step 11, G1)
#[cfg(feature = "lake")] mod by_difference; // (a GROUP BY view takes an UPDATE or a DELETE by its difference: ADR-208)
#[cfg(feature = "lake")] mod by_key; // (a keyed table's rows parted in one pass, in key order: `tier::keyed_files`)
#[cfg(feature = "lake")] mod versions; // (each key's versions from commits, or its first row: SCD types 2 and 0, M10b)
#[cfg(feature = "lake")] use pondra_catalog::replica;
#[cfg(feature = "lake")] use pondra_catalog::records; // (the catalog's record scheme: every prefix, and whose it is)
#[cfg(feature = "lake")] mod auth;
#[cfg(feature = "lake")] mod rights; // (what a principal may do, decided in one place: step 6)
#[cfg(feature = "lake")] mod row_filter; // (a grant's filter on its rows: checked when set, filled in for its reader)
#[cfg(feature = "lake")] mod row_scan; // (a table read under a grant's filter on its rows: `query::Guarded`'s scan)
#[cfg(feature = "lake")] use pondra_platform::budget;
#[cfg(feature = "lake")] use pondra_base::buckets; // (what opens a lake's bucket: the hosts fill it, `hosted`)
#[cfg(feature = "lake")] mod hosted;
#[cfg(feature = "lake")] use pondra_base::byte_range;
#[cfg(feature = "lake")] use pondra_catalog::cache;
#[cfg(feature = "lake")] mod catalogs;
#[cfg(feature = "lake")] mod change;
#[cfg(feature = "lake")] mod follow; // (one follow reader for /watch, Flight and MCP: step 13-3)
#[cfg(feature = "lake")] mod copy;
#[cfg(feature = "lake")] pub use pondra_platform::crypto;
#[cfg(feature = "lake")] mod backends;
#[cfg(feature = "lake")] mod cursors;
#[cfg(feature = "lake")] mod guard;
#[cfg(feature = "lake")] use pondra_catalog::hilbert;
#[cfg(feature = "lake")] use pondra_catalog::partition;
#[cfg(feature = "lake")] mod history;
#[cfg(feature = "lake")] mod chosen; // (P1: the path each statement takes, pinned by tests/paths/choices.txt)
#[cfg(feature = "lake")] mod ddl;
#[cfg(feature = "lake")] mod applies; // (an apply's record, as the lake keeps it: listed, and read by a protected database)
#[cfg(feature = "lake")] mod apply;
#[cfg(feature = "lake")] mod defaults;
#[cfg(feature = "lake")] mod delta;
#[cfg(feature = "lake")] mod outside; // (the formats a table is published in: Delta, Iceberg; step 14b)
#[cfg(feature = "lake")] pub use pondra_base::calls;
#[cfg(feature = "lake")] pub use pondra_platform::dial;
#[cfg(feature = "lake")] mod ext;
#[cfg(feature = "lake")] use pondra_base::fetch;
#[cfg(feature = "lake")] mod facts;
#[cfg(feature = "lake")] mod feeds;
#[cfg(feature = "lake")] mod few;
#[cfg(feature = "lake")] mod file_parts;
#[cfg(feature = "lake")] mod files;
#[cfg(feature = "lake")] use pondra_catalog::format;
#[cfg(feature = "doors")] mod flight;
#[cfg(feature = "lake")] mod fresh;
#[cfg(feature = "lake")] mod looked_up; // (the rows of other tables a change meets, found by their keys: ADR-214)
#[cfg(feature = "lake")] mod kept_plans; // (a statement's optimised plan, kept for the next with other values)
#[cfg(feature = "lake")] mod frugal;
#[cfg(feature = "lake")] mod describe;
#[cfg(feature = "lake")] mod find;
#[cfg(feature = "lake")] mod envs;
#[cfg(feature = "lake")] mod git;
#[cfg(feature = "lake")] mod hot;
#[cfg(feature = "lake")] mod index;
#[cfg(feature = "lake")] mod types;
#[cfg(feature = "lake")] mod undrop;
#[cfg(feature = "lake")] mod constraints;
#[cfg(feature = "lake")] mod layout;
#[cfg(feature = "lake")] mod learned;
#[cfg(feature = "lake")] mod log_rows;
#[cfg(feature = "lake")] mod newest;
#[cfg(feature = "lake")] mod combined;
#[cfg(feature = "lake")] mod counted;
#[cfg(feature = "lake")] mod goes_on;
#[cfg(feature = "lake")] mod usage; // (`pondra.usage`: each table's and view's statements from the history, step 12)
#[cfg(feature = "lake")] mod read_by; // (who read a column lately: Q4, a protected database's DROP or RENAME COLUMN waits for them, step 12)
#[cfg(feature = "lake")] mod table_metrics; // (`pondra.table_metrics`: each table's versions as its files tell them, step 12)
#[cfg(feature = "lake")] mod monitors; // (the monitors' sweep: each hour, each changed table's newest version kept, step 12)
#[cfg(feature = "lake")] mod health; // (`pondra.health` and MCP's `health`: a row per fact of each table now, step 12)
#[cfg(feature = "lake")] mod anomalies; // (`pondra.anomalies`: what looks unusual about each table now, step 12)
#[cfg(feature = "lake")] mod seasonal; // (the one built-in seasonal detector `pondra.anomalies` finds with)
#[cfg(feature = "lake")] mod file_uses; // (what a workspace file says it uses: a skill, prompt or notebook as a lineage node, A3)
#[cfg(feature = "lake")] mod over; // (a UNIQUE over expressions and over some rows: its computed columns)
#[cfg(feature = "lake")] mod links; // (what leaves a table an enforced FOREIGN KEY names: 23503 while a row names it)
#[cfg(feature = "lake")] mod lineage; // (`pondra.lineage`: the edges the catalog, the history and the measures record, step 12)
#[cfg(feature = "lake")] mod column_lineage; // (the columns each column's values come from: tags that follow the data, Q3)
#[cfg(feature = "lake")] mod iceberg;
#[cfg(feature = "lake")] mod iceberg_own;
#[cfg(feature = "doors")] mod iceberg_rest;
#[cfg(feature = "doors")] mod iceberg_sign;
#[cfg(feature = "lake")] mod inbox;
#[cfg(feature = "lake")] pub use pondra_platform::joined; // (a page's store for the lake it joined: its node's `/store`, read with the page's sign-in)
#[cfg(feature = "doors")] mod kafka;
#[cfg(feature = "lake")] mod kafka_client;
#[cfg(feature = "lake")] mod kafka_wire;
#[cfg(feature = "lake")] mod json_rows;
#[cfg(feature = "lake")] mod keep_parquet;
#[cfg(feature = "lake")] use pondra_catalog::lake_scan;
#[cfg(feature = "lake")] mod live;
#[cfg(feature = "lake")] use pondra_catalog::lake_lock;
#[cfg(feature = "lake")] mod locks;
#[cfg(feature = "lake")] mod advisory;
#[cfg(feature = "lake")] mod serve;
#[cfg(feature = "lake")] mod forms;
#[cfg(feature = "doors")] mod served;
#[cfg(feature = "doors")] use pondra_platform::served_store;
#[cfg(all(feature = "doors", test))] mod served_tests;
#[cfg(feature = "lake")] mod set;
#[cfg(feature = "lake")] mod shares;
#[cfg(feature = "doors")] mod sharing;
#[cfg(feature = "lake")] mod sharing_client;
#[cfg(feature = "doors")] mod shell;
#[cfg(feature = "doors")] mod cluster;
#[cfg(feature = "doors")] mod console;
#[cfg(feature = "doors")] mod dbserver;
#[cfg(feature = "lake")] mod drain;
#[cfg(feature = "lake")] mod idle;
#[cfg(feature = "lake")] use pondra_catalog::landing;
#[cfg(feature = "lake")] use pondra_catalog::log;
#[cfg(feature = "lake")] use pondra_catalog::manifest;
#[cfg(feature = "lake")] pub mod memory;
#[cfg(feature = "lake")] pub use pondra_catalog::memory_lake;
#[cfg(feature = "lake")] pub use pondra_catalog::members;
#[cfg(feature = "lake")] pub mod node;
#[cfg(feature = "lake")] mod objects;
#[cfg(feature = "lake")] mod old_rows; // (a changed table's old rows, left out by a filter where it is read)
#[cfg(feature = "lake")] mod own_keys; // (what this machine signs its requests to a cloud with, found out before a bucket's store is made)
#[cfg(feature = "lake")] use pondra_catalog::kinds; // (the catalog's kinds table: what each kind of object is, as the registry lists it)
#[cfg(feature = "lake")] mod oom;
#[cfg(all(feature = "doors", target_os = "linux", target_env = "gnu"))] pub use pondra_platform::jemalloc; // (its `Cleared` is `capi/`'s allocator too)
#[cfg(feature = "lake")] mod once;
#[cfg(feature = "lake")] mod matches;
#[cfg(feature = "doors")] mod origins;
#[cfg(feature = "lake")] use pondra_base::metrics;
#[cfg(feature = "lake")] use pondra_base::pace; // (R1: one pacer for background work)
#[cfg(feature = "lake")] mod jobs; // (J1: one turn and one backoff for background jobs)
#[cfg(feature = "lake")] use pondra_base::requests; // (the bucket requests a statement makes: `store::Counted` counts them)
#[cfg(feature = "lake")] mod node_metrics;
#[cfg(feature = "lake")] mod telemetry; // (OpenTelemetry: the metrics section pushed to the collector the operator names, `OTEL_*`)
#[cfg(feature = "lake")] mod each_node; // (a list read now, `pondra.metrics`: every member's rows, rst1204/N1)
#[cfg(feature = "doors")] pub mod library;
#[cfg(feature = "lake")] mod pages;
#[cfg(feature = "lake")] mod panics;
#[cfg(feature = "lake")] use pondra_base::spawns; // (what the node starts, every floor's: redesign step 5, piece 7)
#[cfg(feature = "lake")] mod page_records; // (a joined page's own statements, written by its node: audit 11-01 M8)
#[cfg(feature = "doors")] use pondra_platform::tls;
#[cfg(feature = "lake")] mod txn;
#[cfg(feature = "lake")] mod returning;
#[cfg(feature = "lake")] mod with_writes;
#[cfg(feature = "wasm-host")] mod ext_host; // (the extension host: an installed extension's WebAssembly part run, filling extension::Hosts)
#[cfg(feature = "wasm-host")] mod wasm; // (extensions' WebAssembly parts: a page has no host before 1.1, a lean build none)
#[cfg(feature = "doors")] mod mcp;
#[cfg(feature = "doors")] mod pg;
#[cfg(feature = "lake")] mod past;
#[cfg(feature = "lake")] mod attach_at;
#[cfg(feature = "lake")] mod view_check;
#[cfg(feature = "lake")] mod path;
#[cfg(feature = "lake")] mod pg_catalog;
#[cfg(feature = "lake")] mod pg_names;
#[cfg(feature = "lake")] mod pg_roles; // (Postgres's statements about roles that say what is so here already)
#[cfg(feature = "lake")] mod pg_types;
#[cfg(all(feature = "doors", test))] mod pg_tools_tests;
#[cfg(feature = "doors")] mod pg_params;
#[cfg(feature = "doors")] mod pg_values;
#[cfg(feature = "lake")] mod pg_copy;
#[cfg(feature = "lake")] mod literals;
#[cfg(feature = "doors")] mod ci;
#[cfg(feature = "doors")] mod ci_run;
#[cfg(feature = "doors")] mod project;
#[cfg(feature = "doors")] mod stages;
#[cfg(feature = "lake")] mod protect;
#[cfg(feature = "lake")] mod query;
#[cfg(feature = "lake")] mod readings;
#[cfg(feature = "lake")] mod read_iceberg;
#[cfg(feature = "lake")] mod ranges;
#[cfg(feature = "lake")] mod pyfn;
#[cfg(feature = "lake")] mod python;
#[cfg(feature = "lake")] mod runs;
#[cfg(feature = "lake")] mod clauses; // (P1: an installed extension's clauses, read into Pondra's SQL before a statement runs)
#[cfg(feature = "lake")] mod ext_jobs; // (P3: an installed extension's jobs, its tasks and role, made and taken with its record)
#[cfg(feature = "lake")] mod join_filters;
#[cfg(feature = "lake")] mod idle_keys; // (a join whose build keys filter nothing gets a filter that holds nothing: `optimize::physical_rules`)
#[cfg(feature = "lake")] #[cfg_attr(not(test), allow(dead_code))] mod place; // (its callers: the exchange by key, J8, and by-key runs)
#[cfg(feature = "lake")] mod skew;
#[cfg(feature = "lake")] mod replace;
#[cfg(feature = "lake")] mod routines;
#[cfg(feature = "lake")] mod host;
#[cfg(feature = "lake")] mod script;
#[cfg(feature = "lake")] mod seq;
#[cfg(feature = "lake")] use pondra_catalog::sequencer;
#[cfg(feature = "doors")] mod server;
#[cfg(feature = "doors")] mod peers;
#[cfg(feature = "doors")] mod prometheus;
#[cfg(feature = "doors")] mod service;
#[cfg(feature = "lake")] mod spill;
#[cfg(feature = "lake")] mod spmd;
#[cfg(feature = "lake")] mod statement;
#[cfg(feature = "lake")] mod status;
#[cfg(feature = "lake")] use pondra_catalog::kv;
#[cfg(feature = "lake")] use pondra_catalog::store;
#[cfg(feature = "lake")] use pondra_catalog::stamps; // (a table's versions told file by file: step 14b-3)
#[cfg(feature = "lake")] use pondra_catalog::frozen; // (a backup takes writes from its runs alone: ADR-070)
#[cfg(feature = "lake")] use pondra_catalog::naming; // (what a lake and its objects may be called)
#[cfg(feature = "lake")] use pondra_catalog::pins;
#[cfg(feature = "doors")] use pondra_base::store_wire; // (served.rs's wire names: the store moved to catalog, which takes it itself)
#[cfg(feature = "lake")] use pondra_catalog::sent;
#[cfg(feature = "doors")] mod sync;
#[cfg(feature = "lake")] use pondra_catalog::row_stamps;
#[cfg(feature = "lake")] mod sys;
#[cfg(feature = "lake")] mod signin;
#[cfg(feature = "lake")] mod tasks;
#[cfg(feature = "lake")] mod temp;
#[cfg(feature = "lake")] use pondra_catalog::terms;
#[cfg(feature = "doors")] use pondra_catalog::unled;
#[cfg(feature = "lake")] mod tier;
#[cfg(feature = "lake")] mod udf;
#[cfg(feature = "lake")] mod users;
#[cfg(feature = "lake")] mod sso;
#[cfg(feature = "doors")] mod sso_flow;
#[cfg(feature = "lake")] mod vend;
#[cfg(feature = "lake")] mod vars;
#[cfg(feature = "lake")] mod views;
#[cfg(feature = "lake")] mod view_changes; // (what changed in a live view of totals: each group once, as its newest row, ADR-213)
#[cfg(feature = "lake")] mod rejects; // (the rows views' expectations drop, kept for review: `pondra.rejects`)
#[cfg(feature = "lake")] mod write;
// The registry's statements section: a statement an extension adds, read by `write::parse` at one place.
#[cfg(feature = "lake")] pub mod statements;
// The core's statement families in that section, each read from its words (step 8, PR 8).
#[cfg(feature = "lake")] mod core_statements;
// The registry's connection types section, and the `connections` extension that adds the kind and its statements.
#[cfg(feature = "lake")] pub use pondra_catalog::connections;
#[cfg(feature = "lake")] mod connect;
#[cfg(feature = "lake")] mod writer;
#[cfg(feature = "lake")] mod keep_load;
#[cfg(feature = "lake")] mod write_outside;
#[cfg(feature = "lake")] mod write_delta; // (the Delta part's writer of its tables, on write_outside's rows and files)
#[cfg(feature = "lake")] mod write_iceberg; // (the Iceberg part's writer of its tables and of own tables, on write_outside's rows and files)
#[cfg(feature = "lake")] mod workspace;
mod slides; // (an aggregate over a frame whose first row moves, for those that can't take a row back)
mod pairs; // (corr, covar_samp, regr_slope and kin, right for values far from 0 and over such a frame)
mod window_exclude; // (a window frame's EXCLUDE: the marker and the call it makes)
mod ranks; // (row_number, rank and dense_rank as bigints, ntile as an integer)

/// The extensions this build has, in the order the registry adds them (`registry::get`): the host decides, so the
/// floors below never name one. The node's own settings come first, so an extension's may build on them. A session gets
/// their function sets in this order, each seeing the ones before it, and
/// where two name one function the later one's stays: Spark's first, so Pondra's own and Postgres's stay where Spark
/// has the name too; MATCH_RECOGNIZE's after the ones its DEFINEs may call; the installed extensions' after the lake's own
/// (Flight's, Python's), so a function of theirs keeps its name in a statement that names it. The semantic layer's adds
/// `AS MEASURE`.

pub(crate) fn built_in() -> &'static registry::Built {
    static BUILT_IN: registry::Built = registry::Built { unit_tests: cfg!(test), extensions: &[
        &settings::SETTINGS,
        &kept::KEPT,
        &dialect_stmts::DIALECT_STMTS,
        &xlsx::XLSX,
        #[cfg(feature = "lake")]
        &kinds::CATALOG,
        #[cfg(feature = "lake")]
        &core_statements::CORE_STATEMENTS,
        #[cfg(feature = "lake")]
        &connect::CONNECTIONS,
        #[cfg(feature = "lake")]
        &read_delta::DELTA,
        #[cfg(feature = "lake")]
        &catalogs::ICEBERG,
        #[cfg(feature = "lake")]
        &kafka_client::KAFKA,
        #[cfg(feature = "lake")]
        &telemetry::TELEMETRY,
        #[cfg(feature = "lake")]
        &sharing_client::SHARING,
        #[cfg(feature = "lake")]
        &sso::SSO,
        #[cfg(feature = "spark")]
        &sparksql::SPARK,
        &engine::ENGINE,
        &pg_functions::POSTGRES,
        #[cfg(feature = "lake")] &pg_crypto::PGCRYPTO, // (pgcrypto's random bytes and HMAC: the platform's crypto, a host's set)
        &matcher::MATCH_RECOGNIZE,
        &measures::SEMANTIC,
        #[cfg(feature = "lake")]
        &ai::AI,
        #[cfg(feature = "lake")]
        &apply::PROJECT,
        #[cfg(feature = "lake")]
        &udf::UDF,
        #[cfg(feature = "lake")]
        &pyfn::PYTHON,
        #[cfg(feature = "lake")]
        &extension::INSTALLED_EXTENSIONS,
        #[cfg(feature = "wasm-host")]
        &ext_host::EXT_HOST,
        #[cfg(feature = "lake")]
        &hosted::HOSTED,
        #[cfg(feature = "doors")]
        &find::FIND,
        #[cfg(feature = "doors")]
        &health::HEALTH,
        #[cfg(feature = "doors")]
        &console::CONSOLE,
        #[cfg(feature = "doors")]
        &peers::PEERS,
        #[cfg(feature = "doors")]
        &served::PAGE_STORE,
        #[cfg(feature = "doors")]
        &mcp::MCP,
        #[cfg(feature = "doors")]
        &live::LIVE,
        #[cfg(feature = "doors")]
        &sso_flow::SSO_FLOW,
        #[cfg(feature = "doors")]
        &iceberg_rest::ICEBERG_REST,
        #[cfg(feature = "doors")]
        &sharing::SHARING_DOOR,
        #[cfg(feature = "doors")]
        &origins::WEB_ORIGINS,
    ] };
    &BUILT_IN
}

/// What base's registry asks the linker for (`registry::Extensions`): this program's extensions, and whether it is this
/// crate's unit tests (the integration tests link the library as a host does).
#[unsafe(no_mangle)]
fn pondra_built_in() -> &'static registry::Built { built_in() }
const _: registry::Extensions = pondra_built_in;

// The base floor's tests that read the whole build's registry (their floors fill it; base's own binary links none).
#[cfg(test)] mod built_tests;
#[cfg(test)] mod entry_templates; // (one copy of each entry's template: `entry_templates/mod.rs`)
