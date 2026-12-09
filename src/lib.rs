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
pub mod env;
// What a node's host does when the node must stop or start again, and what the code below it may ask of its form.
pub mod lifecycle;
pub mod machine;
// The one clock: what time it is and how long since, which a test's paused time moves too (the sim, redesign step 3).
pub mod clock;
// AES for Spark SQL's aes_encrypt: a base word the platform installs at a node's start (`crypto::Aes`).
mod cipher;
// The sim (redesign step 3): a cluster's members in one process, on a test's paused time, with faults placed on purpose.
#[cfg(all(feature = "doors", any(test, feature = "sim")))] pub mod sim;
// How a node's calls out reach the network: one client factory, with the policy named by whom a call goes to.
#[cfg(feature = "lake")] pub mod net;
// Space of this process's own on this machine's disk: the folders its spills go to.
#[cfg(feature = "lake")] pub mod scratch;
// The node as the code below the hosts sees it: its lifecycle, and what its stop waits for and refuses.
pub mod node_state;
// The one place a feature says what it adds (designs/redesign/redesign.md §6): `built_in` below lists the build's extensions.
pub mod registry;
pub mod settings;
// A section read as a table: every `pondra.*` list the registry gives (`pondra.settings`, `pondra.kinds`, …).
pub mod lists;
pub mod fsum;
pub mod fvar;
pub mod avg;
mod string_agg;
pub mod casts;
pub mod intervals;
pub mod xlsx;
pub mod answer;
pub mod engine;
pub mod in_task;
#[cfg(feature = "lake")] pub mod page; // (a page is a member on the core's lake, one per module)
pub mod request_body;
pub mod text;
// A statement's words as its reader takes them (`words.rs`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its readers are the lake's)
mod words;
// The memory ledger: the one byte-bounded cache every bounded cache of the node uses (`ByteLru`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its caches are the lake's)
mod ledger;
// How a node reaches lakes on other servers (`Reaches`, kept with the node): read as each store opens.
pub mod reaches;
// What an engine or an extension module keeps for one lake, by its type (invariant 301): `Lake::state`.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a lake holds them)
mod lake_state;
// A table's columns as one list, each with its id (the redesign's step 1b).
pub mod column;
// A value made once beside what it is made from (a table entry's rules and column list).
pub mod memo;
// The one walk of the SQL tree (every module's walks go through it: `walk.rs`).
mod walk;
// Postgres's grouping where the generic dialect groups otherwise: JSON operators, IS DISTINCT FROM's right side.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its text's readers are the lake's doors; the front's regroup is every form's)
mod grouping;
// The statements 1.1 brings, refused by name in every form (`page.rs` and the node read the same list).
mod kept;
// The statements refused by their words, each with what to write instead: the registry's refusals section.
mod refusals;
pub mod extension;
pub mod ext_names;
mod ext_spec;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its entries are the lake's extensions')
mod table_formats;
mod column_types;
mod file_formats;
pub mod lake_files;
pub mod sketch;
mod asof;
mod explain;
#[cfg(feature = "lake")] mod explain_view;
mod multiply;
mod divide;
mod div;
mod interval_text;
mod letter_case;
mod radix;
mod sparksql;
mod parsed;
mod context;
mod mentioned;
mod languages;
mod dialect;
mod passes;
mod past_names;
mod change_feed;
mod diff;
mod redirect;
mod diff_steps;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
mod expander;
mod front;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
mod codes;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page's refusals call it; a node's statements and Python too)
mod needs;
mod dialect_fns;
mod duck_json;
mod duck_dates;
mod duck_structs;
mod duck_math;
mod quantiles;
mod duck_aggs;
mod duck_names;
mod duck_scalars;
mod duck_lists;
mod duck_list_aggs;
mod duck_misc;
mod dialect_stmts;
mod duck_text;
mod duck_types;
mod friendly;
mod matcher;
mod pattern;
mod lateral;
mod unnest_deep;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's rewrites, as friendly.rs calls them: a node's statements)
mod lateral_join;
mod tried;
mod list_reduce;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the one writer of a measures query: the front's pass and a node's doors call it)
mod measure_query;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
mod measures;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a measure at a changed context, AT (…): the front's pass)
mod at;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the checks on a query's SQL, an aggregate across a join and a hand-computed measure: the front's pass)
mod agent_checks;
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
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the length and category columns are the node's catalog's: a page's pg_typeof reads names)
mod pg_oids;
mod pg_casts;
mod pg_trace;
pub mod pg_bytea;
mod lifted;
mod type_names;
mod one_row;
mod set_all;
mod checked;
mod optimize;
mod or_ranges;
mod in_turn;
mod few_groups;
mod zeros_in;
mod zones;
mod similar_to;
mod wrap_order;
mod held;
mod keys_below;
mod late_rows;
mod eager;
mod morsels;
mod median;
mod reuse;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a file's ranges, typed: a page reads files too)
mod bounds;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (another engine's files: a page reads them from step 4i-3)
mod data_file;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (another engine's files: a page reads them from step 4i-3)
mod scan;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page reads with it from step 4i-3)
mod reach;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page reads with it from step 4i-3)
mod read_delta;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a write's rules: a node makes its table from its entry; a page's come with `shape`)
mod rules;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the parts of a table's record the rules read: every form has them)
mod table_record;

// A node: the catalog in the bucket, the doors, the cluster and the command line (`cli.rs`).
// Feature `server`, on by default; every module the node is made of is one of these.
#[cfg(feature = "doors")] pub mod cli;
#[cfg(feature = "doors")] mod os; // (the native machine: the program's and a library's process install it)
#[cfg(feature = "lake")] mod adopt;
#[cfg(feature = "lake")] mod agent;
#[cfg(feature = "lake")] mod app;
#[cfg(feature = "lake")] mod audit;
#[cfg(feature = "lake")] mod authored;
#[cfg(feature = "lake")] mod ai;
#[cfg(feature = "lake")] mod avro;
#[cfg(feature = "lake")] mod backup;
#[cfg(feature = "lake")] mod branch;
#[cfg(feature = "lake")] mod bridge;
#[cfg(feature = "lake")] mod rerun;
#[cfg(feature = "lake")] mod view_when;
#[cfg(feature = "lake")] mod top;
#[cfg(feature = "lake")] mod rules_of_change; // (how each kind of plan node takes a change, and a view's way from its plan: step 11, G1)
#[cfg(feature = "lake")] mod versions; // (each key's versions from commits, or its first row: SCD types 2 and 0, M10b)
#[cfg(feature = "lake")] mod replica;
#[cfg(feature = "lake")] mod records; // (the catalog's record scheme: every prefix, and whose it is)
#[cfg(feature = "lake")] mod auth;
#[cfg(feature = "lake")] mod rights; // (what a principal may do, decided in one place: step 6)
#[cfg(feature = "lake")] mod row_filter; // (a grant's filter on its rows: checked when set, filled in for its reader)
#[cfg(feature = "lake")] mod row_scan; // (a table read under a grant's filter on its rows: `query::Guarded`'s scan)
#[cfg(feature = "lake")] mod budget;
#[cfg(feature = "lake")] mod buckets; // (what opens a lake's bucket: the hosts fill it, `hosted`)
#[cfg(feature = "lake")] mod hosted;
#[cfg(feature = "lake")] mod byte_range;
#[cfg(feature = "lake")] mod cache;
#[cfg(feature = "lake")] mod catalogs;
#[cfg(feature = "lake")] mod change;
#[cfg(feature = "lake")] mod follow; // (one follow reader for /watch, Flight and MCP: step 13-3)
#[cfg(feature = "lake")] mod copy;
#[cfg(feature = "lake")] pub mod crypto;
#[cfg(feature = "lake")] mod cursors;
#[cfg(feature = "lake")] mod guard;
#[cfg(feature = "lake")] mod hilbert;
#[cfg(feature = "lake")] mod partition;
#[cfg(feature = "lake")] mod history;
#[cfg(feature = "lake")] mod chosen; // (P1: the path each statement takes, pinned by tests/paths/choices.txt)
#[cfg(feature = "lake")] mod ddl;
#[cfg(feature = "lake")] mod apply;
#[cfg(feature = "lake")] mod defaults;
#[cfg(feature = "lake")] mod delta;
#[cfg(feature = "lake")] mod outside; // (the formats a table is published in: Delta, Iceberg; step 14b)
#[cfg(feature = "lake")] pub mod calls;
#[cfg(feature = "lake")] pub mod dial;
#[cfg(feature = "lake")] mod ext;
#[cfg(feature = "lake")] mod fetch;
#[cfg(feature = "lake")] mod facts;
#[cfg(feature = "lake")] mod feeds;
#[cfg(feature = "lake")] mod files;
#[cfg(feature = "lake")] mod format;
#[cfg(feature = "doors")] mod flight;
#[cfg(feature = "lake")] mod fresh;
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
#[cfg(feature = "lake")] mod usage; // (`pondra.usage`: each table's and view's statements from the history, step 12)
#[cfg(feature = "lake")] mod read_by; // (who read a column lately: Q4, a protected database's DROP or RENAME COLUMN waits for them, step 12)
#[cfg(feature = "lake")] mod table_metrics; // (`pondra.table_metrics`: each table's versions as its files tell them, step 12)
#[cfg(feature = "lake")] mod lineage; // (`pondra.lineage`: the edges the catalog, the history and the measures record, step 12)
#[cfg(feature = "lake")] mod iceberg;
#[cfg(feature = "doors")] mod iceberg_rest;
#[cfg(feature = "lake")] mod inbox;
#[cfg(feature = "lake")] pub mod joined; // (a page's store for the lake it joined: its node's `/store`, read with the page's sign-in)
#[cfg(feature = "doors")] mod kafka;
#[cfg(feature = "lake")] mod kafka_client;
#[cfg(feature = "lake")] mod kafka_wire;
#[cfg(feature = "lake")] mod json_rows;
#[cfg(feature = "lake")] mod keep_parquet;
#[cfg(feature = "lake")] mod lake_scan;
#[cfg(feature = "doors")] mod live;
#[cfg(feature = "lake")] mod lake_lock;
#[cfg(feature = "lake")] mod locks;
#[cfg(feature = "lake")] mod serve;
#[cfg(feature = "doors")] mod served;
#[cfg(feature = "doors")] mod served_store;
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
#[cfg(feature = "lake")] mod log;
#[cfg(feature = "lake")] mod manifest;
#[cfg(feature = "lake")] pub mod memory;
#[cfg(feature = "lake")] pub mod memory_lake;
#[cfg(feature = "lake")] pub mod members;
#[cfg(feature = "lake")] pub mod node;
#[cfg(feature = "lake")] mod objects;
#[cfg(feature = "lake")] mod oom;
#[cfg(all(feature = "doors", target_os = "linux", target_env = "gnu"))] mod jemalloc;
#[cfg(feature = "lake")] mod once;
#[cfg(feature = "lake")] mod matches;
#[cfg(feature = "doors")] mod origins;
#[cfg(feature = "lake")] mod metrics;
#[cfg(feature = "lake")] mod pace; // (R1: one pacer for background work)
#[cfg(feature = "lake")] mod jobs; // (J1: one turn and one backoff for background jobs)
#[cfg(feature = "lake")] mod requests; // (the bucket requests a statement makes: `store::Counted` counts them)
#[cfg(feature = "lake")] mod node_metrics;
#[cfg(feature = "lake")] mod each_node; // (a list read now, `pondra.metrics`: every member's rows, rst1204/N1)
#[cfg(feature = "doors")] pub mod library;
#[cfg(feature = "lake")] mod pages;
#[cfg(feature = "lake")] mod panics;
#[cfg(feature = "lake")] mod spawns; // (what the node starts, every floor's: redesign step 5, piece 7)
#[cfg(feature = "lake")] mod page_records; // (a joined page's own statements, written by its node: audit 11-01 M8)
#[cfg(feature = "doors")] mod tls;
#[cfg(feature = "lake")] mod txn;
#[cfg(feature = "lake")] mod returning;
#[cfg(feature = "lake")] mod with_writes;
#[cfg(all(feature = "lake", not(target_arch = "wasm32")))] mod wasm; // (extensions' WebAssembly parts: a page has no host before 1.1)
#[cfg(feature = "doors")] mod mcp;
#[cfg(feature = "doors")] mod pg;
#[cfg(feature = "lake")] mod past;
#[cfg(feature = "lake")] mod attach_at;
#[cfg(feature = "lake")] mod view_check;
#[cfg(feature = "lake")] mod path;
#[cfg(feature = "lake")] mod pg_catalog;
#[cfg(feature = "lake")] mod pg_names;
#[cfg(feature = "lake")] mod pg_types;
#[cfg(feature = "doors")] mod pg_values;
#[cfg(feature = "lake")] mod pg_copy;
#[cfg(feature = "lake")] mod literals;
#[cfg(feature = "doors")] mod ci;
#[cfg(feature = "doors")] mod project;
#[cfg(feature = "lake")] mod protect;
#[cfg(feature = "lake")] mod query;
#[cfg(feature = "lake")] mod readings;
#[cfg(feature = "lake")] mod read_iceberg;
#[cfg(feature = "lake")] mod ranges;
#[cfg(feature = "lake")] mod pyfn;
#[cfg(feature = "lake")] mod python;
#[cfg(feature = "lake")] mod runs;
#[cfg(feature = "lake")] mod join_filters;
#[cfg(feature = "lake")] mod skew;
#[cfg(feature = "lake")] mod replace;
#[cfg(feature = "lake")] mod routines;
#[cfg(feature = "lake")] mod host;
#[cfg(feature = "lake")] mod script;
#[cfg(feature = "lake")] mod seq;
#[cfg(feature = "doors")] mod server;
#[cfg(feature = "doors")] mod peers;
#[cfg(feature = "doors")] mod prometheus;
#[cfg(feature = "doors")] mod service;
#[cfg(feature = "lake")] mod spill;
#[cfg(feature = "lake")] mod spmd;
#[cfg(feature = "lake")] mod statement;
#[cfg(feature = "lake")] mod status;
#[cfg(feature = "lake")] mod kv;
#[cfg(feature = "lake")] mod store;
#[cfg(feature = "lake")] mod stamps; // (a table's versions told file by file: step 14b-3)
#[cfg(feature = "lake")] mod frozen; // (a backup takes writes from its runs alone: ADR-070)
#[cfg(feature = "lake")] mod naming; // (what a lake and its objects may be called)
#[cfg(feature = "lake")] mod pins;
#[cfg(feature = "lake")] mod store_wire;
#[cfg(feature = "doors")] mod sync;
#[cfg(feature = "lake")] mod sys;
#[cfg(feature = "lake")] mod signin;
#[cfg(feature = "lake")] mod tasks;
#[cfg(feature = "lake")] mod temp;
#[cfg(feature = "lake")] mod terms;
#[cfg(feature = "lake")] mod tier;
#[cfg(feature = "lake")] mod udf;
#[cfg(feature = "lake")] mod users;
#[cfg(feature = "lake")] mod sso;
#[cfg(feature = "doors")] mod sso_flow;
#[cfg(feature = "lake")] mod vend;
#[cfg(feature = "lake")] mod vars;
#[cfg(feature = "lake")] mod views;
#[cfg(feature = "lake")] mod rejects; // (the rows views' expectations drop, kept for review: `pondra.rejects`)
#[cfg(feature = "lake")] mod write;
// The registry's statements section: a statement an extension adds, read by `write::parse` at one place.
#[cfg(feature = "lake")] pub mod statements;
// The core's statement families in that section, each read from its words (step 8, PR 8).
#[cfg(feature = "lake")] mod core_statements;
// The registry's connection types section, and the `connections` extension that adds the kind and its statements.
#[cfg(feature = "lake")] pub mod connections;
#[cfg(feature = "lake")] mod connect;
#[cfg(feature = "lake")] mod writer;
#[cfg(feature = "lake")] mod keep_load;
#[cfg(feature = "lake")] mod write_outside;
#[cfg(feature = "lake")] mod workspace;

/// The extensions this build has, in the order the registry adds them (`registry::get`): the host decides, so the
/// floors below never name one. The node's own settings come first, so an extension's may build on them. A session gets
/// their function sets in this order, each seeing the ones before it, and
/// where two name one function the later one's stays: Spark's first, so Pondra's own and Postgres's stay where Spark
/// has the name too; MATCH_RECOGNIZE's after the ones its DEFINEs may call; the installed extensions' after the lake's own
/// (Flight's, Python's), so a function of theirs keeps its name in a statement that names it. The semantic layer's adds
/// `AS MEASURE`.

pub(crate) fn built_in() -> &'static [&'static dyn registry::Extension] {
    static BUILT_IN: &[&dyn registry::Extension] = &[
        &settings::SETTINGS,
        &kept::KEPT,
        &dialect_stmts::DIALECT_STMTS,
        &xlsx::XLSX,
        #[cfg(feature = "lake")]
        &objects::CATALOG,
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
        &sharing_client::SHARING,
        #[cfg(feature = "lake")]
        &sso::SSO,
        &sparksql::SPARK,
        &engine::ENGINE,
        &pg_functions::POSTGRES,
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
        &extension::EXT_HOST,
        #[cfg(feature = "lake")]
        &hosted::HOSTED,
        #[cfg(feature = "doors")]
        &find::FIND,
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
    ];
    BUILT_IN
}
