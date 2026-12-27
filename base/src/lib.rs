//! Pondra's base floor: the columns and types, names and text, errors, settings, answers, the memory ledger, the registry
//! map and the platform's traits. Cut as its own crate at step 16 (`designs/redesign/redesign.md` §4); the floors lint is `tools/layers.py`.

// On a page, `tokio` is the stand-in in `web/tokio`, under its own name in Cargo.toml: this makes it `tokio` for every
// module, as the native build's dependency is.
#[cfg(target_arch = "wasm32")]
extern crate pondra_tokio_web as tokio;

pub mod env;
// What a node's host does when the node must stop or start again, and what the code below it may ask of its form.
pub mod lifecycle;
pub mod machine;
// The one clock: what time it is and how long since, which a test's paused time moves too (the sim, redesign step 3).
pub mod clock;
// AES for Spark SQL's aes_encrypt: a base word the platform installs at a node's start (`crypto::Aes`).
pub mod cipher;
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
pub mod answer;
pub mod from_json;
// Nested arrays rebuilt child by child: a struct's NULLs pushed into its fields (the engine's rule, the Iceberg scan), nested fields renamed.
pub mod nested;
// One name for each type at every door, Postgres's as the base: one table, `NAMES`, and Postgres's own (`TYPES`).
pub mod type_names;
pub mod text;
// A statement's words by hand, and the number that those alike but for their values share.
pub mod alike;
// The hashes the same on every build and machine that kept data depends on: `mix`, `xxh64`, every Arrow value (`value_hashes`).
pub mod hashes;
// HyperLogLog's register rule and estimator, any p: hll.rs's p = 14 and a file's p = 8.
pub mod hll_registers;
// A statement's words as its reader takes them (`words.rs`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its readers are the lake's)
pub mod words;
// The memory ledger: the one byte-bounded cache every bounded cache of the node uses (`ByteLru`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its caches are the lake's)
pub mod ledger;
// How a node reaches lakes on other servers (`Reaches`, kept with the node): read as each store opens.
pub mod reaches;
// What an engine or an extension module keeps for one lake, by its type (invariant 301): `Lake::state`.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a lake holds them)
pub mod lake_state;
// A table's columns as one list, each with its id (the redesign's step 1b).
pub mod column;
// The moment a statement runs at, and the clock's (`now()`, `clock_timestamp()`), in microseconds.
pub mod moment;
// What a zone's rules and the calendar answer for each row of a column, asked once for the rows that share the answer.
pub mod zone_clock;
// A value made once beside what it is made from (a table entry's rules and column list).
pub mod memo;
// The one walk of the SQL tree (every module's walks go through it: `walk.rs`).
pub mod walk;
// Postgres's grouping where the generic dialect groups otherwise: JSON operators, IS DISTINCT FROM's right side.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (its text's readers are the lake's doors; the front's regroup is every form's)
pub mod grouping;
// Row values compared as Postgres compares them: `(a, b) = (c, d)`, `(a, b) < (c, d)`, IN and BETWEEN over rows, as AND and OR of their items.
pub mod row_values;
// Postgres's interval arithmetic over (months, days, nanoseconds): justify, extract, `*` and `/` by a fraction, avg.
pub mod interval_math;
// An interval's text, read and written as Postgres reads and writes it.
pub mod interval_text;
// How a function over whole columns meets DataFusion, and answers one value where every argument is one.
pub mod columnar;
// The keys whose order is SQL's where DataFusion's differs (a NULL in a nested value, an interval's span, a float's zeros and NaNs).
pub mod order_keys;
// `max` and `min` that order as SQL does, over `order_keys`: per group, in one answer, and over a moving frame.
pub mod extremes;
// Postgres's number templates (`to_char`, `to_number`) and `to_hex`, as Postgres 16 formats and reads them.
pub mod pg_numbers;
// Postgres's regular expression functions over whole columns: regexp_like, regexp_match, regexp_replace and the rest, as Postgres answers.
pub mod pg_matches;
// Postgres's regular expression patterns in the `regex` crate's syntax: `pg_patterns::translated`, wherever a pattern is compiled.
pub mod pg_patterns;
// A pattern looked for step by step where it has one way through it, else by the `regex` crate: `pg_matches`' own.
mod pg_steps;
// `date_trunc` over every moment and interval Postgres has, decades to millennia too.
pub mod date_trunc;
// `date_diff` and `date_sub` in whole microseconds: a part's boundaries between two moments, and its whole ones.
pub mod date_diff;
// `ARRAY(SELECT …)` as a list of its query's values in its order, `{}` when it has none (DataFusion answers `[]`): `array_query::rewrite`.
pub mod array_query;
// Postgres's array functions that answered wrongly or were missing: remove, replace, append, prepend, length, dims, fill.
pub mod pg_arrays;
pub mod balanced;
pub mod ext_spec;
pub mod parsed;
pub mod context;
pub mod mentioned;
pub mod languages;
pub mod dialect;
pub mod passes;
pub mod united;
pub mod unlike;
pub mod sorts;
// `x op ANY(list)` and `x op ALL(list)` with Postgres's NULLs.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub mod any_of;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the front's passes; a page calls them from step 4)
pub mod codes;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page's refusals call it; a node's statements and Python too)
pub mod needs;
#[cfg(feature = "lake")] pub mod buckets; // (what opens a lake's bucket: the hosts fill it, `hosted`)
#[cfg(feature = "lake")] pub mod byte_range;
#[cfg(feature = "lake")] pub mod calls;
#[cfg(feature = "lake")] pub mod fetch;
#[cfg(feature = "lake")] pub mod metrics;
#[cfg(feature = "lake")] pub mod pace; // (R1: one pacer for background work)
#[cfg(feature = "lake")] pub mod requests; // (the bucket requests a statement makes: `store::Counted` counts them)
#[cfg(feature = "lake")] pub mod spawns; // (what the node starts, every floor's: redesign step 5, piece 7)
pub mod store_says;
#[cfg(feature = "lake")] pub mod store_wire;
