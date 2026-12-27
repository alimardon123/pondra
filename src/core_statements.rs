//! The core's statements in the registry's statements section (step 8, PR 8: l6/step8-pr8-plan.md): each family the
//! core reads by its words, with one reader a family, found by its leading words as an extension's statement is. Their
//! run and right are the stand-ins `Run::Stmt` and `Right::FromStmt` (the `write::Stmt` read carries itself out, and
//! `rights::asks` decides its right) until each family has its own. A family generic reads every form of is read from
//! sqlparser's tree instead (PR 8c). What `write::parse` reads outside the section is GRANT and REVOKE (until step 6),
//! the text rewrites (counted) and sqlparser's tree.
use pondra_base::sorts::Sorts;
use crate::ddl::Ddl;
use crate::refusals::{Refused, Says};
use crate::statements::{Read, Right, Run, Statement, Statements, CORE};
use crate::words::{Words, W};
use crate::write::Stmt;
use anyhow::{bail, Result};

/// The core's entries, as an extension adds its own.
pub static CORE_STATEMENTS: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: CORE,
    requires: &[],
    register: |r| {
        let s = r.section_mut::<Statements>();
        ENTRIES.iter().for_each(|e| s.add(e));
        let refused = r.section_mut::<crate::refusals::Refusals>();
        REFUSED.iter().for_each(|e| refused.add(e));
        // (pondra.statements: the section's entries and the refused ones, `statements::rows`)
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "statements", columns: crate::statements::COLUMNS, rows: crate::lists::Rows::Built(crate::statements::rows) });
        crate::objects::register(r); // (`pondra.kinds`: the kinds and parts, and the SHOW CREATE formats the engine adds)
        crate::set::register(r); // (a session's own settings, and what each a session may set is now: `pondra.settings`)
    },
};

const fn entry(words: &'static [&'static str], read: fn(&mut Words) -> Result<Stmt>, about: &'static str) -> Statement {
    Statement { words, read: Read::Core(read), run: Run::Stmt, right: Right::FromStmt, needs: &[], about, example: &[], extension: CORE }
}

/// An entry of a family read from sqlparser's tree (`Read::Tree`).
const fn tree(words: &'static [&'static str], read: fn(&datafusion::sql::sqlparser::ast::Statement) -> Result<Stmt>, about: &'static str) -> Statement {
    Statement { words, read: Read::Tree(read), run: Run::Stmt, right: Right::FromStmt, needs: &[], about, example: &[], extension: CORE }
}

/// The core's statements refused by their words, with what to write instead: entries of the refusals section, so every
/// door answers them 0A000 in these words (`statements::matched`) and `pondra.statements` and the docs list them as
/// refused. `{}` is the entry's words.
static REFUSED: &[Refused] = &[
    refused(&["CREATE", "OR", "REPLACE", "SCHEMA"], "{}: replacing one would drop everything in it; CREATE SCHEMA IF NOT EXISTS leaves one that is there as it is"),
    refused(&["CREATE", "OR", "REPLACE", "DATABASE"], "{}: replacing one would drop everything in it; CREATE DATABASE IF NOT EXISTS leaves one that is there as it is"),
    refused(&["CREATE", "OR", "REPLACE", "USER"], "{}: replacing one would drop the rights given to it; CREATE USER IF NOT EXISTS leaves one that is there as it is"),
    refused(&["CREATE", "OR", "REPLACE", "ROLE"], "{}: replacing one would drop the rights given to it; CREATE ROLE IF NOT EXISTS leaves one that is there as it is"),
    refused(&["CREATE", "OR", "REPLACE", "TYPE"], "{}: a type's columns keep their labels (ALTER TYPE … ADD VALUE adds one)"),
    refused(&["ALTER", "TOKEN"], "{} isn't supported: a token is never changed; CREATE TOKEN name FOR u makes a new one, and DROP TOKEN name FOR u ends the old"),
    refused(&["EXPORT", "DATABASE"], PORTABLE),
    refused(&["IMPORT", "DATABASE"], PORTABLE),
    refused(&["CREATE", "TEMP", "SEQUENCE"], TEMP_SEQUENCE),
    refused(&["CREATE", "TEMPORARY", "SEQUENCE"], TEMP_SEQUENCE),
    refused(&["CREATE", "OR", "REPLACE", "TEMP", "SEQUENCE"], TEMP_SEQUENCE),
    refused(&["CREATE", "OR", "REPLACE", "TEMPORARY", "SEQUENCE"], TEMP_SEQUENCE),
    refused(&["CREATE", "TEMP", "EXTERNAL", "TABLE"], TEMP_EXTERNAL),
    refused(&["CREATE", "TEMPORARY", "EXTERNAL", "TABLE"], TEMP_EXTERNAL),
    refused(&["CREATE", "OR", "REPLACE", "TEMP", "EXTERNAL", "TABLE"], TEMP_EXTERNAL),
    refused(&["CREATE", "OR", "REPLACE", "TEMPORARY", "EXTERNAL", "TABLE"], TEMP_EXTERNAL),
    // (what Postgres makes and Pondra hasn't; a `DROP … IF EXISTS` of one finds none: `built_in_already.rs`)
    refused(&["CREATE", "TRIGGER"], TRIGGERS),
    refused(&["CREATE", "OR", "REPLACE", "TRIGGER"], TRIGGERS),
    refused(&["CREATE", "CONSTRAINT", "TRIGGER"], TRIGGERS),
    refused(&["ALTER", "TRIGGER"], TRIGGERS),
    refused(&["DROP", "TRIGGER"], TRIGGERS),
    refused(&["CREATE", "EVENT", "TRIGGER"], EVENT_TRIGGERS),
    refused(&["ALTER", "EVENT", "TRIGGER"], EVENT_TRIGGERS),
    refused(&["DROP", "EVENT", "TRIGGER"], EVENT_TRIGGERS),
    refused(&["CREATE", "RULE"], RULES),
    refused(&["CREATE", "OR", "REPLACE", "RULE"], RULES),
    refused(&["ALTER", "RULE"], RULES),
    refused(&["DROP", "RULE"], RULES),
    refused(&["CREATE", "DOMAIN"], DOMAINS),
    refused(&["ALTER", "DOMAIN"], DOMAINS),
    refused(&["DROP", "DOMAIN"], DOMAINS),
    refused(&["CREATE", "AGGREGATE"], AGGREGATES),
    refused(&["CREATE", "OR", "REPLACE", "AGGREGATE"], AGGREGATES),
    refused(&["ALTER", "AGGREGATE"], AGGREGATES),
    refused(&["DROP", "AGGREGATE"], AGGREGATES),
    refused(&["CREATE", "OPERATOR"], OPERATORS),
    refused(&["ALTER", "OPERATOR"], OPERATORS),
    refused(&["DROP", "OPERATOR"], OPERATORS),
    refused(&["CREATE", "CAST"], OPERATORS),
    refused(&["DROP", "CAST"], OPERATORS),
    refused(&["CREATE", "COLLATION"], COLLATIONS),
    refused(&["ALTER", "COLLATION"], COLLATIONS),
    refused(&["DROP", "COLLATION"], COLLATIONS),
    refused(&["CREATE", "CONVERSION"], COLLATIONS),
    refused(&["CREATE", "LANGUAGE"], LANGUAGES),
    refused(&["CREATE", "OR", "REPLACE", "LANGUAGE"], LANGUAGES),
    refused(&["CREATE", "TRUSTED", "LANGUAGE"], LANGUAGES),
    refused(&["CREATE", "PROCEDURAL", "LANGUAGE"], LANGUAGES),
    refused(&["DROP", "LANGUAGE"], LANGUAGES),
    refused(&["CREATE", "STATISTICS"], STATISTICS),
    refused(&["ALTER", "STATISTICS"], STATISTICS),
    refused(&["DROP", "STATISTICS"], STATISTICS),
    refused(&["CREATE", "TABLESPACE"], TABLESPACES),
    refused(&["ALTER", "TABLESPACE"], TABLESPACES),
    refused(&["DROP", "TABLESPACE"], TABLESPACES),
    refused(&["CREATE", "PUBLICATION"], REPLICATION),
    refused(&["ALTER", "PUBLICATION"], REPLICATION),
    refused(&["DROP", "PUBLICATION"], REPLICATION),
    refused(&["CREATE", "SUBSCRIPTION"], REPLICATION),
    refused(&["ALTER", "SUBSCRIPTION"], REPLICATION),
    refused(&["DROP", "SUBSCRIPTION"], REPLICATION),
    refused(&["CREATE", "FOREIGN", "TABLE"], FOREIGN),
    refused(&["CREATE", "FOREIGN", "DATA", "WRAPPER"], FOREIGN),
    refused(&["CREATE", "SERVER"], FOREIGN),
    refused(&["ALTER", "SERVER"], FOREIGN),
    refused(&["DROP", "SERVER"], FOREIGN),
    refused(&["DROP", "FOREIGN", "TABLE"], FOREIGN),
    refused(&["IMPORT", "FOREIGN", "SCHEMA"], FOREIGN),
    refused(&["CREATE", "TEXT", "SEARCH"], TEXT_SEARCH),
    refused(&["ALTER", "TEXT", "SEARCH"], TEXT_SEARCH),
    refused(&["DROP", "TEXT", "SEARCH"], TEXT_SEARCH),
    refused(&["ALTER", "SYSTEM"], SYSTEM),
    refused(&["REASSIGN", "OWNED"], OWNED),
    refused(&["DROP", "OWNED"], OWNED),
    refused(&["SECURITY", "LABEL"], LABELS),
    refused(&["CLUSTER"], CLUSTERS),
    refused(&["ALTER", "TABLE", "*", "ATTACH"], PARTITIONS),
    refused(&["ALTER", "TABLE", "ONLY", "*", "ATTACH"], PARTITIONS),
    refused(&["ALTER", "TABLE", "*", "DETACH", "PARTITION"], PARTITIONS),
    refused(&["ALTER", "TABLE", "*", "INHERIT"], PARTITIONS),
    refused(&["ALTER", "TABLE", "ONLY", "*", "INHERIT"], PARTITIONS),
    refused(&["ALTER", "TABLE", "*", "NO", "INHERIT"], PARTITIONS),
    refused(&["CREATE", "TABLE", "*", "PARTITION", "OF"], PARTITIONS),
    refused(&["CREATE", "TABLE", "IF", "NOT", "EXISTS", "*", "PARTITION", "OF"], PARTITIONS),
    refused(&["CREATE", "RECURSIVE", "VIEW"], RECURSIVE_VIEWS),
    refused(&["CREATE", "OR", "REPLACE", "RECURSIVE", "VIEW"], RECURSIVE_VIEWS),
    refused(&["ALTER", "VIEW", "*", "RENAME", "COLUMN"], VIEW_COLUMNS),
    refused(&["ALTER", "MATERIALIZED", "VIEW", "*", "RENAME", "COLUMN"], VIEW_COLUMNS),
    refused(&["ALTER", "SCHEMA", "*", "RENAME"], SCHEMA_NAMES),
    refused(&["ALTER", "FUNCTION"], ROUTINES),
    refused(&["ALTER", "PROCEDURE"], ROUTINES),
    refused(&["ALTER", "ROUTINE"], ROUTINES),
];

const PORTABLE: &str = "EXPORT DATABASE and IMPORT DATABASE are not supported yet: BACKUP DATABASE TO 'place' copies a database (RESTORE DATABASE name FROM 'place' brings it back), and COPY t TO 'dir/t.parquet' (FORMAT parquet) writes a table's rows";
const TEMP_SEQUENCE: &str = "{} isn't taken yet: a sequence is the lake's (CREATE SEQUENCE)";
const TEMP_EXTERNAL: &str = "{}: make a temporary view of the files instead (CREATE TEMP VIEW t AS SELECT * FROM read_parquet('…'))";
const TRIGGERS: &str = "{}: Pondra has no triggers: use CREATE MATERIALIZED VIEW to keep what follows from a table's rows, a DEFAULT for a value each new row takes, or CREATE TASK … SCHEDULE to act on new rows";
const EVENT_TRIGGERS: &str = "{}: Pondra has no triggers: use SELECT * FROM pondra.audit to read who changed what";
const RULES: &str = "{}: Pondra has no rewrite rules: use CREATE VIEW, or CREATE TASK … SCHEDULE to act on new rows";
const DOMAINS: &str = "{}: Pondra has no domains: use the domain's type and its CHECK on each column, or CREATE TYPE … AS ENUM for a list of values";
const AGGREGATES: &str = "{}: use CREATE FUNCTION for one of a list, and call it on array_agg(x)";
const OPERATORS: &str = "{}: Pondra has no operators or casts of your own: use CREATE FUNCTION, and call it";
const COLLATIONS: &str = "{}: text is compared by its bytes, as COLLATE \"C\" is: use lower(x) to compare without regard to letter case";
const LANGUAGES: &str = "{}: a function's body is written in SQL or Python: use LANGUAGE sql or LANGUAGE python";
const STATISTICS: &str = "{}: statistics are kept with every write: leave the statement out";
const TABLESPACES: &str = "{}: Pondra has no tablespaces: use CREATE DATABASE … LOCATION to keep a database somewhere else";
const REPLICATION: &str = "{}: Pondra doesn't speak Postgres's replication: use GET /watch/{table} to read a table's rows as they commit";
const FOREIGN: &str = "{}: use ATTACH … (TYPE iceberg) for another catalog's tables, or CREATE EXTERNAL TABLE for files";
const TEXT_SEARCH: &str = "{}: text search is written as functions here: use contains(x, 'word'), x ILIKE '%word%' or regexp_matches(x, 'pattern')";
const SYSTEM: &str = "{}: use SET name = value for a session, and the PONDRA_… environment variables for a node";
const OWNED: &str = "{}: Pondra keeps no owners: use DROP ROLE, which takes a role's grants along";
const LABELS: &str = "{}: use COMMENT ON, or ALTER … SET TAG name = 'value', to say something of an object";
const CLUSTERS: &str = "{}: use CLUSTER BY (columns) in CREATE TABLE or ALTER TABLE, which keeps a table's files in that order as they are written";
const PARTITIONS: &str = "{}: a table's partitions are files of its own: use PARTITION BY (columns) in CREATE TABLE, and one table for all the rows";
const RECURSIVE_VIEWS: &str = "{}: write the recursion in the view's query: CREATE VIEW v AS WITH RECURSIVE q (n) AS (…) SELECT * FROM q";
const VIEW_COLUMNS: &str = "{}: a view's columns are named by its query: use CREATE OR REPLACE, with the new name in it";
const SCHEMA_NAMES: &str = "{}: use CREATE SCHEMA for the new name, and ALTER TABLE t SET SCHEMA for each of its tables and views";
const ROUTINES: &str = "{}: use CREATE OR REPLACE to change one, and CREATE with its new name, then DROP, to rename it";

/// A refused entry of the core's, saying `says` (0A000).
pub(crate) const fn refused(words: &'static [&'static str], says: &'static str) -> Refused {
    Refused { words, says: Says::Fixed(says), code: "0A000", extension: CORE }
}

/// Each family's words. A form whose telling word comes after a name (`CREATE TABLE c CLONE t`) is an entry with a name
/// slot beside its family, which sqlparser's tree reads (rows 35-59 of `write::parse`); a family no other reader takes is
/// one entry (`ALTER DATABASE`).
static ENTRIES: &[Statement] = &[
    entry(&["ALTER", "VIEW", "*", "RENAME"], rename_view, "renames a view (dbt's ALTER VIEW v RENAME TO w)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} RENAME TO w_{n}", "SELECT count(*) AS n FROM w_{n}"]),
    entry(&["ALTER", "VIEW", "IF", "EXISTS", "*", "RENAME"], rename_view, "renames a view").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW IF EXISTS v_{n} RENAME TO w_{n}", "SELECT count(*) AS n FROM w_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "RENAME"], rename_view, "renames a materialized view: its rows, state and readers go with it").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE MATERIALIZED VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW v_{n} RENAME TO w_{n}", "SELECT count(*) AS n FROM w_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "IF", "EXISTS", "*", "RENAME"], rename_view, "renames a materialized view: its rows, state and readers go with it").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE MATERIALIZED VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW IF EXISTS v_{n} RENAME TO w_{n}", "SELECT count(*) AS n FROM w_{n}"]),
    entry(&["ALTER", "TABLE", "*", "SET", "SCHEMA"], rename_view, "moves a table into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "ALTER TABLE t_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.t_{n}"]),
    entry(&["ALTER", "TABLE", "IF", "EXISTS", "*", "SET", "SCHEMA"], rename_view, "moves a table into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "ALTER TABLE IF EXISTS t_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.t_{n}"]),
    entry(&["ALTER", "VIEW", "*", "SET", "SCHEMA"], rename_view, "moves a view into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.v_{n}"]),
    entry(&["ALTER", "VIEW", "IF", "EXISTS", "*", "SET", "SCHEMA"], rename_view, "moves a view into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW IF EXISTS v_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.v_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "SET", "SCHEMA"], rename_view, "moves a materialized view into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "CREATE MATERIALIZED VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW v_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.v_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "IF", "EXISTS", "*", "SET", "SCHEMA"], rename_view, "moves a materialized view into another schema, its rows and its name kept (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE SCHEMA s_{n}", "CREATE MATERIALIZED VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW IF EXISTS v_{n} SET SCHEMA s_{n}", "SELECT count(*) AS n FROM s_{n}.v_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "DETACH"], detach, "a materialized view's rows stop following, and stay as a table of its name").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE MATERIALIZED VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW v_{n} DETACH", "INSERT INTO t_{n} VALUES (3)", "SELECT count(*) AS n FROM v_{n}"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "SUSPEND"], suspend, "a view that runs its query again holds still, as a task does").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE MATERIALIZED VIEW m_{n} SCHEDULE '1 day' AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SUSPEND", "SELECT CASE WHEN suspended THEN 'suspended' ELSE 'running' END AS state FROM pondra.flows WHERE name = 'm_{n}'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "RESUME"], suspend, "a suspended view moves again, and one of a topic reads on from where it was, or FROM EARLIEST or LATEST").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE MATERIALIZED VIEW m_{n} SCHEDULE '1 day' AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SUSPEND", "ALTER MATERIALIZED VIEW m_{n} RESUME", "SELECT CASE WHEN suspended THEN 'suspended' ELSE 'running' END AS state FROM pondra.flows WHERE name = 'm_{n}'"]),
    entry(&["CREATE", "TABLE", "*", "CLONE"], clone_table, "a table of another's files as they are now, copying none (ADR-043)").example(&["CREATE TABLE src_{n} (a BIGINT)", "INSERT INTO src_{n} VALUES (1), (2)", "CREATE TABLE copy_{n} CLONE src_{n}", "SELECT sum(a) AS total FROM copy_{n}"]),
    entry(&["CREATE", "TABLE", "*", "SHALLOW", "CLONE"], clone_table, "a table of another's files as they are now, copying none").example(&["CREATE TABLE src_{n} (a BIGINT)", "INSERT INTO src_{n} VALUES (1), (2)", "CREATE TABLE copy_{n} SHALLOW CLONE src_{n}", "SELECT sum(a) AS total FROM copy_{n}"]),
    entry(&["CREATE", "TABLE", "IF", "NOT", "EXISTS", "*", "CLONE"], clone_table, "a clone of a table, unless one of its name is there").example(&["CREATE TABLE src_{n} (a BIGINT)", "INSERT INTO src_{n} VALUES (1), (2)", "CREATE TABLE IF NOT EXISTS copy_{n} CLONE src_{n}", "CREATE TABLE IF NOT EXISTS copy_{n} CLONE src_{n}", "SELECT count(*) AS n FROM copy_{n}"]),
    entry(&["CREATE", "TABLE", "IF", "NOT", "EXISTS", "*", "SHALLOW", "CLONE"], clone_table, "a clone of a table, unless one of its name is there").example(&["CREATE TABLE src_{n} (a BIGINT)", "INSERT INTO src_{n} VALUES (1), (2)", "CREATE TABLE IF NOT EXISTS copy_{n} SHALLOW CLONE src_{n}", "CREATE TABLE IF NOT EXISTS copy_{n} SHALLOW CLONE src_{n}", "SELECT count(*) AS n FROM copy_{n}"]),
    entry(&["CREATE", "DATABASE", "*", "CLONE"], create_database, "a branch of a database, copying none of its files (ADR-047)"),
    entry(&["CREATE", "DATABASE", "*", "LOCATION"], create_database, "a database in a folder of its own, or a branch there"),
    entry(&["CREATE", "DATABASE", "IF", "NOT", "EXISTS", "*", "CLONE"], create_database, "a branch, unless a database of its name is there"),
    entry(&["CREATE", "DATABASE", "IF", "NOT", "EXISTS", "*", "LOCATION"], create_database, "a database in a folder, unless one of its name is there"),
    entry(&["ALTER", "DATABASE"], alter_database, "a branch refreshed from its base, a lake in memory moved to a folder, a database's protection"),
    entry(&["BACKUP", "DATABASE"], backup, "a database's backup, a lake of its own (ADR-070)"),
    entry(&["RESTORE", "DATABASE"], restore, "a database brought back from a backup (ADR-070)"),
    entry(&["CREATE", "USER"], crate::users::read, "a user, who signs in (ADR-035)"),
    entry(&["CREATE", "ROLE"], crate::users::read, "a role: a user who can't sign in, whose grants its members have").example(&["CREATE ROLE r_{n}", "SELECT kind FROM pondra.users WHERE name = 'r_{n}'"]),
    entry(&["ALTER", "USER"], crate::users::read, "a user's password, superuser, sign-in and limits"),
    entry(&["ALTER", "ROLE"], crate::users::read, "a role's superuser, sign-in and limits").example(&["CREATE ROLE r_{n}", "ALTER ROLE r_{n} SUPERUSER", "SELECT CASE WHEN superuser THEN 'yes' ELSE 'no' END AS admin FROM pondra.users WHERE name = 'r_{n}'"]),
    entry(&["ALTER", "DEFAULT", "PRIVILEGES"], crate::pg_roles::defaults, "Postgres's rights on tables made later, which a grant on a schema gives")
        .example(&["CREATE ROLE r_{n}", "GRANT SELECT ON ALL TABLES IN SCHEMA public TO r_{n}", "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO r_{n}", "SELECT privilege FROM pondra.grants WHERE grantee = 'r_{n}'"]),
    entry(&["DROP", "USER"], crate::users::read, "drops a user"),
    entry(&["DROP", "ROLE"], crate::users::read, "drops a role").example(&["CREATE ROLE r_{n}", "DROP ROLE r_{n}", "SELECT count(*) AS n FROM pondra.users WHERE name = 'r_{n}'"]),
    entry(&["CREATE", "TOKEN"], crate::users::read, "a token a user signs in with"),
    entry(&["DROP", "TOKEN"], crate::users::read, "drops a token"),
    entry(&["CREATE", "SEQUENCE"], crate::seq::read, "a sequence: numbers in order, nextval('s') (Postgres's)").example(&["CREATE SEQUENCE s_{n} START 5 INCREMENT 2", "CREATE TABLE t_{n} (v BIGINT)", "INSERT INTO t_{n} SELECT nextval('s_{n}')", "INSERT INTO t_{n} SELECT nextval('s_{n}')", "SELECT max(v) AS v FROM t_{n}"]),
    entry(&["CREATE", "OR", "REPLACE", "SEQUENCE"], crate::seq::read, "a sequence, in place of one of its name").example(&["CREATE SEQUENCE s_{n}", "CREATE OR REPLACE SEQUENCE s_{n} START 20", "CREATE TABLE t_{n} (v BIGINT)", "INSERT INTO t_{n} SELECT nextval('s_{n}')", "SELECT v FROM t_{n}"]),
    entry(&["ALTER", "SEQUENCE"], crate::seq::read, "a sequence's options, its next value (RESTART) or its name").example(&["CREATE SEQUENCE s_{n}", "ALTER SEQUENCE s_{n} RESTART WITH 100", "CREATE TABLE t_{n} (v BIGINT)", "INSERT INTO t_{n} SELECT nextval('s_{n}')", "SELECT v FROM t_{n}"]),
    entry(&["DROP", "SEQUENCE"], crate::seq::read, "drops sequences").example(&["CREATE SEQUENCE s_{n} START 7", "DROP SEQUENCE s_{n}", "CREATE SEQUENCE s_{n} START 9", "CREATE TABLE t_{n} (v BIGINT)", "INSERT INTO t_{n} SELECT nextval('s_{n}')", "SELECT v FROM t_{n}"]),
    entry(&["COMMENT", "ON"], comment, "a comment on an object (COMMENT ON TABLE t IS 'text'), or none (IS NULL)").example(&["CREATE TABLE t_{n} (a BIGINT)", "COMMENT ON TABLE t_{n} IS 'a note'", "SELECT comment FROM pondra.objects WHERE kind = 'table' AND name = 't_{n}'"]),
    entry(&["COMMENT", "IF", "EXISTS", "ON"], comment, "a comment on an object, where it is there").example(&["CREATE TABLE t_{n} (a BIGINT)", "COMMENT IF EXISTS ON TABLE t_{n} IS 'kept'", "COMMENT IF EXISTS ON TABLE gone_{n} IS 'not here'", "SELECT comment FROM pondra.objects WHERE kind = 'table' AND name = 't_{n}'"]),
    entry(&["CREATE", "OR", "ALTER", "*"], or_alter, "a table made or altered to the columns given, a view made anew").example(&["CREATE OR ALTER TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE OR ALTER TABLE t_{n} (a BIGINT, b VARCHAR, c BIGINT)", "SELECT count(*) AS n FROM t_{n}"]),
    tree(&["CREATE", "INDEX"], crate::index::created, "an index, kept as it is written; each file written from then on carries what it builds (a Bloom filter for a column, its words for `LIKE`)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE INDEX i_{n} ON t_{n} (b)", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'index' AND name = 'i_{n}'"]),
    tree(&["CREATE", "UNIQUE", "INDEX"], crate::index::created, "a UNIQUE constraint on a table's columns, written as an index").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE UNIQUE INDEX u_{n} ON t_{n} (a)", "INSERT INTO t_{n} VALUES (1), (2)", "SELECT count(*) AS n FROM t_{n}"]),
    entry(&["ALTER", "INDEX"], crate::index::read, "renames an index").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE INDEX i_{n} ON t_{n} (a)", "ALTER INDEX i_{n} RENAME TO j_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'index' AND name = 'j_{n}'"]),
    entry(&["REINDEX"], crate::index::rebuild, "builds a table's indexes for the files it has already (Postgres's)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x'), (2, 'y')", "CREATE INDEX i_{n} ON t_{n} (b)", "REINDEX TABLE t_{n}", "REINDEX INDEX i_{n}", "SELECT count(*) AS n FROM t_{n} WHERE b = 'y'"]),
    entry(&["DROP", "INDEX"], crate::index::read, "drops indexes").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE INDEX i_{n} ON t_{n} (a)", "DROP INDEX i_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'index' AND name = 'i_{n}'"]),
    entry(&["CREATE", "TYPE"], crate::types::read, "an enum type (CREATE TYPE mood AS ENUM ('sad', 'ok'))").example(&["CREATE TYPE m_{n} AS ENUM ('sad', 'ok', 'happy')", "CREATE TABLE t_{n} (f m_{n})", "INSERT INTO t_{n} VALUES ('ok'), ('happy')", "SELECT count(*) AS n FROM t_{n} WHERE f = 'happy'"]),
    entry(&["ALTER", "TYPE"], crate::types::read, "an enum's new label (ADD VALUE) or its name").example(&["CREATE TYPE m_{n} AS ENUM ('sad', 'ok')", "ALTER TYPE m_{n} ADD VALUE 'happy'", "CREATE TABLE t_{n} (f m_{n})", "INSERT INTO t_{n} VALUES ('happy')", "SELECT count(*) AS n FROM t_{n} WHERE f = 'happy'"]),
    entry(&["DROP", "TYPE"], crate::types::read, "drops types").example(&["CREATE TYPE m_{n} AS ENUM ('sad', 'ok')", "DROP TYPE m_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'type' AND name = 'm_{n}'"]),
    entry(&["CREATE", "SECRET"], secret, "a secret: what reading a place takes (CREATE SECRET s (TYPE s3, KEY_ID '…', SECRET '…'))").example(&["CREATE SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "OR", "REPLACE", "SECRET"], secret, "a secret, in place of one of its name").example(&["CREATE SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "CREATE OR REPLACE SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://other-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "PERSISTENT", "SECRET"], secret, "a secret, the lake's (as every secret not TEMP is)").example(&["CREATE PERSISTENT SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "OR", "REPLACE", "PERSISTENT", "SECRET"], secret, "a secret, in place of one of its name").example(&["CREATE PERSISTENT SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "CREATE OR REPLACE PERSISTENT SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://other-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "TEMP", "SECRET"], secret, "a secret of the session's, in memory").example(&["CREATE TEMP SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "TEMPORARY", "SECRET"], secret, "a secret of the session's, in memory").example(&["CREATE TEMPORARY SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "OR", "REPLACE", "TEMP", "SECRET"], secret, "a secret of the session's, in place of one of its name").example(&["CREATE TEMP SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "CREATE OR REPLACE TEMP SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://other-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "OR", "REPLACE", "TEMPORARY", "SECRET"], secret, "a secret of the session's, in place of one of its name").example(&["CREATE TEMPORARY SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "CREATE OR REPLACE TEMPORARY SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://other-{n}/')", "SELECT coalesce(definition, 'hidden') AS definition FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["DROP", "SECRET"], secret, "drops a secret").example(&["CREATE SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "DROP SECRET s_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["DROP", "PERSISTENT", "SECRET"], secret, "drops a secret").example(&["CREATE PERSISTENT SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "DROP PERSISTENT SECRET s_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["DROP", "TEMPORARY", "SECRET"], secret, "drops a secret").example(&["CREATE TEMPORARY SECRET s_{n} (TYPE s3, KEY_ID 'made-up-key-{n}', SECRET 'made-up-secret-{n}', REGION 'eu-west-1', SCOPE 's3://lake-{n}/')", "DROP TEMPORARY SECRET s_{n}", "SELECT count(*) AS n FROM pondra.objects WHERE kind = 'secret' AND name = 's_{n}'"]),
    entry(&["CREATE", "FUNCTION"], routine, "a function: SQL, or Python (LANGUAGE python)").example(&["CREATE FUNCTION f_{n}(x) AS x * 2", "SELECT f_{n}(4) AS v"]),
    entry(&["CREATE", "OR", "REPLACE", "FUNCTION"], routine, "a function, in place of one of its name").example(&["CREATE FUNCTION f_{n}(x) AS x * 2", "CREATE OR REPLACE FUNCTION f_{n}(x) AS x * 3", "SELECT f_{n}(4) AS v"]),
    entry(&["CREATE", "TEMP", "FUNCTION"], routine, "a function of the session's").example(&["CREATE TEMP FUNCTION f_{n}(x) AS x + 1", "SELECT f_{n}(2) AS v"]),
    entry(&["CREATE", "TEMPORARY", "FUNCTION"], routine, "a function of the session's").example(&["CREATE TEMPORARY FUNCTION f_{n}(x) AS x + 1", "SELECT f_{n}(2) AS v"]),
    entry(&["CREATE", "OR", "REPLACE", "TEMP", "FUNCTION"], routine, "a function of the session's, in place of one of its name").example(&["CREATE TEMP FUNCTION f_{n}(x) AS x + 1", "CREATE OR REPLACE TEMP FUNCTION f_{n}(x) AS x + 10", "SELECT f_{n}(2) AS v"]),
    entry(&["CREATE", "OR", "REPLACE", "TEMPORARY", "FUNCTION"], routine, "a function of the session's, in place of one of its name").example(&["CREATE TEMPORARY FUNCTION f_{n}(x) AS x + 1", "CREATE OR REPLACE TEMPORARY FUNCTION f_{n}(x) AS x + 10", "SELECT f_{n}(2) AS v"]),
    entry(&["CREATE", "PROCEDURE"], routine, "a procedure: statements run in order, or Python").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}($x BIGINT = 1) AS INSERT INTO t_{n} VALUES ($x)", "CALL p_{n}(4)", "CALL p_{n}()", "SELECT sum(v) AS total FROM t_{n}"]),
    entry(&["CREATE", "OR", "REPLACE", "PROCEDURE"], routine, "a procedure, in place of one of its name").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}($x BIGINT) AS INSERT INTO t_{n} VALUES ($x)", "CREATE OR REPLACE PROCEDURE p_{n}($x BIGINT) AS INSERT INTO t_{n} VALUES ($x * 10)", "CALL p_{n}(2)", "SELECT sum(v) AS total FROM t_{n}"]),
    entry(&["CREATE", "TASK"], routine, "a task: a statement run on a schedule (ADR-045)").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}() AS INSERT INTO t_{n} VALUES (1)", "CREATE TASK k_{n} SCHEDULE '1 day' AS CALL p_{n}()", "SELECT schedule FROM pondra.tasks WHERE name = 'k_{n}'"]),
    entry(&["CREATE", "OR", "REPLACE", "TASK"], routine, "a task, in place of one of its name").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}() AS INSERT INTO t_{n} VALUES (1)", "CREATE TASK k_{n} SCHEDULE '1 day' AS CALL p_{n}()", "CREATE OR REPLACE TASK k_{n} SCHEDULE '2 days' AS CALL p_{n}()", "SELECT schedule FROM pondra.tasks WHERE name = 'k_{n}'"]),
    entry(&["ALTER", "TASK"], routine, "suspends or resumes a task").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}() AS INSERT INTO t_{n} VALUES (1)", "CREATE TASK k_{n} SCHEDULE '1 day' AS CALL p_{n}()", "ALTER TASK k_{n} SUSPEND", "SELECT CASE WHEN next_tick IS NULL THEN 'held' ELSE 'running' END AS state FROM pondra.tasks WHERE name = 'k_{n}'"]),
    entry(&["DROP", "TASK"], routine, "drops a task").example(&["CREATE TABLE t_{n} (v BIGINT)", "CREATE PROCEDURE p_{n}() AS INSERT INTO t_{n} VALUES (1)", "CREATE TASK k_{n} SCHEDULE '1 day' AS CALL p_{n}()", "DROP TASK k_{n}", "SELECT count(*) AS n FROM pondra.tasks WHERE name = 'k_{n}'"]),
    entry(&["DROP", "MACRO"], routine, "drops a macro (DuckDB's DROP MACRO [TABLE])").example(&["CREATE MACRO m_{n}(x) AS x + 1", "DROP MACRO m_{n}", "CREATE MACRO m_{n}(x) AS x + 2", "SELECT m_{n}(2) AS v"]),
    // (where SQL lists a column: Databricks' and MySQL's words, which sqlparser doesn't read in an ALTER COLUMN, so two
    // names come before the telling word; ALTER TABLE's other forms are the tree's)
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "FIRST"], placed, "puts a column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b BIGINT, c VARCHAR)", "INSERT INTO t_{n} VALUES (1, 2, 'x')", "ALTER TABLE t_{n} ALTER COLUMN c FIRST", "SELECT name FROM pondra.parts WHERE object = 't_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "AFTER"], placed, "puts a column after another in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b BIGINT, c VARCHAR)", "INSERT INTO t_{n} VALUES (1, 2, 'x')", "ALTER TABLE t_{n} ALTER COLUMN a AFTER c", "SELECT name FROM pondra.parts WHERE object = 't_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "FIRST"], placed, "puts a column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "ALTER TABLE t_{n} ALTER b FIRST", "SELECT name FROM pondra.parts WHERE object = 't_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "AFTER"], placed, "puts a column after another in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "ALTER TABLE t_{n} ALTER a AFTER b", "SELECT name FROM pondra.parts WHERE object = 't_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "FIRST"], placed, "puts a view's column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN b FIRST", "SELECT name FROM pondra.parts WHERE object = 'v_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "AFTER"], placed, "puts a view's column after another").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN a AFTER b", "SELECT name FROM pondra.parts WHERE object = 'v_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "FIRST"], placed, "puts a view's column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER b FIRST", "SELECT name FROM pondra.parts WHERE object = 'v_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "AFTER"], placed, "puts a view's column after another").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER a AFTER b", "SELECT name FROM pondra.parts WHERE object = 'v_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "SET", "("], crate::about::read, "what a table's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} ALTER COLUMN a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 't_{n}' AND name = 'a'"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "RESET", "("], crate::about::read, "takes keys of what a table's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} ALTER COLUMN a SET (unit = 'USD')", "ALTER TABLE t_{n} ALTER COLUMN a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 't_{n}' AND name = 'a'"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "SET", "("], crate::about::read, "what a table's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} ALTER a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 't_{n}' AND name = 'a'"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "RESET", "("], crate::about::read, "takes keys of what a table's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} ALTER a SET (unit = 'USD')", "ALTER TABLE t_{n} ALTER a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 't_{n}' AND name = 'a'"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "("], crate::about::read, "what a view's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 'v_{n}' AND name = 'a'"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "RESET", "("], crate::about::read, "takes keys of what a view's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN a SET (unit = 'USD')", "ALTER VIEW v_{n} ALTER COLUMN a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 'v_{n}' AND name = 'a'"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "SET", "("], crate::about::read, "what a view's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} ALTER a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 'v_{n}' AND name = 'a'"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "RESET", "("], crate::about::read, "takes keys of what a view's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} ALTER a SET (unit = 'USD')", "ALTER VIEW v_{n} ALTER a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 'v_{n}' AND name = 'a'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "("], crate::about::read, "what a materialized view's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 'm_{n}' AND name = 'a'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "RESET", "("], crate::about::read, "takes keys of what a materialized view's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN a SET (unit = 'USD')", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 'm_{n}' AND name = 'a'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "SET", "("], crate::about::read, "what a materialized view's column means: its label, synonyms, format, unit and instructions (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER a SET (label = 'Amount', unit = 'USD')", "SELECT label, unit FROM pondra.parts WHERE object = 'm_{n}' AND name = 'a'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "RESET", "("], crate::about::read, "takes keys of what a materialized view's column means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER a SET (unit = 'USD')", "ALTER MATERIALIZED VIEW m_{n} ALTER a RESET (unit)", "SELECT coalesce(unit, 'none') AS unit FROM pondra.parts WHERE object = 'm_{n}' AND name = 'a'"]),
    entry(&["ALTER", "TABLE", "*", "RESET", "("], crate::about::read, "takes keys of what a table means, or its options, off (its SET (label = …) is read with its options)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} SET (label = 'Orders')", "ALTER TABLE t_{n} RESET (label)", "SELECT coalesce(label, 'none') AS label FROM pondra.objects WHERE kind = 'table' AND name = 't_{n}'"]),
    entry(&["ALTER", "VIEW", "*", "SET", "("], crate::about::read, "what a view means: its label, synonyms, instructions and hierarchy (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET (label = 'Sales', instructions = 'One row per sale')", "SELECT label FROM pondra.objects WHERE kind = 'view' AND name = 'v_{n}'"]),
    entry(&["ALTER", "VIEW", "*", "RESET", "("], crate::about::read, "takes keys of what a view means off").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET (label = 'Sales')", "ALTER VIEW v_{n} RESET (label)", "SELECT coalesce(label, 'none') AS label FROM pondra.objects WHERE kind = 'view' AND name = 'v_{n}'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "SET", "("], crate::about::read, "what a materialized view means (its label, synonyms, instructions and hierarchy: semantic layer), or how it is kept (lateness, idle)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SET (label = 'Daily total')", "SELECT label FROM pondra.objects WHERE kind = 'materialized view' AND name = 'm_{n}'"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "RESET", "("], crate::about::read, "takes keys of what a materialized view means off, or its lateness or idle").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SET (label = 'Daily total')", "ALTER MATERIALIZED VIEW m_{n} RESET (label)", "SELECT coalesce(label, 'none') AS label FROM pondra.objects WHERE kind = 'materialized view' AND name = 'm_{n}'"]),
    entry(&["ALTER", "SCHEMA", "*", "SET", "("], crate::about::read, "what a schema means: its label, synonyms and instructions (semantic layer)").example(&["CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} SET (instructions = 'Sales data')", "SELECT coalesce(instructions, 'none') AS instructions FROM pondra.objects WHERE kind = 'schema' AND name = 's_{n}'"]),
    entry(&["ALTER", "SCHEMA", "*", "RESET", "("], crate::about::read, "takes keys of what a schema means off").example(&["CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} SET (instructions = 'Sales data')", "ALTER SCHEMA s_{n} RESET (instructions)", "SELECT coalesce(instructions, 'none') AS instructions FROM pondra.objects WHERE kind = 'schema' AND name = 's_{n}'"]),
    // (verified questions, semantic layer S1-6)
    entry(&["ALTER", "SCHEMA", "*", "ADD", "QUESTION"], crate::questions::read, "a verified question of a schema or a view: its words and the query that answers it, naming its numbers with MEASURE(…) (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a, sum(a) AS MEASURE total FROM t_{n}", "CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} ADD QUESTION q_{n} 'What is our total?' AS SELECT MEASURE(total) AS total FROM v_{n}", "SELECT comment FROM pondra.parts WHERE kind = 'question' AND name = 'q_{n}'"]),
    entry(&["ALTER", "SCHEMA", "*", "DROP", "QUESTION"], crate::questions::read, "drops a schema's or a view's question").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a, sum(a) AS MEASURE total FROM t_{n}", "CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} ADD QUESTION q_{n} 'What is our total?' AS SELECT MEASURE(total) AS total FROM v_{n}", "ALTER SCHEMA s_{n} DROP QUESTION q_{n}", "SELECT count(*) AS n FROM pondra.parts WHERE kind = 'question' AND name = 'q_{n}'"]),
    entry(&["ALTER", "VIEW", "*", "ADD", "QUESTION"], crate::questions::read, "a verified question of a schema or a view: its words and the query that answers it, naming its numbers with MEASURE(…) (semantic layer)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a, sum(a) AS MEASURE total FROM t_{n}", "ALTER VIEW v_{n} ADD QUESTION q_{n} 'What is our total?' AS SELECT MEASURE(total) AS total FROM v_{n}", "SELECT comment FROM pondra.parts WHERE kind = 'question' AND name = 'q_{n}'"]),
    entry(&["ALTER", "VIEW", "*", "DROP", "QUESTION"], crate::questions::read, "drops a schema's or a view's question").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1), (2)", "CREATE VIEW v_{n} AS SELECT a, sum(a) AS MEASURE total FROM t_{n}", "ALTER VIEW v_{n} ADD QUESTION q_{n} 'What is our total?' AS SELECT MEASURE(total) AS total FROM v_{n}", "ALTER VIEW v_{n} DROP QUESTION q_{n}", "SELECT count(*) AS n FROM pondra.parts WHERE kind = 'question' AND name = 'q_{n}'"]),
    // (tags, semantic layer S1-5: `SET TAG`, Databricks' `SET TAGS`, and `UNSET` for both)
    entry(&["ALTER", "TABLE", "*", "SET", "TAG"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} SET TAG pii, domain = 'sales'", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "SET", "TAGS"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "UNSET"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "ALTER TABLE t_{n} SET TAG pii, domain = 'sales'", "ALTER TABLE t_{n} UNSET TAG domain", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "SET", "TAG"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER COLUMN b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "SET", "TAGS"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER COLUMN b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "COLUMN", "*", "UNSET"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER COLUMN b SET TAG pii, domain = 'sales'", "ALTER TABLE t_{n} ALTER COLUMN b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "SET", "TAG"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "SET", "TAGS"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "TABLE", "*", "ALTER", "*", "UNSET"], crate::about::read, "tags a table or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "ALTER TABLE t_{n} ALTER b SET TAG pii, domain = 'sales'", "ALTER TABLE t_{n} ALTER b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 't_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "SET", "TAG"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET TAG certified, domain = 'sales'", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "SET", "TAGS"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET TAGS ('certified', 'domain' = 'sales')", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "UNSET"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE VIEW v_{n} AS SELECT a FROM t_{n}", "ALTER VIEW v_{n} SET TAG certified, domain = 'sales'", "ALTER VIEW v_{n} UNSET TAG domain", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "TAG"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "TAGS"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "COLUMN", "*", "UNSET"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER COLUMN b SET TAG pii, domain = 'sales'", "ALTER VIEW v_{n} ALTER COLUMN b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "SET", "TAG"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "SET", "TAGS"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "VIEW", "*", "ALTER", "*", "UNSET"], crate::about::read, "tags a view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "CREATE VIEW v_{n} AS SELECT a, b FROM t_{n}", "ALTER VIEW v_{n} ALTER b SET TAG pii, domain = 'sales'", "ALTER VIEW v_{n} ALTER b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 'v_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "SET", "TAG"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SET TAG certified, domain = 'sales'", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "SET", "TAGS"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SET TAGS ('certified', 'domain' = 'sales')", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "UNSET"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT)", "INSERT INTO t_{n} VALUES (1)", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} SET TAG certified, domain = 'sales'", "ALTER MATERIALIZED VIEW m_{n} UNSET TAG domain", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "TAG"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "SET", "TAGS"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "UNSET"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN b SET TAG pii, domain = 'sales'", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "SET", "TAG"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER b SET TAG pii", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "SET", "TAGS"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER b SET TAGS ('pii', 'domain' = 'sales')", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "UNSET"], crate::about::read, "tags a materialized view or one of its columns: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER b SET TAG pii, domain = 'sales'", "ALTER MATERIALIZED VIEW m_{n} ALTER b UNSET TAG domain", "SELECT tag, column_name FROM pondra.tags WHERE object = 'm_{n}' AND column_name IS NOT NULL ORDER BY tag"]),
    entry(&["ALTER", "SCHEMA", "*", "SET", "TAG"], crate::about::read, "tags a schema: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} SET TAG owner = 'growth'", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE kind = 'schema' AND object = 's_{n}' ORDER BY tag"]),
    entry(&["ALTER", "SCHEMA", "*", "SET", "TAGS"], crate::about::read, "tags a schema: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} SET TAGS ('owner' = 'growth')", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE kind = 'schema' AND object = 's_{n}' ORDER BY tag"]),
    entry(&["ALTER", "SCHEMA", "*", "UNSET"], crate::about::read, "tags a schema: SET TAG name [= 'value'], … and UNSET TAG name, … (Databricks' SET TAGS (…) and UNSET TAGS (…) too)").example(&["CREATE SCHEMA s_{n}", "ALTER SCHEMA s_{n} SET TAG owner = 'growth', domain = 'sales'", "ALTER SCHEMA s_{n} UNSET TAG domain", "SELECT tag, coalesce(value, '') AS value FROM pondra.tags WHERE kind = 'schema' AND object = 's_{n}' ORDER BY tag"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "FIRST"], placed, "puts a view's column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN b FIRST", "SELECT name FROM pondra.parts WHERE object = 'm_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "COLUMN", "*", "AFTER"], placed, "puts a view's column after another").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER COLUMN a AFTER b", "SELECT name FROM pondra.parts WHERE object = 'm_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "FIRST"], placed, "puts a view's column first in SQL's order").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER b FIRST", "SELECT name FROM pondra.parts WHERE object = 'm_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ALTER", "MATERIALIZED", "VIEW", "*", "ALTER", "*", "AFTER"], placed, "puts a view's column after another").example(&["CREATE TABLE t_{n} (a BIGINT, b VARCHAR)", "INSERT INTO t_{n} VALUES (1, 'x')", "CREATE MATERIALIZED VIEW m_{n} AS SELECT a, b FROM t_{n}", "ALTER MATERIALIZED VIEW m_{n} ALTER a AFTER b", "SELECT name FROM pondra.parts WHERE object = 'm_{n}' AND kind = 'column' ORDER BY position"]),
    entry(&["ATTACH"], attach, "another lake's tables, or a Delta, Iceberg or shared table's, or a connection's, by name"),
    entry(&["COPY"], copy, "a query's rows to files (COPY (SELECT …) TO 's3://…' (FORMAT parquet))"),
    entry(&["COPY", "INTO"], copy_into, "loads files into a table, each once (COPY INTO t FROM 's3://…/*.csv')"),
    entry(&["CREATE", "EXTERNAL", "TABLE"], external, "a stored view of files (DataFusion's words)"),
    entry(&["CREATE", "OR", "REPLACE", "EXTERNAL", "TABLE"], external, "a stored view of files, in place of one of its name"),
    entry(&["CREATE", "UNBOUNDED", "EXTERNAL", "TABLE"], external, "a stored view of files that grow"),
    entry(&["CREATE", "OR", "REPLACE", "UNBOUNDED", "EXTERNAL", "TABLE"], external, "a stored view of files that grow, in place of one of its name"),
];

/// A reader's own words for a form written wrong, after what it found: what a statement of the form is.
fn formed(form: &str, w: &mut Words, read: fn(&mut Words) -> Result<Stmt>) -> Result<Stmt> {
    read(w).map_err(|e| anyhow::anyhow!("{e} ({form})"))
}

fn if_not_exists(w: &mut Words) -> Result<bool> {
    if !w.is("if") {
        return Ok(false);
    }
    w.expect_all(&["not", "exists"])?;
    Ok(true)
}

/// A database's name: one part (`b`, `"B"`), unquoted in lower case, as `text::object_of` reads one, or written with `-`
/// as a lake's folder names it (`pondra-ab12`: `Words::joined`).
fn database(w: &mut Words) -> Result<String> { w.joined().map_err(|_| anyhow::anyhow!("expected a database's name {}", w.near())) }

/// `ALTER [MATERIALIZED] VIEW [IF EXISTS] v RENAME TO w` (dbt's): the parser takes only ALTER VIEW … AS. And `SET SCHEMA s`
/// (Postgres's) of a view or a table, which is a rename too (`renamed_to`). (A view that isn't there is the rename's refusal,
/// IF EXISTS or not.)
fn rename_view(w: &mut Words) -> Result<Stmt> {
    formed("ALTER [MATERIALIZED] VIEW v RENAME TO w, or ALTER TABLE | [MATERIALIZED] VIEW v SET SCHEMA s", w, |w| {
        w.expect("alter")?;
        if !w.is("table") {
            w.is("materialized");
            w.expect("view")?;
        }
        if_exists(w)?;
        let name = w.name()?;
        let to = renamed_to(w, &name)?;
        w.done()?;
        Ok(Stmt::Ddl(vec![Ddl::RenameTable { name, to, stays: false, binding: None }]))
    })
}

/// The name that `RENAME TO w` or `SET SCHEMA s` gives the object `name`: `w`, or its own name in `s`.
pub(crate) fn renamed_to(w: &mut Words, name: &str) -> Result<String> {
    if w.is("set") {
        w.expect("schema")?;
        let schema = w.name()?;
        return Ok(format!("{schema}.{}", name.rsplit_once('.').map_or(name, |(_, own)| own)));
    }
    w.expect_all(&["rename", "to"])?;
    w.name()
}

fn if_exists(w: &mut Words) -> Result<()> {
    if w.is("if") {
        w.expect("exists")?;
    }
    Ok(())
}

/// `ALTER MATERIALIZED VIEW v SUSPEND | RESUME [FROM EARLIEST | LATEST]` (M17): a view that runs its query again holds still until
/// RESUME, as a task does (`REFRESH MATERIALIZED VIEW` still runs it), and a topic's view reads no record; FROM is a topic's.
fn suspend(w: &mut Words) -> Result<Stmt> {
    formed("ALTER MATERIALIZED VIEW v SUSPEND | RESUME [FROM EARLIEST | LATEST]", w, |w| {
        w.expect_all(&["alter", "materialized", "view"])?;
        let name = w.name()?;
        let suspended = match () {
            _ if w.is("suspend") => true,
            _ => {
                w.expect("resume")?;
                false
            }
        };
        let from = match !suspended && w.is("from") {
            true if w.is("latest") => Some(crate::views::ReadFrom::Latest),
            true => {
                w.expect("earliest")?;
                Some(crate::views::ReadFrom::Earliest)
            }
            false => None,
        };
        w.done()?;
        Ok(Stmt::Ddl(vec![Ddl::SuspendView { name, suspended, from }]))
    })
}

/// `ALTER MATERIALIZED VIEW v DETACH`: its rows stop following, and stay as a table of that name.
fn detach(w: &mut Words) -> Result<Stmt> {
    formed("ALTER MATERIALIZED VIEW v DETACH", w, |w| {
        w.expect_all(&["alter", "materialized", "view"])?;
        let name = w.name()?;
        w.expect("detach")?;
        w.done()?;
        Ok(Stmt::Ddl(vec![Ddl::DetachView { name }]))
    })
}

/// `CREATE TABLE [IF NOT EXISTS] c [SHALLOW] CLONE t` (Snowflake's, Databricks'): a table of t's files as they are now,
/// copying none (ADR-043).
fn clone_table(w: &mut Words) -> Result<Stmt> {
    formed("CREATE TABLE c [SHALLOW] CLONE t", w, |w| {
        w.expect_all(&["create", "table"])?;
        let quiet = if_not_exists(w)?;
        let name = w.name()?;
        w.is("shallow");
        w.expect("clone")?;
        let from = w.name()?;
        w.done()?;
        let d = Ddl::Clone { name: name.clone(), from };
        Ok(Stmt::Ddl(vec![crate::write::unless(quiet, &name, "relation", d)]))
    })
}

/// `CREATE DATABASE [IF NOT EXISTS] b [LOCATION 'dir'] CLONE a [WITH (schemas = (x, y))] [WITH NO DATA]`: a branch of a,
/// copying none of its files (ADR-047); and `CREATE DATABASE b LOCATION 'dir'`, a database in that folder. (The parser
/// takes `CLONE a` alone, and a CREATE DATABASE with neither word.)
fn create_database(w: &mut Words) -> Result<Stmt> {
    formed("CREATE DATABASE b [LOCATION 'dir'] [CLONE a [WITH (schemas = (x, y))] [WITH NO DATA]]", w, |w| {
        w.expect_all(&["create", "database"])?;
        let if_not_exists = if_not_exists(w)?;
        let name = database(w)?;
        let dir = if w.is("location") { Some(w.string()?) } else { None };
        if !w.is("clone") {
            w.done()?;
            // (as sqlparser's tree reads a CREATE DATABASE without CLONE: its name in lower case, quoted or not)
            return Ok(Stmt::Ddl(vec![Ddl::CreateDatabase { name: name.to_lowercase(), if_not_exists, dir, clone: None }]));
        }
        let from = database(w)?;
        let (mut schemas, mut data) = (None, true);
        while w.is("with") {
            if w.is("no") {
                w.expect("data")?;
                data = false;
                continue;
            }
            w.expect_sym('(')?;
            w.expect("schemas")?;
            w.expect_sym('=')?;
            w.expect_sym('(')?;
            let named = if w.sym(')') {
                vec![]
            } else {
                let named = w.names()?;
                w.expect_sym(')')?;
                named
            };
            w.expect_sym(')')?;
            if schemas.is_none() {
                schemas = Some(named); // (the first list, where two are written)
            }
        }
        w.done()?;
        let clone = crate::branch::CloneOf { from, schemas: schemas.unwrap_or_default(), data, owner: None, agent: None, reads: Default::default() };
        Ok(Stmt::Ddl(vec![Ddl::CreateDatabase { name, if_not_exists, dir, clone: Some(clone) }]))
    })
}

/// `ALTER DATABASE b REFRESH [t, …]`: a branch's tables (all it took from its base, or those named: a view stands for the
/// tables it reads), and what follows them, as its base has them now (ADR-047). `ALTER DATABASE b SET LOCATION 'dir'`: a
/// lake held in memory moves there, and goes on there (`memory.rs`). `ALTER DATABASE b SET (protected = true | false)`:
/// a database's protection (ADR-058: `protect.rs`), and `SET (approval = true | false)` or `SET (self_approval = …)`: its
/// approval (E3).
fn alter_database(w: &mut Words) -> Result<Stmt> {
    formed("ALTER DATABASE b REFRESH [t, …], SET LOCATION 'dir', SET (protected = true | false), SET (approval = true | false), SET (self_approval = true | false), SET (binding = 'object' | 'name') or RESET (binding), SET (default_table_format = … | default_file_format = …) or RESET (default_table_format, default_file_format)", w, |w| {
        w.expect_all(&["alter", "database"])?;
        let database = database(w)?;
        if w.is("refresh") {
            let tables = if w.0.is_empty() { vec![] } else { w.names()? };
            w.done()?;
            return Ok(Stmt::Ddl(vec![Ddl::Refresh { database: Some(database), tables, pinned: None, reads: None }]));
        }
        if w.is("reset") {
            w.expect_sym('(')?;
            if w.is("binding") {
                w.expect_sym(')')?;
                w.done()?;
                return Ok(Stmt::Ddl(vec![Ddl::Binding { database, binding: None }]));
            }
            // (a database's default format: its keys, each one the two `set` takes; refused by name otherwise)
            let keys = w.names()?;
            w.expect_sym(')')?;
            w.done()?;
            return Ok(match keys.iter().try_for_each(|k| crate::set::format_key(k)) {
                Ok(()) => Stmt::Ddl(vec![Ddl::DatabaseDefaults { database, set: Default::default(), reset: keys }]),
                Err(e) => Stmt::of_error(&e, format!("{e:#}")),
            });
        }
        w.expect("set")?;
        if w.is("location") {
            let to = w.string()?;
            w.done()?;
            return Ok(Stmt::Ddl(vec![Ddl::SetLocation { database, to }]));
        }
        // (a list whose first key is a format default: `about::options` reads it, each value checked as it is set)
        let mut look = w.clone();
        if look.expect_sym('(').is_ok() && look.peek_word().is_some_and(|k| crate::set::is_format_default(&k)) {
            let kept = crate::about::options(w.rest())?.into_iter().map(|(k, v)| {
                let value = crate::write::option_text(&v);
                crate::set::format_default(&k, &value).map(|value| (k, value))
            }).collect::<Result<std::collections::BTreeMap<String, String>>>();
            return Ok(match kept {
                Ok(set) => Stmt::Ddl(vec![Ddl::DatabaseDefaults { database, set, reset: vec![] }]),
                Err(e) => Stmt::of_error(&e, format!("{e:#}")),
            });
        }
        w.expect_sym('(')?;
        if w.is("binding") {
            w.expect_sym('=')?;
            let word = w.string()?;
            w.expect_sym(')')?;
            w.done()?;
            // (a bad word is refused here: `formed` would drop its SQLSTATE)
            return Ok(match crate::ddl::Binding::parse(&word) {
                Ok(binding) => Stmt::Ddl(vec![Ddl::Binding { database, binding: Some(binding) }]),
                Err(e) => Stmt::of_error(&e, format!("{e:#}")),
            });
        }
        if let Some(key) = w.peek_word().filter(|k| matches!(k.as_str(), "approval" | "self_approval")) {
            w.next(); // (the key)
            w.expect_sym('=')?;
            let on = bool_value(w, &key)?;
            w.expect_sym(')')?;
            w.done()?;
            let (set, own) = if key == "approval" { (Some(on), None) } else { (None, Some(on)) };
            return Ok(Stmt::Ddl(vec![Ddl::Approval { database, set, own, by: String::new() }]));
        }
        w.expect("protected")?;
        w.expect_sym('=')?;
        let on = bool_value(w, "protected")?;
        w.expect_sym(')')?;
        w.done()?;
        Ok(Stmt::Ddl(vec![Ddl::Protect { database, on, by: String::new() }]))
    })
}

/// The value of a database setting that is true or false (`protected`, `approval`, `self_approval`).
fn bool_value(w: &mut Words, key: &str) -> Result<bool> {
    match w.next().map(|v| v.word()).as_deref() {
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => bail!("{key} is true or false"),
    }
}

const BACKUP_FORM: &str = "a backup is written as BACKUP DATABASE [name] TO 'place' [WITH (retention_days = 7)], and restored as RESTORE DATABASE name FROM 'place' [LOCATION 'place'] [AT (TIMESTAMP => '2026-10-12 03:00:00')]";

/// `BACKUP DATABASE [b] TO 'url' [WITH (retention_days = n)]` (ADR-070: a backup is a lake, `backup.rs`).
fn backup(w: &mut Words) -> Result<Stmt> {
    fn read(w: &mut Words) -> Result<(Option<String>, String, Option<String>)> {
        w.expect_all(&["backup", "database"])?;
        let database = if w.peek_word().as_deref() == Some("to") { None } else { Some(database(w)?) };
        w.expect("to")?;
        let to = w.string()?;
        let mut days = None;
        if w.is("with") {
            w.expect_sym('(')?;
            w.expect("retention_days")?;
            w.expect_sym('=')?;
            days = match w.next() {
                Some(W::Num(n)) => Some(n),
                _ => bail!("retention_days is a number"),
            };
            w.expect_sym(')')?;
        }
        w.done()?;
        Ok((database, to, days))
    }
    let Ok((database, to, days)) = read(w) else { return Ok(Stmt::Invalid(BACKUP_FORM.into())) };
    let Ok(retention_days) = days.map(|d| d.parse::<u64>()).transpose() else { return Ok(Stmt::Invalid("retention_days is a number of days".into())) };
    Ok(Stmt::Ddl(vec![Ddl::BackupDatabase { database, to, retention_days }]))
}

/// `RESTORE DATABASE b FROM 'url' [LOCATION 'dir'] [AT (TIMESTAMP => '…')]` (ADR-070).
fn restore(w: &mut Words) -> Result<Stmt> {
    fn read(w: &mut Words) -> Result<(String, String, Option<String>, Option<String>)> {
        w.expect_all(&["restore", "database"])?;
        let name = database(w)?;
        w.expect("from")?;
        let from = w.string()?;
        let dir = if w.is("location") { Some(w.string()?) } else { None };
        let mut at = None;
        if w.is("at") {
            w.expect_sym('(')?;
            w.expect("timestamp")?;
            w.expect_sym('⇒')?;
            at = Some(w.string()?);
            w.expect_sym(')')?;
        }
        w.done()?;
        Ok((name, from, dir, at))
    }
    let Ok((name, from, dir, at)) = read(w) else { return Ok(Stmt::Invalid(BACKUP_FORM.into())) };
    let at = match at.map(|t| crate::backup::instant(&t)).transpose() {
        Ok(at) => at,
        Err(e) => return Ok(Stmt::Invalid(format!("{e:#}"))),
    };
    Ok(Stmt::Ddl(vec![Ddl::RestoreDatabase { name, from, dir, at }]))
}

/// DuckDB's `EXPORT DATABASE 'dir'` and `IMPORT DATABASE 'dir'` (a folder of a database's files): not Pondra's yet, so
/// refused by name with the ways it has, not with the parser's words.

/// `COMMENT [IF EXISTS] ON <kind> name IS 'text' | NULL`: the kind is the longest of the kinds' words that the next
/// words are, and its name and text are read as SQL (`objects::comment_of`), which the leader carries out (`objects::apply`).
fn comment(w: &mut Words) -> Result<Stmt> {
    w.expect("comment")?;
    let if_exists = w.is("if") && {
        w.expect("exists")?;
        true
    };
    w.expect("on")?;
    let mut kinds: Vec<&str> = crate::objects::all_kinds().map(|k| k.name).chain(["column"]).collect();
    kinds.order_by_key(|k| std::cmp::Reverse(k.len()));
    let Some(kind) = kinds.into_iter().find(|k| w.begins(&k.split(' ').collect::<Vec<_>>())) else {
        return Ok(Stmt::Invalid(format!("COMMENT ON <kind> name IS 'text' | NULL: expected a kind of object (TABLE, COLUMN, VIEW, …) {}", w.near())));
    };
    for _ in kind.split(' ') {
        w.next();
    }
    let read = match kind {
        "database" => database(w).and_then(|name| Ok((name, crate::objects::comment_text(w.rest())?))),
        _ => crate::objects::comment_of(kind, w.rest()),
    };
    Ok(match read {
        Ok((name, text)) => Stmt::Ddl(vec![Ddl::Object(crate::objects::Op::Comment { kind: kind.to_string(), name, text, if_exists })]),
        Err(e) => Stmt::Invalid(format!("COMMENT ON {} name IS 'text' | NULL: {}", kind.to_uppercase(), crate::ext::said(&e))),
    })
}

/// `CREATE OR ALTER TABLE | VIEW …`: a view is made anew, as it holds nothing to keep; a table is made or altered to the
/// columns given (`Op::OrAlterTable`, the statement as `CREATE TABLE`); another kind is refused.
fn or_alter(w: &mut Words) -> Result<Stmt> {
    w.expect("create")?;
    let or = w.at();
    w.expect_all(&["or", "alter"])?;
    let (sql, at) = (w.sql(), w.at());
    let (create, rest) = (crate::text::first_word(&sql[..or]).to_string(), sql[at..].to_string()); // (`CREATE ` as written, and what follows OR ALTER)
    let mut what = match w.next() {
        Some(W::Word(x, _)) => x.to_uppercase(),
        _ => bail!("CREATE OR ALTER TABLE | VIEW name …"),
    };
    if what != "VIEW" && w.is("view") {
        what.push_str(" VIEW"); // (`MATERIALIZED VIEW`)
    }
    Ok(match what.as_str() {
        "VIEW" => {
            let anew = format!("{create}OR REPLACE {rest}");
            crate::write::parse(&anew).unwrap_or_else(|| Stmt::Invalid(crate::parsed::generic(&anew).err().map_or("CREATE OR ALTER VIEW name AS SELECT …".into(), |e| e.to_string())))
        }
        "TABLE" => {
            let plain = format!("{create}{rest}");
            match crate::write::parse(&plain) {
                Some(Stmt::Create(t)) if t.query.is_none() && t.like.is_none() && !t.or_replace && !t.if_not_exists && !t.temporary => {
                    Stmt::Ddl(vec![Ddl::Object(crate::objects::Op::OrAlterTable { name: crate::text::object(&t.name), sql: plain })])
                }
                Some(Stmt::Invalid(e)) => Stmt::Invalid(e),
                Some(Stmt::Refused(c, e)) => Stmt::Refused(c, e),
                _ => Stmt::Invalid("CREATE OR ALTER TABLE takes the table's columns (… AS SELECT makes it anew: CREATE OR REPLACE TABLE)".into()),
            }
        }
        kind => Stmt::Refused("0A000", format!("CREATE OR ALTER takes a table or a view; a {} is made anew with CREATE OR REPLACE {kind}", kind.to_lowercase())),
    })
}

/// SECRET's statements, by ext's walk of their text (`ext::secret`), which reads each value as a string, a word or a number.
fn secret(w: &mut Words) -> Result<Stmt> {
    match crate::ext::secret(w.sql()) {
        Some(s) => Ok(s),
        None => bail!("{}", unread(w.sql(), "CREATE SECRET name (TYPE s3, KEY_ID '…', SECRET '…', SCOPE 's3://bucket') or DROP SECRET name")),
    }
}

/// The routines' and the tasks' statements, by routines' walk of their text (`routines::statement`): a function's or
/// procedure's body is read as Postgres and DuckDB write it.
fn routine(w: &mut Words) -> Result<Stmt> {
    match crate::routines::statement(w.sql()) {
        Some(s) => Ok(s),
        None if w.peek_word().as_deref() == Some("alter") => bail!("ALTER TASK name SUSPEND | RESUME"),
        None => bail!("{}", unread(w.sql(), "CREATE [OR REPLACE] FUNCTION | PROCEDURE | TASK name …, DROP TASK | MACRO name")),
    }
}

/// `ALTER TABLE | VIEW | MATERIALIZED VIEW t ALTER [COLUMN] c FIRST | AFTER b`, by its walk of the text (`write::placed`).
/// sqlparser has MySQL's column place for ADD and MODIFY but not here: when it reads this, the tree does and the entry
/// holds one name (an upstream proposal, the counted list).
fn placed(w: &mut Words) -> Result<Stmt> {
    match crate::write::placed(w.sql()) {
        Some(s) => Ok(s),
        None => bail!("{}", unread(w.sql(), "ALTER TABLE t ALTER [COLUMN] c FIRST | AFTER b")),
    }
}

/// ATTACH, every form, by ext's walk and then sqlparser's tree (`ext::read_attach`).
fn attach(w: &mut Words) -> Result<Stmt> { crate::ext::read_attach(w.sql()) }

/// COPY to files, by ext's walk (`ext::copy`); a form it doesn't place is DataFusion's own, planned as before.
fn copy(w: &mut Words) -> Result<Stmt> { crate::ext::copy(w.sql()) }

/// COPY INTO, by ext's walk (`ext::copy_into`).
fn copy_into(w: &mut Words) -> Result<Stmt> { crate::ext::copy_into(w.sql()) }

/// `CREATE [OR REPLACE] [UNBOUNDED] EXTERNAL TABLE`, DataFusion's own (a stored view of files: `ext::external`), read by
/// DataFusion's parser and in its words.
fn external(w: &mut Words) -> Result<Stmt> {
    use datafusion::sql::parser::{DFParserBuilder, Statement as DF};
    Ok(match DFParserBuilder::new(w.sql()).build().and_then(|mut p| p.parse_statements()) {
        Ok(mut all) if all.len() == 1 => match all.pop_front() {
            Some(DF::CreateExternalTable(c)) => crate::ext::external(&c).map(|d| Stmt::Ddl(vec![d])).unwrap_or_else(|e| Stmt::Invalid(format!("{e:#}"))),
            _ => Stmt::Invalid("CREATE EXTERNAL TABLE t … STORED AS … LOCATION '…'".into()),
        },
        Ok(all) => Stmt::Invalid(format!("CREATE EXTERNAL TABLE and {} more: send one statement at a time here (or as a script, over HTTP or in the shell)", all.len().saturating_sub(1))),
        Err(e) => Stmt::Invalid(format!("{e}")),
    })
}

/// Why a walk found no statement in a text its entry's words begin: the parser's words, or the form.
fn unread(sql: &str, form: &str) -> String { crate::parsed::generic(sql).err().map_or_else(|| form.to_string(), |e| e.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    /// Every core entry stands in for its run and right until its family has its own: the count grows as PR 8 moves the
    /// core's families in, and falls as each gets them (l6/step8-pr8-plan.md).
    #[test]
    fn the_core_entries_on_stand_ins_are_counted() {
        let s = crate::registry::get().section::<Statements>();
        assert_eq!((ENTRIES.len(), s.stand_ins()), (144, 153), "the core's 144, the sharing extension's 6 and the identity providers' 3");
    }

    /// A statement refused by its words is refused 0A000 in them at every door (`statements::matched`), whatever its
    /// case, whether the core's or an extension's that the section reads; none is a reader that only refuses.
    #[test]
    fn a_refused_statement_answers_0a000_in_its_words() {
        for (sql, says) in [
            ("CREATE OR REPLACE DATABASE d", "CREATE OR REPLACE DATABASE: replacing one would drop everything in it"),
            ("create or replace role r", "CREATE OR REPLACE ROLE: replacing one would drop the rights given to it"),
            ("CREATE OR REPLACE TYPE mood AS ENUM ('x')", "keep their labels"),
            ("create temp sequence s", "CREATE TEMP SEQUENCE isn't taken yet"),
            ("CREATE TEMPORARY EXTERNAL TABLE t STORED AS CSV LOCATION 'a.csv'", "CREATE TEMPORARY EXTERNAL TABLE: make a temporary view"),
            ("EXPORT DATABASE 'out'", "BACKUP DATABASE TO 'place'"),
            ("ALTER TOKEN t FOR USER u", "ALTER TOKEN isn't supported: a token is never changed"),
            ("ALTER IDENTITY PROVIDER o SET (LABEL 'x')", "CREATE OR REPLACE IDENTITY PROVIDER name (…) changes one"),
            ("CREATE OR REPLACE SHARE s", "CREATE OR REPLACE SHARE: replacing one would drop its tables and grants"),
            ("CREATE OR REPLACE RECIPIENT r", "its token and the shares granted to it"),
            ("CREATE TRIGGER stamp BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()", "CREATE TRIGGER: Pondra has no triggers: use CREATE MATERIALIZED VIEW"),
            ("create constraint trigger c after insert on t for each row execute function f()", "CREATE CONSTRAINT TRIGGER: Pondra has no triggers"),
            ("CREATE DOMAIN d AS int CHECK (VALUE > 0)", "use the domain's type and its CHECK on each column"),
            ("CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = f)", "use CREATE FUNCTION, and call it"),
            ("ALTER SYSTEM SET work_mem = '1MB'", "use SET name = value for a session"),
            ("ALTER TABLE ONLY public.m ATTACH PARTITION public.p FOR VALUES FROM (1) TO (2)", "use PARTITION BY (columns) in CREATE TABLE"),
            ("ALTER TABLE c INHERIT p", "ALTER TABLE … INHERIT: "),
            ("IMPORT FOREIGN SCHEMA s FROM SERVER v INTO p", "IMPORT FOREIGN SCHEMA: use ATTACH"),
            ("CLUSTER t USING i", "CLUSTER: use CLUSTER BY (columns)"),
            ("CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (1) TO (2)", "CREATE TABLE … PARTITION OF: a table's partitions are files of its own"),
            ("CREATE RECURSIVE VIEW v (n) AS SELECT 1 UNION ALL SELECT n + 1 FROM v WHERE n < 9", "CREATE VIEW v AS WITH RECURSIVE"),
            ("ALTER VIEW v RENAME COLUMN a TO b", "ALTER VIEW … RENAME COLUMN: a view's columns are named by its query"),
            ("ALTER SCHEMA s RENAME TO t", "ALTER TABLE t SET SCHEMA for each"),
            ("ALTER FUNCTION f(int) RENAME TO g", "ALTER FUNCTION: use CREATE OR REPLACE to change one"),
        ] {
            let got = match crate::write::parse(sql) {
                Some(Stmt::Refused(code, e)) => format!("{code} {e}"),
                Some(_) => "taken".into(),
                None => "none of the section's".into(),
            };
            assert!(got.starts_with("0A000 ") && got.contains(says), "{sql}: {got}");
        }
        let rows = crate::statements::rows(crate::registry::get());
        let taken = rows.iter().filter(|r| r["refused"].is_null());
        assert!(taken.clone().count() > 90 && taken.into_iter().all(|r| !r["about"].as_str().unwrap_or_default().starts_with("refused")), "an entry that only refuses is a refused entry");
    }

    /// Postgres's `SET SCHEMA` is a rename into another schema, for a table, a view and a sequence.
    #[test]
    fn set_schema_is_a_rename() {
        for (sql, name, to) in [
            ("ALTER TABLE t SET SCHEMA s", "t", "s.t"),
            ("alter table if exists a.\"T\" set schema public;", "a.T", "public.T"),
            ("ALTER MATERIALIZED VIEW a.v SET SCHEMA \"S\"", "a.v", "S.v"),
            ("ALTER VIEW IF EXISTS v RENAME TO w", "v", "w"),
        ] {
            let Some(Stmt::Ddl(d)) = crate::write::parse(sql) else { panic!("{sql}") };
            assert!(matches!(&d[..], [Ddl::RenameTable { name: n, to: t, .. }] if n == name && t == to), "{sql}");
        }
        let Some(Stmt::Ddl(d)) = crate::write::parse("ALTER SEQUENCE a.q SET SCHEMA s") else { panic!("a sequence's") };
        assert!(matches!(&d[..], [Ddl::Sequence(crate::seq::Change::Alter { rename: Some(to), .. })] if to == "s.q"));
    }

    /// A column named first or after is a name in ALTER COLUMN's other forms, which are the tree's: no place entry takes
    /// ALTER COLUMN's COLUMN as the column's name (`statements::shadowed`).
    #[test]
    fn a_column_named_first_is_the_trees() {
        for sql in ["ALTER TABLE t ALTER COLUMN first SET NOT NULL", "alter table s.t alter column after type bigint", "ALTER TABLE t ALTER COLUMN first SET DEFAULT 0", "ALTER VIEW v ALTER COLUMN first SET DEFAULT 1"] {
            assert!(crate::statements::matched(sql).is_none(), "{sql}: the tree's");
            assert!(!matches!(crate::write::parse(sql), Some(Stmt::Invalid(e)) if e.contains("FIRST | AFTER")), "{sql}");
        }
        for sql in ["ALTER TABLE t ALTER COLUMN first FIRST", "ALTER TABLE t ALTER first AFTER after", "ALTER TABLE t ALTER COLUMN \"column\" FIRST", "alter materialized view m alter column after first"] {
            assert!(matches!(crate::write::parse(sql), Some(Stmt::Ddl(_))), "{sql}: the place's");
        }
    }

    /// COMMENT ON and CREATE OR ALTER, as `write::parse` reads them (each was `objects::statement`'s).
    #[test]
    fn comments_and_or_alter() {
        use serde_json::json as j;
        let ddl = |s: &str| match crate::write::parse(s) {
            Some(Stmt::Ddl(d)) => serde_json::to_value(&d[0]).unwrap(),
            Some(Stmt::Invalid(e) | Stmt::Refused(_, e)) => j!({"error": e}),
            _ => j!(null),
        };
        assert_eq!(ddl("COMMENT ON TABLE sales.Orders IS 'one row per order'")["text"], "one row per order");
        assert_eq!(ddl("comment on materialized view v is null")["kind"], "materialized view");
        assert_eq!((ddl("COMMENT ON SHARE acme IS 'for Acme'")["kind"].clone(), ddl("comment on recipient acme_corp is null")["kind"].clone()), (j!("share"), j!("recipient")));
        assert_eq!(ddl("COMMENT IF EXISTS ON COLUMN t.\"Amount\" IS $$in euros$$")["name"], "t.Amount");
        assert_eq!(ddl("COMMENT ON TASK nightly IS ''")["text"], j!(null));
        // (a database's name as a lake's folder gives it, `-` and all, as its other statements take it)
        assert_eq!((ddl("COMMENT ON DATABASE pondra-ab12 IS 'a shop'")["name"].clone(), ddl("comment on database \"Shop\" is null")["name"].clone()), (j!("pondra-ab12"), j!("Shop")));
        assert!(ddl("COMMENT ON DATABASE pondra-ab12 'a shop'")["error"].is_string());
        assert!(ddl("COMMENT ON TABLE t IS 42")["error"].is_string());
        assert_eq!(ddl("COMMENT ON SECRETS s IS 'x'")["error"], "COMMENT ON <kind> name IS 'text' | NULL: expected a kind of object (TABLE, COLUMN, VIEW, …) near secrets");
        assert_eq!(ddl("CREATE OR ALTER TABLE t (a BIGINT) CLUSTER BY (a)")["do"], "or_alter_table");
        assert!(ddl("CREATE OR ALTER TABLE t AS SELECT 1")["error"].is_string());
        assert!(ddl("CREATE OR ALTER MATERIALIZED VIEW v AS SELECT 1")["error"].as_str().unwrap().contains("CREATE OR REPLACE MATERIALIZED VIEW"));
        assert!(ddl("CREATE OR ALTER VIEW v AS SELEC")["error"].is_string(), "the parser's words for the view made anew");
        assert_eq!(ddl("SELECT 1"), j!(null));
    }

    /// A lake on disk is named after its folder (`pondra-ab12`), and ALTER DATABASE, CLONE, BACKUP and RESTORE take the
    /// name so, as their regexes did: written with `-` and no space or comment beside it. A `-` with one ends the name.
    #[test]
    fn a_database_is_named_as_its_folder() {
        let name = |sql: &str| Words::of(sql).and_then(|mut w| w.joined().ok().map(|n| (n, w.near())));
        let read = |n: &str, near: &str| Some((n.to_string(), near.to_string()));
        assert_eq!(name("pondra-ab12 SET"), read("pondra-ab12", "near set"));
        assert_eq!(name("pondra-1a2b SET"), read("pondra-1a2b", "near set"), "a number then a word, as the tokenizer splits them");
        assert_eq!(name("My-Lake_2-9"), read("my-lake_2-9", "at the end"));
        assert_eq!(name("\"a-B\" SET"), read("a-B", "near set"));
        for sql in ["a - b", "a -b", "a- b", "a/* c */-b", "a-"] {
            assert_eq!(name(sql), read("a", "near -"), "{sql}");
        }
        assert_eq!(name("1-a"), None);
        match crate::write::parse("ALTER DATABASE pondra-ab12 SET LOCATION '/x'") {
            Some(Stmt::Ddl(d)) => assert!(matches!(&d[..], [Ddl::SetLocation { database, to }] if database == "pondra-ab12" && to == "/x")),
            _ => panic!("ALTER DATABASE pondra-ab12 SET LOCATION: read"),
        }
        // (a name slot takes one written so too: the entry found is CLONE's, before its reader reads the name)
        assert!(Words::of("dev-2 CLONE").is_some_and(|w| w.begins(&["*", "CLONE"])) && Words::of("s.pondra-ab12 X").is_some_and(|w| w.begins(&["*", "X"])));
        assert!(!Words::of("dev - 2 CLONE").is_some_and(|w| w.begins(&["*", "CLONE"])));
        match crate::write::parse("CREATE DATABASE dev-2 CLONE pondra-ab12") {
            Some(Stmt::Ddl(d)) => assert!(matches!(&d[..], [Ddl::CreateDatabase { name, clone: Some(_), .. }] if name == "dev-2")),
            _ => panic!("CREATE DATABASE dev-2 CLONE pondra-ab12: read"),
        }
    }
}
