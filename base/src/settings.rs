//! Every setting, one entry each (redesign §3, step 1c): its name, what kind of value it takes, what it is when unset,
//! where it holds (a node, a session, a lake) and when it may change. `env.rs` reads a node's through this table, and
//! `tools/per_node_check.py` fails a `PONDRA_*` name read that isn't in a table. The tables are the registry's settings section
//! (`Settings`): the node's own are `CORE` below, added by the `settings` extension, and an extension adds its own beside its
//! code (`ai::SETTINGS`), so a build lists only the settings of what it has.
//!
//! A default is here only where its readers take it from here (`env::value`, `env::secs`, `env::text`): a reader that does
//! more with an unset value (a 0 that means the default, a value only it can work out) keeps its own until it moves here.

/// Who a name is for, which says where it may come from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Who {
    /// A node's setting: an option of `open`, a flag of the command line, or the environment.
    Node,
    /// The command line's own (`pondra sql`, the project commands): the environment only.
    Command,
    /// Set by the program that starts a node (the shell, `connect()`, a folder of lakes, a service
    /// manager): its environment, or the line a Pondra process hands the node it starts (`Line`).
    Starter,
    /// A test's hook into the node: the environment only, and left out of the docs.
    Test,
    /// A session's own (`search_path`): `SET`, or what a client sends as its session starts, never the environment.
    Session,
    /// A variable another standard names, read as that standard does (OpenTelemetry's `OTEL_*`): its name is the standard's,
    /// not `PONDRA_*`, and a node reads it from its environment or the line it was started with, never from `give`.
    Standard,
}

/// What a value is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    /// On when set to anything (the debug switches, the trace switches, a test's hooks).
    Switch,
    /// On for `1`, `true`, `on` or `yes` (`env::flag`).
    Bool,
    Int,
    Float,
    /// Seconds, read through `env::secs`, and the others: the unit is the name's ending. Seconds, hours and GB take
    /// fractions; milliseconds, days, KB and MB are whole, as their readers read them (`Setting::reads`).
    Secs,
    Ms,
    Hours,
    Days,
    Kb,
    Mb,
    Gb,
    Text,
    /// Several, separated by commas.
    List,
    Path,
    /// Several paths, separated as the system separates them (`:`, `;` on Windows).
    Paths,
    Url,
    /// A token, a password or a key: never shown.
    Secret,
    /// A time as Postgres writes one (`statement_timeout`): a number, fractions too, and its unit (`us`, `ms` when none,
    /// `s`, `min`, `h`, `d`); 0 is none (`time`).
    Time,
}

impl Kind {
    /// What a value of it is, as a refusal of one that isn't says it.
    pub fn what(self) -> &'static str {
        match self {
            Bool => "on or off (true or false, yes or no, 1 or 0)",
            Int | Ms | Days | Kb | Mb => "a whole number of 0 or more",
            Float | Secs | Hours | Gb => "a number of 0 or more",
            Time => "a number and its unit: us, ms (when none), s, min, h or d",
            Switch | Text | List | Path | Paths | Url | Secret => "text",
        }
    }
}

/// Where a value holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Scope {
    /// The process's: what its first open was given, else its environment, for what a process has one of (its memory
    /// root and watch, its runtime): every node in the process reads the same value.
    Process,
    /// A node's: what it was given, else its process's, read once as it starts (`Values`).
    Node,
    /// A session's: `SET`.
    Session,
    /// The lake's, kept in its catalog so every member agrees.
    Lake,
}

/// When a value may change.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Change {
    /// Fixed by the process's first open (`env::give`). Every node setting, until a node's state is off the statics
    /// (redesign step 2).
    Start,
    /// By an admin while it runs.
    Admin,
    /// By the session itself.
    Own,
}

/// The values a session may set a setting to where Pondra does what it asks one way (`client_encoding` is UTF-8): any
/// other, but `DEFAULT`, is refused with `code` and why (`set.rs`).
#[derive(Clone, Copy, Debug)]
pub struct Only {
    pub kept: &'static [&'static str],
    pub code: &'static str,
    pub why: &'static str,
}

/// What a setting is when it isn't set.
#[derive(Clone, Copy, Debug)]
pub enum Unset {
    /// Nothing here: unset, or its readers' own default.
    No,
    /// This value.
    Is(&'static str),
    /// One worked out when read (from the cores, or another setting).
    Of(fn() -> String),
}

/// One setting.
#[derive(Clone, Copy, Debug)]
pub struct Setting {
    /// Its name in the environment: `PONDRA_MEMORY_GB`, which is `memory_gb` as an option of `open` and `--memory-gb` as a
    /// flag. A session's own setting has no name there, and this is its name (`search_path`).
    pub var: &'static str,
    pub who: Who,
    pub kind: Kind,
    pub unset: Unset,
    pub scope: Scope,
    pub change: Change,
    /// `pondra serve` takes it as a flag too (`--memory-gb`).
    pub flag: Option<Flag>,
    /// A session may set it too, by its name (`SET default_table_format = …`), over the node's value (`set.rs`); a session's
    /// own always.
    pub session: bool,
    /// Its other names. A session's sets it by any (`worker_threads` is `threads`); a node's is another engine's name for it,
    /// which `SET` refuses saying how a node is given it (`memory_limit`, `how`).
    pub also: &'static [&'static str],
    /// The values a session may set it to, where Pondra does it one way.
    pub only: Option<Only>,
    /// The DataFusion option a session's is kept as, which DataFusion checks and plans with (`timezone` is
    /// `datafusion.execution.time_zone`).
    pub kept_as: Option<&'static str>,
    /// The names it had in the environment (`PONDRA_CACHE_MB`), each refused naming this one wherever it is given
    /// (`renamed`).
    pub was: &'static [&'static str],
}

/// A node setting's flag of `pondra serve`, named as the setting is (`--memory-gb` for `memory_gb`). One given on the command line
/// is given to the node (`env::give`) and wins; else the environment holds, else the default, as for any setting.
#[derive(Clone, Copy, Debug)]
pub struct Flag {
    /// What it does, one paragraph (`pondra serve --help`, and the reference page), or empty for one that the flag before it
    /// says (`--write-token` after `--read-token`).
    pub help: &'static str,
    /// The flag it comes after in `pondra serve --help`, by its long name.
    pub after: &'static str,
    /// The default the help shows, where it shows one.
    pub shows: Option<&'static str>,
}

impl Setting {
    /// Its short name: `memory_gb`; a session's own is its name as it is.
    pub fn name(&self) -> String {
        match self.var.strip_prefix("PONDRA_") {
            Some(n) => n.to_ascii_lowercase(),
            None => self.var.to_string(),
        }
    }

    /// How a node is given it, as a refusal to set it in a session says it: `start the node with --memory-gb (PONDRA_MEMORY_GB)`.
    pub fn how(&self) -> String {
        match self.flag {
            Some(_) => format!("start the node with --{} ({})", self.name().replace('_', "-"), self.var),
            None => format!("start the node with {}", self.var),
        }
    }

    /// What it is when unset, as text, or None.
    pub fn default(&self) -> Option<String> {
        match self.unset {
            Unset::No => None,
            Unset::Is(v) => Some(v.to_string()),
            Unset::Of(f) => Some(f()),
        }
    }

    /// Does `v` read as a value of its kind, as its readers read it: a number for a number, 0 or more (seconds, hours and GB
    /// take fractions, the other units are whole)?
    pub fn reads(&self, v: &str) -> bool {
        match self.kind {
            Kind::Int | Kind::Ms | Kind::Days | Kind::Kb | Kind::Mb => v.trim().parse::<u64>().is_ok(),
            Kind::Float | Kind::Secs | Kind::Hours | Kind::Gb => v.trim().parse::<f64>().is_ok_and(|n| n >= 0.0 && n.is_finite()),
            Kind::Bool => on(v).is_some(),
            Kind::Time => time(v).is_some(),
            _ => true,
        }
    }

    /// The same setting, which `pondra serve` also takes as a flag, shown after the flag `after`.
    pub const fn flag(self, after: &'static str, help: &'static str) -> Setting {
        Setting { flag: Some(Flag { help, after, shows: None }), ..self }
    }

    /// The same setting, read by what the process has one of (`Scope::Process`): every node in it takes the same value.
    pub const fn process(self) -> Setting { Setting { scope: Scope::Process, ..self } }

    /// The same setting, which a session may set by its name over the node's value (`SET default_table_format = …`), and
    /// is set from it until one does.
    pub const fn session(self) -> Setting { Setting { session: true, ..self } }

    /// The same setting, known by these other names too (`also`).
    pub const fn also(self, also: &'static [&'static str]) -> Setting { Setting { also, ..self } }

    /// The same setting, which a session may set to `kept` alone; any other value is refused with `code` and `why`.
    pub const fn only(self, kept: &'static [&'static str], code: &'static str, why: &'static str) -> Setting {
        Setting { only: Some(Only { kept, code, why }), ..self }
    }

    /// The same setting, which was named `was` before: each is refused naming it (`renamed`).
    pub const fn was(self, was: &'static [&'static str]) -> Setting { Setting { was, ..self } }

    /// The same session setting, kept as DataFusion's option `option`.
    pub const fn kept_as(self, option: &'static str) -> Setting { Setting { kept_as: Some(option), ..self } }

    /// Its flag's help shows this default.
    pub const fn shows(self, default: &'static str) -> Setting {
        match self.flag {
            Some(f) => Setting { flag: Some(Flag { shows: Some(default), ..f }), ..self },
            None => panic!("only a flag shows a default"),
        }
    }
}

pub const fn of(var: &'static str, who: Who, kind: Kind, unset: Unset) -> Setting {
    Setting { var, who, kind, unset, scope: Scope::Node, change: Change::Start, flag: None, session: false, also: &[], only: None, kept_as: None, was: &[] }
}
pub const fn node(var: &'static str, kind: Kind, unset: Unset) -> Setting { of(var, Who::Node, kind, unset) }
pub const fn command(var: &'static str, kind: Kind, unset: Unset) -> Setting { of(var, Who::Command, kind, unset) }
pub const fn starter(var: &'static str, kind: Kind, unset: Unset) -> Setting { of(var, Who::Starter, kind, unset) }
pub const fn test(var: &'static str, kind: Kind, unset: Unset) -> Setting { of(var, Who::Test, kind, unset) }
/// A variable another standard names (`Who::Standard`), by its name there (`OTEL_EXPORTER_OTLP_ENDPOINT`).
pub const fn standard(var: &'static str, kind: Kind, unset: Unset) -> Setting { of(var, Who::Standard, kind, unset) }
/// A session's own setting, by its name (`search_path`): `SET` sets it, and nothing reads it from the environment.
pub const fn session(name: &'static str, kind: Kind, unset: Unset) -> Setting {
    Setting { scope: Scope::Session, change: Change::Own, session: true, ..of(name, Who::Session, kind, unset) }
}

/// A switch's word, as `env::flag` and a session's `SET` read one: true for `1`, `true`, `on` or `yes`, false for `0`,
/// `false`, `off` or `no`, any case; None for any other.
pub fn on(v: &str) -> Option<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" => Some(false),
        _ => None,
    }
}

/// A time as Postgres writes one (`Kind::Time`): `500`, `500ms`, `1.5s`, `'5 s'`, `2min`, `1h`, `1d`, `250us`; zero is
/// `Duration::ZERO`, which its readers take as none. None: not one.
pub fn time(v: &str) -> Option<std::time::Duration> {
    let v = v.trim().trim_matches('\'').trim().to_ascii_lowercase();
    let at = v.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(v.len());
    let n: f64 = v[..at].parse().ok()?;
    let micros = n * match v[at..].trim() {
        "" | "ms" => 1e3,
        "us" => 1.0,
        "s" => 1e6,
        "min" => 6e7,
        "h" => 3.6e9,
        "d" => 8.64e10,
        _ => return None,
    };
    (micros.is_finite() && micros < u64::MAX as f64).then(|| std::time::Duration::from_micros(micros as u64))
}

/// A time as a limit (`statement_timeout`, `lock_timeout`): None for zero, which is none, or for what isn't a time.
pub fn limit(v: &str) -> Option<std::time::Duration> {
    time(v).filter(|d| !d.is_zero())
}

// The defaults worked out when read.
fn blocking_threads() -> String { // (tokio's own on Windows, where a child's pipes are read on blocking threads: `spawns::runtime`)
    if cfg!(windows) { 512 } else { 16.max(4 * crate::env::cores()) }.to_string()
}
fn cores() -> String { crate::env::cores().to_string() }
fn procedures() -> String { (4 * crate::env::cores()).to_string() } // (`python.rs`)
fn queries() -> String { (4 * crate::env::cores()).max(16).to_string() } // (`app.rs`)
fn view_runs() -> String { (crate::env::cores() / 2).max(2).to_string() } // (`views.rs`)

use Kind::*;
use Unset::{Is, No, Of};

/// The node's own settings, which the `settings` extension adds (an extension's own are beside its code).
pub const CORE: &[Setting] = &[
    // (`pondra serve --ack`, auto by default there; unset: PONDRA_REPLICAS decides, `replica::Ack`. A session may ask for
    // durable acks alone: `set::durable`)
    node("PONDRA_ACK", Text, No).session().only(&["durable"], "22023", "a session may ask for durable acks alone, each write acknowledged once it is in the bucket (SET ack = 'durable'); RESET ack leaves it to the node's --ack"),
    node("PONDRA_ADMIN_TOKEN", Secret, No).flag("write-token", ""),
    node("PONDRA_ADMIN_TOKEN_PREVIOUS", Secret, No),
    node("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", Bool, No),
    node("PONDRA_AUDIT", List, Is("role,ddl,function")),
    node("PONDRA_AUDIT_DAYS", Days, Is("90")),
    node("PONDRA_BACKGROUND_SHARE", Float, Is("0.25")), // (`pace`: R1)
    node("PONDRA_BLOCKING_THREADS", Int, Of(blocking_threads)).process(), // (the runtime's: `spawns::runtime`)
    node("PONDRA_BROADCAST_MB", Mb, Is("64")),
    node("PONDRA_BUCKET_REQUESTS", Int, Is("256")),
    node("PONDRA_CACHE_DIR", Path, No).flag("backlog", "Lakes on object storage: where this node keeps its local SSD copy of recent \
        objects (default: <temp dir>/pondra-cache-<uid>, the user's own)."),
    node("PONDRA_CACHE_GB", Gb, No).flag("cache-dir", "Cap on that SSD tier in GB (0 turns it off; default: the disk's room, up to 80% of \
        the disk, given back to spills as they grow)."),
    node("PONDRA_CHANGELOG_SECS", Secs, Is("0")).flag("retain-secs", "Keep the log this many seconds as a change feed: \
        `/watch/{t}?after=N` replays every change since N (upserts and deletes of keyed tables included). 0: only `--retain-secs`.").shows("0"),
    node("PONDRA_CODEC", Text, No),
    node("PONDRA_CONFIG_DIR", Path, No),
    node("PONDRA_CONSOLE_DIR", Path, No),
    node("PONDRA_CONSOLE_EXTENSIONS", Paths, No),
    node("PONDRA_CORES", Int, Of(cores)),
    node("PONDRA_CURSORS_MB", Mb, No),
    node("PONDRA_DATABASE_IDLE_SECS", Secs, Is("600")),
    node("PONDRA_IDLE_EXIT_SECS", Secs, Is("0")),
    node("PONDRA_DEBUG_FAIL_STEP", Switch, No),
    node("PONDRA_DEBUG_FAIL_STEP_AFTER", Switch, No),
    node("PONDRA_DEBUG_JOIN_ORDER", Switch, No),
    node("PONDRA_DEBUG_OPEN_TWICE", Switch, No),
    node("PONDRA_DEBUG_PG", Switch, No),
    node("PONDRA_DEBUG_SPREAD", Switch, No),
    node("PONDRA_DEBUG_STEPPED", Switch, No),
    node("PONDRA_DEFAULT_FILE_FORMAT", Text, Is("parquet")).flag("default-table-format", "The file format a new table's files are \
        written in when its CREATE TABLE names none (also PONDRA_DEFAULT_FILE_FORMAT; default: parquet). A session's \
        `SET default_file_format` comes first.").shows("parquet").session(),
    node("PONDRA_DEFAULT_TABLE_FORMAT", Text, Is("pondra")).flag("publish", "The table format a new table is made in when its \
        CREATE TABLE names none (`USING`): `pondra` (also PONDRA_DEFAULT_TABLE_FORMAT; default: pondra; `iceberg` comes with this \
        lake's own Iceberg tables). A session's `SET default_table_format` comes first. A table keeps the format it was made in.").shows("pondra").session(),
    node("PONDRA_DRAIN_GRACE_SECS", Secs, Is("0")),
    node("PONDRA_DRAIN_SECS", Secs, Is("30")),
    node("PONDRA_EXTENSION_FILE_MB", Mb, Is("64")),
    node("PONDRA_EXTENSION_MB", Mb, Is("256")),
    node("PONDRA_EXTENSION_SECS", Secs, Is("30")),
    node("PONDRA_FILES_CACHE_MB", Mb, Is("512")),
    node("PONDRA_FILE_VERSIONS", Int, Is("50")),
    node("PONDRA_FILE_VERSIONS_DAYS", Days, Is("90")),
    node("PONDRA_FOLLOW_DRAIN_SECS", Secs, Is("300")),
    node("PONDRA_FSYNC", Bool, No).flag("replicas", "With `--ack replicated`: followers flush each copy to disk before acknowledging \
        it, so an acked write survives a power loss of the follower too (costs a disk flush per change)."),
    node("PONDRA_FUNCTION_CACHE_MB", Mb, Is("256")),
    node("PONDRA_GC_SECS", Secs, No),
    node("PONDRA_HISTORY", Text, No),
    node("PONDRA_HISTORY_DAYS", Days, Is("7")),
    node("PONDRA_HISTORY_RATE", Int, Is("500")),
    node("PONDRA_HOT_GB", Gb, No),
    node("PONDRA_ICEBERG_FILES", Text, Is("round")),
    node("PONDRA_INLINE_KB", Kb, No), // (64, or 1024 while acks count followers' copies: `log::inline_bytes`)
    node("PONDRA_JOIN_ORDER", Int, Is("2")),
    node("PONDRA_KAFKA_GROUP_DAYS", Days, Is("7")),
    node("PONDRA_MONITOR_DAYS", Days, Is("90")),
    test("PONDRA_KEEP_AT_ONCE", Int, No),
    test("PONDRA_KEEP_PARQUET", Text, No),
    node("PONDRA_KEYED_PAST", Text, No), // (on unless set off, as PONDRA_HISTORY: `tier::keyed_past_on`)
    node("PONDRA_KMS_COMMAND", Text, No),
    test("PONDRA_LATE_ROWS", Text, No),
    node("PONDRA_LANGUAGE", Text, No).session(),
    node("PONDRA_LAUNCHER", Path, No),
    node("PONDRA_LEARN", Bool, No),
    node("PONDRA_LEARN_MS", Ms, Is("100")),
    node("PONDRA_LINK", List, No),
    node("PONDRA_LOAD_RETENTION_SECS", Secs, Is("5529600")), // (64 days, as Snowflake keeps its load metadata)
    node("PONDRA_LOCK_LEASE_SECS", Secs, Is("60")),
    node("PONDRA_MATCH_HELD_ROWS", Int, Is("1000000")),
    node("PONDRA_MATCH_RUN_ROWS", Int, Is("1000000")),
    node("PONDRA_MEMORY_GB", Gb, No).flag("task-ms", "Memory for queries and every cache together, in GB (also \
        PONDRA_MEMORY_GB; default: 72% of the machine's, the caches giving way to queries), except a cache given its own budget (PONDRA_HOT_GB, \
        PONDRA_MEMORY_CACHE_MB, PONDRA_PAGES_MB, PONDRA_FILES_CACHE_MB, PONDRA_FUNCTION_CACHE_MB). A query that needs more takes it from the caches, then sorts, joins and aggregations spill.")
        .also(&["memory_limit", "max_memory"]), // (DuckDB's, ClickHouse's: a session's SET of one is refused, saying this)
    node("PONDRA_MEMORY_CACHE_MB", Mb, Is("1024")).was(&["PONDRA_CACHE_MB"]), // (beside PONDRA_CACHE_GB, the SSD tier)
    node("PONDRA_MEMORY_LAKE_GB", Gb, No),
    node("PONDRA_MEMORY_MAX_GB", Gb, No).process(), // (the process's line: its memory root and its watch, `ledger::Root`, `oom`)
    node("PONDRA_PAGES_MB", Mb, Is("256")),
    node("PONDRA_PIN_LEASE_SECS", Secs, Is("1209600")),
    node("PONDRA_PIN_RENEW_SECS", Secs, Is("3600")),
    node("PONDRA_PROCEDURES", Int, Of(procedures)),
    node("PONDRA_PUBLISH", List, No).flag("fsync", "Open formats new tables are also published in, for engines that don't know Pondra: \
        `delta`, `iceberg` or `delta,iceberg` (default: none; Pondra and `pondra sql` read the lake natively, fresher). Per table: \
        `\"publish\"` when creating it.").shows(""),
    node("PONDRA_PURGE_ROWS", Int, Is("100000")),
    node("PONDRA_PYTHON", Path, No),
    node("PONDRA_PYTHON_PROBE_SECS", Secs, Is("15")),
    node("PONDRA_QUERIES", Int, Of(queries)),
    node("PONDRA_QUEUE_SECS", Secs, Is("60")),
    node("PONDRA_READ_TOKEN", Secret, No).flag("flight", "Access tokens (also PONDRA_READ_TOKEN, PONDRA_WRITE_TOKEN, \
        PONDRA_ADMIN_TOKEN): reading needs any, writing rows write or admin, tables/views/tasks admin. Give every node the same \
        ones; none set = no checks."),
    node("PONDRA_REJOIN_DRAIN_SECS", Secs, Is("10")),
    node("PONDRA_REPLICAS", Int, Is("1")),
    node("PONDRA_RUNS_DAYS", Days, Is("30")),
    node("PONDRA_SECRET_KEY", Secret, No),
    node("PONDRA_SECRET_KEY_PREVIOUS", Secret, No),
    node("PONDRA_SERVE_STORE", Bool, No).flag("reader", "Serve this lake's store to nodes on other machines, which open it as \
        pondra://host:port. Needs an admin token, the same on every node; this node leads the lake. A folder or :memory: only."),
    node("PONDRA_SESSION_HOURS", Hours, Is("12")),
    node("PONDRA_SESSION_IDLE_SECS", Secs, Is("3600")),
    node("PONDRA_SHARED_KEY_FILE", Path, No),
    node("PONDRA_SHARE_FILES_PER_MINUTE", Int, Is("10000")),
    node("PONDRA_SHARE_URL_SECS", Secs, Is("900")),
    node("PONDRA_SHARING_URL", Url, No),
    node("PONDRA_SHUFFLE_MEMORY_MB", Mb, Is("64")).was(&["PONDRA_SPILL_MB"]), // (beside PONDRA_SPILL_GB, what a node may spill)
    node("PONDRA_SKEW_MB", Mb, Is("64")),
    node("PONDRA_SLOW_MS", Ms, Is("1000")),
    node("PONDRA_SPILL_DIR", Path, No).also(&["temp_directory"]), // (DuckDB's)
    node("PONDRA_SPILL_FAN_IN", Int, No),
    node("PONDRA_SPILL_GB", Gb, No),
    node("PONDRA_SPREAD_MB", Mb, Is("256")),
    node("PONDRA_SQL_OPTIONS", List, No),
    node("PONDRA_STAGED_SECS", Secs, Is("86400")),
    node("PONDRA_STATEMENT_TIMEOUT", Time, Is("0")).session(), // (a session's `statement_timeout` comes first: `users::quota`)
    node("PONDRA_STREAM_MB", Mb, Is("1")),
    node("PONDRA_TEMP_MB", Mb, Is("1024")),
    node("PONDRA_TLS", Text, No),
    node("PONDRA_TLS_CA", Path, No).flag("tls-key", "The authority that signs the nodes' certificates (also PONDRA_TLS_CA): nodes \
        show theirs to each other (mutual TLS), and the nodes' key is taken only with one."),
    node("PONDRA_TLS_CERT", Path, No).flag("admin-token", "TLS on every door (also PONDRA_TLS_CERT, PONDRA_TLS_KEY): a PEM certificate \
        and its key. Plain connections are then taken only from this machine (PONDRA_TLS=optional: from anywhere), and nodes call \
        each other over HTTPS."),
    node("PONDRA_TLS_KEY", Path, No).flag("tls-cert", ""),
    node("PONDRA_TRACE_COMMIT", Switch, No),
    node("PONDRA_TRACE_PG", Switch, No),
    node("PONDRA_TRACE_QUERY", Switch, No),
    node("PONDRA_TRACE_RERUN", Switch, No),
    node("PONDRA_TRACE_START", Switch, No),
    node("PONDRA_TRUSTED_PROXIES", List, No),
    node("PONDRA_TXN_IDLE_SECS", Secs, Is("600")),
    node("PONDRA_USER_QUERIES", Int, No),
    node("PONDRA_USER_STATEMENT_TIMEOUT", Time, No).was(&["PONDRA_USER_TIMEOUT"]), // (a bare number is ms, as PONDRA_STATEMENT_TIMEOUT reads one: the old name took seconds)
    node("PONDRA_VIEW_RUNS", Int, Of(view_runs)),
    node("PONDRA_VIEW_RUN_SECS", Secs, Is("3600")),
    node("PONDRA_WEB_ORIGINS", List, No),
    node("PONDRA_WEB_SEND_MB", Mb, Is("64")),
    node("PONDRA_WORKER_IDLE_SECS", Secs, Is("60")),
    node("PONDRA_WORKER_MB", Mb, Is("2048")),
    node("PONDRA_WORKER_START_SECS", Secs, Is("60")),
    node("PONDRA_WRITE_TOKEN", Secret, No).flag("read-token", ""),
    command("PONDRA_BROWSER", Text, No),
    command("PONDRA_ENV", Text, No),
    command("PONDRA_HOME", Path, No),
    command("PONDRA_JOB", Text, No),
    command("PONDRA_PASSWORD", Secret, No),
    command("PONDRA_TOKEN", Secret, No),
    command("PONDRA_TRIES", Int, Is("0")),
    starter("PONDRA_NODE_KEY", Secret, No),
    starter("PONDRA_OWNER_KEY", Secret, No),
    starter("PONDRA_REACH", Secret, No),
    starter("PONDRA_SERVER_URL", Url, No),
    starter("PONDRA_SUPERVISED", Switch, No),
    test("PONDRA_CRASH", Text, No),
    test("PONDRA_DROP_BEATS", Path, No),
    test("PONDRA_NO_DIRECT", Switch, No),
    test("PONDRA_SIM_FROM", Int, Is("1")),
    test("PONDRA_SIM_SEED", Int, No),
    test("PONDRA_SIM_SEEDS", Int, Is("2")),
    test("PONDRA_SIM_TRIPS", Switch, No),
    test("PONDRA_SPLIT_KEYS", Int, No),
    test("PONDRA_TEST_AUTOCOMMIT_PAUSE_MS", Ms, No),
    test("PONDRA_TEST_EVERY_SECS", Int, No),
    test("PONDRA_TEST_FILL_PAUSE_MS", Ms, No),
    test("PONDRA_TEST_FILL_SPREAD", Switch, No),
    test("PONDRA_TEST_FORMAT", Int, No),
    test("PONDRA_TEST_NO_GATE", Switch, No),
    test("PONDRA_TEST_CHECKS", Switch, No),
    test("PONDRA_TEST_PANICS", Bool, No),
    test("PONDRA_TEST_REFUSE_PARTS", Switch, No),
];

/// The registry's settings section: every setting this build's extensions add, each name once.
#[derive(Default)]
pub struct Settings {
    all: Vec<Setting>,
    by_var: std::collections::HashMap<&'static str, usize>,
    /// By short name and each other name (`named`).
    by_name: std::collections::HashMap<String, usize>,
    /// By each name a setting had in the environment (`Setting::was`).
    by_was: std::collections::HashMap<&'static str, usize>,
    /// What a setting is now in the current session (`set::now`): the engine's, which knows a session. Unset in a build
    /// with none, where `pondra.settings` shows no value.
    now: Option<fn(&Setting) -> Option<String>>,
}

impl crate::registry::Section for Settings {
    const NAME: &'static str = "settings";
}

impl Settings {
    /// An extension's settings; a name another already added is refused when the registry is built.
    pub fn add(&mut self, settings: &[Setting]) {
        for s in settings {
            assert!(self.by_var.insert(s.var, self.all.len()).is_none() && !self.by_was.contains_key(s.var), "two settings are named {}", s.var);
            // (a short name a command's or a test's shares is theirs alone: a session sets neither, `named`)
            for n in std::iter::once(s.name()).chain(s.also.iter().map(|a| a.to_string())).filter(|_| matches!(s.who, Who::Node | Who::Session)) {
                assert!(self.by_name.insert(n.clone(), self.all.len()).is_none(), "two settings are named {n}");
            }
            for &was in s.was {
                assert!(was.starts_with("PONDRA_") && !self.by_var.contains_key(was) && self.by_was.insert(was, self.all.len()).is_none(), "{was}: a name a setting had is one setting's, no setting's now, in the environment's spelling");
            }
            self.all.push(*s);
        }
    }

    /// Reads what a setting is now in the current session with `now` (`pondra.settings`' `value`).
    pub fn now_by(&mut self, now: fn(&Setting) -> Option<String>) {
        self.now = Some(now);
    }
}

/// What checks a setting of one of a lake's installed extensions as a session sets it (`SET h3.resolution = 9`, step 15-4),
/// which the frozen registry can't hold: a lake's extensions are its own records, and one process serves several lakes.
/// The installed extensions give it (`extension::INSTALLED_EXTENSIONS`); a build without one has none, and such a name is refused as any
/// name with a dot no setting has (`set.rs`).
#[derive(Default)]
pub struct Installed(Option<Check>);

/// The value of setting `n` (`<extension>.<name>`) as the lake's installed extension of that name keeps it, or why it is
/// refused; None when the lake has no installed extension of that name. The lake comes as `Any`, since this floor names no
/// lake: the host knows its type.
pub type Check = for<'a> fn(&'a (dyn std::any::Any + Send + Sync), &'a str, &'a str) -> futures::future::BoxFuture<'a, Option<anyhow::Result<String>>>;

impl crate::registry::Section for Installed {
    const NAME: &'static str = "installed extensions' settings";
}

impl Installed {
    /// The host's check: one host of installed extensions in a build.
    pub fn set(&mut self, check: Check) {
        assert!(self.0.is_none(), "two hosts of installed extensions");
        self.0 = Some(check);
    }

    /// The build's check, if it has a host of installed extensions.
    pub fn check(r: &crate::registry::Registry) -> Option<Check> { r.find::<Installed>().and_then(|i| i.0) }
}

/// The node's own settings, as an extension: first in `crate::built_in`, so every other extension's come after. It lists
/// them all as `pondra.settings`.
pub static SETTINGS: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "settings",
    requires: &[],
    register: |r| {
        r.section_mut::<Settings>().add(CORE);
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "settings", columns: COLUMNS, rows: crate::lists::Rows::Built(rows) });
    },
};

/// `pondra.settings`' columns: each name, and its name in the environment (none for a session's own), what it takes, what
/// it is when unset here (worked out on this machine, where it is), what it is now in the session that reads it (for a
/// setting a session may set: a node's own shows none), where it holds, when it may change, who it is for, and whether a
/// session may set it.
const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::{Flag, Text};
    &[("name", Text), ("variable", Text), ("type", Text), ("default_value", Text), ("value", Text), ("scope", Text), ("change", Text), ("who", Text), ("session", Flag)]
};

/// One row per setting, a test's hooks left out as the docs leave them out. Each word is its variant's name in lower case.
/// A secret's value is never shown.
fn rows(r: &crate::registry::Registry) -> Vec<serde_json::Value> {
    let word = |d: &dyn std::fmt::Debug| format!("{d:?}").to_lowercase();
    let section = r.section::<Settings>();
    let now = |s: &Setting| section.now.filter(|_| s.session && s.kind != Secret).and_then(|f| f(s));
    section.all.iter().filter(|s| s.who != Who::Test).map(|s| serde_json::json!({
        "name": s.name(), "variable": (s.who != Who::Session).then_some(s.var), "type": word(&s.kind), "default_value": s.default(), "value": now(s),
        "scope": word(&s.scope), "change": word(&s.change), "who": word(&s.who), "session": s.session,
    })).collect()
}

/// A node's settings (`Scope::Node`), read once as it starts (`Values::now`), so one set in the process's environment
/// later never reaches a node that started without it. A reader with the node at hand reads its own here (`node.settings`);
/// `env.rs` reads the process's, for a reader with none.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Values(std::collections::BTreeMap<&'static str, String>);

impl std::fmt::Debug for Values {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.debug_tuple("Values").field(&Shown(&self.0)).finish() }
}

/// Settings as `Debug` shows them: a secret's value never (`Kind::Secret`: the admin's and the read and write tokens, the
/// secret and owner keys), nor that of a name this build doesn't know, whatever prints them (11-09 audit L6).
struct Shown<'a>(&'a std::collections::BTreeMap<&'static str, String>);

impl std::fmt::Debug for Shown<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let secret = |var: &str| find(var).is_none_or(|s| s.kind == Kind::Secret);
        f.debug_map().entries(self.0.iter().map(|(var, v)| (var, if secret(var) { "(secret)" } else { v.as_str() }))).finish()
    }
}

impl Values {
    /// The process's now: what it was given, else its environment (`env::get`), for every node setting of this build that a
    /// node reads (not the command line's own).
    pub fn now() -> Values {
        let read = |s: &&'static Setting| s.scope == Scope::Node && s.who != Who::Command;
        Values(all().iter().filter(read).filter_map(|s| crate::env::get(s.var).map(|v| (s.var, v))).collect())
    }

    /// A setting of the node's, or None when it isn't set (an empty value is none).
    pub fn get(&self, var: &str) -> Option<&str> {
        debug_assert!(find(var).is_some_and(|s| s.scope == Scope::Node), "{var} isn't a node's setting in settings.rs");
        self.0.get(var).map(String::as_str)
    }

    /// A switch: on for `1`, `true`, `on` or `yes`, as `env::flag` reads one.
    pub fn flag(&self, var: &str) -> bool { self.get(var).is_some_and(|v| on(v) == Some(true)) }

    /// Is it set at all? For the debug switches and test hooks, which any value turns on (`env::is_set`).
    pub fn is_set(&self, var: &str) -> bool { self.get(var).is_some() }

    /// A setting read as a `T`, or None when it isn't set or doesn't read as one (`env::parse`).
    pub fn parse<T: std::str::FromStr>(&self, var: &str) -> Option<T> { self.get(var)?.trim().parse().ok() }

    /// A setting in GB (fractions too) as bytes of 2^30, as every memory setting is read (`env::gib`).
    pub fn gib(&self, var: &str) -> Option<usize> { self.parse::<f64>(var).map(crate::env::gb_bytes) }

    /// With a setting of the node's own that its host gives it (a lakes server's address, for its database's node).
    pub fn with(mut self, var: &'static str, value: impl Into<String>) -> Values {
        debug_assert!(find(var).is_some_and(|s| s.scope == Scope::Node), "{var} isn't a node's setting in settings.rs");
        self.0.insert(var, value.into());
        self
    }

    /// A value given to one node (the sim's members: `sim::cluster::Cluster::set_setting`).
    pub fn put(&mut self, var: &'static str, value: &str) {
        debug_assert!(find(var).is_some_and(|s| s.scope == Scope::Node), "{var} isn't a node's setting in settings.rs");
        self.0.insert(var, value.to_string());
    }

    /// Without a setting of the process's that isn't the node's (`--idle-exit`, for a node its host stops once idle).
    pub fn without(mut self, var: &str) -> Values {
        self.0.remove(var);
        self
    }

    /// These values, for a test's node.
    #[cfg(any(test, feature = "testing"))]
    pub fn of(values: &[(&'static str, &str)]) -> Values { Values(values.iter().map(|(k, v)| (*k, v.to_string())).collect()) }
}

/// What a Pondra process hands one it starts as its settings (`pondra serve --settings-stdin`, `pondra lead`): one JSON
/// object of names and values, the first line of the child's standard input, taken before anything in it reads a setting
/// (`env::hand`). It holds every setting but the command line's: the node's `Values`, and the process's own
/// (`Scope::Process`), which the child, a process of its own, takes as its first open. The child's environment holds none of
/// these names (`hand`), so a setting the line leaves out reaches it no other way.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Line(std::collections::BTreeMap<&'static str, String>);

impl std::fmt::Debug for Line {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.debug_tuple("Line").field(&Shown(&self.0)).finish() }
}

impl Line {
    /// A node's values and its process's own settings now.
    pub fn of(values: &Values) -> Line {
        let process = all().iter().filter(|s| s.scope == Scope::Process).filter_map(|s| crate::env::get(s.var).map(|v| (s.var, v)));
        Line(values.0.clone().into_iter().chain(process).collect())
    }

    /// With a setting of the child's own: the shell's key for its node, the places `pondra lead` reaches.
    pub fn with(mut self, var: &'static str, value: impl Into<String>) -> Line {
        debug_assert!(find(var).is_some_and(|s| !matches!(s.who, Who::Command | Who::Session)), "{var} isn't a setting a line carries");
        self.0.insert(var, value.into());
        self
    }

    /// Readies a process about to start (its `serve` or `lead` arguments given) to take this line, and gives the line to
    /// write to its standard input once it has started: `--settings-stdin`, its input a pipe, and none of a line's names in
    /// its environment (`env_clear` would take PATH and the rest with them).
    pub fn hand(&self, cmd: &mut std::process::Command) -> String {
        cmd.arg("--settings-stdin").stdin(std::process::Stdio::piped());
        for s in all().iter().filter(|s| !matches!(s.who, Who::Command | Who::Session)) {
            cmd.env_remove(s.var);
        }
        serde_json::to_string(&self.0).expect("names and text") + "\n"
    }

    /// A line as its child reads it, by full names: refused, naming why, unless it is one object of text values whose
    /// names are all a line's.
    pub fn read(text: &str) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
        let values: std::collections::BTreeMap<String, String> = serde_json::from_str(text.trim_end())
            .map_err(|e| anyhow::anyhow!("--settings-stdin: the first line of standard input isn't one JSON object of names and text values ({e})"))?;
        for name in values.keys() {
            match find(name).map(|s| s.who) {
                Some(Who::Command) => anyhow::bail!("--settings-stdin: {name} is the command line's, not handed to a node"),
                Some(Who::Session) => anyhow::bail!("--settings-stdin: {name} is a session's (SET {name}), not handed to a node"),
                None => anyhow::bail!("--settings-stdin: {name} isn't a setting of this build"),
                Some(_) => {}
            }
        }
        Ok(values)
    }
}

/// Every setting of this build, in the order its extensions added them.
pub fn all() -> &'static [Setting] {
    &crate::registry::get().section::<Settings>().all
}

/// The setting of a name in the environment (`PONDRA_MEMORY_GB`), or a session's own by its name (`search_path`), or None
/// for one nothing in this build reads.
pub fn find(var: &str) -> Option<&'static Setting> {
    let s = crate::registry::get().section::<Settings>();
    s.by_var.get(var).map(|&i| &s.all[i])
}

/// The refusal of a name a setting had (`Setting::was`), given in any of its spellings: `PONDRA_CACHE_MB` in the
/// environment, `cache_mb` as an option of `open` or in `SET`, `--cache-mb` as a flag. It names the setting's name now in
/// the same spelling. Every door refuses an old name rather than reading it, so a value given under one is never dropped
/// unseen, nor read in an old unit (a clean break, redesign.md: Settings). None for any other name.
pub fn renamed(given: &str) -> Option<String> {
    let flag = given.starts_with("--");
    let upper = given.trim_start_matches('-').replace('-', "_").to_ascii_uppercase();
    let full = if upper.starts_with("PONDRA_") { upper } else { format!("PONDRA_{upper}") };
    let s = crate::registry::get().section::<Settings>();
    let now = &s.all[*s.by_was.get(full.as_str())?];
    let named = match () {
        _ if flag && now.flag.is_some() => format!("--{}", now.name().replace('_', "-")),
        _ if flag => now.var.to_string(),
        _ if given.to_ascii_uppercase().starts_with("PONDRA_") => now.var.to_string(),
        _ => now.name(),
    };
    // (a time's old name took seconds, where its new one reads a bare number as ms: say so, so no value is read in the wrong unit)
    let unit = match now.kind == Kind::Time {
        true => " (under it a bare number is ms: write 30s for seconds)",
        false => "",
    };
    Some(format!("{given} is now {named}: a setting's old name is refused, not read{unit}"))
}

/// The node's or session's setting a session names (`SET memory_gb`, `SET search_path`), by its short name or another
/// (`memory_limit`, `worker_threads`), any case; None for one no setting has, as the command line's and a test's own.
pub fn named(n: &str) -> Option<&'static Setting> {
    let s = crate::registry::get().section::<Settings>();
    s.by_name.get(&n.to_ascii_lowercase()).map(|&i| &s.all[i])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node's settings never show a secret's value, whatever prints them (11-09 audit L6).
    #[test]
    fn settings_show_no_secret() {
        let held = |pairs: &[(&'static str, &str)]| pairs.iter().map(|(k, v)| (*k, v.to_string())).collect::<std::collections::BTreeMap<_, _>>();
        let m = held(&[("PONDRA_ADMIN_TOKEN", "tok-1234"), ("PONDRA_SECRET_KEY", "key-5678"), ("PONDRA_MEMORY_GB", "4")]);
        for shown in [format!("{:?}", Values(m.clone())), format!("{:?}", Line(m))] {
            assert!(!shown.contains("tok-1234") && !shown.contains("key-5678"), "{shown}");
            assert!(shown.contains("PONDRA_ADMIN_TOKEN") && shown.contains("\"4\""), "the names, and what isn't secret: {shown}");
        }
    }

    /// A node's values are its node settings only: never the command line's, nor one the process has one of (its
    /// memory line, its runtime's threads), which every node in a process shares.
    #[test]
    fn a_nodes_values_are_its_node_settings_alone() {
        for var in Values::now().0.keys() {
            let s = find(var).expect("a value of the table's");
            assert!(s.scope == Scope::Node && s.who != Who::Command, "{var} isn't a node's to read");
        }
        for var in ["PONDRA_MEMORY_MAX_GB", "PONDRA_BLOCKING_THREADS"] {
            assert_eq!(find(var).map(|s| s.scope), Some(Scope::Process), "{var} is the process's");
        }
    }

    /// A node reads the values it started with, not its process's: two nodes in one process can differ.
    #[test]
    fn a_node_reads_the_values_it_started_with() {
        let on = crate::node_state::NodeState::starting(crate::lifecycle::unhosted(), Values::of(&[("PONDRA_SERVE_STORE", "yes")]));
        let off = crate::node_state::NodeState::starting(crate::lifecycle::unhosted(), Values::of(&[("PONDRA_SERVE_STORE", "0")]));
        assert!(on.settings.flag("PONDRA_SERVE_STORE") && !off.settings.flag("PONDRA_SERVE_STORE"));
        assert!(off.settings.is_set("PONDRA_SERVE_STORE") && !Values::default().is_set("PONDRA_SERVE_STORE"));
    }

    /// A line holds a node's values and a setting of the child's own, reads back as one object by full names, and
    /// leaves the child's environment none of a line's names.
    #[test]
    fn a_line_is_the_childs_settings_alone() {
        let line = Line::of(&Values::of(&[("PONDRA_MEMORY_GB", "2")])).with("PONDRA_OWNER_KEY", "a-key-of-sixteen-chars");
        let mut cmd = std::process::Command::new("pondra");
        cmd.args(["serve", "--lake", "l"]).env("PONDRA_MEMORY_GB", "9").env("PONDRA_SPILL_GB", "1").env("PONDRA_JOB", "j").env("PATH", "/bin");
        let text = line.hand(&mut cmd);
        assert!(text.ends_with('\n') && text.trim_end().lines().count() == 1, "one line: {text}");
        let read = Line::read(&text).unwrap();
        assert_eq!(read.get("PONDRA_MEMORY_GB").map(String::as_str), Some("2"));
        assert_eq!(read.get("PONDRA_OWNER_KEY").map(String::as_str), Some("a-key-of-sixteen-chars"));
        assert!(read.keys().all(|k| find(k).is_some_and(|s| s.who != Who::Command)));
        assert_eq!(cmd.get_args().last().and_then(|a| a.to_str()), Some("--settings-stdin"));
        let envs: std::collections::BTreeMap<_, _> = cmd.get_envs().map(|(k, v)| (k.to_string_lossy().into_owned(), v.map(|v| v.to_string_lossy().into_owned()))).collect();
        assert_eq!(envs["PONDRA_MEMORY_GB"], None, "a line's names leave the child's environment");
        assert_eq!(envs["PONDRA_SPILL_GB"], None, "even one the line leaves out");
        assert_eq!((envs["PONDRA_JOB"].as_deref(), envs["PATH"].as_deref()), (Some("j"), Some("/bin")), "the rest stay");
    }

    /// A child refuses a line that isn't one, naming why: not an object, a value that isn't text, the command line's
    /// setting, a name nothing reads.
    #[test]
    fn a_line_refuses_what_isnt_a_childs_setting() {
        let why = |text: &str| Line::read(text).expect_err(text).to_string();
        assert!(why("not json\n").contains("isn't one JSON object"));
        assert!(why("{\"PONDRA_MEMORY_GB\": 2}\n").contains("text values"));
        assert!(why("{\"PONDRA_JOB\": \"1\"}\n").contains("PONDRA_JOB is the command line's"));
        assert!(why("{\"PONDRA_NOTHING_AT_ALL\": \"1\"}\n").contains("PONDRA_NOTHING_AT_ALL isn't a setting"));
        assert_eq!(Line::read("{}\n").unwrap().len(), 0);
    }

    /// A name a setting had is refused in the spelling it is given, naming the setting's name now in that spelling: a flag
    /// as the environment's name where the setting has no flag. A name now, or no setting's, is none of its business.
    #[test]
    fn an_old_name_is_refused_naming_the_new() {
        let said = |n: &str| renamed(n).map(|w| w.split(':').next().unwrap().to_string());
        assert_eq!(said("PONDRA_CACHE_MB").as_deref(), Some("PONDRA_CACHE_MB is now PONDRA_MEMORY_CACHE_MB"));
        assert_eq!(said("Spill_MB").as_deref(), Some("Spill_MB is now shuffle_memory_mb"));
        assert_eq!(said("--user-timeout").as_deref(), Some("--user-timeout is now PONDRA_USER_STATEMENT_TIMEOUT"));
        assert!(renamed("PONDRA_USER_TIMEOUT").is_some_and(|w| w.contains("a bare number is ms")), "a time's old name says its unit");
        assert!(renamed("PONDRA_CACHE_MB").is_some_and(|w| !w.contains("a bare number is ms")), "a size's old name doesn't");
        assert!(["PONDRA_MEMORY_CACHE_MB", "memory_gb", "statement_timeout", "PONDRA_NOTHING", ""].iter().all(|n| renamed(n).is_none()));
        for s in all() {
            assert!(s.was.iter().all(|w| find(w).is_none() && w.starts_with("PONDRA_")), "{}: an old name is no setting's now", s.var);
        }
    }

    /// Each name once: a node's `PONDRA_*`, and a session's own by a name of its own, which no environment holds.
    #[test]
    fn each_once() {
        let mut seen = std::collections::HashSet::new();
        assert!(all().iter().all(|s| s.var.starts_with("PONDRA_") != matches!(s.who, Who::Session | Who::Standard) && seen.insert(s.var)), "each name once");
        for s in all().iter().filter(|s| s.who == Who::Standard) {
            assert!(s.scope == Scope::Node && s.change == Change::Start && !s.var.starts_with("PONDRA_"), "{} is a standard's, read by a node", s.var);
        }
        for s in all().iter().filter(|s| s.who == Who::Session) {
            assert!((s.scope, s.change, s.session, s.flag.is_none()) == (Scope::Session, Change::Own, true, true), "{} is a session's alone", s.var);
            assert_eq!(s.var, s.name().as_str());
        }
    }

    /// A session names a setting by its short name or another, any case: a node's (`SET memory_limit` is refused saying how
    /// a node is given it), its own; never a command's or a test's.
    #[test]
    fn a_session_names_a_setting_by_any_of_its_names() {
        assert_eq!(named("MEMORY_GB").map(|s| s.var), Some("PONDRA_MEMORY_GB"));
        assert_eq!(named("memory_limit").map(|s| s.var), Some("PONDRA_MEMORY_GB"));
        assert_eq!(named("temp_directory").map(|s| s.var), Some("PONDRA_SPILL_DIR"));
        assert_eq!(find("PONDRA_MEMORY_GB").map(|s| s.how()).as_deref(), Some("start the node with --memory-gb (PONDRA_MEMORY_GB)"));
        assert_eq!(find("PONDRA_SPILL_DIR").map(|s| s.how()).as_deref(), Some("start the node with PONDRA_SPILL_DIR"));
        assert!(named("job").is_none() && named("sim_seed").is_none(), "a command's and a test's are no session's to name");
        assert!(named("nothing_at_all").is_none());
    }

    /// A time reads as Postgres writes one; zero is ZERO, which its readers take as none.
    #[test]
    fn a_time_reads_as_postgres_writes_one() {
        use std::time::Duration;
        for (v, d) in [("1000", 1000), ("500ms", 500), ("'5 s'", 5000), ("1.5s", 1500), ("1min", 60_000), ("2h", 7_200_000), ("1d", 86_400_000)] {
            assert_eq!(time(v), Some(Duration::from_millis(d)), "{v}");
        }
        assert_eq!(time("250us"), Some(Duration::from_micros(250)));
        assert_eq!(time("0"), Some(Duration::ZERO));
        for v in ["", "abc", "-1", "5 parsecs", "1e400"] {
            assert_eq!(time(v), None, "{v}");
        }
        assert_eq!([on("ON"), on(" yes "), on("0"), on("Off"), on("maybe")], [Some(true), Some(true), Some(false), Some(false), None]);
    }

    /// The section holds the node's own settings first, then each extension's, and finds every one by its name.
    #[test]
    fn a_builds_settings_are_its_extensions() {
        assert_eq!(all()[..CORE.len()].iter().map(|s| s.var).collect::<Vec<_>>(), CORE.iter().map(|s| s.var).collect::<Vec<_>>());
        assert!(all().iter().all(|s| find(s.var).is_some_and(|f| f.var == s.var)));
        assert!(find("PONDRA_NOTHING_AT_ALL").is_none());
    }

    /// A standard's variable keeps its own name, read as the standard names it: no `PONDRA_` prefix, no short name a
    /// session or an option could take.
    #[test]
    fn a_standards_name_is_its_own() {
        let s = standard("OTEL_SERVICE_NAME", Kind::Text, Unset::Is("pondra"));
        assert_eq!(s.name(), "OTEL_SERVICE_NAME");
        assert_eq!(s.how(), "start the node with OTEL_SERVICE_NAME");
        assert_eq!(s.default().as_deref(), Some("pondra"));
        let mut table = Settings::default();
        table.add(&[s]);
        assert!(table.by_name.is_empty(), "no short name for a standard's variable");
    }

    #[test]
    #[should_panic(expected = "two settings are named PONDRA_MEMORY_GB")]
    fn a_name_is_one_settings() {
        let mut s = Settings::default();
        s.add(CORE);
        s.add(&[node("PONDRA_MEMORY_GB", Gb, No)]);
    }

    #[test]
    fn a_value_reads_as_its_kind() {
        let (gb, n, path) = (find("PONDRA_MEMORY_GB").unwrap(), find("PONDRA_REPLICAS").unwrap(), find("PONDRA_CACHE_DIR").unwrap());
        assert!(gb.reads("1.5") && gb.reads(" 0 ") && !gb.reads("-1") && !gb.reads("inf") && !gb.reads("NaN") && !gb.reads("lots"));
        assert!(n.reads("3") && !n.reads("1.5") && !n.reads("-1"));
        assert!(path.reads("-1") && path.reads(""));
        let (secs, mb) = (find("PONDRA_TXN_IDLE_SECS").unwrap(), find("PONDRA_MEMORY_CACHE_MB").unwrap());
        assert!(secs.reads("0.5") && mb.reads("512") && !mb.reads("0.5"), "seconds take fractions, MB are whole, as their readers read them");
        let (time, switch) = (find("PONDRA_STATEMENT_TIMEOUT").unwrap(), find("PONDRA_FSYNC").unwrap());
        assert!(time.reads("2s") && time.reads("0") && !time.reads("soon"));
        assert!(switch.reads("off") && switch.reads("TRUE") && !switch.reads("maybe"));
    }

    /// A default reads as its kind, as its readers read it (`reads`), so `env::value` and `env::secs` never meet one they
    /// can't (11-06 audit L10: a fraction for a whole kind).
    #[test]
    fn defaults_read() {
        for s in all() {
            let Some(v) = s.default() else { continue };
            let ok = match s.kind {
                Int | Float | Secs | Ms | Hours | Days | Kb | Mb | Gb | Time => s.reads(&v) && v == v.trim(),
                Bool => s.who == Who::Session && s.reads(&v), // (a node's is off unset; a session's shows its default)
                Switch | Secret | Path | Paths => false, // (unset is off, or none)
                Text | List | Url => !v.is_empty(),
            };
            assert!(ok, "{}'s default {v:?} isn't a {:?}", s.var, s.kind);
        }
        for s in all() {
            let fixed = matches!((s.scope, s.change), (Scope::Node | Scope::Process, Change::Start) | (Scope::Session, Change::Own));
            assert!(fixed, "{}: every node setting is fixed at its start, until step 2; a session's is its own", s.var);
        }
    }
}
