//! Every setting a node reads, through one function from one table (ADR-061 §8; the table is `settings.rs`). A setting is what
//! the process was given (`open`'s options, the command line's flags), else what the Pondra process that started it handed
//! it (`settings::Line`), else its environment, and an empty value is no value. Nothing here sets the environment: in a library the host runs threads of
//! its own (Jupyter, any Python), and `set_var` beside them is a data race. So is a read beside the host's own: a library's threads read what
//! the host's thread took (`take`, ADR-182), and everything a node reads of its environment while it runs goes through here. The browser has no
//! environment and reads the same table. `tools/per_node_check.py` fails a `PONDRA_*` name read
//! anywhere else, and a name read that isn't in the table.
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::str::FromStr;
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::Duration;

pub use crate::settings::Who;
use Who::*;

/// What the process was given, by its full names, fixed by the first `give`.
static GIVEN: OnceLock<BTreeMap<String, String>> = OnceLock::new();

/// What the Pondra process that started this one handed it (`settings::Line`), by full names: where its environment's
/// would be, since that process left none of them there.
static HANDED: OnceLock<BTreeMap<String, String>> = OnceLock::new();

/// The environment's names and their values.
type Vars = Arc<[(OsString, OsString)]>;

/// The environment of the program a library's nodes are in, as its own thread last took it. None: this process is Pondra's own, and
/// nothing changes its environment.
static TAKEN: RwLock<Option<Vars>> = RwLock::new(None);

fn taken() -> Option<Vars> { TAKEN.read().unwrap_or_else(PoisonError::into_inner).clone() }

/// Takes the environment as it is now, for every thread of the library to read. The host calls this on a thread that nothing changes the
/// environment beside (Python's, holding its lock; Node's main one), before it opens a node and before each request: what it changed since is
/// seen from then on. A C library's `setenv` frees the list that another thread may be reading.
pub fn take() {
    let now: Vec<(OsString, OsString)> = std::env::vars_os().collect();
    if taken().is_none_or(|was| *was != *now) {
        *TAKEN.write().unwrap_or_else(PoisonError::into_inner) = Some(now.into());
    }
}

/// `take`, for a host that never says when: the environment as it was at its first node.
pub fn take_once() {
    if taken().is_none() {
        take();
    }
}

/// The environment, each name with its value.
pub fn vars() -> Vars { taken().unwrap_or_else(|| std::env::vars_os().collect()) }

/// The environment's own value of `name`, as `std::env::var_os` says it: of another program's variable, never of a setting (`get`).
pub fn var_os(name: &str) -> Option<OsString> {
    let Some(vars) = taken() else { return std::env::var_os(name) };
    // (Windows' names are the same in any case)
    vars.iter().find(|(k, _)| if cfg!(windows) { k.eq_ignore_ascii_case(name) } else { k == name }).map(|(_, v)| v.clone())
}

/// `var_os` as text. None where it isn't UTF-8 too.
pub fn var(name: &str) -> Option<String> { var_os(name)?.into_string().ok() }

/// This user's home folder.
pub fn home() -> Option<std::path::PathBuf> { var_os("HOME").or_else(|| var_os("USERPROFILE")).map(Into::into) }

/// The command that starts `program` with this process's environment. A library hands it the one it took: std would copy the process's.
pub fn program(program: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(program);
    if let Some(vars) = taken() {
        command.env_clear().envs(vars.iter().map(|(k, v)| (k, v)));
    }
    command
}

/// Who a full name is for, or None for a name nothing reads.
pub fn who(name: &str) -> Option<Who> {
    crate::settings::find(name).map(|s| s.who)
}

/// Gives the process its settings: `open`'s options, or the command line's flags. The first call
/// fixes them. A later one may repeat a setting but never change one, since what the process read
/// at its start stays read; each it would change is named. A name may be written `memory_gb` or
/// `PONDRA_MEMORY_GB`; one that isn't a node's setting is refused by name, with the nearest one.
pub fn give<K: AsRef<str>, V: Into<String>>(options: impl IntoIterator<Item = (K, V)>) -> anyhow::Result<()> {
    let mut named: BTreeMap<String, (String, String)> = BTreeMap::new();
    for (key, value) in options {
        let key = key.as_ref();
        named.insert(a_nodes(key)?, (key.to_string(), value.into()));
    }
    let values = named.iter().map(|(name, (_, value))| (name.clone(), value.clone())).collect();
    if GIVEN.set(values).is_ok() {
        return Ok(());
    }
    let changed: Vec<String> = named.iter().filter(|(name, (_, value))| get(name).unwrap_or_default() != *value)
        .map(|(name, (key, _))| format!("{key} ({})", get(name).map_or("not set".into(), |v| format!("{v} now")))).collect();
    anyhow::ensure!(changed.is_empty(), "a process's settings are fixed by its first open, so {} can't change: open in a new process for others", changed.join(", "));
    Ok(())
}

/// The full name of the node's setting that `key` names, refused where it is none.
fn a_nodes(key: &str) -> anyhow::Result<String> {
    if let Some(why) = crate::settings::renamed(key) {
        anyhow::bail!(why);
    }
    let name = full(key);
    match who(&name) {
        Some(Node) => Ok(name),
        Some(Command) => anyhow::bail!("{key} is the command line's, not a node's setting"),
        Some(Starter) => anyhow::bail!("{key} is set by the program that starts a node, not given"),
        Some(Standard) => anyhow::bail!("{key} is another standard's variable, read from the environment, not given"),
        Some(Test | Session) | None => anyhow::bail!("{key} isn't a setting{}", nearest(key).map(|n| format!(" (did you mean {n}?)")).unwrap_or_default()),
    }
}

/// Refuses to go on where a program that starts this node beside it (`connect()`'s second lake) gave a name that is no node's
/// setting, as `give` refuses it for a node inside the program: in the environment nothing reads an unknown name.
pub fn refuse_unknown() -> anyhow::Result<()> {
    get("PONDRA_GIVEN").unwrap_or_default().split(',').filter(|k| !k.is_empty()).try_for_each(|k| a_nodes(k).map(drop))
}

/// Refuses to go on while the process's environment holds a name a setting had (`settings::renamed`), as `give` refuses
/// one given: read by nothing now, a value set under it would be dropped unseen. Run as a command or a library starts,
/// before anything reads a setting.
pub fn refuse_renamed() -> anyhow::Result<()> {
    renamed_in(vars().iter().filter_map(|(k, _)| k.to_str().map(String::from)))
}

fn renamed_in(names: impl Iterator<Item = String>) -> anyhow::Result<()> {
    let old: Vec<String> = names.filter(|k| k.starts_with("PONDRA_")).filter_map(|k| crate::settings::renamed(&k)).collect();
    anyhow::ensure!(old.is_empty(), "{}", old.join("; "));
    Ok(())
}

/// Takes the settings the process that started this one handed it (`settings::Line`, read by `Line::read`), once and
/// before anything reads one.
pub fn hand(values: BTreeMap<String, String>) -> anyhow::Result<()> {
    anyhow::ensure!(HANDED.set(values).is_ok(), "a process is handed its settings once");
    Ok(())
}

/// What the process was given or handed for `name`, if either holds it (an empty value is there too: unset).
fn held(name: &str) -> Option<&'static String> {
    GIVEN.get().and_then(|g| g.get(name)).or_else(|| HANDED.get().and_then(|h| h.get(name)))
}

/// A setting, or None: what the process was given, else handed (empty there is None too, the environment unread), else
/// the environment.
pub fn get(name: &str) -> Option<String> {
    debug_assert!(who(name).is_some(), "{name} isn't in settings.rs");
    match held(name) {
        Some(v) => Some(v.clone()),
        None => var(name),
    }
    .filter(|v| !v.is_empty())
}

/// A setting that may be a path in the environment's own encoding (a folder, a list of files).
pub fn os(name: &str) -> Option<OsString> {
    debug_assert!(who(name).is_some(), "{name} isn't in settings.rs");
    match held(name) {
        Some(v) => Some(OsString::from(v)),
        None => var_os(name),
    }
    .filter(|v| !v.is_empty())
}

/// A setting read as a `T`, or None when it isn't set or doesn't read as one.
pub fn parse<T: FromStr>(name: &str) -> Option<T> {
    get(name)?.trim().parse().ok()
}

/// The cores this process has, as its machine says (`Machine::cores`: its cgroup's, as the standard library reads them,
/// else 2; 1 on a page, which has one thread). Every count of threads, turns or partitions starts from it (`PONDRA_CORES`
/// is the query planner's own, `store::partitions_of`).
pub fn cores() -> usize { crate::machine::process().cores() }

/// A setting read as a `T`, else its default in the table (`settings.rs`): one that isn't set, or doesn't read as a `T`.
pub fn value<T: FromStr>(name: &str) -> T {
    parse(name).unwrap_or_else(|| default_as(name))
}

/// A setting's default in the table, read as a `T`.
fn default_as<T: FromStr>(name: &str) -> T {
    default(name).trim().parse().unwrap_or_else(|_| panic!("{name}'s default doesn't read as its kind"))
}

/// A setting as it was given, else its default in the table.
pub fn text(name: &str) -> String {
    get(name).unwrap_or_else(|| default(name))
}

/// A setting's default in the table.
fn default(name: &str) -> String {
    crate::settings::find(name).and_then(|s| s.default()).unwrap_or_else(|| panic!("{name} has no default in settings.rs"))
}

/// A setting read as a `T`, else `default`: for a default only its reader can work out (from what is above this, as the
/// format a lake is written in), which the table doesn't hold.
pub fn or<T: FromStr>(name: &str, default: T) -> T {
    parse(name).unwrap_or(default)
}

/// A setting in GB (fractions too) as bytes of 2^30, or None when it isn't set: the one conversion every memory setting
/// shares, so `PONDRA_MEMORY_GB=2` is the same 2 GiB wherever it is read.
pub fn gib(name: &str) -> Option<usize> {
    parse::<f64>(name).map(gb_bytes)
}

/// GB (fractions too) as bytes of 2^30: `gib`'s conversion, and a node's own settings' (`settings::Values::gib`).
pub(crate) fn gb_bytes(gb: f64) -> usize {
    (gb * (1u64 << 30) as f64) as usize
}

/// The memory line in bytes, past which the watch stops the query that grew memory: `PONDRA_MEMORY_MAX_GB`, else the form's
/// own (`own`: 85% of the machine's or container's memory on a node, its device's line on a page), and None when it is 0 (the
/// watch is off). Every form's line is this one rule; only `own` is the form's.
pub fn memory_line(own: Option<usize>) -> Option<usize> {
    line_of(gib("PONDRA_MEMORY_MAX_GB"), own)
}

/// `memory_line` of the line `set` and the form's own.
fn line_of(set: Option<usize>, own: Option<usize>) -> Option<usize> {
    set.or(own).filter(|&bytes| bytes > 0)
}

/// How much memory queries may hold in DataFusion's pool: `PONDRA_MEMORY_GB`, else the form's share (`own`: the memory
/// watch's trim line, `of_line`, on a node and on a page alike: `store::memory_limit`). What the pool counts is the big
/// hash tables and sort buffers, not the decoding and the batches in flight around them, so the share leaves the rest of
/// the line for those. Past it a node's pool spills to disk, and a page's to its spill file in a Worker; a page with none
/// refuses the query.
pub fn query_memory(own: impl FnOnce() -> usize) -> usize {
    memory_whole().unwrap_or_else(own)
}

/// The whole line for the queries and the caches together, when `PONDRA_MEMORY_GB` sets it (`ledger::Ledger`): the queries
/// hold no line of their own then, and a grow past it takes cache bytes back before it spills, as DuckDB's `memory_limit`
/// holds its buffers and its operators to one number. A cache given a budget of its own (`PONDRA_HOT_GB`, `PONDRA_MEMORY_CACHE_MB`)
/// keeps it beside the line (`ledger::Charged::inside`). Unset, the whole line is the memory watch's trim line, and the queries
/// may hold all of it too, the caches giving way (`store::root_whole`); on either line, a spiller they don't make room for
/// spills. This is the process's, for a reader with no node at hand: a node's budget reads its own (`store::lake_pool`).
pub fn memory_whole() -> Option<usize> {
    gib("PONDRA_MEMORY_GB")
}

/// A node's memory for queries (`store::node_memory`), as its lake's sessions carry it (`Lake::made`: an extension of their
/// config), for what sizes its own memory by it with no reservation of its statement's to go by: `string_agg`'s longest
/// string, MATCH_RECOGNIZE's kept rows, the merges of a window's sorts (11-09 audit M9). A session of no lake's has none,
/// and goes by the process's (`store::memory_limit`).
#[derive(Debug, Clone, Copy)]
pub struct NodeMemory(pub usize);

/// What the node of `config`'s session has for queries (`NodeMemory`), else `process`'s answer.
pub fn node_memory_of(config: &datafusion::prelude::SessionConfig, process: impl FnOnce() -> usize) -> usize {
    config.get_extension::<NodeMemory>().map_or_else(process, |m| m.0)
}

/// What a refusal tells a user to raise for a query's memory: where the platform draws the memory line itself (a page's
/// device, `Machine::line`), its query pool (`memory_gb`); else a node's (`--memory-gb`).
pub fn raise_memory() -> &'static str {
    if crate::machine::process().line().is_some() { "raise memory_gb" } else { "give the node more memory (--memory-gb)" }
}

/// A page's memory line when `PONDRA_MEMORY_MAX_GB` isn't set and its device doesn't say: 3 GiB, a quarter below the 4 GiB a
/// wasm32 memory ends at. The live bytes are what the program asked for, so that quarter is the room for the allocator's own
/// footprint and for a last step that grows within one poll.
pub const PAGE_LINE: usize = 3 << 30;

/// The query memory a page's process holds (`store::root_line`): its line's trim line, as a node's is (`of_line` of
/// `memory_line` of its device's, `Machine::line`, else `PAGE_LINE`; of `PAGE_LINE` when the watch is off, so the pool is
/// never empty). A page's own `memory_gb` is its budget on it (`query_memory`, `store::memory_limit`).
pub fn page_line_share(device: Option<usize>) -> usize {
    of_line(memory_line(Some(device.unwrap_or(PAGE_LINE))).unwrap_or(PAGE_LINE))
}

/// 85% of a line, or 320 MB under it where that is lower, and never under 70% of it: the trim line, past which a node's
/// watch gives its caches back before it stops a query at the line (`oom::trim_line`), and the queries' share of the
/// line on a node and on a page alike (`store::root_line`). With the default line
/// (85% of RAM) on a machine of 3 GB or more, 72% of RAM: the hot columns take up to half of RAM (`Hot::new`),
/// so queries have a fifth of RAM beside them before any column is given back, and an eighth more before the
/// line, where a query is stopped. (At seven tenths of the line, 60% of RAM, the columns were given back as
/// soon as a query took a tenth: TPC-H's and ClickBench's columns came and went.) Under a small line, 15% of
/// it was too near: a query growing as fast as the watch looks for (`oom::RATE`, 320 MB in 40 ms) passed a 1 GB line
/// by 11% while the columns were being given back (`harness hot`, on a GitHub runner); 320 MB under it is
/// what it grows in the 40 ms the trim and its purge take.
pub fn of_line(line: usize) -> usize {
    line.saturating_sub(320 << 20).clamp(line / 10 * 7, line / 20 * 17)
}

/// A setting in seconds (fractions too), else its default in the table: one that is negative or not a number is the
/// default too. Every `Secs` setting is read through this, or `secs_given` (`settings::Kind::Secs`).
pub fn secs(name: &str) -> Duration {
    secs_given(name).unwrap_or_else(|| Duration::from_secs_f64(default_as(name)))
}

/// A setting in seconds (fractions too), or None when it isn't set or isn't a time: for one with no default in the table,
/// whose reader says what unset is.
pub fn secs_given(name: &str) -> Option<Duration> {
    parse::<f64>(name).and_then(|s| Duration::try_from_secs_f64(s).ok())
}

/// A switch: on for `1`, `true`, `on` or `yes`.
pub fn flag(name: &str) -> bool {
    get(name).is_some_and(|v| crate::settings::on(&v) == Some(true))
}

/// Is it set at all (any value but empty)? For the debug switches and test hooks, which any value
/// turns on.
pub fn is_set(name: &str) -> bool {
    get(name).is_some()
}

/// Whether the front's own checks run (`parsed::checked`: a tree kept is its text's parse; `passes::checked`: a pass whose
/// trigger didn't fire has nothing to do): in a debug build, and in a node started with `PONDRA_TEST_CHECKS` (the gates'
/// runs: DataFusion's SQL tests, TPC-H, TPC-DS, the random queries, the harness). One switch for both, read once.
pub fn front_checked() -> bool {
    static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| cfg!(debug_assertions) || is_set("PONDRA_TEST_CHECKS"));
    *ON
}

/// What the process was handed and given (the given last, which wins), for the Pondra processes it starts with an
/// environment (a folder of lakes' databases, the program run again to rejoin): as their environment, they read what it
/// reads. One started with a line takes its node's (`settings::Line`).
pub fn given() -> impl Iterator<Item = (&'static String, &'static String)> {
    HANDED.get().into_iter().flatten().chain(GIVEN.get().into_iter().flatten())
}

/// `memory_gb`, `memory-gb` and `PONDRA_MEMORY_GB` are one name: the last.
fn full(key: &str) -> String {
    let upper = key.trim().replace('-', "_").to_ascii_uppercase();
    match upper.starts_with("PONDRA_") {
        true => upper,
        false => format!("PONDRA_{upper}"),
    }
}

/// The node's setting nearest a name not known, written as the name was (`memory_gb` or
/// `PONDRA_MEMORY_GB`), when one is near enough to be what was meant (`text::nearest`).
fn nearest(key: &str) -> Option<String> {
    let name = full(key);
    let short = &name["PONDRA_".len()..];
    let best = crate::text::nearest(short, crate::settings::all().iter().filter(|s| s.who == Node).map(|s| &s.var["PONDRA_".len()..]))?;
    Some(match key.trim().to_ascii_uppercase().starts_with("PONDRA_") {
        true => format!("PONDRA_{best}"),
        false => best.to_ascii_lowercase(),
    })
}

/// This machine's folder for Pondra's settings (the console's, the Python chosen).
pub fn settings_dir() -> Option<std::path::PathBuf> {
    let var = |k: &str| var_os(k).filter(|v| !v.is_empty()).map(std::path::PathBuf::from);
    os("PONDRA_CONFIG_DIR").map(std::path::PathBuf::from).or_else(|| match () {
        _ if cfg!(windows) => var("APPDATA").map(|d| d.join("pondra")),
        _ if cfg!(target_os = "macos") => var("HOME").map(|d| d.join("Library/Application Support/pondra")),
        _ => var("XDG_CONFIG_HOME").or_else(|| var("HOME").map(|d| d.join(".config"))).map(|d| d.join("pondra")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // (one test: GIVEN is the process's, fixed by the first give, so the steps run in order)
    #[test]
    fn given_then_fixed() {
        assert!(give([("PONDRA_TOKEN", "x")]).unwrap_err().to_string().contains("the command line's"));
        assert!(give([("owner_key", "x")]).unwrap_err().to_string().contains("starts a node"));
        let wrong = give([("memry_gb", "4")]).unwrap_err().to_string();
        assert!(wrong.contains("memry_gb isn't a setting (did you mean memory_gb?)"), "{wrong}");
        // (written in lower case, so the docs' check of PONDRA_* names doesn't take it for one)
        let wrong = give([("pondra_cache_gbs", "4")]).unwrap_err().to_string();
        assert!(wrong.contains("did you mean PONDRA_CACHE_GB?"), "{wrong}");
        assert!(!give([("color", "red")]).unwrap_err().to_string().contains("did you mean"));
        // (a name a setting had, in each spelling, refused naming the one it has now: in the environment too)
        assert_eq!(give([("cache_mb", "512")]).unwrap_err().to_string(), "cache_mb is now memory_cache_mb: a setting's old name is refused, not read");
        assert!(give([("PONDRA_USER_TIMEOUT", "30")]).unwrap_err().to_string().starts_with("PONDRA_USER_TIMEOUT is now PONDRA_USER_STATEMENT_TIMEOUT:"));
        let held = |names: &[&str]| renamed_in(names.iter().map(|n| n.to_string()));
        assert!(held(&["PATH", "PONDRA_MEMORY_GB", "SPILL_MB"]).is_ok(), "a setting's name now, and no Pondra name, pass");
        assert_eq!(held(&["PONDRA_SPILL_MB", "PONDRA_CACHE_MB"]).unwrap_err().to_string(),
            "PONDRA_SPILL_MB is now PONDRA_SHUFFLE_MEMORY_MB: a setting's old name is refused, not read; PONDRA_CACHE_MB is now PONDRA_MEMORY_CACHE_MB: a setting's old name is refused, not read");
        assert!(GIVEN.get().is_none(), "a refused give fixes nothing");
        // (a node beside the program is told the names it was given, and refuses one as `give` does)
        std::env::set_var("PONDRA_GIVEN", "memory_gb,memry_gb");
        assert_eq!(refuse_unknown().unwrap_err().to_string(), "memry_gb isn't a setting (did you mean memory_gb?)");
        std::env::set_var("PONDRA_GIVEN", "memory_gb,cache_gb");
        assert!(refuse_unknown().is_ok());
        std::env::remove_var("PONDRA_GIVEN");
        assert!(refuse_unknown().is_ok(), "started by hand: nothing was given");

        // Once a host's thread took the environment, it is what it was then, for a read and for a program started, until it takes it again.
        std::env::set_var("PONDRA_BROWSER", "one");
        take_once();
        std::env::set_var("PONDRA_BROWSER", "two");
        take_once();
        assert_eq!((get("PONDRA_BROWSER").as_deref(), var("A_NAME_NOBODY_SET")), (Some("one"), None));
        #[cfg(unix)]
        {
            let said = String::from_utf8(program("env").output().unwrap().stdout).unwrap();
            assert_eq!(said.lines().filter(|l| l.starts_with("PONDRA_BROWSER=")).collect::<Vec<_>>(), ["PONDRA_BROWSER=one"]);
        }
        take();
        assert_eq!((get("PONDRA_BROWSER").as_deref(), vars().to_vec()), (Some("two"), std::env::vars_os().collect::<Vec<_>>()));
        *TAKEN.write().unwrap() = None;
        std::env::remove_var("PONDRA_BROWSER");
        assert!(get("PONDRA_BROWSER").is_none(), "the program reads its own as it is");

        // Given wins over the environment, and given empty is unset (the environment unread).
        std::env::set_var("PONDRA_SKEW_MB", "9");
        std::env::set_var("PONDRA_SHUFFLE_MEMORY_MB", "7");
        std::env::set_var("PONDRA_PUBLISH", "delta");
        give([("memory-gb", "4"), ("PONDRA_SKEW_MB", "12"), ("publish", "")]).unwrap();
        assert_eq!(or("PONDRA_MEMORY_GB", 0.0), 4.0);
        assert_eq!(or("PONDRA_SKEW_MB", 0u64), 12);
        assert_eq!(or("PONDRA_SHUFFLE_MEMORY_MB", 0u64), 7, "what wasn't given is the environment's");
        assert_eq!(get("PONDRA_PUBLISH"), None);
        assert_eq!(given().count(), 3);

        // A second give may repeat what is in effect, never change it.
        give([("memory_gb", "4"), ("shuffle_memory_mb", "7")]).unwrap();
        let changed = give([("memory_gb", "8"), ("cache_gb", "2"), ("skew_mb", "12")]).unwrap_err().to_string();
        assert!(changed.contains("cache_gb (not set), memory_gb (4 now) can't change"), "{changed}");
    }

    /// A page's query share is its line's trim line, as a node's is (audit 11-08 L4): 85% of its own 3 GiB, and seven tenths
    /// of a phone's 1 GiB.
    #[test]
    fn a_pages_share_is_its_lines_trim_line_as_a_nodes_is() {
        assert_eq!(of_line(PAGE_LINE), PAGE_LINE / 20 * 17);
        assert_eq!(of_line(1 << 30), (1 << 30) / 10 * 7);
    }

    /// The line is the setting's, else the form's own; 0 turns the watch off.
    #[test]
    fn a_line_is_the_settings_then_the_forms() {
        assert_eq!((line_of(None, None), line_of(None, Some(1 << 30))), (None, Some(1 << 30)));
        assert_eq!((line_of(Some(2 << 30), Some(1 << 30)), line_of(Some(0), Some(1 << 30))), (Some(2 << 30), None));
        assert_eq!((line_of(Some(2 << 30), None), line_of(None, Some(0))), (Some(2 << 30), None));
    }

}
