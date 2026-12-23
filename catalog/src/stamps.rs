//! A table's versions told file by file (redesign step 14b-3): each file its record holds carries the commit that put it
//! there (`DataFile::since`), each file it let go the commit that took it out (`DataFile::gone`, on its record kept in
//! `TableMeta::replaced`), and the entry its last write's commit (`TableMeta::at`). So the table as of commit `c` is the
//! files with `since <= c < gone` (`held_at`), read from the record alone: what another engine reads as the table's
//! snapshot or version `c` (Iceberg's REST catalog, a share's history), with nothing else written for it.
//!
//! One place stamps: the catalog's write, in its order, where the commit's number is known (`Catalog::write`). None of the
//! places that write a table's entry says anything of it. A file new to the entry gets this commit; a file the entry held
//! keeps its own; a data file newly in the entry's garbage has its record kept with this commit as its last (`replaced`,
//! without what listing a version doesn't need). A stamp is the catalog's commit number `c`, not the log's `n`: one write,
//! one stamp, so a version's files never change after it (a tier round and a compaction may both come at one `n`).
//!
//! Each version also says how it changed the table (`TableMeta::moved`: only rewrote files, a compaction; `took`: took
//! rows out), and whose it is when another engine's commit made it (`TableMeta::named`, its own id for it): what an
//! engine reading the table's changes needs (Iceberg's snapshot operations and ids, Delta's `dataChange`).
//!
//! Only once the lake is format 17 (`format::STAMPS`): a node from before writes an entry again without its stamps. A file
//! put in a record before then reads as there from the first stamped commit (`TableMeta::stamped`, since 1), and versions
//! before that commit aren't told.

use crate::store::{DataFile, TableMeta};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// A version another engine's commit made (ADR-028, `TableMeta::named`): its id in that engine's format (an Iceberg
/// snapshot id) and its summary's own keys (`pondra.job`, say), so the engine finds the version it made. The commit that
/// takes the engine's files in puts it with `c` 0 (`name`), and `stamp` gives it the commit.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Name {
    #[serde(default)]
    pub c: u64,
    pub id: i64,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub summary: serde_json::Map<String, serde_json::Value>,
}

/// Name the version entry `meta`'s write makes with another engine's `id` and `summary` (`Name`), where its record is
/// stamped: unstamped, no version of it is told.
pub fn name(meta: &mut TableMeta, id: i64, summary: &serde_json::Map<String, serde_json::Value>) {
    if meta.stamped > 0 {
        meta.named.retain(|n| n.c > 0);
        meta.named.push(Name { c: 0, id, summary: summary.clone() });
    }
}

/// `meta`'s next version is of `ms`, not of when it is written: a purge writes what its changes were (`tier::purge`). DuckDB
/// refuses a table changed since its transaction began, and a load that waits for its purge would always find one.
pub fn dated(meta: &mut TableMeta, ms: u64) { meta.moments.push((0, ms)) }

/// A table's id for its version `c` in another engine's format, of its versions so named (`TableMeta::named`): the id the
/// engine's commit named it with (`Name`), else the commit itself.
pub fn id_of(named: &[Name], c: u64) -> i64 { named.iter().find(|n| n.c == c).map_or(c as i64, |n| n.id) }

/// The commit of table `m`'s version whose id in another engine's format is `id` (`id_of`'s inverse).
pub fn commit_of(m: &TableMeta, id: i64) -> Option<u64> { m.named.iter().find(|n| n.id == id).map(|n| n.c).or_else(|| u64::try_from(id).ok()) }

/// How version `c` of table `m` changed it, as Iceberg's snapshot operations say it: `replace` (only its files rewritten,
/// `TableMeta::moved`), `overwrite` (rows out and in), `delete` (rows out only) or `append`.
pub fn operation(m: &TableMeta, c: u64, added: bool) -> &'static str {
    match (m.moved.contains(&c), m.took.contains(&c), added) {
        (true, ..) => "replace",
        (false, true, true) => "overwrite",
        (false, true, false) => "delete",
        _ => "append",
    }
}

/// The commits that changed a table's files whose times its record keeps, at most (`TableMeta::moments`): the versions
/// another engine is told of.
pub const MOMENTS: usize = 100;

/// Stamp `new`, the entry commit `c` writes at `now` (ms), the log's last commit then `n`, over `old` (None: no entry
/// there), and whether its files changed. How each version changed the table and whose it is (`moved`, `took`, `named`,
/// `logged`) only where the lake is `format::TOLD` (`told_all`): a node from before drops them (12-07 audit M3).
pub fn stamp(old: Option<&TableMeta>, new: &mut TableMeta, c: u64, n: u64, now: u64, told_all: bool) -> bool {
    if new.name_since.is_some() && !old.is_some_and(|o| (o.made, &o.marks, o.name_since) == (new.made, &new.marks, new.name_since)) {
        new.held = c; // (it takes its name in this commit: another table had it or none, or a branch's REFRESH brings its base's rows)
    }
    let old = old.filter(|o| o.made == new.made); // (a table made again under the name: none of the old one's past)
    if !new.changed || !new.key.is_empty() {
        new.torn = None; // (a branch without data, or a give-out: nothing of it is torn)
    }
    if new.torn == Some(0) || (old.is_none() && new.torn.is_some()) {
        new.torn = old.and_then(|o| o.torn).filter(|t| *t > 0).or(Some(c)); // (torn since the commit that first tore it, or this one)
    }
    // (whole again: torn before, and not now. Its torn versions' stamps move to this commit, below)
    let whole = old.and_then(|o| o.torn).filter(|_| new.torn.is_none());
    let now = new.moments.pop_if(|(m, _)| *m == 0).map_or(now, |(_, ms)| ms); // (the write's own time for its version: `dated`)
    new.at = c;
    let mut from = old.map_or(0, |o| o.stamped); // (the first version told: `TableMeta::stamped`)
    let mut changed = from == 0;
    if from == 0 {
        from = c; // (its versions are told from here on: its files till now since 1)
    }
    let held: HashMap<&str, &DataFile> = old.map(|o| o.files.iter().map(|f| (f.path.as_str(), f)).collect()).unwrap_or_default();
    let since = |f: &DataFile| f.since.max(1);
    let mut took = false; // (rows out: deleted by position, or a file let go)
    for f in new.files.iter_mut() {
        // (the deletes it had before this write: its old entry's, or what `manifest::unseal` marked as it came back)
        let before = match held.get(f.path.as_str()) {
            Some(h) => {
                (f.since, f.deletes_added) = (since(*h), h.deletes_added.clone());
                Some((h.deletes.len(), h.deleted))
            }
            None if f.since == 0 => {
                (f.since, changed) = (c, true);
                f.deletes_added.clear(); // (its deletes came with it)
                None
            }
            None => f.deletes_added.pop_if(|(at, ..)| *at == 0).map(|(_, n, d)| (n as usize, d)), // (back from a manifest, or carried: a clone's)
        };
        match before {
            Some((n, d)) if f.deletes.len() > n => {
                f.deletes_added.push((c, n as u32, d));
                (changed, took) = (true, true);
            }
            Some((n, _)) if f.deletes.len() < n => from = c, // (deletes taken off a file it keeps: told from here)
            _ => {}
        }
    }
    changed |= old.is_some_and(|o| o.list() != new.list()); // (its columns changed: a version of its own, as Delta's metadata commit)
    let was: HashSet<&str> = old.map(|o| o.garbage.iter().map(|(p, _)| p.as_str()).collect()).unwrap_or_default();
    let newly: HashSet<String> = new.garbage.iter().filter(|(p, _)| !was.contains(p.as_str())).map(|(p, _)| p.clone()).collect();
    let mut let_go = false;
    for r in new.replaced.iter_mut().filter(|r| r.gone == 0 && newly.contains(&r.path)) {
        r.since = held.get(r.path.as_str()).map_or(match r.since { 0 => c, s => s }, |h| since(*h)); // (0: put in and taken out in this one)
        (r.gone, changed, let_go) = (c, true, true);
    }
    let recorded: HashSet<&str> = new.replaced.iter().map(|r| r.path.as_str()).collect();
    let mut kept = vec![];
    for p in newly.iter().filter(|p| !recorded.contains(p.as_str())) {
        match held.get(p.as_str()) {
            Some(f) => kept.push(DataFile { since: since(*f), gone: c, ..listed(*f) }),
            None if !kept_elsewhere(old, p) => from = c, // (a data file let go whose record isn't here, a sealed one's: told from here)
            None => {}
        }
    }
    changed |= !kept.is_empty();
    let_go |= !kept.is_empty();
    new.replaced.extend(kept);
    // (records let go with their files, `tier::expire`: a version before the last of them can't be told whole)
    if let Some(o) = old {
        let recorded: HashSet<&str> = new.replaced.iter().map(|r| r.path.as_str()).collect();
        from = o.replaced.iter().filter(|r| r.gone > 0 && !recorded.contains(r.path.as_str())).map(|r| r.gone).fold(from, u64::max);
    }
    // (how: files in, or let go, with the commit that put rows in its files and its purges as they were and no row
    // deleted, only rewrote them; else a file let go took its rows out)
    let mut rewound = false;
    if let Some(t) = whole {
        // (a version torn since `t` was told to nobody: what it changed counts as changed by `c`, the first whole version after
        // it. A sealed file keeps its number: manifests are written once)
        let at = |x: &mut u64| if *x >= t { *x = c };
        for f in new.files.iter_mut().chain(new.replaced.iter_mut()) {
            at(&mut f.since);
            at(&mut f.gone);
            for (when, ..) in f.deletes_added.iter_mut() {
                at(when);
            }
        }
        if from >= t {
            from = c;
        }
        (changed, rewound) = (true, true);
        took |= new.replaced.iter().any(|r| r.gone == c && r.since < c); // (a file the last whole version held, let go: its rows came out)
    }
    let added = new.files.iter().chain(&new.replaced).any(|f| f.since == c);
    let moved = !rewound && !took && (added || let_go) && old.is_some_and(|o| o.rows_at == new.rows_at && o.purged() == new.purged());
    took |= let_go && !moved;
    changed |= new.named.iter().any(|n| n.c == 0); // (an engine's commit names a version, `name`)
    new.stamped = from;
    new.moments.retain(|(m, _)| *m >= from);
    if let Some(t) = whole {
        // (the torn versions' times are the table's own to show until now, `table_metrics`; no other engine was told of one)
        new.moments.retain(|(m, _)| *m < t);
        new.logged.retain(|(m, _)| *m < t);
    }
    let noted = note(new, changed || from == c, c, n, now);
    if changed {
        new.moved.retain(|m| *m != c);
        new.took.retain(|m| *m != c);
        new.moved.extend(moved.then_some(c));
        new.took.extend(took.then_some(c));
    }
    for n in new.named.iter_mut().filter(|n| n.c == 0) {
        n.c = c;
    }
    let told: HashSet<u64> = new.moments.iter().map(|(m, _)| *m).collect();
    new.moved.retain(|m| told.contains(m));
    new.took.retain(|m| told.contains(m));
    new.named.retain(|n| told.contains(&n.c));
    new.logged.retain(|(m, _)| told.contains(m));
    if !told_all {
        (new.moved, new.took, new.named, new.logged) = Default::default(); // (below `format::TOLD`: none, as a node from before keeps them)
    }
    noted
}

/// Keep commit `c`'s time and place in the log (`n`) when it changed the files, as one of the newest `MOMENTS`; whether
/// it did.
fn note(new: &mut TableMeta, changed: bool, c: u64, n: u64, now: u64) -> bool {
    if changed {
        new.moments.retain(|(m, _)| *m < c);
        new.moments.push((c, now));
        new.logged.retain(|(m, _)| *m < c);
        new.logged.push((c, n));
        let over = new.moments.len().saturating_sub(MOMENTS);
        new.moments.drain(..over);
    }
    changed
}

/// A let-go file's record as `replaced` keeps it: what a version's listing and reads need, not its ranges or sketches.
fn listed(f: &DataFile) -> DataFile {
    DataFile { stats: Default::default(), sizes: Default::default(), bounds: Default::default(), sketch: Default::default(), nulls: None, ..f.clone() }
}

/// Is garbage path `p` none of the table's data files: a manifest or its list (`manifest.rs`), one of its history files
/// (`TableMeta::versions`), or a published copy's metadata?
fn kept_elsewhere(old: Option<&TableMeta>, p: &str) -> bool {
    p.contains("/_manifests/") || p.contains("/metadata/") || p.contains("/_delta_log/") || old.is_some_and(|o| o.versions.iter().any(|f| f.path == p))
}

/// Was file `f`, one its table holds now (inline or sealed), in it at commit `c`?
pub fn held_at(f: &DataFile, c: u64) -> bool { f.since <= c && (f.gone == 0 || c < f.gone) }

/// File `f` as it was at commit `c`: without the deletes added to it after (`DataFile::deletes_added`).
pub fn as_of(f: &DataFile, c: u64) -> Cow<'_, DataFile> {
    match f.deletes_added.iter().any(|(at, ..)| *at > c) {
        false => Cow::Borrowed(f),
        true => Cow::Owned(rewound(f.clone(), c)),
    }
}

/// `as_of` of a file owned: a sealed one, read from its manifest.
pub fn rewound(mut f: DataFile, c: u64) -> DataFile {
    if let Some(&(_, n, deleted)) = f.deletes_added.iter().find(|(at, ..)| *at > c) {
        f.deletes.truncate(n as usize);
        f.deleted = deleted;
        f.deletes_added.retain(|(at, ..)| *at <= c);
    }
    f
}

/// Table `m`'s versions told from commit `c` on, when that is later than they were: a version before can't be told whole,
/// the records of files it held let go (`tier::expire`, with the files; `stamp` does the same at the table's next commit).
pub fn told_from(m: &mut TableMeta, c: u64) {
    if m.stamped > 0 && c > m.stamped {
        m.stamped = c;
        m.moments.retain(|(x, _)| *x >= c);
        m.logged.retain(|(x, _)| *x >= c);
    }
}

/// Version `c`'s place in the log, the version of ours its rows are as of (`TableMeta::logged`), where its stamp says it.
pub fn logged_at(m: &TableMeta, c: u64) -> Option<u64> { m.logged.iter().find(|(x, _)| *x == c).map(|(_, n)| *n) }

/// Table `m`'s newest version told: the last commit that changed its files or columns (None: its record isn't stamped yet).
pub fn newest(m: &TableMeta) -> Option<u64> { (m.stamped > 0).then(|| m.moments.last().map_or(m.at, |(c, _)| *c)) }

/// The files of table `m`'s record that were in it at commit `c`, each as it was then (`as_of`): inline ones and let-go
/// ones (`replaced`; one let go before the lake stamped isn't, it went before `stamped`). Its sealed files are its
/// manifests' (`manifest::files`), each taken by `held_at` and `as_of`. None: a version before the record's versions are
/// told from (`TableMeta::stamped`).
pub fn files_at(m: &TableMeta, c: u64) -> Option<impl Iterator<Item = Cow<'_, DataFile>>> {
    let told = m.stamped > 0 && m.stamped <= c;
    let live = m.files.iter().filter(move |f| held_at(f, c));
    told.then(|| live.chain(m.replaced.iter().filter(move |f| f.gone > 0 && held_at(f, c))).map(move |f| as_of(f, c)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str) -> DataFile { DataFile { path: path.into(), rows: 1, bytes: 10, ..Default::default() } }

    fn paths_at(m: &TableMeta, c: u64) -> Vec<String> {
        let mut v: Vec<String> = files_at(m, c).expect("told").map(|f| f.path.clone()).collect();
        v.sort();
        v
    }

    /// Whose a name's rows are (`TableMeta::whose`): the table's as long as it has the name, whatever is written to it, and another's
    /// once another took the name, or its rows (a branch's REFRESH), though the first gets it back at the same place in the log.
    #[test]
    fn a_name_taken_again_is_told_from_the_same_name_kept() {
        let table = |marks: &str| {
            let mut m = TableMeta::default();
            (m.marks, m.made) = (Some(marks.into()), Some((1, 1)));
            m
        };
        let (mut a, mut b) = (table("a"), table("b"));
        stamp(None, &mut a, 2, 2, 0, true);
        assert_eq!(a.whose().as_deref(), Some("a"), "made with its name");
        let taken = |c: u64, new: &TableMeta, old: Option<&TableMeta>| {
            let mut m = new.clone();
            m.takes_name(7);
            stamp(old, &mut m, c, 7, 0, true);
            m
        };
        let first = a.clone();
        (a, b) = (taken(8, &a, Some(&b)), taken(8, &b, Some(&a)));
        (a, b) = (taken(9, &a, Some(&b)), taken(9, &b, Some(&a)));
        assert!(a.marks == first.marks && a.whose().as_deref() == Some("a@9") && b.whose().as_deref() == Some("b@9"), "{:?} {:?}", a.whose(), b.whose());
        let mut written = a.clone();
        written.tiered = 12;
        stamp(Some(&a), &mut written, 13, 12, 0, true);
        assert_eq!(written.whose(), a.whose(), "a fold leaves it its name");
        let mut again = written.clone();
        again.takes_name(14);
        stamp(Some(&written), &mut again, 15, 14, 0, true);
        assert_eq!(again.whose().as_deref(), Some("a@15"), "a REFRESH");
        again.marks = None;
        assert_eq!(again.whose(), None, "made before 12-01");
    }

    /// A table whose changes are torn (`TableMeta::torn`) until a purge: the whole version W stays told, the torn versions
    /// until the purge that makes the files whole again, which tells a version of its own in their place, at which the table's
    /// rows are its own (`since` P), and which took rows out (`operation` overwrite).
    #[test]
    fn a_torn_table_tells_its_whole_version_and_its_purge_tells_its_own() {
        let mut m = TableMeta::default();
        m.changed = true;
        let moments = |m: &TableMeta| m.moments.iter().map(|(c, _)| *c).collect::<Vec<u64>>();
        let write = |m: &mut TableMeta, c: u64, edit: &dyn Fn(&mut TableMeta)| {
            let old = m.clone();
            edit(m);
            stamp(Some(&old), m, c, c, c * 1000, true);
        };
        write(&mut m, 5, &|m: &mut TableMeta| m.files.push(file("w"))); // W: whole
        write(&mut m, 6, &|m: &mut TableMeta| {
            m.torn.get_or_insert(0); // (an update's old row in w, its new one in t1: `tier::tier_table`)
            m.files.push(file("t1"));
        });
        assert_eq!(m.torn, Some(6), "torn from the commit that first tore it");
        assert_eq!(moments(&m), [5, 6]);
        write(&mut m, 7, &|m: &mut TableMeta| { // (w and t1 merged into one file, still torn)
            let gone: Vec<DataFile> = m.files.drain(..).collect();
            m.discard(&gone);
            m.files.push(file("merged"));
        });
        assert_eq!(m.torn, Some(6));
        assert_eq!(moments(&m), [5, 6, 7], "each write shown while the table is torn");
        write(&mut m, 8, &|m: &mut TableMeta| { // (the purge: position deletes on the merged file, whole again)
            m.torn = None;
            dated(m, 7_000); // (as of the change it takes in)
            m.files[0].deletes.push(crate::scan::Delete::Positions { path: "d".into(), file: "merged".into(), rows: 1, bytes: 1 });
        });
        assert_eq!(m.torn, None);
        assert_eq!(m.moments, [(5, 5_000), (8, 7_000)], "W and P, which is as of T2");
        assert_eq!(paths_at(&m, 5), ["w"], "W's files as they were");
        assert!(m.files.iter().all(|f| f.since == 8), "everything from P on is P's own");
        assert_eq!(operation(&m, 8, true), "overwrite", "P took rows out and put some in");
    }

    /// A purge that hits no file of a torn table still tells a version: the table is whole again.
    #[test]
    fn a_purge_that_hit_nothing_is_still_a_moment() {
        let mut m = TableMeta::default();
        m.changed = true;
        let old = m.clone();
        m.files.push(file("w"));
        stamp(Some(&old), &mut m, 5, 5, 5_000, true);
        let old = m.clone();
        m.torn.get_or_insert(0);
        m.files.push(file("t"));
        stamp(Some(&old), &mut m, 6, 6, 6_000, true);
        let old = m.clone();
        m.torn = None; // (nothing waited: the purge took no row out)
        stamp(Some(&old), &mut m, 7, 7, 7_000, true);
        assert_eq!(m.moments.iter().map(|(c, _)| *c).collect::<Vec<u64>>(), [5, 7]);
    }

    /// A torn mark on an entry with nothing changed is dropped: a branch without data has no torn files.
    #[test]
    fn a_torn_mark_on_an_unchanged_entry_is_dropped() {
        let mut m = TableMeta::default();
        (m.changed, m.torn) = (false, Some(0));
        stamp(None, &mut m, 5, 5, 5_000, true);
        assert_eq!(m.torn, None);
    }

    /// Each commit's files are told later from the newest record alone: put in, compacted, put in and taken out in one
    /// write, and a file put there before the lake stamped (since 1).
    #[test]
    fn a_version_is_the_files_its_commit_left() {
        let mut m = TableMeta::default();
        m.files = vec![file("old")]; // (written before the lake stamped)
        let mut seen: Vec<(u64, Vec<String>)> = vec![];
        let mut write = |m: &mut TableMeta, c: u64, edit: &dyn Fn(&mut TableMeta)| {
            let old = m.clone();
            edit(m);
            stamp(Some(&old), m, c, c, c * 1000, true);
            let mut now: Vec<String> = m.files.iter().map(|f| f.path.clone()).collect();
            now.sort();
            seen.push((c, now));
        };
        write(&mut m, 5, &|m: &mut TableMeta| m.files.push(file("a")));
        write(&mut m, 6, &|m: &mut TableMeta| m.files.push(file("b")));
        write(&mut m, 8, &|m: &mut TableMeta| {
            let gone: Vec<DataFile> = m.files.drain(1..).collect();
            m.discard(&gone); // (a and b compacted into c)
            m.files.push(file("c"));
        });
        write(&mut m, 9, &|m: &mut TableMeta| {
            m.files.push(file("d"));
            let (p, now) = ("old".to_string(), 1);
            m.files.retain(|f| f.path != p); // (let go without `discard`: its record kept by the stamp)
            m.garbage.push((p, now));
        });
        write(&mut m, 10, &|m: &mut TableMeta| { m.properties.insert("k".into(), "v".into()); }); // (no file changed)
        assert_eq!((m.stamped, m.at), (5, 10));
        for (c, files) in &seen {
            assert_eq!(&paths_at(&m, *c), files, "as of {c}");
        }
        assert_eq!(paths_at(&m, 7), paths_at(&m, 6), "between commits: the one before");
        assert!(files_at(&m, 4).is_none(), "before it was told");
        assert_eq!(paths_at(&m, 12), paths_at(&m, 10), "after its last write: as that left it");
        assert_eq!(m.moments.iter().map(|(c, _)| *c).collect::<Vec<_>>(), vec![5, 6, 8, 9], "the commits that changed its files");
        let old = m.replaced.iter().find(|f| f.path == "old").unwrap();
        assert_eq!((old.since, old.gone, old.stats.is_empty()), (1, 9, true));
        // (rows of c deleted by position: c keeps its path, and a version before reads it without them)
        let before = m.clone();
        let c = m.files.iter_mut().find(|f| f.path == "c").unwrap();
        c.deletes.push(crate::scan::Delete::Positions { path: "c-deletes".into(), file: "c".into(), rows: 5, bytes: 10 });
        c.deleted = 5;
        stamp(Some(&before), &mut m, 11, 11, 11_000, true);
        let c_at = |v: u64| files_at(&m, v).unwrap().find(|f| f.path == "c").map(|f| (f.deletes.len(), f.deleted));
        assert_eq!((c_at(10), c_at(11)), (Some((0, 0)), Some((1, 5))), "as it was then");
        // (the files compacted at 8 deleted, their records with them: `tier::expire`)
        let before = m.clone();
        m.garbage.retain(|(p, _)| p == "old");
        m.replaced.retain(|f| f.path == "old");
        let mut expired = m.clone(); // (as `tier::expire` leaves it, before the table's next commit)
        told_from(&mut expired, 8);
        assert!(expired.stamped == 8 && files_at(&expired, 7).is_none() && expired.moments.iter().all(|(c, _)| *c >= 8), "told from 8 at once");
        stamp(Some(&before), &mut m, 12, 12, 12_000, true);
        assert_eq!(m.stamped, 8, "told from the last let-go record's commit on");
        assert!(files_at(&m, 7).is_none());
        assert_eq!(paths_at(&m, 8), ["c", "old"]);
        assert_eq!(m.moments.iter().map(|(c, _)| *c).collect::<Vec<_>>(), vec![8, 9, 11]);
        assert_eq!(newest(&m), Some(11));
        // (a column added: a version of its own, its files the same)
        let before = m.clone();
        m.add_column("n", "Int64", None, None);
        stamp(Some(&before), &mut m, 13, 13, 13_000, true);
        assert_eq!((newest(&m), m.at), (Some(13), 13));
        assert_eq!(paths_at(&m, 13), paths_at(&m, 11));
    }

    /// A file back from a manifest (`manifest::unseal`) whose write adds deletes to it: they are told from that write, as a
    /// kept file's are; one that adds none keeps no mark.
    #[test]
    fn a_file_back_from_a_manifest_tells_the_deletes_its_write_adds() {
        let mut m = TableMeta::default();
        m.files = vec![file("a")];
        let old = m.clone();
        stamp(Some(&old), &mut m, 3, 3, 0, true);
        let old = m.clone();
        let back = |deletes: usize| DataFile {
            since: 2,
            deletes: (0..deletes).map(|i| crate::scan::Delete::Positions { path: format!("d{i}"), file: "s".into(), rows: 1, bytes: 1 }).collect(),
            deleted: deletes as u64,
            deletes_added: vec![(0, 1, 1)], // (it had one as it came back)
            ..file("s")
        };
        m.files.extend([back(2), DataFile { path: "t".into(), ..back(1) }]);
        stamp(Some(&old), &mut m, 4, 4, 0, true);
        assert_eq!((m.files[1].deletes_added.clone(), m.files[2].deletes_added.clone()), (vec![(4, 1, 1)], vec![]));
        assert_eq!(as_of(&m.files[1], 3).deletes.len(), 1, "before 4: the one it had");
    }

    /// Each version says how it changed the table (`TableMeta::moved`, `took`: `operation`), and one another engine's
    /// commit made keeps that engine's id for it (`name`, `id_of`) for as long as the version is told.
    #[test]
    fn a_version_says_how_it_changed_and_whose_it_is() {
        let mut m = TableMeta::default();
        m.files = vec![file("a")];
        let summary: serde_json::Map<String, serde_json::Value> = [("pondra.job".to_string(), "j1".into())].into_iter().collect();
        name(&mut m, 7, &summary);
        assert!(m.named.is_empty(), "unstamped: no version of it told");
        let write = |m: &mut TableMeta, c: u64, edit: &dyn Fn(&mut TableMeta)| {
            let old = m.clone();
            edit(m);
            stamp(Some(&old), m, c, c, c, true);
        };
        let all = |m: &mut TableMeta| m.files.drain(..).collect::<Vec<_>>();
        write(&mut m, 3, &|_| {});
        write(&mut m, 4, &|m| (m.files.push(file("b")), m.rows_at = 4).1);
        write(&mut m, 5, &|m| {
            let gone = all(m);
            m.discard(&gone); // (compacted: its rows as they were)
            m.files.push(file("ab"));
        });
        write(&mut m, 6, &|m| {
            let gone = all(m);
            m.discard(&gone); // (rewritten without some rows, a copy-on-write delete with rows in)
            (m.files.push(file("ab2")), m.rows_at = 6);
        });
        write(&mut m, 7, &|m| {
            m.files[0].deletes.push(crate::scan::Delete::Positions { path: "d".into(), file: "ab2".into(), rows: 1, bytes: 1 });
            m.files[0].deleted = 1;
        });
        write(&mut m, 8, &|m| {
            (m.files.push(file("e")), m.rows_at = 8);
            name(m, 42, &summary);
        });
        let ops: Vec<&str> = [4, 5, 6, 7, 8].iter().map(|c| operation(&m, *c, m.files.iter().chain(&m.replaced).any(|f| f.since == *c))).collect();
        assert_eq!(ops, ["append", "replace", "overwrite", "delete", "append"]);
        assert_eq!((id_of(&m.named, 8), id_of(&m.named, 7)), (42, 7));
        assert_eq!(m.named, vec![Name { c: 8, id: 42, summary: summary.clone() }]);
        for c in 9..9 + MOMENTS as u64 {
            write(&mut m, c, &|m| (m.files.push(file(&format!("f{c}"))), m.rows_at = c).1);
        }
        assert!(m.named.is_empty() && m.moved.is_empty() && m.took.is_empty(), "gone with their versions");
        // (below `format::TOLD` none of it is kept, as a node from before drops it: the versions are told still, each an
        // append or an overwrite numbered by its commit; 12-07 audit M3)
        let old = m.clone();
        let gone = m.files.drain(..).collect::<Vec<_>>();
        m.discard(&gone);
        m.files.push(file("all"));
        name(&mut m, 43, &summary);
        stamp(Some(&old), &mut m, 200, 200, 200, false);
        assert!(m.moved.is_empty() && m.took.is_empty() && m.named.is_empty() && m.logged.is_empty(), "none below TOLD");
        assert_eq!((m.moments.last().map(|(c, _)| *c), id_of(&m.named, 200), operation(&m, 200, true)), (Some(200), 200, "append"));
    }

    /// A table made again under its name starts its versions over; a sealed file let go without its record cuts them.
    #[test]
    fn versions_start_over_where_they_cant_be_told() {
        let mut m = TableMeta::default();
        (m.files, m.made) = (vec![file("a")], Some((1, 1)));
        let old = m.clone();
        stamp(Some(&old), &mut m, 4, 4, 0, true);
        let old = m.clone();
        m.files.push(file("b"));
        stamp(Some(&old), &mut m, 6, 6, 0, true);
        assert_eq!((m.stamped, m.files[1].since), (4, 6));
        let old = m.clone();
        m.garbage.push(("data/t/sealed-1.parquet".into(), 0)); // (a sealed file let go, its record not here)
        m.garbage.push(("data/t/_manifests/x.json.zst".into(), 0)); // (a manifest: not a file of the table's)
        stamp(Some(&old), &mut m, 7, 7, 0, true);
        assert_eq!((m.stamped, m.moments.len()), (7, 1), "told from 7 on");
        let old = m.clone();
        let mut again = TableMeta::default();
        (again.files, again.made) = (vec![file("x")], Some((9, 9)));
        stamp(Some(&old), &mut again, 9, 9, 0, true);
        assert_eq!((again.stamped, again.files[0].since), (9, 9));
    }

    /// What the stamps cost a table's entry (L1's ask): a 128-file entry's bytes and parse without them and with them (each
    /// file's commit, the entry's, its 100 moments, and none or 64 let-go records), and the stamping step at a write (the
    /// new entry parsed, stamped and written again). A measure, not a check:
    /// `cargo test --release --lib stamps_cost -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn stamps_cost() {
        let stats: crate::data_file::Stats = (0..8).map(|i| (format!("column_{i}"), ("1000".to_string(), "99999".to_string()))).collect();
        let f = |i: usize| DataFile { path: format!("data/orders/data/{i:032x}.parquet"), rows: 100_000, bytes: 8 << 20, ord: i as u64, stats: stats.clone(), sys: true, ..Default::default() };
        let best = |rounds: u32, f: &mut dyn FnMut()| {
            (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    (0..rounds).for_each(|_| f());
                    t.elapsed().as_nanos() as f64 / rounds as f64 / 1000.0
                })
                .fold(f64::MAX, f64::min)
        };
        let mut plain = TableMeta::default();
        plain.files = (0..128).map(f).collect();
        let mut stamped = plain.clone();
        stamp(None, &mut stamped, 100_000, 100_000, 0, true);
        stamped.moments = (0..MOMENTS as u64).map(|i| (99_901 + i, 1_765_000_000_000 + i)).collect();
        let mut gone = stamped.clone();
        gone.replaced = (128..192).map(|i| DataFile { since: 99_000, gone: 100_000, ..listed(&f(i)) }).collect();
        for (what, m) in [("without stamps", &plain), ("with stamps", &stamped), ("with stamps and 64 let-go records", &gone)] {
            let raw = serde_json::to_vec(m).unwrap();
            let parse = best(2000, &mut || _ = std::hint::black_box(serde_json::from_slice::<TableMeta>(&raw).unwrap().files.len()));
            println!("{what}: {} bytes, {parse:.1} µs a parse, best of 5", raw.len());
        }
        let old = stamped.clone();
        let mut next = stamped.clone();
        next.files.push(f(500));
        let next = serde_json::to_vec(&next).unwrap();
        let step = best(2000, &mut || {
            let mut n: TableMeta = serde_json::from_slice(&next).unwrap();
            stamp(Some(&old), &mut n, 100_001, 100_001, 0, true);
            std::hint::black_box(serde_json::to_vec(&n).unwrap().len());
        });
        println!("the stamping step at a write of it: {step:.1} µs (parse, stamp, write again), best of 5");
    }
}
