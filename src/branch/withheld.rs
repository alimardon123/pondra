//! What a branch holds back from its maker (ADR-162, invariant 640). Whoever makes a branch owns it, so a table of the base
//! its maker may not read whole there comes with no rows. Known by a list of what may come (`Reads`), so an answer that is
//! missing, or from a release before this, withholds every table.
use crate::rights::Scope;
use crate::store::{table_key, Lake, TableMeta};
use crate::views::{job_id, kept_table, open_key, View};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The tables of a base that someone reads whole, by the names they had then: every column and every row (`Scope::reads_all`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Reads {
    All, // (a token's, a superuser's, an open lake's: one made since too)
    Only(BTreeSet<String>),
}

impl Default for Reads {
    fn default() -> Reads { Reads::Only(BTreeSet::new()) }
}

impl Reads {
    /// None at all, which is what a missing one says: not written.
    pub fn none(&self) -> bool { matches!(self, Reads::Only(t) if t.is_empty()) }

    fn has(&self, table: &str) -> bool {
        match self {
            Reads::All => true,
            Reads::Only(these) => these.contains(table),
        }
    }

    /// What both read.
    pub fn and(self, other: Reads) -> Reads {
        match (self, other) {
            (Reads::All, r) | (r, Reads::All) => r,
            (Reads::Only(a), Reads::Only(b)) => Reads::Only(a.intersection(&b).cloned().collect()),
        }
    }

    /// The tables of `lake` that `whole` says yes to. (Its hidden ones are their tables': `Rows::owner_of`.)
    async fn of(lake: &Lake, whole: impl Fn(&str) -> bool) -> Result<Reads> {
        let all = lake.cat.scan_raw("t/", "t0").await?;
        Ok(Reads::Only(all.keys().filter_map(|k| k.strip_prefix("t/")).filter(|t| !t.contains('$') && whole(t)).map(String::from).collect()))
    }

    /// What `scope` reads whole of its own database.
    pub(super) async fn here(lake: &Lake, scope: &Scope) -> Result<Reads> {
        match scope.whole() {
            true => Ok(Reads::All),
            false => Reads::of(lake, |t| scope.reads_all(t)).await,
        }
    }

    /// What `scope`, signed in to `lake`, reads whole of the database `from` it clones: this one, or one attached here by the
    /// grants that name it. One that signs in on its own shows nothing to a user of this one (`users::across`). One on another
    /// server: all, since that server says what the token its pin is asked with reads (`pin`).
    pub(super) async fn of_clone(lake: &Lake, from: &str, scope: &Scope) -> Result<Reads> {
        let from = crate::text::database(from);
        if scope.whole() || from == crate::ddl::lake_name(lake) {
            return Reads::here(lake, scope).await;
        }
        let other = lake.attached.read().unwrap().iter().find(|(n, _)| *n == from).map(|(_, l)| l.clone());
        let Some(other) = other else { return Ok(Reads::default()) }; // (`create` refuses it by name)
        if lake.node.reaches.of(&other.url).is_some() {
            return Ok(Reads::All);
        }
        match crate::users::across(lake, &other, &from, scope).await {
            Ok(()) => Reads::of(&other, |t| scope.reads_all_named(&format!("{from}.{t}"))).await,
            Err(_) => Ok(Reads::default()),
        }
    }
}

/// Whose rights a branch's rows are held to, as its pin keeps it: a REFRESH asks them again.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Maker {
    Whole,        // (a token, whoever runs the nodes, an open lake, the node making an agent's branch)
    User(String), // (a user of the base, whose grants are looked up each time)
    Nobody,       // (a user of another database, whom the base doesn't know)
}

impl Maker {
    /// What it reads whole of `lake` now. A user who is gone, or can't be read, reads nothing.
    pub(super) async fn reads(&self, lake: &Lake) -> Result<Reads> {
        match self {
            Maker::Whole => Ok(Reads::All),
            Maker::Nobody => Ok(Reads::default()),
            Maker::User(name) => match crate::users::principal(lake, name).await {
                Ok(p) => Reads::here(lake, &p.scope).await,
                Err(_) => Ok(Reads::default()),
            },
        }
    }
}

/// A base's tables as a branch takes them: which come with their rows, by what its maker reads.
pub(super) struct Rows<'a> {
    reads: &'a Reads,
    parts: BTreeMap<String, String>, // (a table kept for another, by whose it is: a view's `_final`, a whole-table rule's totals)
    bounds: BTreeMap<String, String>, // (a session view's bound, a time out of its rows, by its view)
}

impl<'a> Rows<'a> {
    pub(super) fn of(snap: &BTreeMap<String, bytes::Bytes>, reads: &'a Reads) -> Rows<'a> {
        let (mut parts, mut bounds) = (BTreeMap::new(), BTreeMap::new());
        if *reads == Reads::All {
            return Rows { reads, parts, bounds }; // (nothing is withheld: nothing to look up)
        }
        let totals = |of: &str, rules: &[crate::table_record::Expect], parts: &mut BTreeMap<String, String>| {
            parts.extend(crate::rules::whole::tables_of(rules).iter().filter_map(|k| Some((k.strip_prefix("t/")?.to_string(), of.to_string()))));
        };
        // (one that won't read names no part, and a part nobody names is withheld: `owner_of` finds no table of that name)
        for (k, v) in snap.range("t/".to_string().."t0".to_string()) {
            if let Ok(meta) = serde_json::from_slice::<TableMeta>(v) {
                totals(&k[2..], &meta.expect, &mut parts);
            }
        }
        for (k, v) in snap.range("v/".to_string().."v0".to_string()) {
            if let Ok(view) = serde_json::from_slice::<View>(v) {
                let entry = &k[2..];
                totals(entry, &view.expect, &mut parts);
                parts.extend(kept_table(entry, &view).map(|t| (t, entry.to_string())));
                bounds.insert(open_key(job_id(entry, &view)), entry.to_string());
            }
        }
        Rows { reads, parts, bounds }
    }

    /// The table or view that `name`, a table's name, belongs to: `t` for `t$deleted`, the view for its `_final` and its open
    /// windows (`v$open`), whose rule it is for a rule's totals; its own name for any other.
    fn owner_of<'b>(&'b self, name: &'b str) -> &'b str {
        let whose = |n: &'b str| plain(self.parts.get(n).map_or(n, String::as_str));
        whose(whose(name))
    }

    /// Does the maker not read `name`'s rows whole: its owner's, and its own where it has a name to read it by (`v_final`)?
    pub(super) fn withholds(&self, name: &str) -> bool {
        if *self.reads == Reads::All {
            return false;
        }
        let own = match name.starts_with("pondra$") {
            true => self.parts.contains_key(name),
            false => self.reads.has(plain(name)),
        };
        !own || !self.reads.has(self.owner_of(name))
    }

    /// Is `key` the bound of a session view whose rows are withheld (`views::open_key`), or of one that isn't there?
    pub(super) fn withholds_bound(&self, key: &str) -> bool { *self.reads != Reads::All && self.bounds.get(key).is_none_or(|v| self.withholds(v)) }
}

/// The name before a hidden table's `$` (no name a user gives has one).
fn plain(name: &str) -> &str { name.split_once('$').map_or(name, |(t, _)| t) }

/// `meta` with none of its base's rows, nor anything worked out from them, as of the log's segment `end`.
pub(super) fn emptied(meta: &mut TableMeta, end: u64) {
    (meta.files, meta.versions, meta.sealed, meta.tiered, meta.purges, meta.changed, meta.sketch, meta.rows_at, meta.rows_ms, meta.folded_late) = (vec![], vec![], None, end, vec![], false, Default::default(), 0, 0, 0);
    meta.past_from = (!crate::tier::upsert(meta)).then_some((end, crate::log::now_ms())); // (empty, its past is its own: a keyed one's begins at its first round, `tier::keeps_past`)
}

/// `names`, for a sentence: the first twenty, and how many more.
pub(super) fn said_names(names: &[String]) -> String {
    match names.len() {
        0..=20 => names.join(", "),
        n => format!("{} and {} more", names[..20].join(", "), n - 20),
    }
}

/// What a CLONE says of the tables that came without rows, and of the views among them: `who` may not read them in `from`.
pub(super) fn notice(withheld: &[String], views: &[String], who: &str, from: &str) -> Option<String> {
    let mut said = format!("without rows, as {who} may not read them whole in {from}: {} (GRANT SELECT ON … TO {who})", said_names(withheld));
    if !views.is_empty() {
        said.push_str(&format!("; CREATE OR REPLACE fills {} from the branch's own rows", said_names(views)));
    }
    (!withheld.is_empty()).then_some(said)
}

/// The tables of `snap`, a base's catalog, that `rows` withholds and a user can name, and which of them are materialized views.
pub(super) fn named(snap: &BTreeMap<String, bytes::Bytes>, rows: &Rows, taken: impl Fn(&str) -> bool) -> (Vec<String>, Vec<String>) {
    let all: Vec<String> = snap.range(table_key("")..).map_while(|(k, _)| k.strip_prefix("t/")).filter(|t| !t.contains('$') && taken(t) && rows.withholds(t)).map(String::from).collect();
    let made = |t: &&String| [t.to_string(), crate::once::open(t)].iter().any(|v| snap.contains_key(&crate::views::view_key(v)));
    let views = all.iter().filter(made).cloned().collect();
    (all, views)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn only(names: &[&str]) -> Reads { Reads::Only(names.iter().map(|n| n.to_string()).collect()) }

    #[test]
    fn a_clone_without_the_stamp_withholds_every_table() {
        let old: crate::branch::CloneOf = serde_json::from_str(r#"{"from":"prod"}"#).unwrap();
        assert!(old.reads.none(), "from a node of a release before it");
        let rows = Rows::of(&BTreeMap::new(), &old.reads);
        for t in ["orders", "sales.orders", "sales.orders$deleted", "pondra$rule$1", "pondra$history"] {
            assert!(rows.withholds(t), "{t}");
        }
        let all = crate::branch::CloneOf { reads: Reads::All, ..old };
        let back: crate::branch::CloneOf = serde_json::from_value(serde_json::to_value(&all).unwrap()).unwrap();
        assert_eq!(back.reads, Reads::All);
    }

    #[test]
    fn a_hidden_table_goes_as_the_table_it_belongs_to() {
        let reads = only(&["seen", "v"]);
        let mut rows = Rows::of(&BTreeMap::new(), &reads);
        rows.parts = [("pondra$rule$1", "seen"), ("pondra$rule$2", "pay"), ("pay_final", "pay"), ("v_final", "v"), ("e", "e$open")].map(|(a, b)| (a.to_string(), b.to_string())).into();
        for t in ["seen", "seen$deleted", "seen$new-1", "pondra$rule$1", "v$open"] {
            assert!(!rows.withholds(t), "{t}");
        }
        for t in ["pay", "pay$deleted", "pondra$rule$2", "pondra$rule$3", "pay_final", "pay_final$deleted", "e", "e$open"] {
            assert!(rows.withholds(t), "{t}");
        }
        assert!(rows.withholds("v_final"), "a table with a name of its own is read by its own grant too");
        assert!(rows.withholds("made_since"), "a table made since the list");
    }

    #[test]
    fn two_lists_give_what_both_read() {
        assert_eq!(only(&["a", "b"]).and(only(&["b", "c"])), only(&["b"]));
        assert_eq!(Reads::All.and(only(&["b"])), only(&["b"]));
        assert_eq!(only(&["b"]).and(Reads::All), only(&["b"]));
        assert_eq!(Reads::All.and(Reads::All), Reads::All);
    }

    #[test]
    fn a_pin_keeps_its_maker_and_an_old_one_has_none() {
        let old: crate::branch::Pin = serde_json::from_str(r#"{"lake":"b","ms":1,"at_ms":2}"#).unwrap();
        assert!(old.maker.is_none() && serde_json::to_value(&old).unwrap().get("maker").is_none());
        let made = crate::branch::Pin { maker: Some(Maker::User("ann".into())), ..old };
        let back: crate::branch::Pin = serde_json::from_value(serde_json::to_value(&made).unwrap()).unwrap();
        assert_eq!(back.maker, Some(Maker::User("ann".into())));
    }
}
