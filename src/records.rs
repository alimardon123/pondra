//! The catalog's record scheme (designs/redesign/redesign.md §4): which prefix each record of the catalog is kept under,
//! and whose it is.
//!
//! A kind of object's records are under its kind's prefix (`kinds::Kind::prefix`: `t/` for a table). Every other
//! record's prefix is registered by the module that owns it, in the registry's `Prefixes` section, beside the code that
//! writes it (`store::PREFIXES`, `branch::PREFIXES`, …), and no other list names them. The registry refuses, when it is
//! built, a prefix that starts another (`s/` and `sq/` don't overlap: the slash ends a prefix), so two owners never read
//! each other's records. An installed extension's records are under `ex/<extension>/` (`of_extension`), where they can't
//! meet the core's. `pondra.prefixes` lists them all, the kinds' included.
use crate::registry::{Registry, Section};

/// A prefix of the catalog's keys and what is kept under it. One that ends in `/` is a prefix (`s/` holds `s/000…1`);
/// one that doesn't is a single key (`c`, the commit number).
#[derive(Clone, Copy, Debug)]
pub struct Prefix {
    pub prefix: &'static str,
    /// The module that writes it.
    pub owner: &'static str,
    /// One line: what is kept there.
    pub holds: &'static str,
}

/// The lake's own keys: sessions' signing key, and the nodes' key (`users::KEYS`, whose they are). The catalog reads the
/// name: a commit of them alone is quiet (`store::quiet`), and a backup keeps its own (`frozen::may_write`).
pub const LAKE_KEYS: &str = "z/auth";

/// The node's own records, which its writer appends (`history::writer`) and no remembered answer reads: the statements'
/// history and the audit log (`history::TABLE`, `audit::TABLE`, whose they are), and the monitors' sweep's rows. The catalog reads their names: a commit
/// only to them is quiet (`store::quiet`).
pub const HISTORY: &str = "pondra$history";
pub const AUDIT: &str = "pondra$audit";
/// The monitors' sweep's (`monitors::TABLE`): each hour, each changed table's newest version, as `pondra.table_metrics` tells it.
pub const MONITORS: &str = "pondra$monitors";

/// Where an installed extension's records go: `ex/<extension>/…`.
pub const EXTENSIONS: &str = "ex/";

/// The prefix an installed extension keeps its records under.
#[cfg_attr(not(test), allow(dead_code))] // (step 15's installed extensions take it)
pub fn of_extension(name: &str) -> String {
    format!("{EXTENSIONS}{name}/")
}

/// One kind's records (or one owner's prefix of them), with the type each holds: the one way to their keys, to read
/// one or all of them, and to write one (step 5 piece 2). `prefix` ends in `/`.
pub struct Of<T> {
    pub prefix: &'static str,
    _t: std::marker::PhantomData<fn() -> T>, // (no #[derive]: it would bound T)
}

impl<T> Of<T> {
    pub const fn new(prefix: &'static str) -> Self {
        assert!(!prefix.is_empty() && prefix.as_bytes()[prefix.len() - 1] == b'/');
        Of { prefix, _t: std::marker::PhantomData }
    }

    /// The key of the record `name`: the prefix and the name.
    pub fn key(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }

    /// `key` less the prefix: the record's name, or None for a key under another prefix.
    #[cfg_attr(not(test), allow(dead_code))] // (2b's call sites take it)
    pub fn name_of<'a>(&self, key: &'a str) -> Option<&'a str> {
        key.strip_prefix(self.prefix)
    }
}

impl<T: serde::de::DeserializeOwned> Of<T> {
    /// The record `name`, or None when there is none.
    #[cfg_attr(not(test), allow(dead_code))] // (2b's call sites take it)
    pub async fn get(&self, cat: &crate::store::Catalog, name: &str) -> anyhow::Result<Option<T>> {
        cat.get(&self.key(name)).await
    }

    /// Every record, in key order, as `(name, value)`: each key's NAME (the prefix stripped), where `cat.scan` returns keys.
    #[cfg_attr(not(test), allow(dead_code))] // (2b's call sites take it)
    pub async fn all(&self, cat: &crate::store::Catalog) -> anyhow::Result<Vec<(String, T)>> {
        let rows = cat.scan::<T>(self.prefix, &end(self.prefix)).await?;
        Ok(rows.into_iter().map(|(k, v)| (self.name_of(&k).expect("a scan's keys are under its prefix").to_string(), v)).collect())
    }
}

impl<T: serde::Serialize> Of<T> {
    /// The record `name` as a write takes it: its key and its value (`store::json`), for `Catalog::commit`.
    #[cfg_attr(not(test), allow(dead_code))] // (2b's call sites take it)
    pub fn put(&self, name: &str, v: &T) -> (String, Vec<u8>) {
        (self.key(name), crate::store::json(v))
    }
}

/// The first key past every key under `prefix` (`"t/"` → `"t0"`): a scan's end.
pub fn end(prefix: &str) -> String {
    format!("{}0", prefix.strip_suffix('/').expect("a prefix ends in /"))
}

/// This module's own: the namespace it gives installed extensions.
pub const PREFIXES: &[Prefix] = &[Prefix { prefix: EXTENSIONS, owner: "records", holds: "installed extensions' records, each under ex/<extension>/" }];

/// The registry's section of prefixes that aren't a kind's. A kind's prefix is its own kind's (`kinds::Kinds`).
#[derive(Default)]
pub struct Prefixes(Vec<Prefix>);

impl Section for Prefixes {
    const NAME: &'static str = "prefixes";

    /// No prefix may start another, a kind's included: a key would be two owners' (kinds of one family share theirs).
    fn check(&self, r: &Registry) -> Result<(), String> {
        let all = all_of(r);
        for (i, a) in all.iter().enumerate() {
            if a.prefix.is_empty() {
                return Err(format!("{} registers an empty prefix", a.owner));
            }
            for b in &all[..i] {
                if covers(a.prefix, b.prefix) || covers(b.prefix, a.prefix) {
                    return Err(format!("{}'s prefix {:?} overlaps {}'s {:?}: a key under one would be under both", a.owner, a.prefix, b.owner, b.prefix));
                }
            }
        }
        Ok(())
    }
}

impl Prefixes {
    /// A module's prefixes. One that overlaps another's is refused once every extension has added its own (`check`).
    pub fn add(&mut self, prefixes: &[Prefix]) {
        self.0.extend_from_slice(prefixes);
    }
}

/// The registry's section of the prefixes whose records say who may do what: a commit that writes under one moves the
/// catalog's rights version (`store::Catalog::rights_version`). Each owner marks its own as it registers them (the user
/// and role kinds' `u/` and the identity providers' `ip/`: `kinds::RIGHTS`; the lake's keys: `users::RIGHTS`), and
/// the catalog reads the marks, so no list of them is kept anywhere else.
#[derive(Default)]
pub struct Rights(Vec<&'static str>);

impl Section for Rights {
    const NAME: &'static str = "rights";

    /// A mark is of a prefix a kind or a module registers: one nobody registers would cover no record its owner writes.
    fn check(&self, r: &Registry) -> Result<(), String> {
        let all = all_of(r);
        match self.0.iter().find(|m| !all.iter().any(|p| p.prefix == **m)) {
            Some(m) => Err(format!("{m:?} is marked as saying who may do what, but no kind or module registers it")),
            None => Ok(()),
        }
    }
}

impl Rights {
    /// A module's prefixes whose records say who may do what (each one it, or its kinds, registers).
    pub fn add(&mut self, prefixes: &[&'static str]) {
        self.0.extend_from_slice(prefixes);
    }

    /// Does a commit that writes `key` change who may do what?
    pub fn moves(&self, key: &str) -> bool {
        self.0.iter().any(|p| covers(p, key))
    }
}

/// A prefix as listed: a kind's names its kinds together (a family shares one prefix).
pub struct Listed {
    pub prefix: &'static str,
    pub owner: String,
    pub holds: &'static str,
}

/// Every prefix of this registry: the kinds' first, one entry per prefix, then the others in the order they were added.
fn all_of(r: &Registry) -> Vec<Listed> {
    let mut all: Vec<Listed> = Vec::new();
    for k in r.find::<crate::kinds::Kinds>().map(|k| k.0.as_slice()).unwrap_or_default() {
        match all.iter_mut().find(|p| p.prefix == k.prefix) {
            Some(p) => p.owner = format!("{}, {}", p.owner, k.name),
            None => all.push(Listed { prefix: k.prefix, owner: format!("kind {}", k.name), holds: k.about }),
        }
    }
    let others = r.find::<Prefixes>().map(|p| p.0.as_slice()).unwrap_or_default();
    all.extend(others.iter().map(|p| Listed { prefix: p.prefix, owner: p.owner.to_string(), holds: p.holds }));
    all
}

/// Whose `key` is: the owner of the prefix it's under, or None when nobody registered one. (A walk of the registry's
/// prefixes, for a check or a tool: no hot path asks.)
#[cfg_attr(not(test), allow(dead_code))] // (the checks ask it so far)
pub fn owner(key: &str) -> Option<String> {
    all_of(crate::registry::get()).into_iter().find(|p| covers(p.prefix, key)).map(|p| p.owner)
}

/// Whether `key` is kept under `prefix`, or is that single key when it doesn't end in `/`.
fn covers(prefix: &str, key: &str) -> bool {
    match prefix.ends_with('/') {
        true => key.starts_with(prefix),
        false => key == prefix,
    }
}

/// `pondra.prefixes`: one row per prefix, a kind's or a module's.
pub const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::Text;
    &[("prefix", Text), ("owner", Text), ("holds", Text)]
};

pub fn rows(r: &Registry) -> Vec<serde_json::Value> {
    all_of(r).iter().map(|p| serde_json::json!({"prefix": p.prefix, "owner": p.owner, "holds": p.holds})).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{Extension, Registry};

    struct Adds(&'static [Prefix]);
    impl Extension for Adds {
        fn name(&self) -> &'static str {
            "test"
        }
        fn register(&self, r: &mut Registry) {
            r.section_mut::<Prefixes>().add(self.0)
        }
    }

    #[test]
    fn this_builds_prefixes_are_one_owners_each() {
        let r = crate::registry::get();
        assert!(Prefixes::check(r.section::<Prefixes>(), r).is_ok());
        for (key, owner) in [("t/orders", "kind table"), ("q/eu", "kind view, external table"), ("s/00000000000000000001", "store"), ("c", "store"), ("pn/7", "branch"), ("ex/geo/cells", "records"), ("dep/t/q/v", "ddl")] {
            assert_eq!(super::owner(key).as_deref(), Some(owner), "{key}");
        }
        assert_eq!(super::owner("cx"), None, "a single key covers only itself");
        assert_eq!(of_extension("geo"), "ex/geo/");
        assert!(rows(r).iter().any(|row| row["prefix"] == "fd/" && row["owner"] == "feeds"));
    }

    #[test]
    #[should_panic(expected = "overlaps")]
    fn a_prefix_that_starts_another_is_refused_when_the_registry_is_built() {
        Registry::build(&[&crate::kinds::CATALOG, &Adds(&[Prefix { prefix: "t/hidden/", owner: "test", holds: "a table's shadow" }])]);
    }

    #[test]
    #[should_panic(expected = "test's prefix \"c/x\" overlaps test's \"c/\"")]
    fn a_single_key_under_a_prefix_is_refused() {
        Registry::build(&[&Adds(&[Prefix { prefix: "c/", owner: "test", holds: "c's" }, Prefix { prefix: "c/x", owner: "test", holds: "under it" }])]);
    }

    #[test]
    #[should_panic(expected = "test's prefix \"s/\" overlaps store's \"s/\"")]
    fn a_prefix_registered_twice_is_refused() {
        Registry::build(&[&crate::kinds::CATALOG, &Adds(&[Prefix { prefix: "s/", owner: "test", holds: "segments again" }])]);
    }

    #[test]
    fn the_rights_are_marked_by_their_owners() {
        let r = crate::registry::get();
        let mut marked = r.section::<Rights>().0.clone();
        marked.sort();
        assert_eq!(marked, ["ip/", "tg/", "u/", "z/auth", "z/protect", "z/signed"], "users and roles, identity providers, tags (which rules on tagged columns read), the lake's keys, its protection and its signed mark");
        let rights = r.section::<Rights>();
        for (key, moves) in [("u/ann", true), ("ip/acme", true), ("z/auth", true), ("z/signed", true), ("tg/at", true), ("z/protect", true), ("z/authx", false), ("t/orders", false), ("c", false)] {
            assert_eq!(rights.moves(key), moves, "{key}");
        }
    }

    struct Marks(&'static [&'static str]);
    impl Extension for Marks {
        fn name(&self) -> &'static str {
            "test"
        }
        fn register(&self, r: &mut Registry) {
            r.section_mut::<Rights>().add(self.0)
        }
    }

    #[test]
    #[should_panic(expected = "\"zz/\" is marked as saying who may do what, but no kind or module registers it")]
    fn a_mark_nobody_registers_is_refused() {
        Registry::build(&[&crate::kinds::CATALOG, &Marks(&["zz/"])]);
    }

    #[test]
    fn prefixes_apart_by_their_slash_are_two() {
        Registry::build(&[&Adds(&[Prefix { prefix: "s/", owner: "test", holds: "one" }, Prefix { prefix: "sq/", owner: "test", holds: "two" }, Prefix { prefix: "sx", owner: "test", holds: "a key" }])]);
    }

    #[tokio::test]
    async fn a_kinds_records_are_read_and_written_one_way() {
        assert_eq!(end("t/"), "t0");
        assert_eq!(crate::store::TABLES.name_of("t/a.b"), Some("a.b"));
        assert_eq!(crate::store::TABLES.name_of("v/a"), None);
        assert_eq!(crate::kinds::kind("table").unwrap().prefix, crate::store::TABLES.prefix);
        let lake = crate::store::Lake::open(&format!("memory://records-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let (ka, va) = crate::store::TABLES.put("a", &crate::store::TableMeta::default());
        let (kb, vb) = crate::store::TABLES.put("b", &crate::store::TableMeta::default());
        lake.cat.commit(vec![(ka, va), (kb, vb)], &[]).await.expect("a commit in memory");
        assert!(crate::store::TABLES.get(&lake.cat, "a").await.expect("a read").is_some());
        let names: Vec<String> = crate::store::TABLES.all(&lake.cat).await.expect("a scan").into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["a", "b"]);
    }
}
