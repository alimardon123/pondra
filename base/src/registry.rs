//! The registry (designs/redesign/redesign.md §6): the one place a feature says what it adds.
//!
//! A section is a typed table (`kinds::Kinds`, …), defined by the module that reads it, so this
//! module knows no section and depends on nothing. Every extension, ours built in or one installed,
//! adds its entries through `Extension::register`, and no other list names them. The registry is
//! built once, from the extensions the build has (the root crate's `built_in`, which the linker finds: `get`), and read as a frozen snapshot
//! from then on: a hot path takes one atomic load and no lock.
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::OnceLock;

/// A section of the registry: one kind of entry (kinds of object, statements, functions, settings…).
pub trait Section: Any + Default + Send + Sync {
    /// Its name, for what is said when one is missing.
    const NAME: &'static str;
    /// What is wrong with its entries once every extension has added its own (two that clash, such as two catalog
    /// prefixes where one starts the other), read with the rest of the registry. The build stops on it.
    fn check(&self, _r: &Registry) -> Result<(), String> {
        Ok(())
    }
}

/// A section as the registry keeps it: its type forgotten, its name and check kept.
trait Stored: Any + Send + Sync {
    fn name(&self) -> &'static str;
    fn check(&self, r: &Registry) -> Result<(), String>;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

impl<S: Section> Stored for S {
    fn name(&self) -> &'static str {
        S::NAME
    }
    fn check(&self, r: &Registry) -> Result<(), String> {
        Section::check(self, r)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// A unit of the product that adds entries: a door, a format, a kind of object, a set of functions.
/// Extensions never call each other's code; they meet in the registry and the catalog, and say which
/// others they build on in `requires`, checked when the registry is built.
pub trait Extension: Sync {
    fn name(&self) -> &'static str;
    /// The extensions this one builds on, by name.
    fn requires(&self) -> &'static [&'static str] {
        &[]
    }
    /// Adds its entries, and does nothing else: it reads no setting (a setting is read through the registry being built,
    /// so a read here would wait on itself) and starts nothing.
    fn register(&self, r: &mut Registry);
}

/// An extension compiled into the binary: its name, what it builds on, and what it adds. Each built-in one is a
/// `static` of this beside the code it adds (`kinds::CATALOG`, `engine::ENGINE`, …).
pub struct BuiltIn {
    pub name: &'static str,
    pub requires: &'static [&'static str],
    pub register: fn(&mut Registry),
}

impl Extension for BuiltIn {
    fn name(&self) -> &'static str {
        self.name
    }
    fn requires(&self) -> &'static [&'static str] {
        self.requires
    }
    fn register(&self, r: &mut Registry) {
        (self.register)(r)
    }
}

/// Every section, by its type, and the extensions that filled them.
#[derive(Default)]
pub struct Registry {
    sections: HashMap<TypeId, Box<dyn Stored>>,
    extensions: Vec<&'static str>,
}

impl Registry {
    /// Built from these extensions, in order: each one's `requires` must come before it, two
    /// extensions can't have one name, and each section's entries must pass its `check`.
    pub fn build(extensions: &[&dyn Extension]) -> Registry {
        let mut r = Registry::default();
        for x in extensions {
            assert!(!r.extensions.contains(&x.name()), "two extensions are named {}", x.name());
            for need in x.requires() {
                assert!(r.extensions.contains(need), "extension {} requires {need}, which this build doesn't have before it", x.name());
            }
            x.register(&mut r);
            r.extensions.push(x.name());
        }
        for s in r.sections.values() {
            if let Err(e) = s.check(&r) {
                panic!("the registry's {} section: {e}", s.name());
            }
        }
        r
    }

    /// A section, as its extensions filled it.
    pub fn section<S: Section>(&self) -> &S {
        self.sections
            .get(&TypeId::of::<S>())
            .and_then(|s| s.as_any().downcast_ref())
            .unwrap_or_else(|| panic!("no extension of this build adds to the registry's {} section", S::NAME))
    }

    /// A section, or None when no extension of this build adds to it (a reader that has nothing to do without one).
    pub fn find<S: Section>(&self) -> Option<&S> {
        self.sections.get(&TypeId::of::<S>()).and_then(|s| s.as_any().downcast_ref())
    }

    /// A section to add to, made empty the first time.
    pub fn section_mut<S: Section>(&mut self) -> &mut S {
        self.sections.entry(TypeId::of::<S>()).or_insert_with(|| Box::new(S::default())).as_any_mut().downcast_mut().expect("a section is kept under its own type")
    }

    /// The extensions registered, in the order they were.
    pub fn extensions(&self) -> &[&'static str] {
        &self.extensions
    }
}

/// What this program is built with: its extensions, and whether it is a floor's own unit tests, `cfg(test)` in the crate
/// that gives it (the integration tests link the library as a host does: theirs is false).
pub struct Built {
    pub extensions: &'static [&'static dyn Extension],
    pub unit_tests: bool,
}

/// What this program is built with: the root crate's `built_in` (src/lib.rs), found by the linker, as base can't name
/// the crate above it. A program with none, or two, fails to link, and `src/lib.rs` checks the signature against
/// `Extensions` at compile time.
pub type Extensions = fn() -> &'static Built;
unsafe extern "Rust" {
    safe fn pondra_built_in() -> &'static Built;
}

/// The registry of this build's extensions, built on first use and never changed after.
pub fn get() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| Registry::build(pondra_built_in().extensions))
}

/// The refusal of what needs a part this build leaves out, in its one form (his 12-09 rule: name the part, and the one fix):
/// 0A000, as a feature this build lacks, ending as every lean refusal does (`codes::IN_THE_STANDARD_BUILD`). `needs` says what
/// was asked and the part it needs (`ATTACH … needs Iceberg's catalogs`); every hook's miss that refuses calls this.
pub fn left_out(needs: &str) -> anyhow::Error { crate::codes::coded("0A000", format!("{needs}, which this build leaves out: {}", crate::codes::IN_THE_STANDARD_BUILD)) }

/// Is this program a floor's own unit tests (`Built::unit_tests`)? Only they take a test's fixed machine
/// (`machine::process`); a program built with the `testing` feature for its integration tests runs as a host's would.
#[cfg(any(test, feature = "testing"))]
pub fn unit_tests() -> bool { pondra_built_in().unit_tests }

/// Base's own unit tests link no program: their extensions are base's own.
#[cfg(test)]
mod built_in {
    #[unsafe(no_mangle)]
    fn pondra_built_in() -> &'static super::Built {
        // (a static: a reference to a static isn't promoted out of a function's body)
        static BUILT: super::Built = super::Built {
            extensions: &[
                &crate::settings::SETTINGS,
                #[cfg(feature = "lake")]
                &super::NO_MEMBERS,
            ],
            unit_tests: true,
        };
        &BUILT
    }
}

/// Base's own tests run nodes that reach no other member: the hosts' dial (`dial.rs`) is a floor above.
#[cfg(all(feature = "lake", any(test, feature = "testing")))]
struct NoMembers;

#[cfg(all(feature = "lake", any(test, feature = "testing")))]
impl crate::calls::Dial for NoMembers {
    fn url(&self, to: &str) -> String { to.to_string() }
    fn call<'a>(&'a self, _node: &'a crate::node_state::NodeState, _to: &'a str, _call: crate::calls::Call) -> futures::future::BoxFuture<'a, anyhow::Result<crate::calls::Reply>> {
        Box::pin(async { anyhow::bail!("base's own tests reach no other member") })
    }
    fn unreached(&self, _e: &anyhow::Error) -> bool { true }
    fn unsent(&self, _e: &anyhow::Error) -> bool { true }
}

#[cfg(all(feature = "lake", any(test, feature = "testing")))]
fn no_members() -> std::sync::Arc<dyn crate::calls::Dial> { std::sync::Arc::new(NoMembers) }

/// The node's dial section, as the hosts fill it, for a floor's own tests: the members reach no other one (`no_members`).
/// Base's own tests and the crates that build on base (the catalog's) take it in their `Built`.
#[cfg(all(feature = "lake", any(test, feature = "testing")))]
pub static NO_MEMBERS: BuiltIn = BuiltIn {
    name: "base_tests",
    requires: &[],
    register: |r| r.section_mut::<crate::calls::Dials>().native = Some(no_members),
};

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Words(Vec<&'static str>);
    impl Section for Words {
        const NAME: &'static str = "words";
    }
    struct Adds(&'static str, &'static [&'static str], &'static str);
    impl Extension for Adds {
        fn name(&self) -> &'static str {
            self.0
        }
        fn requires(&self) -> &'static [&'static str] {
            self.1
        }
        fn register(&self, r: &mut Registry) {
            r.section_mut::<Words>().0.push(self.2);
        }
    }

    #[test]
    fn extensions_fill_one_section_in_order() {
        let r = Registry::build(&[&Adds("a", &[], "one"), &Adds("b", &["a"], "two")]);
        assert_eq!(r.section::<Words>().0, ["one", "two"]);
        assert_eq!(r.extensions(), ["a", "b"]);
    }

    #[test]
    #[should_panic(expected = "requires a")]
    fn a_requirement_comes_first() {
        Registry::build(&[&Adds("b", &["a"], "two"), &Adds("a", &[], "one")]);
    }

    #[test]
    #[should_panic(expected = "two extensions are named a")]
    fn names_are_one_each() {
        Registry::build(&[&Adds("a", &[], "one"), &Adds("a", &[], "two")]);
    }

    #[test]
    #[should_panic(expected = "registry's words section")]
    fn a_missing_section_is_named() {
        Registry::build(&[]).section::<Words>();
    }

    /// A section whose entries must differ: checked once every extension has added its own.
    #[derive(Default)]
    struct Different(Vec<&'static str>);
    impl Section for Different {
        const NAME: &'static str = "different";
        fn check(&self, r: &Registry) -> Result<(), String> {
            let words = r.find::<Words>().map_or(0, |w| w.0.len()); // (a check reads the rest of the registry)
            match self.0.iter().enumerate().find(|(i, w)| self.0[..*i].contains(w)) {
                Some((_, w)) => Err(format!("{w} twice, beside {words} words")),
                None => Ok(()),
            }
        }
    }
    struct AddsDifferent(&'static str, &'static str);
    impl Extension for AddsDifferent {
        fn name(&self) -> &'static str {
            self.0
        }
        fn register(&self, r: &mut Registry) {
            r.section_mut::<Different>().0.push(self.1);
        }
    }

    #[test]
    #[should_panic(expected = "the registry's different section: x twice, beside 1 words")]
    fn a_section_checks_its_entries_once_all_are_in() {
        Registry::build(&[&AddsDifferent("a", "x"), &Adds("w", &[], "one"), &AddsDifferent("b", "x")]);
    }

    #[test]
    fn a_section_that_passes_its_check_is_built() {
        let r = Registry::build(&[&AddsDifferent("a", "x"), &AddsDifferent("b", "y")]);
        assert_eq!(r.section::<Different>().0, ["x", "y"]);
    }

    #[test]
    fn a_missing_section_is_found_as_none() {
        assert!(Registry::build(&[]).find::<Words>().is_none());
        assert_eq!(Registry::build(&[&Adds("a", &[], "one")]).find::<Words>().map(|w| w.0.clone()), Some(vec!["one"]));
    }

}
