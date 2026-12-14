//! The registry's refusals section (step 12, PR 2: l6/step12-prep.md): the statements refused by their leading words,
//! each with what to write instead. 1.1's statements, kept free for it (`kept.rs`), and other databases' forms of what
//! Pondra writes another way (`dialect_stmts.rs`) are entries here, added by the extension that owns their words, so
//! one list says what is refused and why, for the front's Refuse passes, and later for `pondra.statements` and the docs.
//! It is in every build, the page's too, as every form refuses these in the same words.
//!
//! An entry is skipped where the statements section takes its words (`statements::taken_in`): an extension that takes them
//! (1.1's pipelines) replaces the refusal, whichever registers first. Where a taken entry's words begin a refused one's
//! (the core's COMMENT ON and 1.1's COMMENT ON PIPELINE), the longer decides, as between two taken entries.
use crate::registry::{Registry, Section};
use crate::words::Words;

/// A statement refused by its leading words. It has no reader, run or right: what it says is its refusal.
pub struct Refused {
    /// Its leading words, upper-cased, matched on the statement's tokens as a statement entry's are: `*` a name, never
    /// first (`PREPARE * FROM`).
    pub words: &'static [&'static str],
    /// What it says.
    pub says: Says,
    /// Its SQLSTATE.
    pub code: &'static str,
    /// The extension that adds it.
    pub extension: &'static str,
}

/// What a refused statement says.
pub enum Says {
    /// These words, `{}` being the entry's.
    Fixed(&'static str),
    /// A reader's, of the statement's text: None where the entry's words begin a statement it doesn't refuse (`GRANT
    /// SELECT ON pipeline TO r` is a table's grant). Then a statement it refuses, whose words are the entry's, for the
    /// list to show what it says (`pondra.statements`; a test checks the entry refuses it).
    Read(fn(&str) -> Option<String>, &'static str),
}

impl Refused {
    /// What it says, as `pondra.statements` lists it: its words', or its example's.
    pub(crate) fn said(&self) -> String {
        match self.says {
            Says::Fixed(s) => s.replace("{}", &self.words.join(" ")),
            Says::Read(read, example) => read(example).unwrap_or_default(),
        }
    }
}

/// A type's or a function's name, refused where it is written (a column's or a cast's type, a call), with what to write
/// instead. Its module reads it where it reads the name; the section holds it for the lists (`pondra.functions`).
pub struct RefusedName {
    /// What it names.
    pub kind: Named,
    /// The name, lower-cased.
    pub name: &'static str,
    /// What it says, `{}` being the name upper-cased.
    pub says: &'static str,
    /// Its SQLSTATE.
    pub code: &'static str,
    /// The extension that adds it.
    pub extension: &'static str,
}

/// What a refused name names.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Named {
    Type,
    Function,
}

impl RefusedName {
    /// What it says.
    pub(crate) fn said(&self) -> String {
        self.says.replace("{}", &self.name.to_uppercase())
    }

    /// It, refused: its SQLSTATE and words, as an error every door answers.
    pub(crate) fn error(&self) -> anyhow::Error {
        crate::codes::coded(self.code, self.said())
    }
}

/// The refusals section: each entry once by its words, and each name once by its kind.
#[derive(Default)]
pub struct Refusals {
    all: Vec<&'static Refused>,
    names: Vec<&'static RefusedName>,
}

impl Section for Refusals {
    const NAME: &'static str = "refusals";

    // (two of the same words, or two of a name: the second would never be read)
    fn check(&self, _: &Registry) -> Result<(), String> {
        for (i, r) in self.all.iter().enumerate() {
            if let Some(o) = self.all[..i].iter().find(|o| o.words == r.words) {
                return Err(format!("{} is refused twice ({} and {})", r.words.join(" "), o.extension, r.extension));
            }
        }
        for (i, n) in self.names.iter().enumerate() {
            if let Some(o) = self.names[..i].iter().find(|o| o.kind == n.kind && o.name == n.name) {
                return Err(format!("the {:?} name {} is refused twice ({} and {})", n.kind, n.name, o.extension, n.extension).to_lowercase());
            }
        }
        Ok(())
    }
}

impl Refusals {
    /// Adds an entry. Refused when the registry is built: words not upper-cased, or a name first.
    pub fn add(&mut self, r: &'static Refused) {
        let words = r.words.join(" ");
        assert!(r.words.first().is_some_and(|w| *w != "*") && r.words.iter().all(|w| *w == w.to_uppercase()), "a refused statement's words are upper-cased, a name never first: {words}");
        self.all.push(r);
    }

    /// Adds a refused name. Refused when the registry is built: a name not lower-cased.
    pub fn add_name(&mut self, n: &'static RefusedName) {
        assert!(!n.name.is_empty() && n.name == n.name.to_lowercase(), "a refused name is lower-cased: {}", n.name);
        self.names.push(n);
    }

    /// Every refused name, in the order its extensions added them.
    pub(crate) fn names(&self) -> &[&'static RefusedName] {
        &self.names
    }

    /// Every entry, in the order its extensions added them.
    pub(crate) fn all(&self) -> &[&'static Refused] {
        &self.all
    }

    /// The entry `sql` is refused by, and what it says: the longest entry whose words begin it and that says something
    /// of it, longer than any taken entry's words that begin it (`taken`, the statements section's). A statement is
    /// tokenized only where an entry's first word starts it and its other words are in it (a byte scan), so a CREATE
    /// TABLE pays nothing.
    fn refusal(&self, sql: &str, taken: impl Fn(&str) -> usize) -> Option<(&'static Refused, String)> {
        let first = crate::text::head(sql).to_ascii_uppercase();
        let spelled = |r: &Refused| r.words[0] == first && r.words[1..].iter().all(|w| *w == "*" || crate::text::contains_ci(sql, w));
        let mut entries: Vec<&'static Refused> = self.all.iter().copied().filter(|r| spelled(r)).collect();
        if entries.is_empty() {
            return None;
        }
        let words = Words::of(sql)?;
        let longest_taken = taken(sql);
        entries.retain(|r| r.words.len() > longest_taken && words.begins(r.words));
        entries.sort_by_key(|r| std::cmp::Reverse(r.words.len()));
        entries.into_iter().find_map(|r| {
            let said = match r.says {
                Says::Fixed(s) => Some(s.replace("{}", &r.words.join(" "))),
                Says::Read(read, _) => read(sql),
            };
            said.map(|s| (r, s))
        })
    }
}

/// What `sql` is refused with by its words, and its SQLSTATE, in this build's registry, when the entry that decides
/// (`Refusals::refusal`) is `extension`'s: each extension's Refuse pass, triggered by its entries' first words, says its
/// own, so where two extensions' entries begin a statement the longer decides at either pass.
pub(crate) fn refusal(sql: &str, extension: &str) -> Option<(&'static str, String)> {
    refusal_in(crate::registry::get(), sql).filter(|(r, _)| r.extension == extension).map(|(r, why)| (r.code, why))
}

/// The entry `sql` is refused by in `r`, and what it says, whichever extension's it is: for the statements section, which
/// says the refusals of the extensions whose statements it reads (`statements::matched`).
pub(crate) fn refusal_in(r: &Registry, sql: &str) -> Option<(&'static Refused, String)> {
    r.find::<Refusals>()?.refusal(sql, |sql| taken_in(r, sql))
}

/// How many words the statements section's entry that takes `sql` has (0: none takes it, or this build has no section).
#[cfg(feature = "lake")]
fn taken_in(r: &Registry, sql: &str) -> usize { crate::statements::taken_in(r, sql) }

#[cfg(not(feature = "lake"))]
fn taken_in(_: &Registry, _: &str) -> usize { 0 }

#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::registry::BuiltIn;
    use crate::statements::{Parsed, Read, Right, Run, Statement, Statements};

    fn parse_thing(_: &str) -> anyhow::Result<Parsed> { Ok(Parsed { object: "x".into(), tree: serde_json::json!({}) }) }
    fn made<'a>(_: &'a crate::store::Lake, tree: serde_json::Value) -> futures::future::BoxFuture<'a, anyhow::Result<serde_json::Value>> { Box::pin(async move { Ok(tree) }) }

    static LIST_THINGS: Statement = Statement { words: &["LIST", "THINGS"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "shows things", example: &[], extension: "things" };
    static MAKE_PLAN: Statement = Statement { words: &["MAKE", "PLAN"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "makes a plan", example: &[], extension: "plans" };
    static LIKE: Refused = Refused { words: &["LIST", "THINGS", "LIKE"], says: Says::Fixed("{} is another database's: write LIST THINGS"), code: "0A000", extension: "theirs" };
    static PLAN: Refused = Refused { words: &["MAKE", "PLAN"], says: Says::Fixed("{}: plans come later"), code: "0A000", extension: "later" };
    static NAMED: Refused = Refused { words: &["MAKE", "*", "FROM"], says: Says::Fixed("MAKE … FROM is theirs"), code: "0A000", extension: "theirs" };
    static PLANS: Refused = Refused { words: &["SHOW", "PLANS"], says: Says::Read(|sql| (!sql.contains("mine")).then(|| "SHOW PLANS: plans come later".to_string()), "SHOW PLANS"), code: "0A000", extension: "later" };

    /// A registry with LIST THINGS taken, its LIKE refused, and LATER's refusals (SHOW PLANS: a refusal may begin with a core word), and MAKE PLAN taken before them, after them or not at all.
    fn registry(plans: Option<bool>) -> Registry {
        static THEIRS: BuiltIn = BuiltIn { name: "theirs", requires: &[], register: |r| {
            r.section_mut::<Refusals>().add(&LIKE);
            r.section_mut::<Refusals>().add(&NAMED);
        } };
        static LATER: BuiltIn = BuiltIn { name: "later", requires: &[], register: |r| {
            r.section_mut::<Refusals>().add(&PLAN);
            r.section_mut::<Refusals>().add(&PLANS);
        } };
        static THINGS: BuiltIn = BuiltIn { name: "things", requires: &[], register: |r| r.section_mut::<Statements>().add(&LIST_THINGS) };
        static PLANNED: BuiltIn = BuiltIn { name: "plans", requires: &[], register: |r| r.section_mut::<Statements>().add(&MAKE_PLAN) };
        match plans {
            Some(true) => Registry::build(&[&PLANNED, &THINGS, &THEIRS, &LATER]),
            Some(false) => Registry::build(&[&THINGS, &THEIRS, &LATER, &PLANNED]),
            None => Registry::build(&[&THINGS, &THEIRS, &LATER]),
        }
    }

    /// A refused entry whose words a taken one's begin sits beside it, and the longer decides; one whose words an extension
    /// takes is that extension's, whichever registers first; a reader may refuse none of what its words begin.
    #[test]
    fn the_longer_words_decide_and_a_taken_statement_is_not_refused() {
        let r = registry(None);
        let said = |sql: &str| refusal_in(&r, sql).map(|(e, why)| format!("{} {why}", e.code));
        assert_eq!(said("list things like 'a%'").as_deref(), Some("0A000 LIST THINGS LIKE is another database's: write LIST THINGS"));
        assert_eq!(said("LIST THINGS"), None, "the taken entry's");
        assert_eq!(said("-- a plan\nmake plan p").as_deref(), Some("0A000 MAKE PLAN: plans come later"));
        assert_eq!(said("SHOW PLANS").as_deref(), Some("0A000 SHOW PLANS: plans come later"));
        assert_eq!(said("SHOW PLANS mine"), None, "its reader refuses none");
        assert_eq!(said("SELECT 'make plan'"), None);
        assert_eq!(said("MAKE crm.p FROM 'x'").as_deref(), Some("0A000 MAKE … FROM is theirs"), "a name where its words have one");
        assert_eq!(said("MAKE p AS 'x'"), None);
        assert_eq!(said("LIST \"THINGS\" LIKE 'a'"), None, "a quoted name is no word");
        assert_eq!(said("SHOW PLANS FOR x").as_deref(), Some("0A000 SHOW PLANS: plans come later"), "its words begin it");
        // (an extension takes MAKE PLAN: registered before the refusal or after, it is that extension's)
        for first in [true, false] {
            let r = registry(Some(first));
            assert_eq!(crate::statements::taken_in(&r, "MAKE PLAN p"), 2);
            assert!(refusal_in(&r, "MAKE PLAN p").is_none(), "taken, registered first: {first}");
            assert!(refusal_in(&r, "SHOW PLANS").is_some(), "the extension's other refusals stay");
        }
    }

    /// Each reader's example is a statement its own entry refuses, so what the list shows is what that entry says.
    #[test]
    fn each_readers_example_is_its_own() {
        let r = crate::registry::get();
        let all = r.find::<Refusals>().expect("every build has the section").all();
        assert!(all.iter().any(|e| e.extension == "kept") && all.iter().any(|e| e.extension == "dialect_stmts"));
        for e in all {
            if let Says::Read(_, example) = e.says {
                let by = refusal_in(r, example).map(|(by, _)| by.words.join(" "));
                assert_eq!(by, Some(e.words.join(" ")), "{example}: refused by its own entry");
                assert!(!e.said().is_empty());
            }
        }
    }

    /// A refused name says its words with the name upper-cased, and a name is refused once of its kind.
    #[test]
    fn a_name_is_refused_once() {
        static WIDE: RefusedName = RefusedName { kind: Named::Type, name: "wideint", says: "{} is theirs: write BIGINT", code: "0A000", extension: "theirs" };
        static WIDE_FN: RefusedName = RefusedName { kind: Named::Function, name: "wideint", says: "{} is theirs", code: "42883", extension: "theirs" };
        static AGAIN: RefusedName = RefusedName { kind: Named::Type, name: "wideint", says: "{} again", code: "0A000", extension: "again" };
        assert_eq!(WIDE.said(), "WIDEINT is theirs: write BIGINT");
        assert_eq!(crate::codes::of(&WIDE_FN.error()), "42883");
        static BOTH: BuiltIn = BuiltIn { name: "theirs", requires: &[], register: |r| {
            r.section_mut::<Refusals>().add_name(&WIDE);
            r.section_mut::<Refusals>().add_name(&WIDE_FN);
        } };
        Registry::build(&[&BOTH]); // (a type and a function may share a name)
        static TWICE: BuiltIn = BuiltIn { name: "again", requires: &[], register: |r| r.section_mut::<Refusals>().add_name(&AGAIN) };
        let twice = std::panic::catch_unwind(|| Registry::build(&[&BOTH, &TWICE])).map(|_| ()).unwrap_err();
        let said = twice.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(said.contains("the type name wideint is refused twice (theirs and again)"), "{said}");
    }

    #[test]
    #[should_panic(expected = "SHOW PLANS is refused twice (later and twice)")]
    fn words_are_refused_once() {
        static AGAIN: Refused = Refused { words: &["SHOW", "PLANS"], says: Says::Fixed("{} again"), code: "0A000", extension: "twice" };
        static TWICE: BuiltIn = BuiltIn { name: "twice", requires: &[], register: |r| r.section_mut::<Refusals>().add(&AGAIN) };
        static LATER: BuiltIn = BuiltIn { name: "later", requires: &[], register: |r| r.section_mut::<Refusals>().add(&PLANS) };
        Registry::build(&[&LATER, &TWICE]);
    }
}
