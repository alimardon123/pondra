//! The registry's statements section (designs/redesign/redesign.md §6): a statement an extension adds, and a family the
//! core reads, by its leading words. Each entry says its words, its one reader, what runs it, the right it needs, what a
//! form must offer for it, and one line on what it does. `write::parse` consults the section at one place, before the
//! statements the core still reads by hand, so an extension's statement needs no edit anywhere else. Step 8's pipeline
//! dispatches every statement from here: PR 8 moves the core's families in (`core_statements.rs`,
//! l6/step8-pr8-plan.md).
use pondra_base::sorts::Sorts;
use crate::registry::{Registry, Section};
use crate::store::Lake;
use crate::words::Words;
use anyhow::{Context, Result};
use futures::future::BoxFuture;
use serde_json::Value;

/// One statement an extension adds, or one family of the core's.
pub struct Statement {
    /// Its leading words, upper-cased (`["CREATE", "CONNECTION"]`), matched on the statement's tokens: where two
    /// entries' words both begin a statement, the longer is it. Up to two of them after the first may be `*`, a name
    /// (`a`, `"A"`, `s.t`), for a form whose telling word comes after one (`CREATE TABLE * CLONE`) or two (`ALTER TABLE *
    /// ALTER COLUMN * FIRST`); two never side by side.
    pub words: &'static [&'static str],
    /// Its one reader: what the statement says.
    pub read: Read,
    /// What carries it out.
    pub run: Run,
    /// What the caller must be allowed.
    pub right: Right,
    /// What a form must offer to run it: a form without one refuses the statement by name.
    pub needs: &'static [Need],
    /// One line: what it does.
    pub about: &'static str,
    /// A short script that shows the statement working, each element one statement, run by every door (the doors matrix,
    /// `tools/harness.py` `doors`): `{n}` in it is a name part fresh for each run, so an object one door makes is never
    /// another door's. Empty: none yet.
    pub example: &'static [&'static str],
    /// The extension that adds it (`CORE` for the core's).
    pub extension: &'static str,
}

impl Statement {
    /// The entry with `script` for its example (`entry(&["CREATE", "SEQUENCE"], …).example(&["CREATE SEQUENCE s_{n}"])`).
    pub const fn example(self, script: &'static [&'static str]) -> Statement { Statement { example: script, ..self } }
}

/// An entry's reader: one per family of statements, so no family is read in two places (step 8's PR 8,
/// l6/step8-pr8-plan.md). `Tree` (sqlparser's tree, where generic reads every form of a family) joins in PR 8c.
pub enum Read {
    /// An extension's reader: the whole statement's text to what it says.
    Text(fn(&str) -> Result<Parsed>),
    /// A core family's reader (and, until they have runs of their own, a built-in extension's that the core carries
    /// out: shares, identity providers): the statement's words, from its first, to the core's statement. An error is
    /// the statement's refusal, with the SQLSTATE it gives (`write::Stmt::of_error`).
    Core(fn(&mut Words) -> Result<crate::write::Stmt>),
    /// A core family's reader where sqlparser's generic dialect reads every form of it (`CREATE INDEX`): its tree, to the
    /// core's statement. There is no `None`, so no second reader takes the family; a text generic refuses is refused
    /// with the parser's words.
    Tree(fn(&datafusion::sql::sqlparser::ast::Statement) -> Result<crate::write::Stmt>),
}

/// What a statement's parser hook read: the object it changes, as the catalog names it, and the rest of what it says,
/// which crosses to the leader as it is.
pub struct Parsed {
    pub object: String,
    pub tree: Value,
}

/// What carries a statement out.
pub enum Run {
    /// The leader, under the lake's lock, as it carries out the core's DDL: a change to what the lake holds. The hook takes
    /// what the parser read and who asks (`Principal::user`), which a DROP's kept copy says.
    Leader(for<'a> fn(&'a Lake, Value, &'a str) -> BoxFuture<'a, Result<Value>>),
    /// A stand-in, for a core family's entry until it has a run of its own: the `write::Stmt` its reader gives carries
    /// itself out, as every core statement does today. Counted (`stand_ins`).
    Stmt,
}

/// The right a statement needs, read where every statement's is (`rights::asks`, which `rights::may` decides).
pub enum Right {
    /// An admin's: a superuser, or an admin token.
    Admin,
    /// A stand-in, for a core family's entry until it has a right of its own: `rights::asks` decides it from the
    /// `write::Stmt` its reader gives, as for every core statement today. Counted (`stand_ins`).
    FromStmt,
}

/// The role the extensions' statements in `ds` need (an admin's for one this build has no extension for: the leader
/// refuses it by name).
pub(crate) fn role(ds: &[crate::ddl::Ddl]) -> crate::auth::Role {
    let statements = crate::registry::get().find::<Statements>();
    let right = |words: &str| statements.and_then(|s| s.named(words)).map(|s| &s.right);
    let of = |d: &crate::ddl::Ddl| match d {
        // (a core entry's statement is the core's own, never an Entry: one sent as an Entry needs the most)
        crate::ddl::Ddl::Entry { words, .. } => match right(words) {
            Some(Right::Admin | Right::FromStmt) | None => crate::auth::Role::Admin,
        },
        crate::ddl::Ddl::UndropKept { kind, .. } => match right(&dropping(kind)) {
            Some(Right::Admin | Right::FromStmt) | None => crate::auth::Role::Admin,
        },
        _ => crate::auth::Role::Admin,
    };
    ds.iter().map(of).fold(crate::auth::Role::None, |most, r| if r > most { r } else { most })
}

/// The words of the statement that drops a `kind`.
fn dropping(kind: &str) -> String { format!("DROP {}", kind.to_uppercase()) }

/// Is `d` an UNDROP of a kind an extension's statement drops (`DROP CONNECTION`)? It needs the right that DROP needed
/// (`role`), as every UNDROP does.
pub(crate) fn undrops_entry(d: &crate::ddl::Ddl) -> bool {
    let statements = crate::registry::get().find::<Statements>();
    matches!(d, crate::ddl::Ddl::UndropKept { kind, .. } if statements.and_then(|s| s.named(&dropping(kind))).is_some())
}

pub use crate::needs::Need;

/// Whether the lake's node offers `need`: a port to listen on is its own, once it serves (`NodeState::serving`); the rest
/// are its process's (`needs::offered`).
fn offered(lake: &Lake, need: Need) -> bool {
    match need {
        Need::Listening => *lake.node.serving.borrow(),
        _ => crate::needs::offered(need),
    }
}

/// The registry's statements section: every statement an extension adds and every family the core reads here, each
/// one's words once, found by its first word.
#[derive(Default)]
pub struct Statements {
    all: Vec<&'static Statement>,
    by_first: std::collections::HashMap<&'static str, Vec<&'static Statement>>,
}

/// What the extension of a core statement's entry is called (PR 8 adds the core's families as entries).
pub const CORE: &str = "core";

/// The leading words of the statements the core reads outside this section today (`write::parse`'s readers and its
/// match on sqlparser's tree), after a CREATE's `OR REPLACE`, `TEMP` or `TEMPORARY`: an extension's entry may not begin
/// with one, so no extension takes a core statement over with longer words. Each goes as its whole family becomes a core
/// entry (PR 8b-8d), which the same check covers (`ALTER DATABASE`, USER, ROLE, TOKEN, SHARE, RECIPIENT, IDENTITY
/// PROVIDER, SEQUENCE, COMMENT, TYPE, INDEX, SECRET, TASK, CREATE FUNCTION | PROCEDURE, DROP MACRO, COPY and ATTACH
/// have; every `CREATE OR ALTER` is the core's entry's). `CREATE EXTERNAL` stays: the core's entries read DataFusion's
/// `EXTERNAL TABLE`, and another word after EXTERNAL is DataFusion's parser's to refuse.
const CORE_WORDS: &[&[&str]] = &[
    &["SELECT"], &["WITH"], &["VALUES"], &["TABLE"], &["FROM"], &["INSERT"], &["UPDATE"], &["DELETE"], &["MERGE"], &["TRUNCATE"],
    &["GRANT"], &["REVOKE"], &["DETACH"], &["UNDROP"], &["BACKUP"], &["RESTORE"],
    &["INSTALL"], &["LOAD"], &["UNINSTALL"], &["EXTENSION"], &["CALL"], &["DO"], &["SET"], &["RESET"], &["SHOW"], &["DESCRIBE"], &["USE"],
    &["EXPLAIN"], &["BEGIN"], &["START"], &["COMMIT"], &["ROLLBACK"], &["END"], &["CHECKPOINT"], &["EXPORT"], &["IMPORT"],
    &["CREATE", "TABLE"], &["CREATE", "EXTERNAL"], &["CREATE", "VIEW"], &["CREATE", "MATERIALIZED"], &["CREATE", "SCHEMA"],
    &["CREATE", "DATABASE"], &["CREATE", "MACRO"],
    &["ALTER", "TABLE"], &["ALTER", "VIEW"], &["ALTER", "MATERIALIZED"], &["ALTER", "SCHEMA"],
    &["DROP", "TABLE"], &["DROP", "VIEW"], &["DROP", "MATERIALIZED"], &["DROP", "SCHEMA"], &["DROP", "DATABASE"],
    &["DROP", "FUNCTION"], &["DROP", "PROCEDURE"], &["DROP", "TEMPORARY"],
];

/// `words` without a CREATE's `OR REPLACE`, `TEMP` or `TEMPORARY` after its first word. (`OR ALTER` stays: the core's
/// `CREATE OR ALTER *` reads each, so an extension's `CREATE OR ALTER x` begins as it does.)
fn plain_words<'a>(words: &[&'a str]) -> Vec<&'a str> {
    let Some((&"CREATE", mut rest)) = words.split_first() else { return words.to_vec() };
    if let ["OR", "REPLACE", more @ ..] = rest {
        rest = more;
    }
    if let ["TEMP" | "TEMPORARY", more @ ..] = rest {
        rest = more;
    }
    std::iter::once("CREATE").chain(rest.iter().copied()).collect()
}

/// Who has a statement whose words `words` begin as, or that begins as they do (`*` any one word): the core (`CORE`, its
/// statements read outside the section too: `CORE_WORDS`), or the built-in extension whose entry it is; None when they
/// are free. An installed extension's statement is refused at INSTALL when they aren't, since the core's are read first
/// (`extension::clash`); `Statements::add` checks a built-in entry the same way.
pub(crate) fn taken_by(words: &[&str]) -> Option<&'static str> {
    let plain = plain_words(words);
    let overlap = |other: &[&str]| {
        let other = plain_words(other);
        begins_with(&plain, &other) || begins_with(&other, &plain)
    };
    if CORE_WORDS.iter().any(|c| overlap(c)) {
        return Some(CORE);
    }
    let r = crate::registry::get();
    if let Some(s) = r.find::<Statements>().and_then(|s| s.all.iter().find(|o| overlap(o.words))) {
        return Some(s.extension);
    }
    // (and words the core reads as a kind's or refuses by name: `CREATE PIPELINE`, which comes in 1.1)
    matched_in(r, &format!("{} x", words.join(" "))).map(|_| CORE)
}

/// Whether a name in `words` takes a word that an entry beside it spells there: the word is then that entry's, as a
/// keyword is, and not a name (`ALTER TABLE t ALTER COLUMN first SET NOT NULL` is no `ALTER TABLE * ALTER * FIRST`
/// whose column is COLUMN). A name so spelled is written quoted.
fn shadowed(entries: &[&'static Statement], words: &[&str], sql: &Words) -> bool {
    words.iter().enumerate().filter(|(_, w)| **w == "*").any(|(i, _)| {
        entries.iter().any(|o| o.words.len() > i && o.words[i] != "*" && o.words[..i] == words[..i] && sql.begins(&o.words[..=i]))
    })
}

/// Whether one entry's words begin with another's (`*` matches any one word in either).
fn begins_with(words: &[&str], first: &[&str]) -> bool {
    words.len() >= first.len() && words.iter().zip(first).all(|(a, b)| a == b || *a == "*" || *b == "*")
}

impl Section for Statements {
    const NAME: &'static str = "statements";
}

impl Statements {
    /// Adds an entry. Refused when the registry is built: words not upper-cased, a name first, side by side or more than twice, words another
    /// entry has, an extension's words that begin with a core statement's, and a reader, run and right that aren't one
    /// kind's: a reader of the core's statement with both stand-ins, or a reader of what its own run takes, and its
    /// own right.
    pub fn add(&mut self, s: &'static Statement) {
        let words = s.words.join(" ");
        let stand_in = matches!(s.read, Read::Core(_) | Read::Tree(_));
        assert!(stand_in == matches!(s.run, Run::Stmt) && stand_in == matches!(s.right, Right::FromStmt), "{words}: a reader of the core's statement stands in for its run and right (Read::Core or Read::Tree, Run::Stmt, Right::FromStmt), and one of an extension's own has both (Read::Text, Run::Leader and its right)");
        assert!(!s.words.is_empty() && s.words.iter().all(|w| *w == w.to_uppercase()), "a statement's words are upper-cased: {words}");
        assert!(s.words[0] != "*" && s.words.iter().filter(|w| **w == "*").count() <= 2 && !s.words.windows(2).any(|p| p == ["*", "*"]), "a statement's words hold at most two names, never first and never side by side: {words}");
        assert!(self.all.iter().all(|o| o.words != s.words), "two statements are {words}");
        let (core, plain) = (s.extension == CORE, plain_words(s.words));
        if !core {
            let taken = CORE_WORDS.iter().copied().chain(self.all.iter().filter(|o| o.extension == CORE).map(|o| o.words));
            assert!(!taken.clone().any(|c| begins_with(&plain, &plain_words(c))), "{words} begins as a core statement does: an extension's statement has words of its own");
        } else {
            assert!(!self.all.iter().any(|o| o.extension != CORE && begins_with(&plain_words(o.words), &plain)), "{words}: an extension's statement begins so");
        }
        self.by_first.entry(s.words[0]).or_default().push(s);
        self.all.push(s);
    }

    /// The statement `sql` is, by its words: the entry whose words begin it, the longest where two do, and its words. A
    /// name never takes a word an entry beside it spells there (`shadowed`). A statement whose first word begins no entry
    /// is tokenized here not at all. The first word is its letters (`text::head`), as the tokenizer ends it, so
    /// `COPY(SELECT 1) TO …` is COPY's to read.
    fn of(&self, sql: &str) -> Option<(&'static Statement, Words)> {
        let first = crate::text::head(sql).to_ascii_uppercase();
        let entries = self.by_first.get(first.as_str())?;
        let words = Words::of(sql)?;
        let s = entries.iter().filter(|s| words.begins(s.words) && !shadowed(entries, s.words, &words)).max_by_key(|s| s.words.len()).copied()?;
        Some((s, words))
    }

    /// How many entries still stand in for their run or right (`Run::Stmt`, `Right::FromStmt`): it grows as PR 8 moves
    /// the core's families in, and falls as each gets its own (a test counts them).
    #[cfg(test)]
    pub(crate) fn stand_ins(&self) -> usize { self.all.iter().filter(|s| matches!(s.run, Run::Stmt) || matches!(s.right, Right::FromStmt)).count() }

    /// The entry with these words, as the leader is sent them.
    fn named(&self, words: &str) -> Option<&'static Statement> {
        self.all.iter().find(|s| s.words.join(" ") == words).copied()
    }
}

/// Whether `sql` is one of the section's statements, by its words: Pondra's own, read so in every language
/// (`statement::in_language`).
pub(crate) fn claims(sql: &str) -> bool {
    let r = crate::registry::get();
    r.find::<Statements>().is_some_and(|s| s.of(sql).is_some()) || crate::about::of_kind(r, sql).is_some()
}

/// `pondra.statements`' columns: a statement's words (`…` a name), the extension that adds it, what it does, the right
/// it needs and what a form must offer to run it, and its example (its script, statements joined by `;` and a newline:
/// null when it has none); or, for one refused by its words (`refusals.rs`), what it says, the statement that is said of
/// when it reads what follows the words (`example`), and its SQLSTATE.
pub(crate) const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::Text;
    &[("statement", Text), ("extension", Text), ("about", Text), ("right", Text), ("needs", Text), ("refused", Text), ("example", Text), ("code", Text)]
};

/// `pondra.statements`' rows, by their words: every entry of the statements section, and every refused one. A column
/// that doesn't apply is null.
pub(crate) fn rows(r: &Registry) -> Vec<Value> {
    let words = |w: &[&str]| w.iter().map(|w| if *w == "*" { "…" } else { w }).collect::<Vec<_>>().join(" ");
    let right = |r: &Right| match r {
        Right::Admin => "admin",
        Right::FromStmt => "what it names", // (`rights::asks`, from what the statement says)
    };
    let taken = r.find::<Statements>().into_iter().flat_map(|s| s.all.iter()).map(|s| {
        let needs: Vec<&str> = s.needs.iter().map(|n| n.word()).collect();
        let example = (!s.example.is_empty()).then(|| s.example.join(";\n"));
        serde_json::json!({"statement": words(s.words), "extension": s.extension, "about": s.about, "right": right(&s.right), "needs": needs, "refused": null, "example": example, "code": null})
    });
    let taken_words = |w: &[&str]| r.find::<Statements>().is_some_and(|s| s.all.iter().any(|t| t.words == w)); // (taken: the refusal is gone)
    let refused = r.find::<crate::refusals::Refusals>().into_iter().flat_map(|f| f.all()).filter(|e| !taken_words(e.words)).map(|e| {
        let example = match e.says {
            crate::refusals::Says::Read(_, example) => Some(example),
            crate::refusals::Says::Fixed(_) => None,
        };
        serde_json::json!({"statement": e.named(), "extension": e.extension, "about": null, "right": null, "needs": null, "refused": e.said(), "example": example, "code": e.code})
    });
    let mut out: Vec<Value> = taken.chain(refused).collect();
    out.order_by(|a, b| a["statement"].as_str().cmp(&b["statement"].as_str()));
    out
}

/// How many words the entry that takes `sql` has in `r` (0: none does), for the refusals section: a refused entry
/// decides only with longer words (`refusals::refusal`).
pub(crate) fn taken_in(r: &Registry, sql: &str) -> usize {
    r.find::<Statements>().and_then(|s| s.of(sql)).map_or(0, |(s, _)| s.words.len())
}

/// `sql` as one of the section's statements, for `write::parse`: what it says (an extension's, for the leader to carry
/// out; the core's, as `write::Stmt`), or why it is refused. None: it is none of theirs.
pub(crate) fn matched(sql: &str) -> Option<crate::write::Stmt> {
    matched_in(crate::registry::get(), sql)
}

fn matched_in(r: &Registry, sql: &str) -> Option<crate::write::Stmt> {
    use crate::write::Stmt;
    if let Some(said) = crate::about::of_kind(r, sql) {
        return Some(said); // (what any other kind of object means, and its tags: one rule over the kinds, V7)
    }
    let section = r.find::<Statements>()?;
    // (none takes it, or a refused entry's words are longer, `ALTER VIEW v RENAME COLUMN …`: refused by its words where that entry
    // is of an extension whose statements the section reads, the core's own among them, at every door; 1.1's and other
    // databases' have the front's Refuse passes)
    if let Some((e, why)) = crate::refusals::refusal_in(r, sql).filter(|(e, _)| section.all.iter().any(|s| s.extension == e.extension)) {
        return Some(Stmt::Refused(e.code, why));
    }
    let (s, mut said) = section.of(sql)?;
    let words = s.words.join(" ");
    let read = match s.read {
        Read::Text(read) => read(sql).map(|Parsed { object, tree }| Stmt::Ddl(vec![crate::ddl::Ddl::Entry { words, object, tree }])),
        Read::Core(read) => read(&mut said),
        Read::Tree(read) => match crate::parsed::generic(sql) {
            Ok(mut tree) => tree.pop().map_or_else(|| Err(anyhow::anyhow!("{words}: no statement")), |t| read(&t)),
            Err(e) => Err(e.into()),
        },
    };
    Some(read.unwrap_or_else(|e| Stmt::of_error(&e, format!("{e:#}"))))
}

/// What carries out the statements a lake's installed extensions add (step 15-5), which the frozen registry can't hold: a
/// lake's extensions are its own records (`xt/`), and one process serves several lakes. The extension host gives it
/// (`ext_host::EXT_HOST`); a build without one has none, and such a statement fails as unknown, as before.
#[derive(Default)]
pub struct Installs(Option<(Ask, Keep, Claims)>);

/// On the node the statement reached, when no core or built-in entry takes it (the core's are read first, so a later
/// release's words win): its answer, or None when no installed extension's words begin it either.
pub type Ask = for<'a> fn(&'a crate::app::App, &'a str, &'a crate::routines::Who, Option<String>) -> BoxFuture<'a, Result<Option<crate::answer::Answer>>>;

/// On the leader: an object of an installed extension's kind kept or dropped, as `Ask` sent it (`Ddl::Entry` whose words
/// are `INSTALLED`).
pub type Keep = for<'a> fn(&'a Lake, Value) -> BoxFuture<'a, Result<Value>>;

/// Whether an installed extension of the lake adds a statement that begins the text: a door then runs it as a statement
/// (`routines::one`, `Ask`), never as a query it would plan (`statement::plain_of`).
pub type Claims = for<'a> fn(&'a Lake, &'a str) -> BoxFuture<'a, Result<bool>>;

impl Section for Installs {
    const NAME: &'static str = "installed statements";
}

impl Installs {
    /// The host's three: one host of installed extensions in a build.
    pub fn set(&mut self, ask: Ask, keep: Keep, claims: Claims) {
        assert!(self.0.is_none(), "two hosts of installed extensions");
        self.0 = Some((ask, keep, claims));
    }
}

/// Whether the statement a word begins may be an installed extension's: not one whose first word is the core's alone
/// (`SELECT`, `INSERT`, …: the core reads every statement that begins so), and a build with a host of them.
fn may_be_installed(r: &Registry, sql: &str) -> Option<(Ask, Keep, Claims)> {
    let first = crate::text::head(sql).to_ascii_uppercase();
    if CORE_WORDS.iter().any(|c| c.len() == 1 && c[0] == first) {
        return None;
    }
    r.find::<Installs>().and_then(|i| i.0)
}

/// Whether `sql` is a statement an installed extension of the lake adds (`Installs`' claims), so a door doesn't plan it
/// as a query. A query (its first word the core's alone) is never asked about.
pub(crate) async fn claimed(lake: &Lake, sql: &str) -> Result<bool> {
    match may_be_installed(crate::registry::get(), sql) {
        Some((_, _, claims)) => claims(lake, sql).await,
        None => Ok(false),
    }
}

/// `Ddl::Entry`'s words for an object of an installed extension's kind, which `carry_out` hands to `Installs::keep`.
pub const INSTALLED: &str = "INSTALLED";

/// `sql` carried out by the lake's installed extensions, if one adds the statement it is (`Installs::ask`). Asked by
/// `routines::one` only after `write::parse` takes nothing, and never for a statement whose first word is the core's alone
/// (`SELECT`, `INSERT`, …: the core reads every statement that begins so).
pub(crate) async fn installed(app: &crate::app::App, sql: &str, who: &crate::routines::Who, job: Option<String>) -> Result<Option<crate::answer::Answer>> {
    match may_be_installed(crate::registry::get(), sql) {
        Some((ask, ..)) => ask(app, sql, who, job).await,
        None => Ok(None),
    }
}

/// Leader: carry out an extension's statement, as `write::parse` read it, for `by` (`Run::Leader`).
pub(crate) async fn carry_out(lake: &Lake, words: &str, tree: Value, by: &str) -> Result<Value> {
    carry_out_in(crate::registry::get(), lake, words, tree, by).await
}

async fn carry_out_in(r: &Registry, lake: &Lake, words: &str, tree: Value, by: &str) -> Result<Value> {
    if words == INSTALLED {
        let (_, keep, _) = r.find::<Installs>().and_then(|i| i.0).ok_or_else(|| crate::codes::coded("0A000", format!("this node's build has no host of installed extensions: {}", crate::codes::IN_THE_STANDARD_BUILD)))?;
        return keep(lake, tree).await;
    }
    // (a node of another build sent it: its extensions aren't all this one's)
    let s = r.find::<Statements>().and_then(|s| s.named(words)).ok_or_else(|| crate::codes::coded("42704", format!("{words}: this node's build has no extension that adds it")))?;
    // (the leader's lake's node: a statement that needs a port is refused where the node that would serve it is)
    if let Some(need) = s.needs.iter().find(|n| !offered(lake, **n)) {
        return Err(crate::needs::lacking(&words, *need));
    }
    match s.run {
        Run::Leader(f) => f(lake, tree, by).await,
        Run::Stmt => anyhow::bail!("{words} is the core's: it is carried out as the statement its reader gives"),
    }
}

#[cfg(test)]
mod tests {
    /// `EXTENSION` is the core's word (`CORE_WORDS`): no extension may add a statement that begins with it, so `EXTENSION JOB`
    /// is INSTALL's alone, and a task that runs a job can't be written by hand.
    #[test]
    fn extension_is_the_cores_word() {
        assert!(super::CORE_WORDS.iter().any(|c| *c == ["EXTENSION"]));
    }

    use super::*;
    use crate::registry::BuiltIn;
    use crate::write::Stmt;
    use serde_json::json;

    /// An installed extension's words are free only where no statement of the core's or a built-in extension's begins so,
    /// either way round, nor one the core reads as a kind's or refuses by name (`extension::clash` refuses the rest).
    #[test]
    fn an_installed_extensions_words_are_free_only_where_nothing_built_in_begins_so() {
        assert_eq!(taken_by(&["CREATE", "WIDGET"]), None);
        assert_eq!(taken_by(&["LOG", "WIDGET"]), None);
        assert_eq!(taken_by(&["CREATE", "TABLE"]), Some(CORE));
        assert_eq!(taken_by(&["CREATE"]), Some(CORE), "CREATE TABLE begins so");
        assert_eq!(taken_by(&["SELECT", "WIDGET"]), Some(CORE));
        assert_eq!(taken_by(&["CREATE", "OR", "REPLACE", "TABLE"]), Some(CORE));
        assert!(taken_by(&["CREATE", "CONNECTION"]).is_some(), "a built-in extension's");
    }

    fn parse_thing(sql: &str) -> Result<Parsed> {
        let words = crate::text::first_words(sql, 8);
        let name = words.last().filter(|w| !matches!(w.as_str(), "THING" | "BIG")).context("MAKE THING name")?;
        Ok(Parsed { object: name.to_lowercase(), tree: json!({"name": name.to_lowercase(), "big": words.get(1).is_some_and(|w| w == "BIG")}) })
    }
    fn made<'a>(_: &'a Lake, tree: Value, by: &'a str) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move { Ok(json!({"made": tree["name"], "big": tree["big"], "by": by})) })
    }
    static THING: Statement = Statement { words: &["MAKE", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "makes a thing", example: &[], extension: "things" };
    static BIG: Statement = Statement { words: &["MAKE", "BIG", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "makes a big thing", example: &[], extension: "things" };
    static COPIED: Statement = Statement { words: &["MAKE", "*", "COPY"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "copies a thing", example: &[], extension: "things" };
    static MOVED: Statement = Statement { words: &["MAKE", "*", "INTO", "*", "NOW"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "moves a thing", example: &[], extension: "things" };
    static SERVED: Statement = Statement { words: &["SERVE", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[Need::Listening], about: "serves a thing", example: &[], extension: "things" };
    static THINGS: BuiltIn = BuiltIn {
        name: "things",
        requires: &[],
        register: |r| {
            let s = r.section_mut::<Statements>();
            s.add(&THING);
            s.add(&BIG);
            s.add(&SERVED);
            s.add(&COPIED);
            s.add(&MOVED);
        },
    };

    fn entry(s: Option<Stmt>) -> Option<(String, String, Value)> {
        match s? {
            Stmt::Ddl(mut d) if d.len() == 1 => match d.pop()? {
                crate::ddl::Ddl::Entry { words, object, tree } => Some((words, object, tree)),
                _ => None,
            },
            _ => None,
        }
    }

    #[tokio::test]
    async fn an_extensions_statement_is_found_by_its_words_and_carried_out() -> Result<()> {
        let r = Registry::build(&[&THINGS]);
        let (words, object, tree) = entry(matched_in(&r, "/* a */ make thing Box;")).context("found")?;
        assert_eq!((words.as_str(), object.as_str()), ("MAKE THING", "box"));
        let (words, ..) = entry(matched_in(&r, "-- the longer words win\nMAKE BIG THING crate")).context("found")?;
        assert_eq!(words, "MAKE BIG THING");
        assert!(matched_in(&r, "MAKE THINGS x").is_none(), "a word is whole");
        assert_eq!(entry(matched_in(&r, "MAKE/* a */THING t")).context("found")?.0, "MAKE THING", "a first word ends where the tokenizer ends it");
        assert!(matched_in(&r, "MAKER THING x").is_none(), "and is whole");
        // (words are tokens: a comment between them, a name where the words hold `*`, quoted or dotted)
        assert_eq!(entry(matched_in(&r, "make /* a */ big\n thing x")).context("found")?.0, "MAKE BIG THING");
        for sql in ["MAKE box COPY", "make s.\"Box\" copy", "MAKE lake.s.t COPY now"] {
            assert_eq!(entry(matched_in(&r, sql)).with_context(|| sql.to_string())?.0, "MAKE * COPY", "{sql}");
        }
        assert!(matched_in(&r, "MAKE COPY").is_none(), "`*` is a name");
        assert!(matched_in(&r, "MAKE 'box' COPY").is_none(), "a string is no name");
        // (a word an entry beside it spells there is that entry's, as a keyword is: MAKE BIG …, never a thing named big)
        assert!(matched_in(&r, "MAKE big COPY").is_none(), "BIG is MAKE BIG THING's word, not a name");
        assert_eq!(entry(matched_in(&r, "MAKE \"big\" COPY")).context("found")?.0, "MAKE * COPY", "quoted, it is a name");
        assert_eq!(entry(matched_in(&r, "MAKE bigger COPY")).context("found")?.0, "MAKE * COPY", "a word is whole");
        // (two names, each one whole name: dotted, quoted, both)
        for sql in ["MAKE s.t INTO \"a b\".c NOW", "make \"a b\".c into lake.s.t now;", "MAKE box INTO \"Other\" /* now */ NOW"] {
            assert_eq!(entry(matched_in(&r, sql)).with_context(|| sql.to_string())?.0, "MAKE * INTO * NOW", "{sql}");
        }
        for sql in ["MAKE s.t INTO a b NOW", "MAKE s.t INTO NOW", "MAKE s.t INTO 'c' NOW", "MAKE INTO c NOW"] {
            assert!(matched_in(&r, sql).is_none(), "{sql}: a name is one name");
        }
        assert!(matched_in(&r, "SELECT 1").is_none());
        assert!(matches!(matched_in(&r, "MAKE THING"), Some(Stmt::Invalid(e)) if e == "MAKE THING name"), "its parser's refusal is the answer");
        let url = format!("memory://statements-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(carry_out_in(&r, &lake, &words, tree, "ann").await?, json!({"made": "box", "big": false, "by": "ann"}), "its hook is told who asks");
        let e = carry_out_in(&r, &lake, "MAKE NOTHING", json!({}), "ann").await.unwrap_err();
        assert_eq!(e.to_string(), "MAKE NOTHING: this node's build has no extension that adds it");
        Ok(())
    }

    #[tokio::test]
    async fn a_statement_that_needs_a_port_is_refused_where_the_lake_has_none() -> Result<()> {
        let r = Registry::build(&[&THINGS]);
        let (words, _, tree) = entry(matched_in(&r, "SERVE THING x")).context("found")?;
        let url = format!("memory://statements-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        let e = carry_out_in(&r, &lake, &words, tree.clone(), "ann").await.unwrap_err();
        assert!(e.to_string().starts_with("SERVE THING needs a port to listen on, which this node doesn't have"), "{e}");
        lake.node.serving.send_replace(true);
        assert_eq!(carry_out_in(&r, &lake, &words, tree, "ann").await?, json!({"made": "x", "big": false, "by": "ann"}));
        Ok(())
    }

    /// pondra.statements lists the section's entries, the core's and an extension's, and the refused ones with what each
    /// says, 1.1's and other databases' alike; each statement once.
    #[test]
    fn the_list_holds_taken_and_refused_statements() {
        let rows = crate::lists::rows(crate::lists::all().iter().find(|l| l.name == "statements").expect("pondra.statements"));
        let row = |words: &str| rows.iter().find(|r| r["statement"] == words).unwrap_or_else(|| panic!("{words} listed"));
        let connection = row("CREATE CONNECTION");
        assert!(connection["right"] == "admin" && connection["refused"].is_null() && !connection["about"].as_str().unwrap_or("").is_empty(), "{connection}");
        assert_eq!(row("CREATE TABLE … CLONE")["extension"], CORE);
        let pipelines = row("SHOW PIPELINES");
        assert!(pipelines["refused"].as_str().is_some_and(|w| w.starts_with("SHOW PIPELINES: pipelines come in 1.1")) && pipelines["code"] == "0A000" && pipelines["right"].is_null(), "{pipelines}");
        assert!(pipelines["example"].is_null(), "{pipelines}");
        assert_eq!(row("PRAGMA")["refused"], "PRAGMA table_info is DuckDB's and SQLite's: write DESCRIBE orders");
        assert_eq!(row("PRAGMA")["example"], "PRAGMA table_info('orders')");
        assert_eq!(row("CREATE SEQUENCE")["example"], "CREATE SEQUENCE s_{n} START 5 INCREMENT 2;\nCREATE TABLE t_{n} (v BIGINT);\nINSERT INTO t_{n} SELECT nextval('s_{n}');\nINSERT INTO t_{n} SELECT nextval('s_{n}');\nSELECT max(v) AS v FROM t_{n}", "a taken entry's script, its statements joined");
        assert!(row("CREATE TABLE … CLONE")["example"].as_str().is_some_and(|e| e.contains("CLONE src_{n}")), "{}", row("CREATE TABLE … CLONE"));
        assert!(row("PREPARE … FROM")["refused"].as_str().is_some_and(|w| w.starts_with("PREPARE … FROM is MySQL's")));
        let mut words: Vec<&str> = rows.iter().filter_map(|r| r["statement"].as_str()).collect();
        let all = words.len();
        words.dedup();
        assert_eq!(words.len(), all, "each statement once");
    }

    /// An extension's statement has words of its own: none begins as one the core reads, whether the core reads it as
    /// an entry or elsewhere today, and a core entry may not begin as an extension's does.
    #[test]
    fn no_extension_takes_a_core_statement() {
        static GRANTED: Statement = Statement { words: &["GRANT", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static TABLED: Statement = Statement { words: &["CREATE", "OR", "REPLACE", "TEMP", "TABLE", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static CLONE: Statement = Statement { words: &["CREATE", "THING", "*", "CLONE"], read: Read::Core(core_thing), run: Run::Stmt, right: Right::FromStmt, needs: &[], about: "", example: &[], extension: CORE };
        static LONGER: Statement = Statement { words: &["CREATE", "THING", "*", "CLONE", "NOW"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static NAMED: Statement = Statement { words: &["*", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        let refused = |entries: &[&'static Statement]| {
            std::panic::catch_unwind(|| {
                let mut s = Statements::default();
                entries.iter().copied().for_each(|e| s.add(e));
            })
            .is_err()
        };
        assert!(refused(&[&GRANTED]), "GRANT is the core's");
        assert!(refused(&[&TABLED]), "CREATE TABLE is the core's, after OR REPLACE and TEMP too");
        assert!(refused(&[&CLONE, &LONGER]) && refused(&[&LONGER, &CLONE]), "a core entry's words, whichever is added first");
        assert!(refused(&[&NAMED]), "a name never begins an entry");
        assert!(!refused(&[&THING, &BIG, &COPIED, &CLONE]), "words of their own");
    }

    fn core_thing(_: &mut Words) -> Result<Stmt> { Ok(Stmt::Invalid("a thing".into())) }

    /// A reader of the core's statement stands in for its run and right until its family has its own, and one of what an
    /// extension's run takes says its right.
    #[test]
    fn an_entrys_reader_run_and_right_are_its_kinds() {
        static CORE_TEXT: Statement = Statement { words: &["MAKE", "CORE"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::FromStmt, needs: &[], about: "", example: &[], extension: CORE };
        static CORE_LEADER: Statement = Statement { words: &["MAKE", "CORE"], read: Read::Core(core_thing), run: Run::Leader(made), right: Right::FromStmt, needs: &[], about: "", example: &[], extension: CORE };
        static EXT_CORE: Statement = Statement { words: &["MAKE", "OURS"], read: Read::Core(core_thing), run: Run::Stmt, right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static EXT_STAND_IN: Statement = Statement { words: &["MAKE", "OURS"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::FromStmt, needs: &[], about: "", example: &[], extension: "things" };
        static CORE_OK: Statement = Statement { words: &["KEEP", "CORE"], read: Read::Core(core_thing), run: Run::Stmt, right: Right::FromStmt, needs: &[], about: "", example: &[], extension: CORE };
        static EXT_OK: Statement = Statement { words: &["MAKE", "OURS"], read: Read::Core(core_thing), run: Run::Stmt, right: Right::FromStmt, needs: &[], about: "", example: &[], extension: "things" };
        for bad in [&CORE_TEXT, &CORE_LEADER, &EXT_CORE, &EXT_STAND_IN] {
            assert!(std::panic::catch_unwind(|| Statements::default().add(bad)).is_err(), "{}", bad.words.join(" "));
        }
        let mut s = Statements::default();
        s.add(&CORE_OK);
        s.add(&EXT_OK);
        s.add(&THING);
        assert_eq!(s.stand_ins(), 2);
        static CORE_THINGS: BuiltIn = BuiltIn { name: CORE, requires: &[], register: |r| r.section_mut::<Statements>().add(&CORE_OK) };
        let r = Registry::build(&[&CORE_THINGS, &THINGS]);
        assert!(matches!(matched_in(&r, "keep /* its words */ core x"), Some(Stmt::Invalid(e)) if e == "a thing"), "the core's reader gives the statement");
    }

    /// An entry holds at most two names, never first and never side by side: two names together are one statement's words
    /// no reader could tell apart.
    #[test]
    fn an_entrys_names_are_two_at_most() {
        static FIRST: Statement = Statement { words: &["*", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static SIDE: Statement = Statement { words: &["MAKE", "*", "*", "THING"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        static THREE: Statement = Statement { words: &["MAKE", "*", "A", "*", "B", "*"], read: Read::Text(parse_thing), run: Run::Leader(made), right: Right::Admin, needs: &[], about: "", example: &[], extension: "things" };
        for bad in [&FIRST, &SIDE, &THREE] {
            assert!(std::panic::catch_unwind(|| Statements::default().add(bad)).is_err(), "{}", bad.words.join(" "));
        }
        Statements::default().add(&MOVED);
    }

    /// Each taken entry the core or a built-in extension has, with an example or without: a new statement without one is
    /// no test every door runs (`doors_generated` runs each example). The count is exact: an example added without
    /// lowering WITHOUT_EXAMPLE fails here, so a later entry without one cannot hide in the room it left.
    #[test]
    fn entries_without_an_example_are_these() {
        const WITHOUT_EXAMPLE: usize = 22;
        let without: Vec<String> = crate::registry::get().find::<Statements>().into_iter().flat_map(|s| s.all.iter()).filter(|s| s.example.is_empty()).map(|s| s.words.join(" ")).collect();
        assert_eq!(without.len(), WITHOUT_EXAMPLE, "a new statement needs an example (`.example(&[…])`), and a piece that adds examples lowers WITHOUT_EXAMPLE: {} taken entries have none, {}", without.len(), without.join(", "));
    }

    /// An example's objects are named with `{n}`: every statement of its script that begins CREATE has `{n}` in it, so a
    /// door's run makes objects of its own name part (`doors_generated`). A statement holds no `;`: the examples are
    /// joined with `;` and split back at a door's batch, so a `$$` body with one would split wrong.
    #[test]
    fn an_example_names_what_it_makes_with_n() {
        for s in crate::registry::get().find::<Statements>().into_iter().flat_map(|s| s.all.iter()) {
            for st in s.example.iter() {
                assert!(!st.contains(';'), "{}: an example statement holds `;`, which a batch splits on: {st}", s.words.join(" "));
            }
            for create in s.example.iter().filter(|st| st.to_ascii_uppercase().starts_with("CREATE")) {
                assert!(create.contains("{n}"), "{}: its example makes an object without {{n}} in its name: {create}", s.words.join(" "));
            }
        }
    }

    #[test]
    #[should_panic(expected = "two statements are MAKE THING")]
    fn a_statements_words_are_one_entrys() {
        let mut s = Statements::default();
        s.add(&THING);
        s.add(&THING);
    }
}
