//! What a column, a table, a view or a schema means, beside what it is: the semantic layer's meaning tier
//! (designs/semantic-layer-plan.md §5, S1).
//!
//! `ALTER TABLE | VIEW | MATERIALIZED VIEW t ALTER [COLUMN] c SET (label = 'Net revenue', synonyms = ['sales'], …)` and
//! `… RESET (label, …)` for a column; `ALTER TABLE | VIEW | MATERIALIZED VIEW | SCHEMA x SET (…) | RESET (…)` for the
//! object itself. The keys are a registry section (`Keys`) that the `semantic` extension fills, so the statement is the
//! core's (ALTER's words are) while what it may say is the extension's: with `semantic` off, a key is refused by name.
//! A table's and a materialized view's column keep it on the column record (`store::About`, lake format 6), the table
//! its own on its entry (`TableMeta::about`); a view's in its entry (`ddl::StoredView::about` by column, `own` its
//! own), which `CREATE OR REPLACE VIEW` keeps for the columns still there; a schema's in its entry (`ddl::Schema`).
//! `SHOW CREATE` writes it back (`objects::about_sql`).
//!
//! Every other kind of object, an extension's among them, says what it means and takes tags by one rule over the
//! registry's kinds (`of_kind`, views design V7): `ALTER <kind> name SET (label = …, synonyms = […], instructions = …) |
//! RESET (…) | SET TAG … | UNSET TAG …`, kept apart as its comment is (`ab/{family}/{name}`), following a rename and
//! going with a drop (`objects::follow`). What needs rows (a column's format and unit, a hierarchy) stays the tables' and
//! views'.

use pondra_base::sorts::Sorts;
use crate::registry::Section;
use crate::store::{table_key, About, Lake, TableMeta, TAGS};
use crate::words::Words;
use crate::write::Stmt;
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, keywords::Keyword, parser::{Parser, ParserError}, tokenizer::Token};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::ops::ControlFlow;

/// One key of what a thing means: its name, what it holds, what it is for, and what it may be said of (`on`).
/// `later`: refused by name until then.
pub struct Key {
    pub name: &'static str,
    pub holds: Holds,
    pub about: &'static str,
    pub on: &'static [Part],
    pub later: Option<&'static str>,
}

/// What a key's value is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Holds {
    /// A string: `label = 'Net revenue'`.
    Text,
    /// Strings: `synonyms = ['sales', 'turnover']` (one string is a list of one).
    Texts,
    /// Drill levels, columns from the coarsest down, `>` between them and `;` between hierarchies: `'category >
    /// product; region > country'`. Every column must be the table's or the view's (42703).
    Levels,
    /// One of the object's own columns: `time = 'day'`. It must be the table's or the view's (42703), and goes with it.
    Column,
    /// One of these words: `over_time = 'last'` (22023 for another).
    OneOf(&'static [&'static str]),
    /// `true` or `false`, and `true` hides its column: `private = true` leaves a view's measure out of the view's reads and
    /// listings, so only the view's own definition reads it (`hidden`). `false` takes the key off.
    Hides,
}

/// What a key may be said of. A materialized view is a table here.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Part {
    Column,
    /// A view's measure (`… AS MEASURE m`): a column, which the view's stored SQL marks a measure (`store::MEASURE`).
    Measure,
    Table,
    View,
    Schema,
    /// Any other kind of object: a task, a function, a connection (`of_kind`).
    Object,
}

impl Part {
    fn word(self) -> &'static str {
        match self {
            Part::Column => "column",
            Part::Measure => "measure",
            Part::Table => "table",
            Part::View => "view",
            Part::Schema => "schema",
            Part::Object => "object",
        }
    }
}

/// Every part: `label`, `synonyms` and `instructions` may be said of any.
pub const EVERY: &[Part] = &[Part::Column, Part::Table, Part::View, Part::Schema, Part::Object];

/// The key a change of tags writes beside its object's entry, the time it was made: it moves the catalog's rights version
/// (`RIGHTS`), so a principal's masks, which step 6's rules draw from tags, are made again.
pub const TAGGED: &str = "tg/at";

/// The records this file writes beside the objects' entries (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "tg/", owner: "about", holds: "when tags last changed (tg/at): a change moves the rights version" },
    crate::records::Prefix { prefix: "ab/", owner: "about", holds: "what an object of another kind than a table, a view or a schema means, and its tags (ab/family/name)" },
];

/// The record that keeps what an object of another kind means (`of_kind`), by its comment's key (`family/name`).
pub(crate) fn meant_key(noted: &str) -> String { format!("ab/{noted}") }

/// Its prefixes whose records say who may do what (`records::Rights`): a tag can name the columns a rule masks.
pub const RIGHTS: &[&str] = &["tg/"];

/// The names a key may not take: `pondra.parts`' own columns, and the fields MCP's `list_tables` writes beside a
/// column's and an object's meaning (`find::parts_batch`, `mcp::list`), so a key never stands in for one.
const TAKEN: &[&str] = &["kind", "lake", "schema", "object", "object_kind", "name", "type", "comment", "definition", "columns", "sql", "about", "table", "view", "key", "merge", TAGS];

/// The registry's keys of what things mean, each name once.
#[derive(Default)]
pub struct Keys(Vec<&'static Key>);

impl Section for Keys {
    const NAME: &'static str = "about keys";
}

impl Keys {
    pub fn add(&mut self, k: &'static Key) {
        assert!(self.0.iter().all(|o| o.name != k.name), "two about keys are named {}", k.name);
        assert!(!TAKEN.contains(&k.name), "{}: an about key can't take a name pondra.parts or MCP's list_tables already gives a field", k.name);
        self.0.push(k);
    }
    pub fn all(&self) -> &[&'static Key] { &self.0 }
}

/// `pondra.about_options`' columns: a key, what its value is, what it is for, what it may be said of, and when it
/// comes if not yet.
pub(crate) const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::Text;
    &[("option", Text), ("holds", Text), ("about", Text), ("on", Text), ("later", Text)]
};

/// `pondra.about_options`' rows: the registry's keys, by name.
pub(crate) fn rows(r: &crate::registry::Registry) -> Vec<Value> {
    let mut keys: Vec<&Key> = r.find::<Keys>().map(|k| k.all().to_vec()).unwrap_or_default();
    keys.order_by_key(|k| k.name);
    let on = |k: &Key| and_listed(&k.on.iter().map(|p| match p { Part::Object => "every other kind".into(), p => format!("{}s", p.word()) }).collect::<Vec<_>>());
    keys.iter().map(|k| j!({"option": k.name, "holds": match k.holds { Holds::Text => "text".to_string(), Holds::Texts => "a list of text".to_string(), Holds::Levels => "columns, coarsest first: 'a > b; c > d'".to_string(), Holds::Column => "a column".to_string(), Holds::OneOf(words) => one_of(words), Holds::Hides => "true or false".to_string() }, "about": k.about, "on": on(k), "later": k.later})).collect()
}

/// Where the statement names its object: the kind as written, which the object must be.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug, Default)]
#[serde(rename_all = "snake_case")]
pub enum On {
    #[default]
    Table,
    View,
    MaterializedView,
    Schema,
    /// Another kind, named in `Change::kind` (`of_kind`).
    Other,
}

impl On {
    fn sql(self) -> &'static str {
        match self {
            On::Table => "TABLE",
            On::View => "VIEW",
            On::MaterializedView => "MATERIALIZED VIEW",
            On::Schema => "SCHEMA",
            On::Other => "OBJECT",
        }
    }

    /// What the object's own keys are said of.
    fn part(self) -> Part {
        match self {
            On::Table | On::MaterializedView => Part::Table,
            On::View => Part::View,
            On::Schema => Part::Schema,
            On::Other => Part::Object,
        }
    }
}

/// One `ALTER … [ALTER COLUMN c] SET (…) | RESET (…) | SET TAG … | UNSET TAG …`, as the leader carries it out: the
/// object, its column (none: the object itself), the keys set (in the order written) and the keys taken off, the tags
/// set (a name, a value if one) and the tags taken off.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Change {
    pub on: On,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set: Vec<(String, Value)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reset: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tag: Vec<(String, Option<String>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub untag: Vec<String>,
    /// How a materialized view is kept, not what it means (`views::KEPT`: lateness, idle): set (a value) or taken off
    /// (none). `read` makes them `Ddl::KeepView`, which `views::keep` carries out (M5).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kept: Vec<(String, Option<String>)>,
    /// The kind, for `On::Other` (as the registry names it: `task`, `connection`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

impl Change {
    /// Does it set or take off a tag?
    fn tags(&self) -> bool { !self.tag.is_empty() || !self.untag.is_empty() }

    /// What its keys are said of.
    fn part(&self) -> Part {
        match self.column {
            Some(_) => Part::Column,
            None => self.on.part(),
        }
    }

    /// `ALTER VIEW v ALTER COLUMN c`, `ALTER SCHEMA s`: the statement's object as written.
    fn named(&self) -> String {
        let column = self.column.as_ref().map(|c| format!(" ALTER COLUMN {}", crate::objects::ident(c))).unwrap_or_default();
        let kind = match (&self.on, &self.kind) {
            (On::Other, Some(k)) => k.to_uppercase(),
            _ => self.on.sql().to_string(),
        };
        format!("ALTER {kind} {}{column}", self.name)
    }
}

/// `ALTER TABLE | VIEW | MATERIALIZED VIEW t ALTER [COLUMN] c SET (key = value, …) | RESET (key, …)`, `ALTER VIEW |
/// MATERIALIZED VIEW | SCHEMA x SET (…) | RESET (…)` and `ALTER TABLE t RESET (…)`, read against the registry's keys
/// (`Keys`), and `SET TAG …` and `UNSET TAG …` on each of them (`tagged`). A table's own `SET (…)` is sqlparser's,
/// beside its options (`table_set`).
pub(crate) fn read(w: &mut Words) -> Result<Stmt> {
    let c = read_in(w, keys()).map_err(|e| match e.chain().any(|c| c.is::<crate::codes::Coded>()) {
        true => e,
        false => crate::codes::coded("42601", format!("{e:#}")), // (words it doesn't take: a syntax error, never the server's)
    })?;
    if c.on == On::Schema && !c.kept.is_empty() {
        return schema_formats(c);
    }
    if !c.kept.is_empty() {
        let v = &c.name;
        if let Some(m) = c.set.iter().map(|(k, _)| k).chain(&c.reset).next() {
            let o = &c.kept[0].0;
            return Err(crate::codes::coded("0A000", format!("{m} is what {v} means and {o} how it is kept: change them in two statements, ALTER MATERIALIZED VIEW {v} SET ({m} = …) and ALTER MATERIALIZED VIEW {v} SET ({o} = …)")));
        }
        let set = c.kept.iter().filter_map(|(k, v)| Some((k.clone(), v.clone()?))).collect();
        let reset = c.kept.iter().filter(|(_, v)| v.is_none()).map(|(k, _)| k.clone()).collect();
        return Ok(Stmt::Ddl(vec![crate::ddl::Ddl::KeepView { name: c.name, set, reset }]));
    }
    if c.on == On::Table && c.column.is_none() && !c.reset.is_empty() && c.reset.iter().all(|k| option(k)) {
        return Ok(Stmt::SetOptions(c.name, c.reset.into_iter().map(|k| (k, String::new())).collect(), false)); // (`ALTER TABLE t RESET (ttl)`: `SET (ttl = '')`, `write::alter_spec`)
    }
    Ok(Stmt::Ddl(vec![crate::ddl::Ddl::About(c)]))
}

/// `ALTER <kind> name SET (…) | RESET (…) | SET TAG … | UNSET TAG …` for every kind of object but those this file reads by
/// their own entries (`objects::MEANT_ON_ENTRY`): one rule over the registry's kinds (`objects::Kinds`), so an extension's kind takes it
/// with no edit (views design V7, his yes 12-02). The kind is the longest of the kinds' words that follow ALTER, as COMMENT
/// ON reads it. A kind's own `SET (…)` and `RESET (…)` stay its own (`ALTER DATABASE b SET (protected = …)`, a
/// connection's options): the rule takes a list only when every key in it is one of what things mean (`meant`). None:
/// not one of these (the statement goes on to its kind's reader).
pub(crate) fn of_kind(r: &crate::registry::Registry, sql: &str) -> Option<Stmt> {
    if !crate::text::head(sql).eq_ignore_ascii_case("alter") {
        return None;
    }
    let mut w = Words::of(sql)?;
    w.next(); // (ALTER)
    let mut kinds: Vec<&'static str> = r.find::<crate::objects::Kinds>()?.0.iter().map(|k| k.name).filter(|k| !crate::objects::MEANT_ON_ENTRY.contains(k)).collect();
    kinds.order_by_key(|k| std::cmp::Reverse(k.len()));
    let kind = kinds.into_iter().find(|k| w.begins(&k.split(' ').collect::<Vec<_>>()))?;
    kind.split(' ').for_each(|_| _ = w.next());
    let name = w.name().ok()?;
    // (a key only a view says is no other object's meaning: `ALTER DATABASE d SET (binding = …)` is the database's own, as `protected` is)
    let keys: Vec<&Key> = r.find::<Keys>().map(|k| k.all()).unwrap_or_default().iter().copied().filter(|k| k.on.iter().any(|p| *p != Part::View)).collect();
    if !meaning(&w, &keys) {
        return None;
    }
    let c = Change { on: On::Other, kind: Some(kind.to_string()), name, ..Default::default() };
    Some(match body(&mut w, &keys, c) {
        Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::About(c)]),
        Err(e) if e.chain().any(|c| c.is::<crate::codes::Coded>()) => Stmt::of_error(&e, format!("{e:#}")),
        Err(e) => Stmt::Refused("42601", format!("{e:#}")), // (words it doesn't take: a syntax error, never the server's)
    })
}

/// Is what follows an object's name a change of what it means: `SET TAG`, `UNSET TAG`, or a `SET (…)` or `RESET (…)` each
/// of whose keys is one of what things mean (`meant`)?
fn meaning(w: &Words, keys: &[&Key]) -> bool {
    if ["SET TAG", "SET TAGS", "UNSET TAG", "UNSET TAGS"].iter().any(|p| w.begins(&p.split(' ').collect::<Vec<_>>())) {
        return true;
    }
    let mut look = w.clone();
    let named: Vec<String> = match () {
        _ if look.is("set") => match options(look.rest()) {
            Ok(o) => o.into_iter().map(|(k, _)| k).collect(),
            Err(_) => return false,
        },
        _ if look.is("reset") && look.sym('(') => {
            let mut named = vec![];
            while let Ok(k) = look.part() {
                named.push(k);
                if !look.sym(',') {
                    break;
                }
            }
            named
        }
        _ => return false,
    };
    !named.is_empty() && named.iter().all(|k| meant(keys, k))
}

fn keys() -> &'static [&'static Key] { crate::registry::get().find::<Keys>().map(|k| k.all()).unwrap_or_default() }

fn read_in(w: &mut Words, keys: &[&Key]) -> Result<Change> {
    w.expect("alter")?;
    let on = match () {
        _ if w.is("table") => On::Table,
        _ if w.is("schema") => On::Schema,
        _ if w.is("materialized") => {
            w.expect("view")?;
            On::MaterializedView
        }
        _ => {
            w.expect("view")?;
            On::View
        }
    };
    let name = w.name()?;
    let column = match on != On::Schema && w.is("alter") {
        true => {
            w.is("column");
            Some(w.part()?)
        }
        false => None,
    };
    body(w, keys, Change { on, name, column, ..Default::default() })
}

/// What follows the object (and its column) in `read_in`'s and `of_kind`'s statements: `SET (…)`, `RESET (…)`, `SET TAG …`
/// or `UNSET TAG …`.
fn body(w: &mut Words, keys: &[&Key], mut c: Change) -> Result<Change> {
    let form = format!("{} SET (key = value, …) | RESET (key, …)", c.named());
    if ["UNSET", "SET TAG", "SET TAGS"].iter().any(|p| w.begins(&p.split(' ').collect::<Vec<_>>())) {
        tagged(w, &mut c)?;
    } else if w.is("set") {
        for (key, value) in options(w.rest()).map_err(|e| anyhow::anyhow!("{e} ({form})"))? {
            if how_kept(&c, &key) {
                let text = match c.on {
                    On::Schema => crate::write::option_text(&value), // (a format's name, checked by `schema_formats`)
                    _ => time_text(&key, &value)?,
                };
                c.kept.push((key.clone(), Some(text)));
                continue;
            }
            let k = key_named(keys, &key, &c)?;
            c.set.push((key, valued(k, value)?));
        }
    } else {
        w.expect("reset").map_err(|e| anyhow::anyhow!("{e} ({form})"))?;
        w.expect_sym('(')?;
        let table = c.on == On::Table && c.column.is_none();
        loop {
            let mut key = w.part()?;
            while table && w.sym('.') {
                key = format!("{key}.{}", w.part()?); // (another engine's property: write.delete.mode)
            }
            if how_kept(&c, &key) {
                c.kept.push((key, None));
                if !w.sym(',') {
                    break;
                }
                continue;
            }
            match table && option(&key) {
                true => {} // (one of its options: `read` sends the list as SET's, each '')
                false if table && !meant(keys, &key) => {
                    return Err(crate::codes::coded("42601", format!("{key}: ALTER TABLE {} RESET takes its options ({}, other engines' properties such as write.delete.mode){}", c.name, and_listed(TABLE_OPTIONS), keys_of_tables(keys))));
                }
                false => {
                    key_named(keys, &key, &c)?;
                }
            }
            c.reset.push(key);
            if !w.sym(',') {
                break;
            }
        }
        w.expect_sym(')')?;
        w.sym(';');
        w.done()?;
        if let (Some(o), Some(m)) = (c.reset.iter().find(|k| table && option(k)), c.reset.iter().find(|k| !(table && option(k)))) {
            let t = &c.name;
            return Err(crate::codes::coded("0A000", format!("{m} is what {t} means and {o} one of its options: take them off in two statements, ALTER TABLE {t} RESET ({m}) and ALTER TABLE {t} RESET ({o})")));
        }
    }
    twice(&c)?;
    Ok(c)
}

/// How a materialized view is kept (`views::KEPT`), said of the view itself: `ALTER MATERIALIZED VIEW v SET (lateness = …)`.
/// A schema's default format (`set::is_format_default`) is kept here too, not what it means: `schema_formats` reads it.
fn how_kept(c: &Change, key: &str) -> bool { (c.on == On::MaterializedView && c.column.is_none() && crate::views::KEPT.contains(&key)) || (c.on == On::Schema && crate::set::is_format_default(key)) }

/// A schema's default format, as `ALTER SCHEMA s SET (default_table_format = …)` and `RESET (…)` keep it (`how_kept`): one
/// statement, its values checked as they are kept (`set::format_default`). A list that says what the schema means beside
/// them is refused, naming the two statements.
fn schema_formats(c: Change) -> Result<Stmt> {
    if let Some(m) = c.set.iter().map(|(k, _)| k).chain(&c.reset).next() {
        let o = &c.kept[0].0;
        let s = &c.name;
        return Err(crate::codes::coded("0A000", format!("{m} is what {s} means and {o} its new tables' format: change them in two statements, ALTER SCHEMA {s} SET ({m} = …) and ALTER SCHEMA {s} SET ({o} = …)")));
    }
    let mut set = std::collections::BTreeMap::new();
    for (k, v) in &c.kept {
        if let Some(v) = v {
            set.insert(k.clone(), crate::set::format_default(k, v)?);
        }
    }
    let reset = c.kept.iter().filter(|(_, v)| v.is_none()).map(|(k, _)| k.clone()).collect();
    Ok(Stmt::Ddl(vec![crate::ddl::Ddl::SchemaDefaults { name: c.name, set, reset }]))
}

/// A time a view is kept by, as written: a quoted span (`'30 seconds'`) or a number of seconds.
fn time_text(key: &str, value: &ast::Expr) -> Result<String> {
    match value {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => return Ok(s.clone()),
            ast::Value::Number(n, _) => return Ok(n.clone()),
            _ => {}
        },
        _ => {}
    }
    Err(crate::codes::coded("22023", format!("{key} takes a time, such as {key} = '30 seconds', not {value}")))
}

/// One of a table's own options (`ALTER TABLE t SET (…)`), or another engine's property (`write.delete.mode`).
fn option(k: &str) -> bool { TABLE_OPTIONS.contains(&k) || k.contains('.') || crate::rules::create::is_storage_parameter(k) } // (Postgres's own, `fillfactor`, as SET takes them: 12-02 audit L9)

/// `SET TAG name [= 'value'], …` and `UNSET TAG name, …`, after the object: each name as an identifier is (a bare one
/// in lower case), each value a quoted string. Databricks' `SET TAGS ('name' = 'value', 'name')` and `UNSET TAGS
/// ('name', …)` read into the same change, each name as written.
fn tagged(w: &mut Words, c: &mut Change) -> Result<()> {
    let set = w.is("set");
    if !set {
        w.expect("unset")?;
    }
    let listed = match () {
        _ if w.is("tags") => true,
        _ => {
            w.expect("tag")?;
            false
        }
    };
    if listed {
        w.expect_sym('(')?;
    }
    loop {
        let name = match listed {
            true => w.string()?,
            false => w.part()?,
        };
        if set {
            let value = match w.sym('=') {
                true => {
                    let near = w.near();
                    Some(w.string().map_err(|_| crate::codes::coded("42601", format!("tag {name}: its value is a quoted string ('…'), {near}")))?)
                }
                false => None,
            };
            c.tag.push((name, value));
        } else {
            c.untag.push(name);
        }
        if !w.sym(',') {
            break;
        }
    }
    if listed {
        w.expect_sym(')')?;
    }
    w.sym(';');
    w.done()?;
    let mut seen: Vec<&str> = c.tag.iter().map(|(t, _)| t.as_str()).chain(c.untag.iter().map(String::as_str)).collect();
    seen.sort_unstable();
    match seen.windows(2).find(|p| p[0] == p[1]) {
        Some(p) => Err(crate::codes::coded("42601", format!("tag {} is given twice", p[0]))),
        None => Ok(()),
    }
}

/// A key given twice in one statement is refused.
fn twice(c: &Change) -> Result<()> {
    let mut seen: Vec<&str> = c.set.iter().map(|(k, _)| k.as_str()).chain(c.reset.iter().map(String::as_str)).chain(c.kept.iter().map(|(k, _)| k.as_str())).collect();
    seen.sort_unstable();
    match seen.windows(2).find(|p| p[0] == p[1]) {
        Some(p) => bail!("{} is given twice", p[0]),
        None => Ok(()),
    }
}

/// Does `ALTER TABLE t SET (…)`'s list say what the table means (a key of `Keys`, or `comment`, or `tags`, which
/// `key_named` refuses pointing at SET TAG)? Then it is `table_set`'s, else the table's options' (`write.rs`).
pub(crate) fn says_meaning(options: &[ast::SqlOption]) -> bool {
    options.iter().any(|o| matches!(o, ast::SqlOption::KeyValue { key, .. } if meant(keys(), &key.value.to_lowercase())))
}

fn meant(keys: &[&Key], k: &str) -> bool { k == "comment" || k == TAGS || keys.iter().any(|key| key.name == k) }

/// `ALTER TABLE t SET (…)` when its list says what the table means (`says_meaning`; sqlparser reads it, as it reads the
/// table's options). Its options in the same list are refused, naming which is which.
pub(crate) fn table_set(name: String, options: &[ast::SqlOption]) -> Stmt {
    match table_set_in(keys(), name, options) {
        Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::About(c)]),
        Err(e) => Stmt::of_error(&e, format!("{e:#}")),
    }
}

fn table_set_in(keys: &[&Key], name: String, options: &[ast::SqlOption]) -> Result<Change> {
    let mut c = Change { on: On::Table, name, ..Default::default() };
    let mut option = None;
    for o in options {
        match o {
            ast::SqlOption::KeyValue { key, value } if meant(keys, &key.value.to_lowercase()) => {
                let key = key.value.to_lowercase();
                let k = key_named(keys, &key, &c)?;
                c.set.push((key, valued(k, value.clone())?));
            }
            ast::SqlOption::KeyValue { key, .. } => option = option.or(Some(key.value.to_lowercase())),
            o => bail!("{o}: ALTER TABLE {} SET takes key = value", c.name),
        }
    }
    if let (Some(option), Some((meaning, _))) = (option, c.set.first()) {
        let t = &c.name;
        return Err(crate::codes::coded("0A000", format!("{meaning} says what {t} means and {option} is one of its options: set them in two statements, ALTER TABLE {t} SET ({meaning} = …) and ALTER TABLE {t} SET ({option} = …)")));
    }
    twice(&c)?;
    Ok(c)
}

/// `(key = value, …)` as sqlparser reads an option list: each key in lower case, its value an expression.
pub(crate) fn options(rest: &str) -> Result<Vec<(String, ast::Expr)>> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(rest)?;
    p.expect_token(&Token::LParen)?;
    let mut out = vec![];
    loop {
        let key = p.parse_identifier()?.value.to_lowercase();
        p.expect_token(&Token::Eq)?;
        out.push((key, p.parse_expr()?));
        if !p.consume_token(&Token::Comma) {
            break;
        }
    }
    p.expect_token(&Token::RParen)?;
    let _ = p.consume_token(&Token::SemiColon);
    ensure!(p.peek_token().token == Token::EOF, "one list of options, then nothing");
    Ok(out)
}

/// A table's own options (`ALTER TABLE t SET (…)`), which its RESET takes off too (`read`).
const TABLE_OPTIONS: &[&str] = &["publish", "cluster_by", "ttl", "order_by", "retention", "partition_by", "file_format"];

/// `comment`: the core's own key, of every part, with or without the semantic extension. It writes the field `COMMENT ON`
/// writes (`objects::comment_key`), never the meaning's map.
const COMMENT: Key = Key { name: "comment", holds: Holds::Text, about: "what COMMENT ON says of it", on: EVERY, later: None };

/// The key of this name for `c`'s part, or why there is none: one for later is refused saying when; one that isn't
/// said of this part, or an unknown one, names the keys that are.
fn key_named<'k>(keys: &[&'k Key], name: &str, c: &Change) -> Result<&'k Key> {
    let part = c.part();
    let whose = match (c.on, &c.kind) {
        (On::Other, Some(k)) => k.as_str(),
        _ => part.word(),
    };
    let whose = format!("{} {whose}'s", if whose.starts_with(['a', 'e', 'i', 'o', 'u']) { "an" } else { "a" });
    if name == COMMENT.name {
        return Ok(&COMMENT);
    }
    if name == TAGS {
        return Err(crate::codes::coded("42601", format!("tags are set with SET TAG: {} SET TAG certified, domain = 'sales'", c.named())));
    }
    // (a column's change takes a measure's keys too: `apply` finds whether the column is one)
    let said_of = |k: &Key| k.on.contains(&part) || (part == Part::Column && k.on.contains(&Part::Measure));
    let now: Vec<&str> = keys.iter().filter(|k| k.later.is_none() && said_of(k)).map(|k| k.name).collect();
    match keys.iter().find(|k| k.name == name) {
        Some(k) if k.later.is_none() && !said_of(k) => Err(crate::codes::coded("42601", format!("{name}: {whose} meaning takes {}", and_listed(&now)))),
        Some(k) => match k.later {
            Some(when) => Err(crate::codes::coded("0A000", format!("{name}: {when}"))),
            None => Ok(k),
        },
        None if keys.is_empty() => Err(crate::codes::coded("42601", format!("{name}: {whose} meaning (label, synonyms, …) comes with the semantic extension, which this node doesn't have"))),
        None => Err(crate::codes::coded("42601", format!("{name}: {whose} meaning takes {}", and_listed(&now)))),
    }
}

/// What a table's `SET (…)` takes beyond its options, for the refusal of a key that is neither (`write::alter_spec`):
/// `, and what it means: label, synonyms, instructions and hierarchy`. Empty without the semantic extension.
pub(crate) fn table_keys_said() -> String { keys_of_tables(keys()) }

fn keys_of_tables(keys: &[&Key]) -> String {
    let now: Vec<&str> = keys.iter().filter(|k| k.later.is_none() && k.on.contains(&Part::Table)).map(|k| k.name).collect();
    match now.is_empty() {
        true => String::new(),
        false => format!(", and what it means: {}", and_listed(&now)),
    }
}

/// `a`, `a and b`, `a, b and c`.
fn and_listed<S: AsRef<str>>(words: &[S]) -> String {
    match words {
        [] => String::new(),
        [one] => one.as_ref().to_string(),
        [rest @ .., last] => format!("{} and {}", rest.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(", "), last.as_ref()),
    }
}

/// A value as its key holds it, as JSON: a string, or a list of them. An empty one is none (the key comes off).
fn valued(k: &Key, value: ast::Expr) -> Result<Value> {
    let text = |e: &ast::Expr| match e {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => Some(s.clone()),
            ast::Value::DollarQuotedString(s) => Some(s.value.clone()),
            _ => None,
        },
        _ => None,
    };
    let refused = || crate::codes::coded("22023", format!("{} takes {}, not {value}", k.name, match k.holds {
        Holds::Text => "a quoted string".to_string(),
        Holds::Texts => "a list of quoted strings (['a', 'b'])".to_string(),
        Holds::Levels => "columns in a quoted string, coarsest first ('category > product; region > country')".to_string(),
        Holds::Column => "a column's name in a quoted string ('day')".to_string(),
        Holds::OneOf(words) => one_of(words),
        Holds::Hides => "true or false".to_string(),
    }));
    // (a list as written, `['a', 'b']` or `ARRAY['a', 'b']`, or as the dialect's pass wrote it before sqlparser reads a
    // table's options: `make_array('a', 'b')`)
    let listed: Option<Vec<&ast::Expr>> = match &value {
        ast::Expr::Array(a) => Some(a.elem.iter().collect()),
        ast::Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("make_array") => match &f.args {
            ast::FunctionArguments::List(l) => l.args.iter().map(|a| match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                _ => None,
            }).collect(),
            ast::FunctionArguments::None => Some(vec![]),
            _ => None,
        },
        _ => None,
    };
    Ok(match (k.holds, &value) {
        (Holds::Text, e) => j!(text(e).ok_or_else(refused)?),
        (Holds::Texts, _) if listed.is_some() => j!(listed.unwrap_or_default().into_iter().map(|e| text(e).ok_or_else(refused)).collect::<Result<Vec<_>>>()?.into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>()),
        (Holds::Texts, e) => j!(Some(text(e).ok_or_else(refused)?).filter(|s| !s.is_empty()).into_iter().collect::<Vec<_>>()),
        (Holds::Levels, e) => {
            let said = text(e).ok_or_else(refused)?;
            let levels = levels(&said);
            ensure!(said.trim().is_empty() || levels.iter().flatten().all(|l| !l.is_empty()), crate::codes::coded("42601", format!("{}: a level is a column's name, with > between levels and ; between hierarchies ('category > product; region > country'), not '{said}'", k.name)));
            j!(levels.iter().map(|h| h.join(" > ")).collect::<Vec<_>>().join("; "))
        }
        (Holds::Column, e) => j!(text(e).ok_or_else(refused)?.trim()),
        (Holds::OneOf(words), e) => {
            let said = text(e).ok_or_else(refused)?.trim().to_ascii_lowercase();
            ensure!(said.is_empty() || words.contains(&said.as_str()), refused());
            j!(said)
        }
        (Holds::Hides, ast::Expr::Value(v)) => match v.value {
            ast::Value::Boolean(b) => j!(b),
            _ => return Err(refused()),
        },
        (Holds::Hides, _) => return Err(refused()),
    })
}

/// `one of 'a', 'b' or 'c'`: what a key that holds one of some words takes.
fn one_of(words: &[&str]) -> String { format!("one of {}", and_listed(&words.iter().map(|w| format!("'{w}'")).collect::<Vec<_>>()).replacen(" and ", " or ", 1)) }

/// A hierarchy's levels (`Holds::Levels`): each hierarchy's columns, coarsest first. Empty for an empty one.
pub fn levels(said: &str) -> Vec<Vec<&str>> {
    match said.trim().is_empty() {
        true => vec![],
        false => said.split(';').map(|h| h.split('>').map(str::trim).collect()).collect(),
    }
}

/// The columns a key's value names (`Holds::Levels`, `Holds::Column`); none for any other key.
fn columns_named<'a>(key: &str, said: &'a Value) -> Vec<&'a str> {
    let text = said.as_str().unwrap_or_default();
    match keys().iter().find(|k| k.name == key).map(|k| k.holds) {
        Some(Holds::Levels) => levels(text).into_iter().flatten().collect(),
        Some(Holds::Column) => Some(text.trim()).filter(|t| !t.is_empty()).into_iter().collect(),
        _ => vec![],
    }
}

/// The columns `c`'s levels and columns name that `has` doesn't: each one named (42703).
fn levels_there(c: &Change, name: &str, has: &dyn Fn(&str) -> bool) -> Result<()> {
    for (k, said) in &c.set {
        if let Some(gone) = columns_named(k, said).into_iter().find(|l| !has(l)) {
            return Err(crate::codes::coded("42703", crate::rules::alter::no_column(name, gone)));
        }
    }
    Ok(())
}

/// What a query that reads `name` is told when its own tags hold `deprecated` (`ALTER TABLE t SET TAG deprecated = 'use
/// orders_v2'`, semantic S3-7's third check): `orders_old is tagged deprecated: use orders_v2`, the tag's value after the
/// colon where it has one. None for an object not so tagged.
pub fn deprecated(name: &str, about: &About) -> Option<String> {
    crate::store::tags(about).find(|(t, _)| t.eq_ignore_ascii_case("deprecated")).map(|(_, said)| match said.map(str::trim).filter(|s| !s.is_empty()) {
        Some(said) => format!("{name} is tagged deprecated: {said}"),
        None => format!("{name} is tagged deprecated"),
    })
}

/// What an object means, kept through a replace of it (`CREATE OR REPLACE`): a hierarchy or a time column that names a
/// column it no longer has goes.
pub fn kept(mut own: About, has: &dyn Fn(&str) -> bool) -> About {
    own.retain(|k, v| columns_named(k, v).into_iter().all(|l| has(l)));
    own
}

/// `about` with `c`'s keys set and taken off (an empty string or list takes a key off as RESET does), and its tags: the
/// one writer of `TAGS` (`store::tags` reads them).
fn changed(mut about: About, c: &Change) -> About {
    for k in &c.reset {
        about.remove(k);
    }
    for (k, v) in &c.set {
        match v {
            Value::String(s) if s.is_empty() => about.remove(k),
            Value::Array(a) if a.is_empty() => about.remove(k),
            Value::Bool(false) => about.remove(k), // (`private = false`: as it is without the key)
            v => about.insert(k.clone(), v.clone()),
        };
    }
    if c.tags() {
        let mut tags: std::collections::BTreeMap<String, Value> = match about.remove(TAGS) {
            Some(Value::Object(t)) => t.into_iter().collect(),
            _ => Default::default(),
        };
        for t in &c.untag {
            tags.remove(t);
        }
        tags.extend(c.tag.iter().map(|(t, v)| (t.clone(), v.clone().map_or(Value::Null, Value::String))));
        if !tags.is_empty() {
            about.insert(TAGS.into(), Value::Object(tags.into_iter().collect())); // (in name order, as written back)
        }
    }
    about
}

/// Leader, under the lake's lock: one change of what a column, a table, a view or a schema means.
pub async fn apply(lake: &Lake, mut c: Change) -> Result<Value> {
    let comment = comment_of(&mut c);
    if c.on == On::Schema {
        return schema(lake, c, comment).await;
    }
    if c.on == On::Other {
        return other(lake, c, comment).await;
    }
    let (other, name) = crate::ddl::resolve(lake, &c.name).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("{name} is an attached lake's: describe it from a node of that lake")));
    let materialized = lake.cat.get::<Value>(&crate::views::view_key(&name)).await?.is_some();
    let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.filter(|v| !v.external);
    let is = match (&view, materialized) {
        (Some(_), _) => On::View,
        (None, true) => On::MaterializedView,
        (None, false) => On::Table,
    };
    if is != c.on && (view.is_some() || materialized) {
        let kind = if is == On::View { "a view" } else { "a materialized view" };
        let rightly = Change { on: is, name: name.clone(), ..c.clone() };
        return Err(crate::codes::coded("42809", format!("{name} is {kind}: {} …", rightly.named())));
    }
    if let Some(mut v) = view {
        let outputs: Vec<String> = match c.column.is_some() || !c.set.is_empty() {
            true => crate::ddl::view_outputs(lake, &v.sql).await?.into_iter().map(|(n, ..)| n).collect(),
            false => vec![],
        };
        let has = |col: &str| outputs.iter().any(|n| n == col);
        levels_there(&c, &name, &has)?;
        if c.set.iter().any(|(k, _)| k == crate::ddl::BINDING.name) {
            crate::ddl::bindings_kept(lake).await?; // (12-09 audit L5)
        }
        let (about, noted) = match &c.column {
            Some(col) => {
                if !has(col) {
                    return Err(crate::codes::coded("42703", crate::rules::alter::no_column(&name, col)));
                }
                measure_keys(&c, &name, col, crate::store::measured(&v.sql, col))?;
                let about = changed(v.about.remove(col).unwrap_or_default(), &c);
                if !about.is_empty() {
                    v.about.insert(col.clone(), about.clone());
                }
                (about, crate::objects::comment_key("column", &format!("{name}/{col}"))) // (a view's columns by their names)
            }
            None => {
                v.own = changed(std::mem::take(&mut v.own), &c);
                (v.own.clone(), crate::objects::comment_key("relation", &name))
            }
        };
        kept_on_entry(lake, !v.own.is_empty() || !v.about.is_empty()).await?;
        commit(lake, (crate::ddl::query_key(&name), crate::store::json(&v)), (noted, &comment), c.tags()).await?;
        return Ok(answer(&c, &name, &about, &comment));
    }
    let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(&name)).await? else {
        return Err(crate::codes::coded("42P01", format!("no {} {name}", c.on.sql().to_lowercase())));
    };
    lists_kept(lake).await?;
    let (about, noted) = match &c.column {
        Some(col) => {
            let about = column_set(&mut m, &name, &c, col)?;
            let stored = m.stored(col).unwrap_or(col).to_string();
            (about, crate::objects::comment_key("column", &format!("{name}/{stored}"))) // (a table's columns by their stored names)
        }
        None => {
            levels_there(&c, &name, &|col| m.output_about(col).is_some())?;
            m.about = changed(std::mem::take(&mut m.about), &c);
            (m.about.clone(), crate::objects::comment_key("relation", &name))
        }
    };
    kept_on_entry(lake, keeps(&m)).await?; // (its columns' is on their records: format 6 keeps it whole)
    commit(lake, (table_key(&name), crate::store::json(&m)), (noted, &comment), c.tags()).await?;
    Ok(answer(&c, &name, &about, &comment))
}

/// A measure's keys (`Part::Measure`: `private`, `over_time`) set on a column that is no measure: refused by name (42809).
fn measure_keys(c: &Change, name: &str, column: &str, measure: bool) -> Result<()> {
    let only = |k: &str| keys().iter().any(|x| x.name == k && x.on.contains(&Part::Measure) && !x.on.contains(&Part::Column));
    match c.set.iter().find(|(k, _)| !measure && only(k)) {
        Some((k, _)) => Err(crate::codes::coded("42809", format!("{k} is said of a view's measure (… AS MEASURE {}), and {name}.{} is none", crate::objects::ident(column), crate::objects::ident(column)))),
        None => Ok(()),
    }
}

/// The lake at `format::LISTS`, which a table's meaning needs: refused below it (0A000).
async fn lists_kept(lake: &Lake) -> Result<()> {
    let format = crate::format::of(&lake.cat).await?.format;
    if format < crate::format::LISTS {
        return Err(crate::codes::coded("0A000", format!("what a table means is kept from lake format {}, and this lake is format {format}: run this release on every node, and it rises", crate::format::LISTS)));
    }
    Ok(())
}

/// Column `col` of table or materialized view `name` (its entry `m`) as `c` changes it, set where `output_about` reads it:
/// refused for a column SQL doesn't read there (42703) or a measure's key (42809). `apply`'s, and `said_fits`'.
fn column_set(m: &mut TableMeta, name: &str, c: &Change, col: &str) -> Result<About> {
    // (a column as SQL reads it: a finished view's answers, a renamed key or a sum answered as `total` its own)
    let Some(was) = m.output_about(col) else { return Err(crate::codes::coded("42703", crate::rules::alter::no_column(name, col))) };
    measure_keys(c, name, col, false)?; // (a table's columns, and a materialized view's, are none of a view's measures)
    let about = changed(was, c);
    m.set_output_about(col, about.clone());
    Ok(about)
}

/// Does entry `m` keep a meaning a node from before `format::MEANING` drops: its own, or a finished view's answers'? (Its
/// columns' is on their records: format 6 keeps it whole.)
fn keeps(m: &TableMeta) -> bool {
    !m.about.is_empty() || m.finish.as_ref().is_some_and(|f| !f.about.is_empty())
}

/// The columns a view's meaning hides (`Holds::Hides`: `private = true`), which its reads and listings leave out.
pub fn hidden(about: &std::collections::BTreeMap<String, About>) -> Vec<String> {
    let hides: Vec<&str> = keys().iter().filter(|k| k.holds == Holds::Hides).map(|k| k.name).collect();
    about.iter().filter(|(_, a)| hides.iter().any(|h| a.get(*h) == Some(&Value::Bool(true)))).map(|(c, _)| c.clone()).collect()
}

/// What a view means, as a materialized view takes it (`part`: its own, or a column's): the keys said of a view or a measure
/// only go, as `apply` refuses them on a table (42809).
pub fn kept_by(mut about: About, part: Part) -> About {
    about.retain(|k, _| keys().iter().find(|x| x.name == k.as_str()).is_none_or(|x| x.on.contains(&part)));
    about
}

/// Refused (0A000) to replace a view with a materialized view while the view keeps what only a view keeps (`what`: questions,
/// or hidden columns): `fix` says how to take it off.
pub fn only_a_view_keeps(name: &str, what: &str, fix: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{name} has {what}, which only a view keeps: {fix}"))
}

/// A stored view's text as its reads plan it (`query::stored_views`): its hidden columns (`hidden`) left out.
pub fn without_hidden(about: &std::collections::BTreeMap<String, About>, sql: String) -> String {
    let hidden = hidden(about);
    match hidden.is_empty() {
        true => sql,
        false => format!("SELECT * EXCLUDE ({}) FROM ({sql}) AS __pondra_shown", hidden.iter().map(|c| crate::objects::ident(c)).collect::<Vec<_>>().join(", ")),
    }
}

/// Before an entry that keeps what a table, a view or a schema means, or a view's columns (`keeps`), is written: the lake at
/// `format::MEANING`, so no node of a release before is left to write the entry again without it (12-01 audit M8). Refused
/// by name while one runs; an entry that keeps none (its meaning all taken off) asks nothing.
pub async fn kept_on_entry(lake: &Lake, keeps: bool) -> Result<()> {
    if !keeps {
        return Ok(());
    }
    let what = "what a table, a view or a schema means";
    crate::format::require(lake, crate::format::MEANING, what).await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))
}

/// `c`'s `comment` key, taken out of its change (it is never a key of the meaning's map): Some(Some(text)) sets the
/// comment, Some(None) takes it off (RESET, or `''`), None leaves it.
fn comment_of(c: &mut Change) -> Option<Option<String>> {
    let set = c.set.iter().position(|(k, _)| k == COMMENT.name).map(|i| c.set.remove(i).1);
    let reset = c.reset.iter().position(|k| k == COMMENT.name).map(|i| c.reset.remove(i));
    match (set, reset) {
        (Some(v), _) => Some(v.as_str().filter(|s| !s.is_empty()).map(String::from)),
        (None, Some(_)) => Some(None),
        (None, None) => None,
    }
}

/// The entry, and its comment as `comment_of` says under its key (`objects::comment_key`), in one commit. A change of
/// tags writes `TAGGED` too, so the rights version moves (`records::Rights`): a principal's masks, which step 6's rules
/// draw from tags, are made again (L3, 12-01).
async fn commit(lake: &Lake, entry: (String, Vec<u8>), (noted, comment): (String, &Option<Option<String>>), tags: bool) -> Result<()> {
    let (mut puts, mut gone) = (vec![entry], vec![]);
    if tags {
        puts.push((TAGGED.into(), crate::store::json(&crate::log::now_ms())));
    }
    match comment {
        Some(Some(text)) => puts.push((noted, crate::store::json(text))),
        Some(None) => gone.push(noted),
        None => {}
    }
    lake.cat.commit(puts, &gone).await
}

/// A schema's meaning, on its entry (`ddl::Schema`). public has none: it is the database's own, and COMMENT ON
/// DATABASE says what the database is for.
async fn schema(lake: &Lake, c: Change, comment: Option<Option<String>>) -> Result<Value> {
    let name = c.name.clone();
    if name == crate::text::PUBLIC {
        return Err(crate::codes::coded("0A000", "public is the database's own schema: COMMENT ON DATABASE says what the database is for, and a schema of its own (CREATE SCHEMA) can say more"));
    }
    let key = crate::ddl::schema_key(&name);
    let Some(mut s) = lake.cat.get::<crate::ddl::Schema>(&key).await? else {
        return Err(crate::codes::coded("3F000", crate::ddl::no_schema(&name)));
    };
    s.about = changed(std::mem::take(&mut s.about), &c);
    kept_on_entry(lake, !s.about.is_empty()).await?;
    commit(lake, (key, crate::store::json(&s)), (crate::objects::comment_key("schema", &name), &comment), c.tags()).await?;
    Ok(answer(&c, &name, &s.about, &comment))
}

/// What an object of another kind means (`of_kind`), on its own record (`meant_key`) beside its comment, under the key
/// COMMENT ON keeps that by (`objects::noted_as`), in one commit; a meaning all taken off takes the record away.
async fn other(lake: &Lake, c: Change, comment: Option<Option<String>>) -> Result<Value> {
    let kind = c.kind.clone().context("the kind of object")?;
    let Some(noted) = crate::objects::noted_as(lake, &kind, &c.name).await? else {
        return Err(crate::codes::or("42704", anyhow::anyhow!("no {kind} {}", c.name)));
    };
    let key = meant_key(&noted);
    let about = changed(lake.cat.get::<About>(&key).await?.unwrap_or_default(), &c);
    kept_on_entry(lake, !about.is_empty()).await?;
    let (mut puts, mut gone) = (vec![], vec![]);
    match about.is_empty() {
        true => gone.push(key),
        false => puts.push((key, crate::store::json(&about))),
    }
    if c.tags() {
        puts.push((TAGGED.into(), crate::store::json(&crate::log::now_ms())));
    }
    let (family, name) = noted.split_once('/').context("an object's key")?;
    match &comment {
        Some(Some(text)) => puts.push((crate::objects::comment_key(family, name), crate::store::json(text))),
        Some(None) => gone.push(crate::objects::comment_key(family, name)),
        None => {}
    }
    lake.cat.commit(puts, &gone).await?;
    Ok(answer(&c, &c.name, &about, &comment))
}

/// The answer: the object, the column if one, what it means now, and its comment if the change said one.
fn answer(c: &Change, name: &str, about: &About, comment: &Option<Option<String>>) -> Value {
    let mut a = match (c.on, &c.kind) {
        (On::Schema, _) => j!({"schema": name}),
        (On::Other, Some(kind)) => j!({kind: name}),
        _ => j!({"table": name}),
    };
    if let Some(col) = &c.column {
        a["column"] = j!(col);
    }
    a["about"] = j!(about);
    if let Some(said) = comment {
        a["comment"] = j!(said);
    }
    a
}

/// Leader, before a materialized view is replaced (`CREATE OR REPLACE MATERIALIZED VIEW`): what it and its columns
/// mean, its columns' by SQL name, for `carry` to put on the new one.
pub async fn before_replace(lake: &Lake, name: &str) -> Result<Option<(About, Vec<(String, About)>)>> {
    let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? else { return Ok(None) };
    let d = m.described();
    let columns: Vec<(String, About)> = d.live().filter_map(|(s, n, _)| Some((n.to_string(), d.col(s)?.about.as_deref()?.clone()))).collect();
    kept_on_entry(lake, !m.about.is_empty()).await?; // (before it is replaced: `carry` puts it on the new entry)
    Ok((!m.about.is_empty() || !columns.is_empty()).then(|| (m.about.clone(), columns)))
}

/// Leader, once the new one is made: `before_replace`'s meaning put on it, for its columns still there by name.
pub async fn carry(lake: &Lake, name: &str, (own, columns): (About, Vec<(String, About)>)) -> Result<()> {
    let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(name)).await? else { return Ok(()) };
    if !columns.is_empty() {
        m.listed_now(); // (its columns' meaning is held in the list alone: `TableMeta::listed_now`)
    }
    for (column, about) in columns {
        m.set_output_about(&column, about); // (a column no longer there: dropped with it)
    }
    let own = kept(own, &|c| m.output_about(c).is_some());
    m.about = own;
    lake.cat.commit(vec![(table_key(name), crate::store::json(&m))], &[]).await?;
    Ok(())
}

// Inline (S1-4): `expr AS name WITH (key = value, …)` after an output of a view's definition, and the measures' `AS
// MEASURE name WITH (…)`. The fallback dialect's hook reads it into the output's alias, `"name pondra_about:{…}"`, which
// the front prints and CREATE VIEW takes apart (`inline`) before anything keeps the view; `placed` refuses it anywhere
// else. So it never reaches a view's stored text: what it says is kept where `ALTER VIEW v ALTER COLUMN c SET (…)` keeps
// it, and SHOW CREATE writes it back so.

/// Where an output's alias carries what it says inline: after its name, before the JSON of `Said`.
pub(crate) const INLINE: &str = " pondra_about:";

/// What an output says inline, as its alias carries it: its view's column, whether its name was quoted, and its list.
#[derive(Serialize, Deserialize)]
struct Said {
    column: String,
    quoted: bool,
    list: String,
}

/// The fallback dialect's hook (`dialect.rs`) for `AS name WITH (`: only a text GenericDialect refuses meets it.
pub(crate) fn pass() -> crate::passes::Pass {
    use crate::passes::{Hook, Parse, Pass, Run};
    Pass {
        name: "about.inline",
        order: 49, // (before `AS MEASURE name`'s, `measures::passes`, which reads its own WITH with `listed`)
        words: vec!["with"],
        marks: vec![],
        literals: true,
        run: Run::Parse(Parse {
            claims: "as name with",
            reads: &["CREATE VIEW v AS SELECT region AS area WITH (label = 'Area') FROM t", "CREATE VIEW v AS SELECT d AS \"Day\" WITH (comment = 'the day it was ordered', synonyms = ['date']), x FROM t"],
            hook: Hook::Infix { next: |p| named_with(p).map(|_| 1), read: named, settle: |s| aliased(s, |n| n.contains(INLINE)) },
        }),
    }
}

/// The alias ahead, if the tokens are `AS name WITH (`.
fn named_with(parser: &Parser) -> Option<ast::Ident> {
    let [a, n, w, l] = parser.peek_tokens_ref::<4>().map(|t| &t.token);
    let plain = |t: &Token, s: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(s));
    match n {
        Token::Word(n) if plain(a, "as") && plain(w, "with") && *l == Token::LParen => Some(match n.quote_style {
            Some(q) => ast::Ident::with_quote(q, n.value.clone()),
            None => ast::Ident::new(n.value.clone()),
        }),
        _ => None,
    }
}

/// `expr AS name WITH (…)`, after `expr`: the expression named as `listed` names it.
fn named(parser: &mut Parser, expr: &ast::Expr) -> Option<Result<ast::Expr, ParserError>> {
    let alias = named_with(parser)?;
    parser.next_token();
    parser.next_token();
    let column = crate::text::ident(&alias);
    Some(listed(parser, alias, column).map(|name| ast::Expr::Named { expr: Box::new(expr.clone()), name }))
}

/// `alias`, with the `WITH (key = value, …)` ahead read into it when there is one: `"alias pondra_about:{…}"`, which
/// `inline` takes apart. `column`: the view's column the output is (a measure's is its name).
pub(crate) fn listed(parser: &mut Parser, alias: ast::Ident, column: String) -> Result<ast::Ident, ParserError> {
    let [w, l] = parser.peek_tokens_ref::<2>().map(|t| &t.token);
    if !(matches!(w, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case("with")) && *l == Token::LParen) {
        return Ok(alias);
    }
    let options = parser.parse_options(Keyword::WITH)?;
    let list = format!("({})", options.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "));
    let said = serde_json::to_string(&Said { column, quoted: alias.quote_style.is_some(), list }).map_err(|e| ParserError::ParserError(e.to_string()))?;
    Ok(ast::Ident::with_quote('"', format!("{}{INLINE}{said}", alias.value)))
}

/// Each select item an infix hook read as a named expression whose name `ours` says is its form's, made the alias generic
/// reads its printed text as (`expr AS "name"`), so the printed text and the tree are one. The measures' settle too.
pub(crate) fn aliased(s: &mut ast::Statement, ours: fn(&str) -> bool) {
    struct Aliased(fn(&str) -> bool);
    impl ast::VisitorMut for Aliased {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                let ast::SelectItem::UnnamedExpr(ast::Expr::Named { expr, name }) = item else { continue };
                if (self.0)(&name.value) {
                    let (expr, alias) = ((**expr).clone(), name.clone());
                    *item = ast::SelectItem::ExprWithAlias { expr, alias };
                }
            }
            ControlFlow::Continue(())
        }
    }
    let _ = crate::walk::visit_mut(s, &mut Aliased(ours));
}

/// What a view's outputs say inline, taken out of its query `q`: each such output's alias given back as written, and
/// one change of its column's meaning each, read against the keys as `ALTER VIEW v ALTER COLUMN c SET (…)` reads its
/// list. Only its own SELECT's outputs say it: one anywhere else in it is refused (`placed` refuses it before this).
pub(crate) fn inline(view: &str, q: &mut ast::Query) -> Result<Vec<Change>> {
    inline_in(keys(), view, q)
}

fn inline_in(keys: &[&Key], view: &str, q: &mut ast::Query) -> Result<Vec<Change>> {
    let mut out = vec![];
    if let ast::SetExpr::Select(s) = &mut *q.body {
        for item in &mut s.projection {
            let ast::SelectItem::ExprWithAlias { alias, .. } = item else { continue };
            let Some((value, said)) = alias.value.split_once(INLINE).map(|(v, s)| (v.to_string(), s.to_string())) else { continue };
            let said: Said = crate::from_json::read(&said).context("what an output says")?;
            let mut c = Change { on: On::View, name: view.to_string(), column: Some(said.column), ..Default::default() };
            for (key, value) in options(&said.list)? {
                let k = key_named(keys, &key, &c)?;
                c.set.push((key, valued(k, value)?));
            }
            twice(&c)?;
            *alias = if said.quoted { ast::Ident::with_quote('"', value) } else { ast::Ident::new(value) };
            out.push(c);
        }
    }
    if q.to_string().contains(INLINE) {
        return Err(crate::codes::coded("42601", ELSEWHERE));
    }
    Ok(out)
}

const ELSEWHERE: &str = "WITH (…) after an output's name says what the output means in a view's or a materialized view's definition only: CREATE VIEW v AS SELECT x AS name WITH (label = '…'), … FROM …";

/// What a materialized view's outputs say inline (V5), as `inline` takes a view's: each a change of its column's meaning,
/// carried to the leader in the view's options (`OPTION`, as its key facts are) and put on its columns once it is made.
pub(crate) fn inline_materialized(view: &str, q: &mut ast::Query) -> Result<Vec<Change>> {
    Ok(inline(view, q)?.into_iter().map(|c| Change { on: On::MaterializedView, ..c }).collect())
}

/// The option a materialized view's inline meaning rides in, from the statement to the leader (`taken` takes it out).
pub(crate) const OPTION: &str = "about";

/// The inline meaning a materialized view's options carry, taken out of them so its own options never see it.
pub(crate) fn taken(options: &mut std::collections::BTreeMap<String, String>) -> Result<Vec<Change>> {
    let Some(text) = options.remove(OPTION) else { return Ok(vec![]) };
    crate::from_json::read(&text).context("what a view's outputs say")
}

/// What a materialized view's statement says beside how it is kept, taken out of its options: its facts (`facts::taken`)
/// and what its outputs say inline (`taken`). The one taking for each place that reads such a statement, so none is left
/// for `views::options` to refuse (CREATE, EXPLAIN, a reorder in place: 12-04 audit L5).
pub(crate) fn said_apart(options: &mut std::collections::BTreeMap<String, String>) -> Result<(Vec<crate::constraints::Constraint>, Vec<Change>)> {
    Ok((crate::facts::taken(options)?, taken(options)?))
}

/// Leader, once materialized view `name` is made (and what it meant carried over, for OR REPLACE): what its outputs
/// said inline, put on its columns as `ALTER MATERIALIZED VIEW … ALTER COLUMN c SET (…)` puts it.
pub(crate) async fn said_on(lake: &Lake, name: &str, said: Vec<Change>) -> Result<()> {
    for c in said {
        apply(lake, Change { name: name.to_string(), ..c }).await?;
    }
    Ok(())
}

/// What `said_on` would refuse of materialized view `name`'s inline settings (`said`), asked of the entry its replace's
/// trial made (`m`, `explain_view::plans`) while the view it replaces stands: `apply`'s own checks (12-08 audit H3).
pub(crate) async fn said_fits(lake: &Lake, name: &str, mut m: TableMeta, said: &[Change]) -> Result<()> {
    if said.is_empty() {
        return Ok(());
    }
    lists_kept(lake).await?;
    for c in said {
        let mut c = c.clone();
        comment_of(&mut c); // (as `apply` takes it out first: never a key of the meaning's map)
        let col = c.column.clone().context("an output's setting")?;
        column_set(&mut m, name, &c, &col)?;
    }
    kept_on_entry(lake, keeps(&m)).await
}

/// Refuses `WITH (…)` after an output anywhere but where `inline` takes it, a view's or a materialized view's own SELECT.
/// A temporary view's isn't taken, nor a view's that names its columns in a list after its name.
pub(crate) fn placed(stmts: &[ast::Statement]) -> Result<()> {
    for s in stmts {
        let text = s.to_string();
        if !text.contains(INLINE) {
            continue;
        }
        let ast::Statement::CreateView(v) = s else { return Err(crate::codes::coded("42601", ELSEWHERE)) };
        if v.temporary {
            return Err(crate::codes::coded("0A000", "a temporary view's outputs can't say what they mean: nothing keeps what a session's view says, so make it a view (CREATE VIEW) to say it"));
        }
        if !v.columns.is_empty() {
            return Err(crate::codes::coded("42601", "a view that names its columns in a list after its name says what they mean with ALTER VIEW v ALTER COLUMN c SET (…), or names them in its SELECT: … AS name WITH (…)"));
        }
        let own = match &*v.query.body {
            ast::SetExpr::Select(s) => s.projection.iter().filter(|i| matches!(i, ast::SelectItem::ExprWithAlias { alias, .. } if alias.value.contains(INLINE))).count(),
            _ => 0,
        };
        if text.matches(INLINE).count() > own {
            return Err(crate::codes::coded("42601", ELSEWHERE));
        }
    }
    Ok(())
}

/// The front's tree pass (`front::Trees`): `placed`, on a tree the fallback dialect read (only its hook writes the mark).
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "about.placed", order: 15, looks: &[], run: placed_tree } }

fn placed_tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        if facts.read_apart {
            placed(stmts)?;
        }
        Ok(false)
    })
}

/// Leader, as CREATE VIEW keeps a view: what its outputs say inline (`inline`) put on what its columns mean, `about` (kept
/// by OR REPLACE, `ddl::create_view`), and the comments they say as the catalog's puts and deletes. `has`: a column of
/// the view's (42703 for one it hasn't).
pub(crate) fn said_inline(view: &str, sql: &str, about: &mut std::collections::BTreeMap<String, About>, inline: Vec<Change>, has: &dyn Fn(&str) -> bool) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let (mut puts, mut gone) = (vec![], vec![]);
    // (a measure's keys go from a column kept through CREATE OR REPLACE that is no measure now: `private` hides only a measure)
    let only = |k: &str| keys().iter().any(|x| x.name == k && x.on.contains(&Part::Measure) && !x.on.contains(&Part::Column));
    for (col, said) in about.iter_mut() {
        if !crate::store::measured(sql, col) {
            said.retain(|k, _| !only(k));
        }
    }
    about.retain(|_, said| !said.is_empty());
    for mut c in inline {
        let Some(col) = c.column.clone() else { continue };
        if !has(&col) {
            return Err(crate::codes::coded("42703", crate::rules::alter::no_column(view, &col)));
        }
        measure_keys(&c, view, &col, crate::store::measured(sql, &col))?;
        levels_there(&c, view, has)?;
        let noted = crate::objects::comment_key("column", &format!("{view}/{col}"));
        match comment_of(&mut c) {
            Some(Some(text)) => puts.push((noted, crate::store::json(&text))),
            Some(None) => gone.push(noted),
            None => {}
        }
        let said = changed(about.remove(&col).unwrap_or_default(), &c);
        if !said.is_empty() {
            about.insert(col, said);
        }
    }
    Ok((puts, gone))
}

#[cfg(test)]
mod tests {
    use super::*;

    static KEYS: &[&Key] = &[
        &Key { name: "label", holds: Holds::Text, about: "", on: EVERY, later: None },
        &Key { name: "synonyms", holds: Holds::Texts, about: "", on: EVERY, later: None },
        &Key { name: "unit", holds: Holds::Text, about: "", on: &[Part::Column], later: None },
        &Key { name: "hierarchy", holds: Holds::Levels, about: "", on: &[Part::Table, Part::View], later: None },
        &Key { name: "over_time", holds: Holds::Text, about: "", on: &[Part::Column], later: Some("later") },
    ];

    /// A table or view tagged `deprecated` is told of by name, with the tag's value where it has one (semantic S3-7).
    #[test]
    fn a_deprecated_tag_is_told_with_its_value() {
        let tagged = |t: serde_json::Value| About::from([(TAGS.to_string(), t)]);
        assert_eq!(deprecated("orders_old", &tagged(j!({"deprecated": "use orders_v2"}))).as_deref(), Some("orders_old is tagged deprecated: use orders_v2"));
        assert_eq!(deprecated("t", &tagged(j!({"deprecated": null, "domain": "sales"}))).as_deref(), Some("t is tagged deprecated"));
        assert_eq!(deprecated("t", &tagged(j!({"certified": null}))), None);
        assert_eq!(deprecated("t", &About::new()), None);
    }

    /// `x AS name WITH (…)` and `AS MEASURE m WITH (…)` in a view's definition: the hook reads the list into the alias,
    /// CREATE VIEW takes it back out (`inline`) and reads it against the keys; anywhere else it is refused (`placed`).
    #[test]
    fn an_output_says_what_it_means_inline() {
        let parsed = |sql: &str| crate::dialect::parse(sql).0.unwrap();
        let taken = |sql: &str| {
            let mut stmts = parsed(sql);
            placed(&stmts).unwrap();
            let ast::Statement::CreateView(v) = &mut stmts[0] else { panic!("a view") };
            let said = inline_in(KEYS, "v", &mut v.query).map_err(|e| format!("{e:#}"));
            (v.query.to_string(), said)
        };
        let (q, said) = taken("CREATE VIEW v AS SELECT region AS Area WITH (label = 'Area', synonyms = ['zone']), d AS \"Day\" WITH (unit = 'day'), x FROM t");
        assert_eq!(q, "SELECT region AS Area, d AS \"Day\", x FROM t", "its aliases as written, and nothing else of the list");
        let said = said.unwrap();
        assert_eq!(said.iter().map(|c| (c.on, c.name.as_str(), c.column.as_deref().unwrap())).collect::<Vec<_>>(), [(On::View, "v", "area"), (On::View, "v", "Day")]);
        assert_eq!(said[0].set, vec![("label".to_string(), j!("Area")), ("synonyms".to_string(), j!(["zone"]))]);
        assert_eq!(said[1].set, vec![("unit".to_string(), j!("day"))]);
        let (q, said) = taken("CREATE VIEW v AS SELECT d, sum(x) AS MEASURE Revenue WITH (label = 'Net revenue') FROM t");
        assert_eq!((q.as_str(), said.unwrap()[0].column.as_deref()), ("SELECT d, sum(x) AS \"pondra_measure:revenue\" FROM t", Some("revenue")), "a measure's, by its name");
        assert_eq!(taken("CREATE VIEW v AS SELECT x AS a WITH (labl = 'x') FROM t").1.unwrap_err(), "labl: a column's meaning takes label, synonyms and unit");
        assert_eq!(taken("CREATE VIEW v AS SELECT x AS a WITH (hierarchy = 'a > b') FROM t").1.unwrap_err(), "hierarchy: a column's meaning takes label, synonyms and unit");
        assert_eq!(taken("CREATE VIEW v AS SELECT x AS a WITH (over_time = 'last') FROM t").1.unwrap_err(), "over_time: later");
        assert_eq!(taken("CREATE VIEW v AS SELECT x AS a WITH (label = 'a', label = 'b') FROM t").1.unwrap_err(), "label is given twice");
        let refused = |sql: &str| placed(&parsed(sql)).map_err(|e| (crate::codes::of(&e), format!("{e:#}"))).unwrap_err();
        for sql in ["SELECT x AS a WITH (label = 'x') FROM t", "SELECT sum(x) AS MEASURE m WITH (label = 'x') FROM t", "CREATE VIEW v AS SELECT * FROM (SELECT x AS a WITH (label = 'x') FROM t) s"] {
            assert_eq!(refused(sql), ("42601", ELSEWHERE.to_string()), "{sql}");
        }
        // (a materialized view's outputs say it too, V5: taken out as a view's are, each change of the view's column)
        let mut mv = parsed("CREATE MATERIALIZED VIEW m AS SELECT x AS a WITH (label = 'Amount', unit = 'EUR'), y FROM t");
        placed(&mv).unwrap();
        let ast::Statement::CreateView(v) = &mut mv[0] else { panic!("a view") };
        let said: Vec<Change> = inline_in(KEYS, "m", &mut v.query).unwrap().into_iter().map(|c| Change { on: On::MaterializedView, ..c }).collect();
        assert_eq!(v.query.to_string(), "SELECT x AS a, y FROM t");
        assert_eq!((said.len(), said[0].on, said[0].column.as_deref()), (1, On::MaterializedView, Some("a")));
        assert_eq!(said[0].set, vec![("label".to_string(), Value::from("Amount")), ("unit".to_string(), Value::from("EUR"))]);
        let mut options = std::collections::BTreeMap::from([(OPTION.to_string(), serde_json::to_string(&said).unwrap()), ("lateness".to_string(), "1 minute".to_string())]);
        assert_eq!(super::taken(&mut options).unwrap().len(), 1);
        assert_eq!(options.keys().collect::<Vec<_>>(), ["lateness"], "the view's own options never see it");
        assert_eq!(refused("CREATE TEMP VIEW v AS SELECT x AS a WITH (label = 'x') FROM t").0, "0A000");
        assert!(refused("CREATE VIEW v (b) AS SELECT x AS a WITH (label = 'x') FROM t").1.starts_with("a view that names its columns in a list"));
        assert!(placed(&parsed("CREATE VIEW v AS WITH w AS (SELECT 1 AS a) SELECT a FROM w")).is_ok(), "a WITH of its own is no meaning");
    }

    fn read(sql: &str) -> Result<Change> { read_in(&mut Words::of(sql).unwrap(), KEYS) }
    fn said(sql: &str) -> String { read(sql).map(|_| String::new()).unwrap_or_else(|e| format!("{e:#}")) }

    /// A schema's default format is kept beside no meaning, with or without the semantic extension (`read_in` with no keys), and
    /// a list that says what the schema means beside it is refused, naming the two statements (`schema_formats`).
    #[test]
    fn a_schemas_format_default_is_its_own_and_not_mixed_with_its_meaning() {
        let c = read_in(&mut Words::of("ALTER SCHEMA s SET (default_table_format = 'pondra')").unwrap(), &[]).unwrap();
        assert_eq!((c.on, c.kept.clone(), c.set.is_empty()), (On::Schema, vec![("default_table_format".to_string(), Some("pondra".to_string()))], true));
        let c = read_in(&mut Words::of("ALTER SCHEMA s RESET (default_table_format, default_file_format)").unwrap(), &[]).unwrap();
        assert_eq!(c.kept, vec![("default_table_format".to_string(), None), ("default_file_format".to_string(), None)]);
        let stmt = |sql: &str| super::schema_formats(read(sql).unwrap()).map_err(|e| format!("{e:#}"));
        assert!(matches!(stmt("ALTER SCHEMA s SET (default_file_format = 'PARQUET')"), Ok(crate::write::Stmt::Ddl(d)) if matches!(&d[0], crate::ddl::Ddl::SchemaDefaults { name, set, reset } if name == "s" && set["default_file_format"] == "parquet" && reset.is_empty())));
        assert!(matches!(stmt("ALTER SCHEMA s RESET (default_file_format)"), Ok(crate::write::Stmt::Ddl(d)) if matches!(&d[0], crate::ddl::Ddl::SchemaDefaults { set, reset, .. } if set.is_empty() && reset == &["default_file_format".to_string()])));
        let e = stmt("ALTER SCHEMA s SET (default_table_format = 'delta')").err().expect("a refusal");
        assert!(e.contains("Delta tables come in 1.1"), "{e}");
        let e = stmt("ALTER SCHEMA s SET (label = 'x', default_table_format = 'pondra')").err().expect("a refusal");
        assert!(e.starts_with("label is what s means and default_table_format its new tables' format: change them in two statements"), "{e}");
    }

    /// How a materialized view is kept (M5): `SET (lateness = …, idle = …)` and `RESET (…)` of the view itself are its,
    /// not what it means; with a key of its meaning in the same list, refused, naming the two statements.
    #[test]
    fn a_views_lateness_and_idle_are_how_it_is_kept() {
        let c = read("ALTER MATERIALIZED VIEW ops.per_minute SET (lateness = '30 seconds', idle = 60)").unwrap();
        assert_eq!((c.kept.clone(), c.set.is_empty()), (vec![("lateness".to_string(), Some("30 seconds".to_string())), ("idle".to_string(), Some("60".to_string()))], true));
        let c = read("ALTER MATERIALIZED VIEW m RESET (idle, lateness)").unwrap();
        assert_eq!((c.kept, c.reset.is_empty()), (vec![("idle".to_string(), None), ("lateness".to_string(), None)], true));
        assert!(said("ALTER MATERIALIZED VIEW m SET (lateness = '1 minute', lateness = '2 minutes')").contains("lateness is given twice"));
        assert!(said("ALTER MATERIALIZED VIEW m SET (lateness = soon)").contains("lateness takes a time, such as lateness = '30 seconds', not soon"));
        assert!(!said("ALTER VIEW v SET (lateness = '1 minute')").is_empty(), "a plain view keeps nothing");
        let stmt = |sql: &str| super::read(&mut Words::of(sql).unwrap()).map_err(|e| format!("{e:#}"));
        assert!(matches!(stmt("ALTER MATERIALIZED VIEW m SET (lateness = '30 seconds')"), Ok(crate::write::Stmt::Ddl(d)) if matches!(&d[0], crate::ddl::Ddl::KeepView { name, set, reset } if name == "m" && set.len() == 1 && reset.is_empty())));
    }

    /// The forms, the keys and their values, and what is refused, by name.
    #[test]
    fn a_columns_meaning_is_read_against_the_keys() {
        let c = read("ALTER VIEW sales ALTER COLUMN revenue SET (label = 'Net revenue', Synonyms = ['sales', 'turnover'])").unwrap();
        assert_eq!((c.on, c.name.as_str(), c.column.as_deref()), (On::View, "sales", Some("revenue")));
        assert_eq!(c.set, vec![("label".to_string(), j!("Net revenue")), ("synonyms".to_string(), j!(["sales", "turnover"]))]);
        let c = read("alter materialized view s.m alter \"Region\" reset (label, synonyms);").unwrap();
        assert_eq!((c.on, c.name.as_str(), c.column.as_deref(), c.reset), (On::MaterializedView, "s.m", Some("Region"), vec!["label".to_string(), "synonyms".to_string()]));
        assert_eq!(read("ALTER TABLE t ALTER COLUMN c SET (synonyms = 'area')").unwrap().set[0].1, j!(["area"]), "one string is a list of one");
        assert_eq!(read("ALTER TABLE t ALTER COLUMN c SET (label = '')").unwrap().set[0].1, j!(""), "an empty one takes it off");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (labl = 'x')"), "labl: a column's meaning takes label, synonyms and unit");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (over_time = 'last')"), "over_time: later");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (label = 1)"), "label takes a quoted string, not 1");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (synonyms = [1])"), "synonyms takes a list of quoted strings (['a', 'b']), not [1]");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (label = 'a', label = 'b')"), "label is given twice");
        assert_eq!(said("ALTER VIEW v ALTER COLUMN c SET (hierarchy = 'a > b')"), "hierarchy: a column's meaning takes label, synonyms and unit");
        assert!(said("ALTER TABLE t ALTER COLUMN c SET (label = 'a') x").contains("one list of options"));
        assert_eq!(read_in(&mut Words::of("ALTER TABLE t ALTER COLUMN c SET (label = 'a')").unwrap(), &[]).map_err(|e| e.to_string()).unwrap_err(),
            "label: a column's meaning (label, synonyms, …) comes with the semantic extension, which this node doesn't have");
    }

    /// A view's, a materialized view's and a schema's own meaning, and a table's RESET: each takes the keys said of it.
    #[test]
    fn an_objects_meaning_is_read_against_its_part() {
        let c = read("ALTER VIEW sales SET (label = 'Sales', hierarchy = ' region>country ;year > month ')").unwrap();
        assert_eq!((c.on, c.name.as_str(), c.column), (On::View, "sales", None));
        assert_eq!(c.set[1], ("hierarchy".to_string(), j!("region > country; year > month")), "its levels, written one way");
        assert_eq!(read("ALTER SCHEMA crm SET (synonyms = ['customers'])").unwrap().on, On::Schema);
        let c = read("ALTER TABLE t RESET (label, hierarchy)").unwrap();
        assert_eq!((c.on, c.column, c.reset.len()), (On::Table, None, 2));
        assert_eq!(read("ALTER MATERIALIZED VIEW m RESET (label)").unwrap().on, On::MaterializedView);
        assert_eq!(said("ALTER SCHEMA crm SET (unit = 'USD')"), "unit: a schema's meaning takes label and synonyms");
        assert_eq!(said("ALTER SCHEMA crm SET (hierarchy = 'a > b')"), "hierarchy: a schema's meaning takes label and synonyms");
        let mut c = read("ALTER VIEW v SET (comment = 'Orders, one a row', label = 'Orders')").unwrap();
        assert_eq!((comment_of(&mut c), c.set.len()), (Some(Some("Orders, one a row".to_string())), 1), "a comment is COMMENT ON's, never the map's");
        let mut c = read_in(&mut Words::of("ALTER TABLE t ALTER COLUMN c RESET (comment)").unwrap(), &[]).unwrap();
        assert_eq!((comment_of(&mut c), c.reset.len()), (Some(None), 0), "the core's own key, without the semantic extension too");
        assert_eq!(read("ALTER TABLE t RESET (ttl, write.delete.mode)").unwrap().reset, ["ttl", "write.delete.mode"], "a table's options, which `read` sends as SET's");
        assert_eq!(said("ALTER TABLE t RESET (label, ttl)"), "label is what t means and ttl one of its options: take them off in two statements, ALTER TABLE t RESET (label) and ALTER TABLE t RESET (ttl)");
        assert_eq!(said("ALTER TABLE t RESET (tll)"), "tll: ALTER TABLE t RESET takes its options (publish, cluster_by, ttl, order_by, retention, partition_by and file_format, other engines' properties such as write.delete.mode), and what it means: label, synonyms and hierarchy");
        assert_eq!(said("ALTER VIEW v SET (hierarchy = 'a >> b')"), "hierarchy: a level is a column's name, with > between levels and ; between hierarchies ('category > product; region > country'), not 'a >> b'");
        assert_eq!(levels("a > b; c"), vec![vec!["a", "b"], vec!["c"]]);
    }

    /// `ALTER TABLE t SET (…)` is the table's meaning when a key is one, and refused when its options are in it too.
    #[test]
    fn a_tables_set_says_what_it_means_or_its_options() {
        let options = |sql: &str| match Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0) {
            ast::Statement::AlterTable(a) => match a.operations.into_iter().next() {
                Some(ast::AlterTableOperation::SetOptionsParens { options }) => options,
                _ => panic!("{sql}"),
            },
            _ => panic!("{sql}"),
        };
        let c = table_set_in(KEYS, "t".into(), &options("ALTER TABLE t SET (Label = 'Orders', synonyms = ['sales'])")).unwrap();
        assert_eq!((c.on, c.column, c.set.len()), (On::Table, None, 2));
        let c = table_set_in(KEYS, "t".into(), &options("ALTER TABLE t SET (synonyms = make_array('sales', 'orders'))")).unwrap();
        assert_eq!(c.set[0].1, j!(["sales", "orders"]), "a list as the dialect's pass writes it");
        let e = table_set_in(KEYS, "t".into(), &options("ALTER TABLE t SET (label = 'Orders', ttl = 'ts:60')")).unwrap_err();
        assert_eq!(format!("{e:#}"), "label says what t means and ttl is one of its options: set them in two statements, ALTER TABLE t SET (label = …) and ALTER TABLE t SET (ttl = …)");
        assert_eq!(format!("{:#}", table_set_in(KEYS, "t".into(), &options("ALTER TABLE t SET (unit = 'USD')")).unwrap_err()), "unit: a table's meaning takes label, synonyms and hierarchy");
        assert!(options("ALTER TABLE t SET (ttl = 'ts:60')").iter().all(|o| !matches!(o, ast::SqlOption::KeyValue { key, .. } if meant(KEYS, &key.value))), "its options alone are its options'");
    }

    /// RESET and an empty value take a key off; a key set again is replaced.
    #[test]
    fn a_change_sets_and_takes_off() {
        let before: About = [("label".to_string(), j!("a")), ("unit".to_string(), j!("USD"))].into();
        let c = Change { on: On::Table, name: "t".into(), column: Some("c".into()), set: vec![("label".into(), j!("b")), ("synonyms".into(), j!([]))], reset: vec!["unit".into()], ..Default::default() };
        assert_eq!(changed(before, &c), About::from([("label".to_string(), j!("b"))]));
    }

    /// `SET TAG` and `UNSET TAG`, and Databricks' `SET TAGS (…)` and `UNSET TAGS (…)`: a name as an identifier is, a
    /// value a quoted string. `changed` keeps them under `TAGS`, which `store::tags` reads, and `tags` is no key of
    /// `SET (…)`.
    #[test]
    fn tags_are_set_and_taken_off() {
        let c = read("ALTER TABLE t ALTER COLUMN email SET TAG PII, domain = 'sales', \"Gold\"").unwrap();
        assert_eq!((c.column.as_deref(), c.tag.clone(), c.tags()), (Some("email"), vec![("pii".into(), None), ("domain".into(), Some("sales".into())), ("Gold".into(), None)], true));
        let c = read("alter view v set tags ('Certified', 'owner' = 'ann');").unwrap();
        assert_eq!((c.column, c.tag), (None, vec![("Certified".into(), None), ("owner".into(), Some("ann".into()))]), "Databricks' names as written");
        assert_eq!(read("ALTER SCHEMA crm UNSET TAG certified, Domain").unwrap().untag, ["certified", "domain"]);
        assert_eq!(read("ALTER MATERIALIZED VIEW m ALTER c UNSET TAGS ('pii')").unwrap().untag, ["pii"]);
        assert_eq!(said("ALTER TABLE t SET TAG pii, PII = 'x'"), "tag pii is given twice");
        assert!(said("ALTER TABLE t SET TAG level = 3").starts_with("tag level: its value is a quoted string ('…'), near 3"));
        let code = |sql: &str| super::read(&mut Words::of(sql).unwrap()).map(|_| ()).map_err(|e| crate::codes::of(&e)).unwrap_err();
        assert_eq!(code("ALTER TABLE t UNSET TBLPROPERTIES ('a')"), "42601", "words it doesn't take: a syntax error");
        assert_eq!(said("ALTER VIEW v ALTER COLUMN c SET (tags = 'pii')"), "tags are set with SET TAG: ALTER VIEW v ALTER COLUMN c SET TAG certified, domain = 'sales'");
        assert!(meant(KEYS, TAGS), "a table's SET (tags = …) is refused as a meaning, not taken for an option");
        let tag = Change { on: On::Table, name: "t".into(), tag: vec![("pii".into(), None), ("domain".into(), Some("sales".into()))], ..Default::default() };
        let about = changed(About::from([("label".to_string(), j!("Email"))]), &tag);
        assert_eq!(crate::store::tags(&about).collect::<Vec<_>>(), [("domain", Some("sales")), ("pii", None)]);
        assert_eq!(crate::objects::about_sql(&about), "label = 'Email'", "SHOW CREATE writes them as SET TAG");
        let untag = Change { untag: vec!["pii".into(), "domain".into()], tag: vec![], ..tag };
        assert_eq!(changed(about, &untag), About::from([("label".to_string(), j!("Email"))]), "the last one off takes the map off");
    }

    /// A replace keeps what an object means, but a hierarchy naming a column it no longer has goes.
    #[test]
    fn a_replace_keeps_its_meaning() {
        let own: About = [("label".to_string(), j!("Sales")), ("hierarchy".to_string(), j!("region > country"))].into();
        assert_eq!(kept(own.clone(), &|c| c != "country"), About::from([("label".to_string(), j!("Sales"))]));
        assert_eq!(kept(own.clone(), &|_| true), own);
    }

    /// No key takes a name a field of pondra.parts or of MCP's list_tables already has.
    #[test]
    #[should_panic(expected = "type: an about key can't take a name")]
    fn a_key_never_takes_a_fields_name() {
        static TYPE: Key = Key { name: "type", holds: Holds::Text, about: "", on: EVERY, later: None };
        Keys::default().add(&TYPE);
    }
}
