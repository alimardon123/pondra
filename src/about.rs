//! What a column means, beside what it is: the semantic layer's meaning tier (designs/semantic-layer-plan.md §5, S1).
//!
//! `ALTER TABLE | VIEW | MATERIALIZED VIEW t ALTER [COLUMN] c SET (label = 'Net revenue', synonyms = ['sales'], …)` and
//! `… RESET (label, …)`. The keys are a registry section (`Keys`) that the `semantic` extension fills, so the statement is
//! the core's (ALTER's words are) while what it may say is the extension's: with `semantic` off, a key is refused by name.
//! A table's and a materialized view's column keep it on the column record (`store::About`, lake format 6); a view's in
//! its entry, by column (`ddl::StoredView::about`), which `CREATE OR REPLACE VIEW` keeps for the columns still there.
//! `SHOW CREATE` writes it back (`objects::about_sql`).

use crate::registry::Section;
use crate::store::{table_key, About, Lake, TableMeta};
use crate::words::Words;
use crate::write::Stmt;
use anyhow::{bail, ensure, Result};
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser, tokenizer::Token};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};

/// One key of a column's meaning: its name, what it holds, and what it is for. `later`: refused by name until then.
pub struct Key {
    pub name: &'static str,
    pub holds: Holds,
    pub about: &'static str,
    pub later: Option<&'static str>,
}

/// What a key's value is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Holds {
    /// A string: `label = 'Net revenue'`.
    Text,
    /// Strings: `synonyms = ['sales', 'turnover']` (one string is a list of one).
    Texts,
}

/// The registry's keys of a column's meaning, each name once.
#[derive(Default)]
pub struct Keys(Vec<&'static Key>);

impl Section for Keys {
    const NAME: &'static str = "about keys";
}

impl Keys {
    pub fn add(&mut self, k: &'static Key) {
        assert!(self.0.iter().all(|o| o.name != k.name), "two about keys are named {}", k.name);
        self.0.push(k);
    }
    pub fn all(&self) -> &[&'static Key] { &self.0 }
}

/// `pondra.about_options`' columns: a key, what its value is, what it is for, and when it comes if not yet.
pub(crate) const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::Text;
    &[("option", Text), ("holds", Text), ("about", Text), ("later", Text)]
};

/// `pondra.about_options`' rows: the registry's keys, by name.
pub(crate) fn rows(r: &crate::registry::Registry) -> Vec<Value> {
    let mut keys: Vec<&Key> = r.find::<Keys>().map(|k| k.all().to_vec()).unwrap_or_default();
    keys.sort_by_key(|k| k.name);
    keys.iter().map(|k| j!({"option": k.name, "holds": match k.holds { Holds::Text => "text", Holds::Texts => "a list of text" }, "about": k.about, "later": k.later})).collect()
}

/// Where the statement names its object: the kind as written, which the object must be.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum On {
    Table,
    View,
    MaterializedView,
}

impl On {
    fn sql(self) -> &'static str {
        match self {
            On::Table => "TABLE",
            On::View => "VIEW",
            On::MaterializedView => "MATERIALIZED VIEW",
        }
    }
}

/// One `ALTER … ALTER COLUMN c SET (…) | RESET (…)`, as the leader carries it out: the keys set (in the order written)
/// and the keys taken off.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Change {
    pub on: On,
    pub name: String,
    pub column: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set: Vec<(String, Value)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reset: Vec<String>,
}

/// `ALTER TABLE | VIEW | MATERIALIZED VIEW t ALTER [COLUMN] c SET (key = value, …) | RESET (key, …)`, read against the
/// registry's keys (`Keys`).
pub(crate) fn read(w: &mut Words) -> Result<Stmt> {
    let keys = crate::registry::get().find::<Keys>().map(|k| k.all()).unwrap_or_default();
    Ok(match read_in(w, keys) {
        Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::About(c)]),
        Err(e) => Stmt::of_error(&e, format!("{e:#}")),
    })
}

fn read_in(w: &mut Words, keys: &[&Key]) -> Result<Change> {
    w.expect("alter")?;
    let on = match () {
        _ if w.is("table") => On::Table,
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
    w.expect("alter")?;
    w.is("column");
    let column = w.part()?;
    let form = format!("ALTER {} {name} ALTER COLUMN {column} SET (key = value, …) | RESET (key, …)", on.sql());
    let (mut set, mut reset) = (vec![], vec![]);
    if w.is("set") {
        for (key, value) in options(w.rest()).map_err(|e| anyhow::anyhow!("{e} ({form})"))? {
            let k = key_named(keys, &key)?;
            set.push((key, valued(k, value)?));
        }
    } else {
        w.expect("reset").map_err(|e| anyhow::anyhow!("{e} ({form})"))?;
        w.expect_sym('(')?;
        loop {
            let key = w.part()?;
            key_named(keys, &key)?;
            reset.push(key);
            if !w.sym(',') {
                break;
            }
        }
        w.expect_sym(')')?;
        w.sym(';');
        w.done()?;
    }
    let mut seen: Vec<&str> = set.iter().map(|(k, _)| k.as_str()).chain(reset.iter().map(String::as_str)).collect();
    seen.sort_unstable();
    if let Some(twice) = seen.windows(2).find(|p| p[0] == p[1]) {
        bail!("{} is given twice", twice[0]);
    }
    Ok(Change { on, name, column, set, reset })
}

/// `(key = value, …)` as sqlparser reads an option list: each key in lower case, its value an expression.
fn options(rest: &str) -> Result<Vec<(String, ast::Expr)>> {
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

/// The key of this name, or why there is none: one for later is refused saying when; an unknown one names the keys.
fn key_named<'k>(keys: &[&'k Key], name: &str) -> Result<&'k Key> {
    if name == "comment" {
        return Err(crate::codes::coded("0A000", "comment: COMMENT ON COLUMN t.c IS '…' writes a column's comment"));
    }
    match keys.iter().find(|k| k.name == name) {
        Some(k) => match k.later {
            Some(when) => Err(crate::codes::coded("0A000", format!("{name}: {when}"))),
            None => Ok(k),
        },
        None if keys.is_empty() => Err(crate::codes::coded("42601", format!("{name}: a column's meaning (label, synonyms, …) comes with the semantic extension, which this node doesn't have"))),
        None => {
            let now: Vec<&str> = keys.iter().filter(|k| k.later.is_none()).map(|k| k.name).collect();
            Err(crate::codes::coded("42601", format!("{name}: a column's meaning takes {}", and_listed(&now))))
        }
    }
}

/// `a`, `a and b`, `a, b and c`.
fn and_listed(words: &[&str]) -> String {
    match words {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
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
    let refused = || anyhow::anyhow!("{} takes {}, not {value}", k.name, match k.holds {
        Holds::Text => "a quoted string",
        Holds::Texts => "a list of quoted strings (['a', 'b'])",
    });
    Ok(match (k.holds, &value) {
        (Holds::Text, e) => j!(text(e).ok_or_else(refused)?),
        (Holds::Texts, ast::Expr::Array(a)) => j!(a.elem.iter().map(|e| text(e).ok_or_else(refused)).collect::<Result<Vec<_>>>()?.into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>()),
        (Holds::Texts, e) => j!(Some(text(e).ok_or_else(refused)?).filter(|s| !s.is_empty()).into_iter().collect::<Vec<_>>()),
    })
}

/// `about` with `c`'s keys set and taken off: an empty string or list takes a key off as RESET does.
fn changed(mut about: About, c: &Change) -> About {
    for k in &c.reset {
        about.remove(k);
    }
    for (k, v) in &c.set {
        match v {
            Value::String(s) if s.is_empty() => about.remove(k),
            Value::Array(a) if a.is_empty() => about.remove(k),
            v => about.insert(k.clone(), v.clone()),
        };
    }
    about
}

/// Leader, under the lake's lock: one change of a column's meaning.
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    let (other, name) = crate::ddl::resolve(lake, &c.name).await?;
    ensure!(other.is_none(), "{name} is an attached lake's: describe it from a node of that lake");
    let materialized = lake.cat.get::<Value>(&crate::views::view_key(&name)).await?.is_some();
    let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.filter(|v| !v.external);
    let is = match (&view, materialized) {
        (Some(_), _) => On::View,
        (None, true) => On::MaterializedView,
        (None, false) => On::Table,
    };
    if is != c.on && (view.is_some() || materialized) {
        let kind = if is == On::View { "a view" } else { "a materialized view" };
        return Err(crate::codes::coded("42809", format!("{name} is {kind}: ALTER {} {name} ALTER COLUMN {} …", is.sql(), crate::objects::ident(&c.column))));
    }
    if let Some(mut v) = view {
        if !crate::ddl::view_outputs(lake, &v.sql).await?.iter().any(|(n, ..)| *n == c.column) {
            return Err(crate::codes::coded("42703", crate::rules::alter::no_column(&name, &c.column)));
        }
        let about = changed(v.about.remove(&c.column).unwrap_or_default(), &c);
        if !about.is_empty() {
            v.about.insert(c.column.clone(), about.clone());
        }
        lake.cat.commit(vec![(crate::ddl::query_key(&name), crate::store::json(&v))], &[]).await?;
        return Ok(answer(&name, &c.column, &about));
    }
    let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(&name)).await? else {
        return Err(crate::codes::coded("42P01", format!("no {} {name}", c.on.sql().to_lowercase())));
    };
    let format = crate::format::of(&lake.cat).await?.format;
    if format < crate::format::LISTS {
        return Err(crate::codes::coded("0A000", format!("a column's meaning is kept from lake format {}, and this lake is format {format}: it rises once every node runs this release", crate::format::LISTS)));
    }
    let Some(stored) = m.stored(&c.column).map(str::to_string) else { return Err(crate::codes::coded("42703", crate::rules::alter::no_column(&name, &c.column))) };
    let about = changed(m.col(&stored).and_then(|c| c.about.as_deref().cloned()).unwrap_or_default(), &c);
    m.set_about(&stored, about.clone());
    lake.cat.commit(vec![(table_key(&name), crate::store::json(&m))], &[]).await?;
    Ok(answer(&name, &c.column, &about))
}

fn answer(name: &str, column: &str, about: &About) -> Value { j!({"table": name, "column": column, "about": about}) }

#[cfg(test)]
mod tests {
    use super::*;

    static KEYS: &[&Key] = &[
        &Key { name: "label", holds: Holds::Text, about: "", later: None },
        &Key { name: "synonyms", holds: Holds::Texts, about: "", later: None },
        &Key { name: "over_time", holds: Holds::Text, about: "", later: Some("later") },
    ];

    fn read(sql: &str) -> Result<Change> { read_in(&mut Words::of(sql).unwrap(), KEYS) }

    /// The forms, the keys and their values, and what is refused, by name.
    #[test]
    fn a_columns_meaning_is_read_against_the_keys() {
        let c = read("ALTER VIEW sales ALTER COLUMN revenue SET (label = 'Net revenue', Synonyms = ['sales', 'turnover'])").unwrap();
        assert_eq!((c.on, c.name.as_str(), c.column.as_str()), (On::View, "sales", "revenue"));
        assert_eq!(c.set, vec![("label".to_string(), j!("Net revenue")), ("synonyms".to_string(), j!(["sales", "turnover"]))]);
        let c = read("alter materialized view s.m alter \"Region\" reset (label, synonyms);").unwrap();
        assert_eq!((c.on, c.name.as_str(), c.column.as_str(), c.reset), (On::MaterializedView, "s.m", "Region", vec!["label".to_string(), "synonyms".to_string()]));
        assert_eq!(read("ALTER TABLE t ALTER COLUMN c SET (synonyms = 'area')").unwrap().set[0].1, j!(["area"]), "one string is a list of one");
        assert_eq!(read("ALTER TABLE t ALTER COLUMN c SET (label = '')").unwrap().set[0].1, j!(""), "an empty one takes it off");
        let said = |sql: &str| read(sql).map(|_| String::new()).unwrap_or_else(|e| format!("{e:#}"));
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (labl = 'x')"), "labl: a column's meaning takes label and synonyms");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (over_time = 'last')"), "over_time: later");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (comment = 'x')"), "comment: COMMENT ON COLUMN t.c IS '…' writes a column's comment");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (label = 1)"), "label takes a quoted string, not 1");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (synonyms = [1])"), "synonyms takes a list of quoted strings (['a', 'b']), not [1]");
        assert_eq!(said("ALTER TABLE t ALTER COLUMN c SET (label = 'a', label = 'b')"), "label is given twice");
        assert!(said("ALTER TABLE t ALTER COLUMN c SET (label = 'a') x").contains("one list of options"));
        assert_eq!(read_in(&mut Words::of("ALTER TABLE t ALTER COLUMN c SET (label = 'a')").unwrap(), &[]).map_err(|e| e.to_string()).unwrap_err(),
            "label: a column's meaning (label, synonyms, …) comes with the semantic extension, which this node doesn't have");
    }

    /// RESET and an empty value take a key off; a key set again is replaced.
    #[test]
    fn a_change_sets_and_takes_off() {
        let before: About = [("label".to_string(), j!("a")), ("unit".to_string(), j!("USD"))].into();
        let c = Change { on: On::Table, name: "t".into(), column: "c".into(), set: vec![("label".into(), j!("b")), ("synonyms".into(), j!([]))], reset: vec!["unit".into()] };
        assert_eq!(changed(before, &c), About::from([("label".to_string(), j!("b"))]));
    }
}
