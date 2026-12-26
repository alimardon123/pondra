//! A section read as a table (designs/redesign/redesign.md §6): `pondra.settings`, `pondra.kinds` and every list after
//! them is one `List` in the registry's lists section, added by the extension that owns the section, and this module makes
//! each one a table the same way. A docs page is made from the same rows (`rows`), so a list and its page can't disagree,
//! and no list is written by hand.
use crate::registry::{Registry, Section};
use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::sql::sqlparser::tokenizer::Token;
use serde_json::Value;
use std::borrow::Cow;
use std::sync::Arc;

/// What a column holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cell {
    /// Text: a string as it is, a list's strings joined with ", " (an empty list is ""), anything else NULL.
    Text,
    /// true or false, anything else NULL.
    Flag,
    /// A number (a double), anything else NULL.
    Number,
}

/// Where a list's rows come from.
pub enum Rows {
    /// The build's: read from the registry the list is in, the same on every node (functions, settings, statements).
    Built(fn(&Registry) -> Vec<Value>),
    /// The node's now: read from the lake a query runs on, each time a query names the list (`pondra.metrics`). The lake
    /// comes as `Any`, since this floor names no lake: the function knows its type. The flag: whether the reader is given
    /// rows that are the whole process's (`node_metrics::sees_process`). Its table is every member's rows, each member's
    /// name in a `node` column first (`each_node`, rst1204/N1).
    Now(fn(&dyn std::any::Any, bool) -> Vec<Value>),
}

/// Rows a lake adds to a list of the build's (`Rows::Built`), as a query on that lake reads it: an installed extension's
/// kinds in `pondra.kinds` and its statements in `pondra.statements` (step 15-5). The lake comes as `Any`, as for
/// `Rows::Now`. A docs page, which has no lake, lists the build's alone.
pub struct More {
    pub list: &'static str,
    pub rows: fn(&dyn std::any::Any) -> Vec<Value>,
}

/// What the lake a query runs on says in each of the build's rows of a list (`Rows::Built`), for a reader given the whole
/// process's rows or not (as `Rows::Now`'s): what a setting is on its node (`pondra.settings`). A docs page has the build's.
pub struct Told {
    pub list: &'static str,
    pub tell: fn(&dyn std::any::Any, bool, &mut Value),
}

/// The registry's section of `More` and `Told`.
#[derive(Default)]
pub struct Mores(Vec<More>, Vec<Told>);

impl Section for Mores {
    const NAME: &'static str = "lists' lake rows";
}

impl Mores {
    pub fn add(&mut self, more: More) { self.0.push(more); }
    pub fn tell(&mut self, told: Told) { self.1.push(told); }
}

/// One list: `pondra.<name>`, its columns in order, and its rows, each a JSON object of those columns.
pub struct List {
    pub name: &'static str,
    pub columns: &'static [(&'static str, Cell)],
    pub rows: Rows,
}

/// The registry's lists section: every `pondra.*` list a section gives, each name once.
#[derive(Default)]
pub struct Lists(Vec<List>);

impl Section for Lists {
    const NAME: &'static str = "lists";
}

impl Lists {
    pub fn add(&mut self, list: List) {
        assert!(self.0.iter().all(|l| l.name != list.name), "two lists are named pondra.{}", list.name);
        self.0.push(list);
    }

    /// Every list, in the order its extensions added them.
    pub fn all(&self) -> &[List] {
        &self.0
    }
}

/// Every list of this build.
pub fn all() -> &'static [List] {
    crate::registry::get().section::<Lists>().all()
}

/// `sql` with each name of the `pondra` schema written plain where it is quoted or spaced (`"pondra"."tables"`, as BI tools and
/// ORMs write every name), so that whoever looks for one by its words finds it: these lists, the system tables a query's session
/// is given, the answers that change without a commit (`App::remembers`). Every door's text comes through here (`path::door_placed`).
pub fn plainly(sql: &str) -> Cow<'_, str> {
    static SAID: crate::text::Look = crate::text::Look::new(&["pondra"], || regex::Regex::new(r#"(?i)["`]pondra["`]|\bpondra(?:\s*/|\s*--|\s+\.|\.[^a-z_])"#).expect("a regex"));
    if !SAID.is_match(sql) {
        return Cow::Borrowed(sql);
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Cow::Borrowed(sql) }; // (the parse reports it)
    // (a word as the planner reads it: in lower case where it isn't quoted)
    let word = |t: &Token| match t {
        Token::Word(w) if w.quote_style.is_some() => Some(w.value.clone()),
        Token::Word(w) => Some(w.value.to_lowercase()),
        _ => None,
    };
    let solid = tokens.solid();
    let edits = solid.windows(3).filter_map(|w| {
        let name = word(w[2].token).filter(|n| crate::text::plain(n) && *w[1].token == Token::Period && word(w[0].token).as_deref() == Some("pondra"))?;
        let (from, to) = (w[0].start, w[2].end);
        let plain = format!("pondra.{name}");
        (!sql[from..to].eq_ignore_ascii_case(&plain)).then_some((from, to, plain))
    });
    match edits.collect::<Vec<_>>() {
        edits if edits.is_empty() => Cow::Borrowed(sql),
        edits => crate::text::spliced(sql, edits).map_or(Cow::Borrowed(sql), Cow::Owned),
    }
}

/// The lists `sql` names (`pondra.settings`, …), which are all a query reads of them.
pub fn mentioned(sql: &str) -> Vec<&'static List> {
    // (most statements name no list: one look for `pondra.` first, then each list's name read where `pondra.` stands,
    // no text made per list)
    if !crate::text::contains_ci(sql, "pondra.") {
        return vec![];
    }
    let s = sql.to_lowercase();
    let after: Vec<&str> = s.match_indices("pondra.").map(|(i, _)| &s[i + "pondra.".len()..]).collect();
    all().iter().filter(|l| after.iter().any(|a| a.starts_with(l.name))).collect()
}

/// Does `sql` name a list read now (`Rows::Now`: `pondra.metrics`)? Its answer is another each time, and its reader's
/// (`node_metrics::sees_process`): never a remembered one (`App::remembers`).
pub fn now(sql: &str) -> bool { mentioned(sql).iter().any(|l| matches!(l.rows, Rows::Now(_))) }

/// Does `sql` name a list whose rows are its node's and its reader's: one read now (`now`), or one a node says its own in
/// (`Told`: `pondra.settings`)?
pub fn of_a_node(sql: &str) -> bool {
    let told = |l: &List| crate::registry::get().find::<Mores>().is_some_and(|m| m.1.iter().any(|t| t.list == l.name));
    mentioned(sql).into_iter().any(|l| matches!(l.rows, Rows::Now(_)) || told(l))
}

/// A list's rows now, as a docs page reads them: a node's list has none without its lake.
pub fn rows(list: &List) -> Vec<Value> {
    match list.rows {
        Rows::Built(rows) => rows(crate::registry::get()),
        Rows::Now(_) => vec![],
    }
}

/// A list's rows as a query on `lake` reads them, for a reader given the whole process's rows or not (`process`): a list of
/// the build's with what the lake says in them (`Told`) and the rows it adds to them (`More`).
pub fn rows_on(list: &List, lake: &dyn std::any::Any, process: bool) -> Vec<Value> {
    match list.rows {
        Rows::Built(rows) => {
            let r = crate::registry::get();
            let mut all = rows(r);
            for told in r.find::<Mores>().map_or(&[][..], |m| &m.1).iter().filter(|t| t.list == list.name) {
                all.iter_mut().for_each(|row| (told.tell)(lake, process, row));
            }
            for more in r.find::<Mores>().map_or(&[][..], |m| &m.0).iter().filter(|m| m.list == list.name) {
                all.extend((more.rows)(lake));
            }
            all
        }
        Rows::Now(rows) => rows(lake, process),
    }
}

/// A list's table's columns: a list read now's start with the member each row is of (`node`), then the list's own.
pub fn columns(list: &List) -> Vec<(&'static str, Cell)> {
    let node = matches!(list.rows, Rows::Now(_)).then_some(("node", Cell::Text));
    node.into_iter().chain(list.columns.iter().copied()).collect()
}

/// These rows as a batch of the list's columns (`columns`), typed as it says: a list with no rows keeps its columns.
pub fn batch(list: &List, rows: &[Value]) -> datafusion::error::Result<RecordBatch> {
    let cols = self::columns(list);
    let fields: Vec<Field> = cols.iter().map(|&(name, cell)| Field::new(name, match cell { Cell::Text => DataType::Utf8, Cell::Flag => DataType::Boolean, Cell::Number => DataType::Float64 }, true)).collect();
    let columns: Vec<ArrayRef> = cols
        .iter()
        .map(|&(name, cell)| match cell {
            Cell::Text => Arc::new(rows.iter().map(|r| text(&r[name])).collect::<StringArray>()) as ArrayRef,
            Cell::Flag => Arc::new(rows.iter().map(|r| r[name].as_bool()).collect::<BooleanArray>()) as ArrayRef,
            Cell::Number => Arc::new(rows.iter().map(|r| r[name].as_f64()).collect::<Float64Array>()) as ArrayRef,
        })
        .collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// A cell as text.
fn text(v: &Value) -> Option<String> {
    match v {
        Value::Array(a) => Some(a.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")),
        Value::String(s) => Some(s.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::BuiltIn;
    use datafusion::arrow::array::Array;
    use serde_json::json;

    const COLUMNS: &[(&str, Cell)] = &[("name", Cell::Text), ("also", Cell::Text), ("on", Cell::Flag)];

    fn words(_: &Registry) -> Vec<Value> {
        vec![json!({"name": "one", "also": ["a", "b"], "on": true}), json!({"name": "two", "also": [], "on": null}), json!({"name": "three", "also": null, "on": false})]
    }

    /// A name of the `pondra` schema is found however it is written; a string, a comment and another's name stay.
    #[test]
    fn a_quoted_name_of_the_schema_is_written_plain() {
        for (sql, is) in [
            (r#"SELECT "t"."name" FROM "pondra"."tables" AS "t""#, r#"SELECT "t"."name" FROM pondra.tables AS "t""#),
            (r#"SELECT * FROM pondra."tables""#, "SELECT * FROM pondra.tables"),
            (r#"SELECT * FROM "pondra".Tables"#, "SELECT * FROM pondra.tables"),
            (r#"SELECT * FROM "crm"."pondra"."runs""#, r#"SELECT * FROM "crm".pondra.runs"#),
            ("SELECT * FROM Pondra /* its */ . runs", "SELECT * FROM pondra.runs"),
            ("SELECT * FROM pondra. runs", "SELECT * FROM pondra.runs"),
            (r#"SELECT * FROM "pondra"."find"('x')"#, "SELECT * FROM pondra.find('x')"),
        ] {
            assert_eq!(plainly(sql), is, "{sql}");
            assert!(matches!(plainly(is), Cow::Borrowed(_)), "{is}");
        }
        for sql in [r#"SELECT '"pondra"."tables"'"#, r#"SELECT 1 -- "pondra"."tables""#, r#"SELECT * FROM "Pondra"."tables""#, r#"SELECT * FROM "pondra"."Tables""#, "SELECT * FROM PONDRA.Tables", r#"SELECT "pondra" FROM t"#] {
            assert_eq!(plainly(sql), sql);
        }
    }

    /// A list's rows become its columns, typed: lists joined, null as NULL.
    #[test]
    fn a_list_is_its_columns() {
        let r = Registry::build(&[&BuiltIn { name: "words", requires: &[], register: |r| r.section_mut::<Lists>().add(List { name: "words", columns: COLUMNS, rows: Rows::Built(words) }) }]);
        let list = &r.section::<Lists>().all()[0];
        let Rows::Built(rows) = list.rows else { panic!("the build's") };
        let b = batch(list, &rows(&r)).unwrap();
        assert_eq!(b.schema().fields().iter().map(|f| (f.name().as_str(), f.data_type().clone())).collect::<Vec<_>>(), [("name", DataType::Utf8), ("also", DataType::Utf8), ("on", DataType::Boolean)]);
        let also = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((also.value(0), also.value(1), also.is_null(2)), ("a, b", "", true));
        let on = b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!((on.value(0), on.is_null(1), on.value(2)), (true, true, false));
        assert_eq!(batch(list, &[]).unwrap().schema(), b.schema(), "an empty list keeps its columns");
    }

    #[test]
    #[should_panic(expected = "two lists are named pondra.words")]
    fn a_name_is_one_lists() {
        let add = |r: &mut Registry| r.section_mut::<Lists>().add(List { name: "words", columns: COLUMNS, rows: Rows::Built(words) });
        Registry::build(&[&BuiltIn { name: "a", requires: &[], register: add }, &BuiltIn { name: "b", requires: &[], register: add }]);
    }

    /// Each list of the build gives rows of exactly its columns, so a docs page and the table read one shape.
    #[test]
    fn each_lists_rows_are_its_columns() {
        assert!(all().iter().any(|l| l.name == "settings"));
        for l in all() {
            let names: Vec<&str> = l.columns.iter().map(|c| c.0).collect();
            for r in rows(l) {
                let keys: Vec<&str> = r.as_object().expect("a row is an object").keys().map(String::as_str).collect();
                let (mut k, mut n) = (keys.clone(), names.clone());
                k.sort();
                n.sort();
                assert_eq!(k, n, "pondra.{}'s row {r} isn't its columns", l.name);
            }
        }
    }

    #[test]
    fn a_query_names_its_lists() {
        assert_eq!(mentioned("SELECT * FROM Pondra.Settings").iter().map(|l| l.name).collect::<Vec<_>>(), ["settings"]);
        assert!(mentioned("SELECT 1").is_empty());
    }
}
