//! Verified questions: the semantic layer's examples (designs/semantic-layer-plan.md §5, S1-6). A question is a part of a
//! schema or a view: a name, the question in words and the query that answers it, which names its numbers with
//! `MEASURE(…)` so it never writes out what a number means itself.
//!
//! `ALTER SCHEMA | VIEW x ADD QUESTION [IF NOT EXISTS] name 'words' AS query` and `… DROP QUESTION [IF EXISTS] name`.
//! There is no `OR REPLACE`: a change is a DROP and an ADD. The query is planned as it is added, so one that names a table,
//! a column or a measure not there is refused then. A question is kept in its schema's or its view's entry
//! (`ddl::Schema::questions`, `ddl::StoredView::questions`), so it is renamed, cloned, dropped and brought back with it,
//! and `CREATE OR REPLACE VIEW` keeps it. `pondra.parts` lists each (`find::parts`, kind `question`), and `SHOW CREATE`
//! writes it back (`objects::question_sql`).

use crate::about::On;
use crate::store::Lake;
use crate::words::Words;
use crate::write::Stmt;
use anyhow::Result;
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};

/// A question as its schema or view keeps it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Question {
    pub name: String,
    /// The question in words: what an agent or a person would ask.
    pub text: String,
    /// The query that answers it, as written.
    pub sql: String,
}

/// One `ADD QUESTION` or `DROP QUESTION`, as the leader carries it out: the schema or view, and what is done.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Change {
    pub on: On,
    pub name: String,
    pub change: Op,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Add { question: Question, if_not_exists: bool },
    Drop { name: String, if_exists: bool },
}

impl Change {
    /// The statement's object as written: `ALTER SCHEMA crm`, `ALTER VIEW sales`.
    fn named(&self) -> String {
        match self.on {
            On::Schema => format!("ALTER SCHEMA {}", self.name),
            _ => format!("ALTER VIEW {}", self.name),
        }
    }
}

/// `ALTER SCHEMA | VIEW x ADD QUESTION [IF NOT EXISTS] name 'words' AS query` and `… DROP QUESTION [IF EXISTS] name`
/// (`core_statements`). Words it doesn't take are a syntax error (42601).
pub(crate) fn read(w: &mut Words) -> Result<Stmt> {
    let c = read_in(w).map_err(|e| match e.chain().any(|c| c.is::<crate::codes::Coded>()) {
        true => e,
        false => crate::codes::coded("42601", format!("{e:#}")),
    })?;
    Ok(Stmt::Ddl(vec![crate::ddl::Ddl::Question(c)]))
}

fn read_in(w: &mut Words) -> Result<Change> {
    w.expect("alter")?;
    let on = match w.is("schema") {
        true => On::Schema,
        false => {
            w.expect("view")?;
            On::View
        }
    };
    let name = w.name()?;
    if w.is("drop") {
        w.expect("question")?;
        let if_exists = w.begins(&["IF", "EXISTS"]);
        if if_exists {
            w.expect_all(&["if", "exists"])?;
        }
        let question = w.part()?;
        w.sym(';');
        w.done()?;
        return Ok(Change { on, name, change: Op::Drop { name: question, if_exists } });
    }
    w.expect_all(&["add", "question"])?;
    let if_not_exists = w.begins(&["IF", "NOT", "EXISTS"]);
    if if_not_exists {
        w.expect_all(&["if", "not", "exists"])?;
    }
    let question = w.part()?;
    let form = format!("ADD QUESTION {question} 'Which regions grew most?' AS SELECT …");
    let near = w.near();
    let text = w.string().map_err(|_| crate::codes::coded("42601", format!("question {question}: the question in words comes next, quoted ({form}), {near}")))?;
    if !w.is("as") {
        return Err(crate::codes::coded("42601", format!("question {question}: AS and the query that answers it come next ({form}), {}", w.near())));
    }
    let sql = w.rest().trim().trim_end_matches(';').trim_end().to_string();
    let c = Change { on, name, change: Op::Add { question: Question { name: question, text, sql }, if_not_exists } };
    answered(&c)?;
    Ok(c)
}

/// An added question's query is one query that names its numbers with `MEASURE(…)`, so the question never writes out what
/// a number means itself (§5); the leader plans it too (`apply`).
fn answered(c: &Change) -> Result<()> {
    let Op::Add { question: q, .. } = &c.change else { return Ok(()) };
    let stmts = crate::dialect::parse(&q.sql).0.map_err(|e| crate::codes::coded("42601", format!("question {}: its query doesn't read: {e}", q.name)))?;
    let not = match stmts.as_slice() {
        [ast::Statement::Query(_)] => None,
        [s] => Some(s.to_string().split_whitespace().next().unwrap_or_default().to_uppercase()),
        _ => Some(format!("{} statements", stmts.len())),
    };
    if let Some(not) = not {
        return Err(crate::codes::coded("42601", format!("question {}: what answers it is one query (SELECT …), not {not}", q.name)));
    }
    if !crate::text::calls_measure(&q.sql) {
        return Err(crate::codes::coded(
            "42601",
            format!("question {0}: its query names its numbers with MEASURE(…), the measures of a view, so the question never writes out what a number means: {1} ADD QUESTION {0} '…' AS SELECT region, MEASURE(revenue) FROM sales GROUP BY region", q.name, c.named()),
        ));
    }
    Ok(())
}

/// Leader: adds or drops the question in its schema's or its view's entry, in one commit. An added question's query is
/// planned first, as the lake's node, so one naming what isn't there is refused by name.
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    let (key, mut entry) = entry(lake, &c).await?;
    let mut questions: Vec<Question> = serde_json::from_value(entry["questions"].take()).unwrap_or_default();
    let named = c.named();
    let done = match &c.change {
        Op::Add { question, if_not_exists } => {
            if questions.iter().any(|q| q.name == question.name) {
                if *if_not_exists {
                    return Ok(answer(&c, "there"));
                }
                return Err(crate::codes::coded("42710", format!("question {} is already on {}: {named} DROP QUESTION {0} first, then ADD it again", question.name, c.name)));
            }
            if let Err(e) = crate::ddl::view_outputs(lake, &question.sql).await {
                return Err(crate::codes::coded(crate::codes::of(&e), format!("question {}: {e:#}", question.name))); // (what its query names, there)
            }
            questions.push(question.clone());
            "added"
        }
        Op::Drop { name, if_exists } => match questions.iter().position(|q| &q.name == name) {
            Some(at) => {
                questions.remove(at);
                "dropped"
            }
            None if *if_exists => return Ok(answer(&c, "not there")),
            None => return Err(crate::codes::coded("42704", format!("no question {name} on {}{}", c.name, listed(&questions)))),
        },
    };
    if !questions.is_empty() {
        entry["questions"] = j!(questions);
    } else if let Some(o) = entry.as_object_mut() {
        o.remove("questions");
    }
    crate::about::kept_on_entry(lake, !questions.is_empty()).await?; // (lake format 12, as an object's meaning: a node from before drops them)
    lake.cat.commit(vec![(key, crate::store::json(&entry))], &[]).await?;
    Ok(answer(&c, done))
}

/// The entry the question goes in, by its key: a schema's (`ns/`), or a view's (`q/`, not a view of files). A table or a
/// materialized view has none: refused by name, as public is (it has no entry; a schema of its own does).
async fn entry(lake: &Lake, c: &Change) -> Result<(String, Value)> {
    if c.on == On::Schema {
        if c.name == crate::text::PUBLIC {
            return Err(crate::codes::coded("0A000", "public is the database's own schema and keeps no questions: put them in a schema of its own (CREATE SCHEMA), or on a view"));
        }
        let key = crate::ddl::schema_key(&c.name);
        return match lake.cat.get::<Value>(&key).await? {
            Some(e) => Ok((key, e)),
            None => Err(crate::codes::coded("3F000", crate::ddl::no_schema(&c.name))),
        };
    }
    let (other, name) = crate::ddl::resolve(lake, &c.name).await?;
    if other.is_some() {
        return Err(crate::codes::coded("0A000", format!("{name} is an attached lake's: add its questions from a node of that lake")));
    }
    let key = crate::ddl::query_key(&name);
    match lake.cat.get::<Value>(&key).await? {
        Some(e) if e["external"] != j!(true) => return Ok((key, e)),
        _ => {}
    }
    let kind = match () {
        _ if lake.cat.get::<Value>(&crate::views::view_key(&name)).await?.is_some() => "a materialized view",
        _ if lake.cat.get::<Value>(&crate::store::table_key(&name)).await?.is_some() => "a table",
        _ if lake.cat.get::<Value>(&key).await?.is_some() => "a view of files",
        _ => return Err(crate::codes::coded("42P01", format!("no view {name}"))),
    };
    Err(crate::codes::coded("42809", format!("{name} is {kind}: a question goes on a view, or on a schema (ALTER SCHEMA s ADD QUESTION …)")))
}

/// `, its questions: a, b`, or nothing when it has none.
fn listed(questions: &[Question]) -> String {
    match questions.is_empty() {
        true => String::new(),
        false => format!(" (its questions: {})", questions.iter().map(|q| q.name.as_str()).collect::<Vec<_>>().join(", ")),
    }
}

/// The answer: the schema or view, the question, and what became of it.
fn answer(c: &Change, done: &str) -> Value {
    let question = match &c.change {
        Op::Add { question, .. } => &question.name,
        Op::Drop { name, .. } => name,
    };
    let mut a = match c.on {
        On::Schema => j!({"schema": c.name}),
        _ => j!({"view": c.name}),
    };
    a["question"] = j!(question);
    a["done"] = j!(done);
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> Result<Change> { read_in(&mut Words::of(sql).unwrap()) }
    fn said(sql: &str) -> (String, String) {
        let e = super::read(&mut Words::of(sql).unwrap()).map(|_| ()).unwrap_err();
        (crate::codes::of(&e).to_string(), format!("{e:#}"))
    }

    /// A follower forwards a question's change to the leader as a `Ddl`, whose wire tag is `op`: the change's own field must
    /// not be `op` too (a duplicate field, refused by the leader), and the JSON must come back as it went.
    #[test]
    fn a_question_ddl_has_one_op_and_comes_back_equal() {
        for sql in ["ALTER SCHEMA crm ADD QUESTION q 'Revenue?' AS SELECT MEASURE(revenue) FROM sales", "ALTER VIEW sales DROP QUESTION IF EXISTS q"] {
            let d = crate::ddl::Ddl::Question(read(sql).unwrap());
            let j = serde_json::to_string(&d).unwrap();
            assert_eq!(j.matches("\"op\":").count(), 1, "{j}");
            let back: crate::ddl::Ddl = serde_json::from_str(&j).unwrap();
            assert_eq!(serde_json::to_string(&back).unwrap(), j);
        }
    }

    /// ADD QUESTION and DROP QUESTION on a schema and a view, their IF forms, and what is refused by name.
    #[test]
    fn a_question_is_read_with_its_words_and_query() {
        let c = read("ALTER SCHEMA crm ADD QUESTION Top_Regions 'Which regions grew most?' AS SELECT region, MEASURE(revenue) FROM crm.sales GROUP BY region;").unwrap();
        assert_eq!((c.on, c.name.as_str()), (On::Schema, "crm"));
        assert_eq!(c.change, Op::Add { question: Question { name: "top_regions".into(), text: "Which regions grew most?".into(), sql: "SELECT region, MEASURE(revenue) FROM crm.sales GROUP BY region".into() }, if_not_exists: false });
        let c = read("alter view sales add question if not exists \"Q1\" 'Revenue?' as select measure(revenue) from sales").unwrap();
        assert!(matches!(&c.change, Op::Add { question, if_not_exists: true } if question.name == "Q1"));
        assert_eq!(read("ALTER VIEW sales DROP QUESTION IF EXISTS q1").unwrap().change, Op::Drop { name: "q1".into(), if_exists: true });
        assert_eq!(read("ALTER SCHEMA crm DROP QUESTION q1;").unwrap().change, Op::Drop { name: "q1".into(), if_exists: false });
        let refused = |sql: &str| said(sql).1;
        assert!(refused("ALTER VIEW sales ADD QUESTION q AS SELECT 1").starts_with("question q: the question in words comes next, quoted"));
        assert!(refused("ALTER VIEW sales ADD QUESTION q 'Revenue?' SELECT 1").starts_with("question q: AS and the query that answers it come next"));
        assert!(refused("ALTER VIEW sales ADD QUESTION q 'Revenue?' AS SELECT sum(amount) FROM orders").starts_with("question q: its query names its numbers with MEASURE(…)"));
        assert!(refused("ALTER VIEW sales ADD QUESTION q 'Revenue?' AS DELETE FROM orders").starts_with("question q: what answers it is one query"));
        assert!(refused("ALTER VIEW sales ADD QUESTION q 'Revenue?' AS SELECT MEASURE(revenue) FROM sales; SELECT 1").starts_with("question q: what answers it is one query"));
        assert_eq!(said("ALTER VIEW sales DROP QUESTION").0, "42601", "words it doesn't take: a syntax error");
    }
}
