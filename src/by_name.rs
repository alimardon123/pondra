//! A write's columns said by a word and not one by one: DuckDB's and Spark's `INSERT INTO t BY NAME query`, a MERGE's `UPDATE SET *`
//! and `INSERT *` (Spark's, Delta's), its `UPDATE BY NAME`, `INSERT BY NAME` and `… BY POSITION` (DuckDB's), and `USING s USING (id)`.
//!
//! The parser reads each as a column no table has (`MARKS`, written by `friendly.spelled`'s hook: `marked`, `merged`), so the statement
//! is a tree like any other wherever it stands: alone, in a PREPARE or an EXPLAIN, after a WITH, with ON CONFLICT or RETURNING. This
//! pass then asks for the columns and lists them:
//!
//! - BY NAME: each of the query's columns into the table's of its name; the table's others are left as they are, or get their DEFAULT.
//! - `*`: every column of the table from the source's of its name. A source that lacks one is refused, as Delta refuses it, and one it
//!   has beside them (a change's `op`) is left out. (DuckDB's `*` goes by position, which would put a value in another column.)
//! - BY POSITION: the first into the first; so too a MERGE's `UPDATE` and `INSERT` with nothing after them, as DuckDB reads them.
use anyhow::{ensure, Result};
use datafusion::sql::sqlparser::ast::{
    Assignment, AssignmentTarget, BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Insert, Merge, MergeAction, MergeInsertKind,
    ObjectName, Query, Statement, TableFactor, VisitorMut,
};
use datafusion::sql::sqlparser::keywords::Keyword as K;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::ops::ControlFlow;

use crate::asks::{Ask, Asks};
use pondra_base::dialect::{Piece, Rest, Splice};

/// How a write's columns are found.
#[derive(Clone, Copy, PartialEq)]
enum By {
    Name,
    All,
    Position,
}

/// The column each stands as until the columns are known.
const MARKS: [(&str, By); 3] = [("pondra_by_name", By::Name), ("pondra_by_all", By::All), ("pondra_by_position", By::Position)];

/// The call a MERGE's `USING (id, k)` stands as in its ON's place.
const SHARED: &str = "pondra_using";

fn mark(by: By) -> &'static str { MARKS.iter().find(|(_, b)| *b == by).expect("each has one").0 }

fn marks(o: &ObjectName) -> Option<By> {
    let name = o.0.last()?.as_ident()?;
    MARKS.iter().find(|(m, _)| *m == name.value).map(|(_, by)| *by)
}

/// The front's look (`passes.rs`): one of the words, in a statement that writes, or its mark, as Spark SQL's reader leaves it.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "by_name.wanted", order: 9, words: vec!["using", "pondra_by_name", "pondra_by_all", "pondra_by_position"], marks: vec![&["by", "name"], &["by", "position"], &["set", "*"], &["insert", "*"]], literals: false, run: crate::passes::Run::Wants(wanted) }
}

/// Whether an INSERT or a MERGE says one of the words `pass` is triggered by.
fn wanted(sql: &str) -> bool {
    static WORDS: crate::text::Look = crate::text::Look::new(&["using", "pondra_by_name", "pondra_by_all", "pondra_by_position", "by", "*"], || {
        const GAP: &str = r"(?:\s|--[^\n]*\n|/\*(?s:.*?)\*/)"; // (what may stand between two words)
        regex::Regex::new(&format!(r"(?i)\busing\b|\bpondra_by_(?:name|all|position)\b|\bby{GAP}+(?:name|position)\b|\b(?:set|insert){GAP}*\*")).expect("a regex")
    });
    crate::text::has_word_ci(sql, &["insert", "merge"]) && WORDS.is_match(sql)
}

/// The front's tree pass (`front::Trees`): before any that reads an INSERT's columns.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "by_name.listed", order: 7, looks: &["by_name.wanted"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut listed = Listed { here: facts.name.to_string(), ..Default::default() };
        crate::asks::walk(front, stmts, &mut listed).await?;
        Ok(listed.any)
    })
}

/// The splice for the words after an INSERT INTO's table, whose name starts at `from`: BY NAME's column list, or nothing for BY
/// POSITION.
pub(crate) fn marked(r: &Rest, from: usize) -> Option<Splice> {
    let mut at = from + r.is(from, K::TABLE) as usize;
    while matches!(r.token(at + 1), Token::Period) {
        at += 2;
    }
    let by = if r.is(at + 1, K::AS) { at + 3 } else { at + 1 }; // (`INSERT INTO t AS x BY NAME …`)
    let list = match () {
        _ if !matches!(r.token(at), Token::Word(_)) || !r.is(by, K::BY) => return None,
        _ if r.named(by + 1, "name") => vec![Piece::Text(format!("({})", mark(By::Name)))],
        _ if r.named(by + 1, "position") => vec![],
        _ => return None,
    };
    Some(r.splice(by, by + 2, list))
}

/// The splices for the actions with no columns of their own of the MERGE that stands at `merge`, and for the USING that stands for its
/// ON.
pub(crate) fn merged(r: &Rest, merge: usize) -> Vec<Splice> {
    let mut edits = vec![];
    let at = |i: usize| match r.token(i) {
        Token::Mul => Some((i + 1, By::All)),
        _ if r.is(i, K::BY) && r.named(i + 1, "name") => Some((i + 2, By::Name)),
        _ if r.is(i, K::BY) && r.named(i + 1, "position") => Some((i + 2, By::Position)),
        _ => None,
    };
    // (`THEN UPDATE` and `THEN INSERT` with nothing after them, DuckDB's shortest: by position)
    let alone = |i: usize| (i == r.len() || r.is(i, K::WHEN) || r.is(i, K::RETURNING) || matches!(r.token(i), Token::SemiColon | Token::RParen | Token::EOF)).then_some((i, By::Position));
    let mut usings = 0;
    for i in r.level(merge) {
        // (the first USING names the source; one after it, in the ON's place, the columns both sides share)
        if r.is(i, K::USING) {
            usings += 1;
            if let (2, Token::LParen) = (usings, r.token(i + 1)) {
                edits.push(r.splice(i, i + 1, vec![Piece::Text(format!("ON {SHARED}"))]));
            }
        }
        if !r.is(i, K::THEN) {
            continue;
        }
        if r.is(i + 1, K::UPDATE) {
            let from = i + 2 + r.is(i + 2, K::SET) as usize;
            if let Some((to, by)) = at(from).or_else(|| alone(i + 2)) {
                edits.push(r.splice(i + 1, to, vec![Piece::Text(format!("UPDATE SET {} = 0", mark(by)))]));
            }
        } else if r.is(i + 1, K::INSERT) {
            if let Some((to, by)) = at(i + 2).or_else(|| alone(i + 2)) {
                edits.push(r.splice(i + 1, to, vec![Piece::Text(format!("INSERT ({}) VALUES (0)", mark(by)))]));
            }
        }
    }
    edits
}

/// Lists the columns, once the tables and queries have said theirs.
#[derive(Default)]
struct Listed {
    asks: Asks,
    any: bool,
    /// The database's name here.
    here: String,
}

impl crate::asks::Asking for Listed {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Listed {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.enter(q);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<anyhow::Error> {
        let listed = match s {
            Statement::Insert(i) => self.insert(i),
            Statement::Merge(m) => self.merge(m),
            _ => Ok(()),
        };
        match listed {
            Ok(()) => ControlFlow::Continue(()),
            Err(e) => ControlFlow::Break(e),
        }
    }
}

impl Listed {
    fn insert(&mut self, i: &mut Insert) -> Result<()> {
        let (Some(rows), Some(By::Name)) = (&i.source, only(&i.columns)) else { return Ok(()) };
        crate::friendly::made_twice(rows)?; // (a name given twice goes to no one column)
        let probe = self.asks.over(format!("SELECT * FROM ({}) AS __by_name LIMIT 0", crate::text::print(&**rows)));
        if let Some(cols) = self.asks.ask(|| Ask::Columns(probe)) {
            ensure!(!cols.is_empty(), crate::codes::coded("42703", "INSERT … BY NAME: the query has no columns to match by name"));
            i.columns = cols.iter().map(|c| ObjectName::from(exact(&c.name))).collect();
            self.any = true;
        }
        Ok(())
    }

    fn merge(&mut self, m: &mut Merge) -> Result<()> {
        let (table, source) = (called(&m.table), called(&m.source));
        let named = |side: &Option<Ident>| side.clone().ok_or_else(|| crate::codes::coded("42601", "MERGE: the source has no name to read its columns by: USING (…) AS s"));
        // (a source whose name is the target's in another schema: each by its whole name)
        let twins = table.is_some() && table.as_ref().map(crate::text::ident) == source.as_ref().map(crate::text::ident);
        let whole = |side: &TableFactor, last: Ident| match side {
            TableFactor::Table { name, alias: None, .. } if twins => {
                let name: Vec<String> = name.0.iter().filter_map(|p| p.as_ident().map(crate::text::ident)).collect();
                crate::twins::whole(&name, &self.here).iter().map(|part| exact(part)).collect()
            }
            _ => vec![last],
        };
        if let Some(keys) = shared(&m.on) {
            let (t, s) = (whole(&m.table, named(&table)?), whole(&m.source, named(&source)?));
            let on = |k: Ident| Expr::BinaryOp { left: Box::new(of(&t, k.clone())), op: BinaryOperator::Eq, right: Box::new(of(&s, k)) };
            m.on = Box::new(keys.into_iter().map(on).reduce(|a, b| Expr::BinaryOp { left: Box::new(a), op: BinaryOperator::And, right: Box::new(b) }).expect("a column"));
            self.any = true;
        }
        if !m.clauses.iter().any(|c| by_of(&c.action).is_some()) {
            return Ok(());
        }
        let theirs = self.asks.over(format!("SELECT * FROM {} LIMIT 0", crate::text::print(&m.source)));
        let ours = format!("SELECT * FROM {} LIMIT 0", crate::text::print(&m.table));
        let (theirs, ours) = (self.asks.ask(|| Ask::Columns(theirs)), self.asks.ask(|| Ask::Columns(ours)));
        let (Some(theirs), Some(ours)) = (theirs, ours) else { return Ok(()) };
        let names = |cols: Vec<crate::asks::Column>| cols.into_iter().map(|c| c.name).collect::<Vec<_>>();
        let (theirs, ours, s) = (names(theirs), names(ours), named(&source)?);
        let from = whole(&m.source, s.clone());
        if let Some(c) = theirs.iter().enumerate().find_map(|(i, c)| theirs[..i].contains(c).then_some(c)) {
            return Err(crate::codes::coded("42702", format!("column reference \"{}.{c}\" is ambiguous: the MERGE's source gives {c} twice", s.value)));
        }
        for c in &mut m.clauses {
            let Some(by) = by_of(&c.action) else { continue };
            let pairs = pairs(by, &ours, &theirs, &table, &s)?;
            match &mut c.action {
                MergeAction::Update(u) => {
                    let set = |(t, c): &(String, String)| Assignment { target: AssignmentTarget::ColumnName(ObjectName::from(exact(t))), value: of(&from, exact(c)) };
                    u.assignments = pairs.iter().map(set).collect();
                }
                MergeAction::Insert(i) => {
                    i.columns = pairs.iter().map(|(t, _)| ObjectName::from(exact(t))).collect();
                    if let MergeInsertKind::Values(v) = &mut i.kind {
                        v.rows[0].content = pairs.iter().map(|(_, c)| of(&from, exact(c))).collect();
                    }
                }
                MergeAction::Delete { .. } => {}
            }
        }
        self.any = true;
        Ok(())
    }
}

/// Which of the table's columns (`ours`) take which of the source's (`theirs`).
fn pairs(by: By, ours: &[String], theirs: &[String], table: &Option<Ident>, source: &Ident) -> Result<Vec<(String, String)>> {
    let table = table.as_ref().map(|t| t.value.as_str()).unwrap_or("the table");
    match by {
        By::Name => Ok(theirs.iter().map(|c| (c.clone(), c.clone())).collect()), // (one the table hasn't is refused by its name, as any list's)
        By::All => {
            // (one spelled in other letters is found where the database's names ignore case, by the pass after this one, and refused by its
            // name where they don't)
            if let Some(c) = ours.iter().find(|c| !theirs.iter().any(|t| t.to_lowercase() == c.to_lowercase())) {
                let said = format!("MERGE … SET * and INSERT * write every column of {table}, and {} has no column {c}: UPDATE BY NAME and INSERT BY NAME write those it has", source.value);
                return Err(crate::codes::coded("42703", said));
            }
            Ok(ours.iter().map(|c| (c.clone(), c.clone())).collect())
        }
        By::Position => {
            if ours.len() != theirs.len() {
                let said = format!("MERGE … BY POSITION: {table} has {} columns and {} has {}: write BY NAME, or name them", ours.len(), source.value, theirs.len());
                return Err(crate::codes::coded("42601", said));
            }
            Ok(ours.iter().cloned().zip(theirs.iter().cloned()).collect())
        }
    }
}

/// A column by its exact name.
fn exact(name: &str) -> Ident { Ident::with_quote('"', name) }

fn of(side: &[Ident], column: Ident) -> Expr { Expr::CompoundIdentifier(side.iter().cloned().chain([column]).collect()) }

/// Is `names`, an INSERT's list read before its columns are known, a mark's?
pub(crate) fn unlisted(names: &[String]) -> bool { matches!(names, [n] if MARKS.iter().any(|(m, _)| m == n)) }

/// The mark a column list is.
fn only(columns: &[ObjectName]) -> Option<By> {
    match columns {
        [c] => marks(c),
        _ => None,
    }
}

fn by_of(a: &MergeAction) -> Option<By> {
    match a {
        MergeAction::Update(u) => match u.assignments.as_slice() {
            [Assignment { target: AssignmentTarget::ColumnName(c), .. }] => marks(c),
            _ => None,
        },
        MergeAction::Insert(i) => only(&i.columns),
        MergeAction::Delete { .. } => None,
    }
}

/// What a side of a MERGE, or the table any write names, is called in it.
pub(crate) fn called(side: &TableFactor) -> Option<Ident> {
    match side {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } => Some(a.name.clone()),
        TableFactor::Table { name, .. } => name.0.last()?.as_ident().cloned(),
        _ => None,
    }
}

/// The columns a MERGE's USING gives in its ON's place.
fn shared(on: &Expr) -> Option<Vec<Ident>> {
    let Expr::Function(Function { name, args: FunctionArguments::List(list), .. }) = on else { return None };
    let column = |a: &FunctionArg| match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(i))) => Some(i.clone()),
        _ => None,
    };
    (crate::text::object(name) == SHARED).then(|| list.args.iter().map(column).collect::<Option<Vec<_>>>())?.filter(|k| !k.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_word_for_a_writes_columns_is_read_as_its_mark_wherever_the_write_stands() {
        for (sql, read) in [
            ("INSERT INTO s.t BY NAME SELECT 1 AS a", "INSERT INTO s.t (pondra_by_name) SELECT 1 AS a"),
            ("PREPARE p AS INSERT INTO TABLE t BY NAME SELECT $1 AS a", "PREPARE p AS INSERT INTO TABLE t (pondra_by_name) SELECT $1 AS a"),
            ("INSERT INTO t BY POSITION VALUES (1)", "INSERT INTO t VALUES (1)"),
            ("INSERT INTO t (a) SELECT a FROM s ORDER BY name", "INSERT INTO t (a) SELECT a FROM s ORDER BY name"),
            (
                "MERGE INTO t USING (SELECT * FROM a JOIN b USING (k)) s USING (id, \"K\") WHEN MATCHED AND s.x THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                "MERGE INTO t USING (SELECT * FROM a JOIN b USING(k)) s ON pondra_using(id, \"K\") WHEN MATCHED AND s.x THEN UPDATE SET pondra_by_all = 0 WHEN NOT MATCHED THEN INSERT (pondra_by_all) VALUES (0)",
            ),
            (
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY POSITION",
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET pondra_by_name = 0 WHEN NOT MATCHED THEN INSERT (pondra_by_position) VALUES (0)",
            ),
            (
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT",
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET pondra_by_position = 0 WHEN NOT MATCHED THEN INSERT (pondra_by_position) VALUES (0)",
            ),
        ] {
            let stmts = crate::parsed::pondra(sql).expect(sql);
            assert_eq!(stmts.iter().map(crate::text::sql).collect::<Vec<_>>(), [read], "{sql}");
        }
    }

    #[test]
    fn a_star_takes_every_column_of_the_table_and_by_name_every_one_of_the_source() {
        let of = |s: &str| s.split_whitespace().map(String::from).collect::<Vec<_>>();
        let got = |by, ours: &str, theirs: &str| pairs(by, &of(ours), &of(theirs), &None, &Ident::new("s")).map(|p| p.iter().map(|(a, b)| format!("{a}={b}")).collect::<Vec<_>>().join(" ")).ok();
        assert_eq!(got(By::All, "id a", "op a id").as_deref(), Some("id=id a=a"), "one the table hasn't is left out");
        assert_eq!(got(By::All, "id a b", "a id"), None, "one the source hasn't is refused");
        assert_eq!(got(By::Name, "id a b", "a id").as_deref(), Some("a=a id=id"));
        assert_eq!((got(By::Position, "id a", "x y").as_deref(), got(By::Position, "id a", "x")), (Some("id=x a=y"), None));
    }
}
