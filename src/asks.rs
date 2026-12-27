//! What a rewrite of a statement's tree needs to know of the data: a FROM's columns, a PIVOT's values. A rewrite walks the
//! statements twice (`walk`): the first walk collects its questions, the second has their answers, in the same order. Each
//! question is a query of its own, run as the caller, under the WITHs it stands inside (`Asks::over`).
use crate::text::ident;
use anyhow::{ensure, Context, Result};
use datafusion::sql::sqlparser::ast::*;
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

/// What a rewrite asks the data: a query's distinct values (a PIVOT's), or a FROM's columns.
pub(crate) enum Ask {
    Values(String),
    Columns(String),
    /// Columns that would only help (a `SELECT unnest(s)` of a struct column): a probe that fails is no columns, so
    /// a query the probe can't plan alone (one inside a LATERAL that reads the row's columns, one over the catalog of
    /// the door it came by) goes on as written.
    Maybe(String),
    /// A FROM's columns' names, and nothing else of them (`Asks::names`): those its subqueries' lists say, and those of the
    /// tables it comes down to, each asked of alone; none where one is refused and they would only help (`maybe`).
    Names { said: Vec<String>, tables: Vec<String>, maybe: bool },
}

impl Ask {
    /// Its query (none for names).
    fn sql(&self) -> &str {
        match self {
            Ask::Values(q) | Ask::Columns(q) | Ask::Maybe(q) => q,
            Ask::Names { .. } => "",
        }
    }
}

/// The values an `Ask::Values` may find, and so the columns a pivot may make: past them, a statement is more likely a slip than meant.
pub(crate) const VALUES: usize = 10_000;

/// A column that an ask found, or one of a query's values (`Ask::Values`): its text is the `name`, and its `sql_type` what it is
/// compared in, where that isn't its own type.
#[derive(Clone, Debug)]
pub(crate) struct Column {
    pub table: Option<String>,
    pub name: String,
    pub numeric: bool,
    pub sql_type: String,
    pub nullable: bool,
    /// A STRUCT's fields' names, in order (none for any other type).
    pub fields: Vec<String>,
}

/// A walk's questions (`walk`) and the WITHs of the queries it is inside.
#[derive(Default)]
pub(crate) struct Asks {
    asked: Vec<Ask>,
    /// The answers, in the order asked: none while the questions are collected.
    answers: Option<VecDeque<Vec<Column>>>,
    with: Vec<Level>,
}

/// A query being visited: its WITH, which of its parent's CTEs it defines (if it is one), and how
/// many of its own CTEs have been entered (they are visited first, in order).
struct Level {
    with: Option<With>,
    defines: Option<usize>,
    entered: usize,
}

impl Asks {
    /// Is this the first walk? It changes nothing that the questions are made of.
    pub fn collecting(&self) -> bool { self.answers.is_none() }

    /// Asked in the first walk, answered in the second.
    pub fn ask(&mut self, a: impl FnOnce() -> Ask) -> Option<Vec<Column>> {
        match &mut self.answers {
            None => {
                self.asked.push(a());
                None
            }
            Some(answers) => answers.pop_front(),
        }
    }

    /// The walk goes into `q` (its `pre_visit_query`).
    pub fn enter(&mut self, q: &Query) {
        let defines = self.with.last_mut().and_then(|l| {
            let w = l.with.as_ref()?;
            let i = l.entered;
            (i < w.cte_tables.len() && *w.cte_tables[i].query == *q).then(|| {
                l.entered += 1;
                i
            })
        });
        self.with.push(Level { with: q.with.clone(), defines, entered: 0 });
    }

    /// And out of it (its `post_visit_query`).
    pub fn leave(&mut self) { self.with.pop(); }

    /// A query over `from`, under every WITH it is inside: inside a CTE, only the CTEs before it,
    /// and itself as its first term when the WITH is recursive (its columns are that term's). Its
    /// own definition in a probe would ask the same probe again, without end.
    pub fn over(&self, sql: String) -> String {
        let ctes = self.read().into_iter().map(|(c, itself)| {
            let mut first = &*c.query.body;
            while let (true, SetExpr::SetOperation { left, .. }) = (itself, first) {
                first = left;
            }
            if itself { format!("{} AS ({})", c.alias, crate::text::print(first)) } else { crate::text::print(c) }
        });
        let ctes = ctes.collect::<Vec<_>>().join(", ");
        match ctes.is_empty() {
            true => sql,
            false => format!("WITH {}{ctes} {sql}", if self.recursive() { "RECURSIVE " } else { "" }),
        }
    }

    /// The CTEs that a query here may read, in the order they are written, each with whether it is the RECURSIVE one the walk is in.
    fn read(&self) -> Vec<(&Cte, bool)> {
        let mut ctes = vec![];
        for (k, level) in self.with.iter().enumerate() {
            let Some(w) = &level.with else { continue };
            let before = self.with.get(k + 1).and_then(|l| l.defines);
            ctes.extend(w.cte_tables[..before.unwrap_or(w.cte_tables.len())].iter().map(|c| (c, false)));
            ctes.extend(before.filter(|_| w.recursive).map(|i| (&w.cte_tables[i], true)));
        }
        ctes
    }

    fn recursive(&self) -> bool { self.with.iter().filter_map(|l| l.with.as_ref()).any(|w| w.recursive) }

    /// The question for no more than the names of `from`'s columns: a chain of WITH queries whose lists name their columns is
    /// answered by its text, and one that passes on a table's (`*`) by that table's columns, with none of its queries planned.
    /// None where a list doesn't say its names (`SELECT a + 1`, `* EXCLUDE (x)`, `COLUMNS(…)`), or a join leaves a side out.
    pub fn names(&self, from: &[TableWithJoins], maybe: bool) -> Option<Ask> {
        let ctes: Vec<&Cte> = self.read().into_iter().map(|(c, _)| c).collect();
        let mut told = Told { recursive: self.recursive(), ..Default::default() };
        told.from(from, &ctes)?;
        Some(Ask::Names { said: told.said, tables: told.tables, maybe })
    }

    /// The questions collected, as text (this module's and `friendly`'s tests, which have no host to answer them).
    #[cfg(test)]
    pub fn asked(&self) -> Vec<&str> {
        self.asked.iter().map(Ask::sql).collect()
    }

    /// The second walk's, with these answers.
    #[cfg(test)]
    pub fn answered(answers: Vec<Vec<Column>>) -> Asks { Asks { answers: Some(answers.into()), ..Default::default() } }
}

/// The names a FROM's columns have, as `Asks::names` finds them: each function None where the text doesn't say them all.
#[derive(Default)]
struct Told<'a> {
    said: Vec<String>,
    tables: Vec<String>,
    /// The CTEs met: one read twice says its names once (a chain that reads each twice would be read 2^n times).
    met: Vec<&'a Cte>,
    /// Whether a WITH is RECURSIVE: a name that no CTE before it has may be one written after it.
    recursive: bool,
}

impl<'a> Told<'a> {
    fn from(&mut self, from: &'a [TableWithJoins], ctes: &[&'a Cte]) -> Option<()> {
        for t in from {
            self.factor(&t.relation, ctes)?;
            for j in &t.joins {
                // (a SEMI or an ANTI join's other side is read by its ON alone)
                use JoinOperator::*;
                let (Join(_) | Inner(_) | Left(_) | LeftOuter(_) | Right(_) | RightOuter(_) | FullOuter(_) | CrossJoin(_)) = &j.join_operator else { return None };
                self.factor(&j.relation, ctes)?;
            }
        }
        Some(())
    }

    fn factor(&mut self, f: &'a TableFactor, ctes: &[&'a Cte]) -> Option<()> {
        match f {
            TableFactor::NestedJoin { table_with_joins, alias: None } => self.from(std::slice::from_ref(&**table_with_joins), ctes),
            TableFactor::Derived { subquery, alias, .. } => self.query(subquery, alias.as_ref(), ctes),
            TableFactor::Table { name, alias, args: None, version: None, with_ordinality: false, partitions, json_path: None, .. } if partitions.is_empty() && alias.as_ref().is_none_or(|a| a.columns.is_empty()) => {
                let cte = match name.0.as_slice() {
                    [ObjectNamePart::Identifier(i)] => ctes.iter().rposition(|c| ident(&c.alias.name) == ident(i)),
                    _ => None,
                };
                match cte {
                    Some(at) if self.met.iter().any(|c| std::ptr::eq(*c, ctes[at])) => {}
                    Some(at) => {
                        self.met.push(ctes[at]);
                        self.query(&ctes[at].query, Some(&ctes[at].alias), &ctes[..at])?;
                    }
                    None if self.recursive => return None,
                    None => {
                        let table = crate::text::print(name);
                        if !self.tables.contains(&table) {
                            self.tables.push(table);
                        }
                    }
                }
                Some(())
            }
            _ => None,
        }
    }

    /// `q`'s columns, the first of them named by `alias`'s list.
    fn query(&mut self, q: &'a Query, alias: Option<&TableAlias>, ctes: &[&'a Cte]) -> Option<()> {
        let mut own = ctes.to_vec();
        if let Some(w) = &q.with {
            self.recursive |= w.recursive;
            own.extend(&w.cte_tables);
        }
        let mut body = &*q.body;
        let s = loop {
            match body {
                SetExpr::SetOperation { set_quantifier: SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName, .. } => return None,
                SetExpr::SetOperation { left, .. } => body = left,
                SetExpr::Query(q) if q.pipe_operators.is_empty() => return self.query(q, alias, &own),
                SetExpr::Select(s) => break s,
                _ => return None,
            }
        };
        let plain = q.pipe_operators.is_empty() && s.lateral_views.is_empty() && s.exclude.is_none() && s.value_table_mode.is_none() && !crate::friendly::has_columns(s);
        let renamed = alias.map_or(&[][..], |a| &a.columns);
        if !plain || !renamed.is_empty() && s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) {
            return None;
        }
        self.said.extend(renamed.iter().map(|c| ident(&c.name)));
        for item in s.projection.iter().skip(renamed.len()) {
            match item {
                // (a STRUCT's `unnest` is a column for each of its fields)
                SelectItem::ExprWithAlias { expr: Expr::Function(f), .. } if f.name.to_string().eq_ignore_ascii_case("unnest") => return None,
                SelectItem::ExprWithAlias { alias, .. } => self.said.push(ident(alias)),
                // (`#2` is the FROM's second column, by its name)
                SelectItem::UnnamedExpr(e) if crate::friendly::position(e).is_some() => return None,
                SelectItem::UnnamedExpr(Expr::Identifier(i)) => self.said.push(ident(i)),
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => self.said.push(ident(parts.last()?)),
                SelectItem::Wildcard(o) if whole(o) => self.from(&s.from, &own)?,
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), o) if whole(o) => {
                    let all = s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)));
                    let of = crate::star_names::parts(name)?;
                    self.factor(all.into_iter().find(|f| crate::whole_rows::item_name(f).is_some_and(|n| of == [n]))?, &own)?;
                }
                _ => return None,
            }
        }
        Some(())
    }
}

/// Whether a `*` is every column under its own name.
fn whole(o: &WildcardAdditionalOptions) -> bool { o.opt_ilike.is_none() && o.opt_exclude.is_none() && o.opt_except.is_none() && o.opt_replace.is_none() && o.opt_rename.is_none() && o.opt_alias.is_none() }

/// A rewrite that asks (`Asks`) as it walks a statement.
pub(crate) trait Asking: VisitorMut<Break = anyhow::Error> {
    fn asks(&mut self) -> &mut Asks;
}

/// `v`'s two walks over `stmts`, leaving out the ones that keep their text (`friendly::kept_text`).
pub(crate) async fn walk<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement], v: &mut impl Asking) -> Result<()> {
    visit(stmts, v)?;
    // (the shortest first: a question's own query asks what the queries inside it do, and finds them answered)
    let mut asked: Vec<(usize, Ask)> = std::mem::take(&mut v.asks().asked).into_iter().enumerate().collect();
    asked.sort_by_key(|(_, a)| a.sql().len());
    let mut answers = vec![vec![]; asked.len()];
    for (i, a) in asked {
        answers[i] = Box::pin(answer(host, a)).await?; // (its query is expanded too)
    }
    v.asks().answers = Some(answers.into());
    visit(stmts, v)
}

fn visit(stmts: &mut [Statement], v: &mut impl Asking) -> Result<()> {
    for s in stmts.iter_mut().filter(|s| !crate::friendly::kept_text(s)) {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(s, v) {
            return Err(e);
        }
    }
    Ok(())
}

tokio::task_local! {
    /// How many asks this one is inside (an ask's query is expanded, and may ask in turn).
    static ASKING: usize;
    /// A DESCRIBE's own ask (`shown`): its columns are planned as DESCRIBE shows them (`showing`).
    static SHOWING: ();
    /// What the statement's asks were answered so far (`once`).
    static ANSWERED: Answered;
    /// `ANSWERED` on its way from an ask to the expansion of its own query, the first there is: another expansion inside it, of
    /// a function's body say, may read its names by another search path, and has answers of its own.
    static HANDED: Cell<Option<Answered>>;
}

/// Each ask's answer, by its query, whether it asks for values, and whether it is a DESCRIBE's (`showing`). None where its query
/// is refused.
type Answered = Arc<Mutex<HashMap<(String, bool, bool), Option<Vec<Column>>>>>;

/// A statement's expansion, which asks each question once: an ask's own query is expanded too and asks for the queries inside
/// it, as those do for the ones inside them, so a chain of ten WITH queries asked a thousand times.
pub(crate) async fn once<T>(expansion: impl Future<Output = T>) -> T {
    let answered = HANDED.try_with(Cell::take).ok().flatten().unwrap_or_default();
    ANSWERED.scope(answered, expansion).await
}

/// Is this a DESCRIBE's own ask? Then a table granted in part is planned with only the columns its asker may read
/// (`query::session_for`, `Guarded::shown`), as DataFusion's DESCRIBE planned it, so `DESCRIBE t` names no column the
/// asker may not read (the harness's `listings`).
pub fn showing() -> bool { SHOWING.try_with(|_| ()).is_ok() }

/// The answer to a DESCRIBE's ask (`showing`).
pub(crate) async fn shown<H: crate::front::Host + ?Sized>(host: &H, ask: Ask) -> Result<Vec<Column>> { SHOWING.scope((), Box::pin(answer(host, ask))).await }

/// The answer to an ask, from a query run as the caller (itself expanded: it may hold friendly
/// SQL too). Asks inside asks stop 8 deep: a probe that asked itself again overflowed the stack
/// and took the node down.
pub(crate) async fn answer<H: crate::front::Host + ?Sized>(host: &H, ask: Ask) -> Result<Vec<Column>> {
    let ask = match ask {
        Ask::Names { said, tables, maybe } => {
            let named = |name| Column { table: None, name, numeric: false, sql_type: String::new(), nullable: true, fields: Vec::new() };
            let mut columns: Vec<Column> = said.into_iter().map(named).collect();
            for table in tables {
                match Box::pin(answer(host, Ask::Columns(format!("SELECT * FROM {table} LIMIT 0")))).await {
                    Err(_) if maybe => return Ok(Vec::new()),
                    theirs => columns.extend(theirs?),
                }
            }
            return Ok(columns);
        }
        ask => ask,
    };
    let kept = ANSWERED.try_with(Arc::clone).ok();
    let (values, maybe) = (matches!(ask, Ask::Values(_)), matches!(ask, Ask::Maybe(_)));
    let key = (ask.sql().to_string(), values, showing());
    match kept.as_ref().and_then(|k| k.lock().unwrap_or_else(|e| e.into_inner()).get(&key).cloned()) {
        Some(Some(columns)) => return Ok(columns),
        Some(None) if maybe => return Ok(Vec::new()),
        _ => {} // (one refused is asked again for its refusal)
    }
    let depth = ASKING.try_with(|d| *d).unwrap_or(0);
    ensure!(depth < 8, "a query that needs its own columns to know its own columns (asked 8 deep)");
    let found = HANDED.scope(Cell::new(kept.clone()), ASKING.scope(depth + 1, answered(host, &key.0, values))).await;
    if let Some(kept) = kept {
        kept.lock().unwrap_or_else(|e| e.into_inner()).insert(key, found.as_ref().ok().cloned());
    }
    match found {
        Err(_) if maybe => Ok(Vec::new()),
        found => found,
    }
}

/// `SELECT DISTINCT i FROM t ORDER BY 1`, a pivot's question, as `SELECT DISTINCT CAST(i AS VARCHAR), i FROM t ORDER BY 1`: values
/// that compare as equal and are written apart (a month and 30 days) are a column each, as DuckDB's, in their texts' order.
fn beside_its_text(sql: &str) -> Option<String> {
    let mut q = crate::parsed::query(sql).ok()?;
    let SetExpr::Select(s) = &mut *q.body else { return None };
    let [SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }] = &s.projection[..] else { return None };
    if !matches!(s.distinct, Some(Distinct::Distinct)) {
        return None;
    }
    let text = crate::text::cast(e.clone(), DataType::Varchar(None));
    s.projection.insert(0, SelectItem::UnnamedExpr(text));
    Some(crate::text::print(&q))
}

async fn answered<H: crate::front::Host + ?Sized>(host: &H, sql: &str, values: bool) -> Result<Vec<Column>> {
    let df = host.ask(sql).await?;
    if !values {
        let fields = |t: &datafusion::arrow::datatypes::DataType| match t {
            datafusion::arrow::datatypes::DataType::Struct(fs) => fs.iter().map(|f| f.name().clone()).collect(),
            _ => Vec::new(),
        };
        return Ok(df.schema().iter().map(|(q, f)| Column { table: q.map(|q| q.table().to_string()), name: f.name().clone(), numeric: f.data_type().is_numeric(), sql_type: crate::type_names::name(f.data_type()), nullable: f.is_nullable(), fields: fields(f.data_type()) }).collect());
    }
    // (each as its `::VARCHAR`, the text that names its column; one of a type whose text isn't read back as it, a list say, is told
    // by that text, `sql_type`)
    use datafusion::arrow::datatypes::DataType;
    let field = df.schema().field(0).clone();
    let of = field.data_type();
    let by_text = of.is_nested() || crate::engine::bytes(of) || matches!(of, DataType::Interval(_) | DataType::Duration(_));
    let text = datafusion::logical_expr::cast(datafusion::logical_expr::ident(field.name()), DataType::Utf8).alias("value");
    let df = match beside_its_text(sql).filter(|_| by_text) {
        Some(sql) => host.ask(&sql).await?,
        None if of.is_string() => df,
        None => df.select(vec![text])?,
    };
    let mut out: Vec<Column> = Vec::new();
    for b in host.collect(df).await? {
        let col = datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?;
        let col = col.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().context("a pivot's values as text")?;
        let sql_type = || if by_text { "VARCHAR".to_string() } else { String::new() };
        out.extend(col.iter().flatten().map(|v| Column { table: None, name: v.to_string(), numeric: false, sql_type: sql_type(), nullable: true, fields: Vec::new() }));
        ensure!(out.len() <= VALUES, crate::codes::coded("54011", format!("PIVOT makes more than {VALUES} columns: name the values with IN (…)")));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names that the FROM of `sql`'s own select (the last one entered) has, and the tables they come down to; None where only
    /// the planner can say.
    fn names(sql: &str) -> Option<String> {
        let mut stmts = crate::parsed::read(sql).unwrap();
        let Statement::Query(q) = &mut stmts[0] else { panic!("{sql}") };
        let mut asks = Asks::default();
        asks.enter(q);
        let SetExpr::Select(s) = &*q.body else { panic!("{sql}") };
        let Some(Ask::Names { said, tables, .. }) = asks.names(&s.from, false) else { return None };
        Some([said.join(" "), tables.join(" ")].join("; "))
    }

    #[test]
    fn a_pivots_values_are_asked_beside_their_texts() {
        let asked = |sql: &str| beside_its_text(sql);
        assert_eq!(asked("SELECT DISTINCT i FROM t ORDER BY 1").as_deref(), Some("SELECT DISTINCT CAST(i AS VARCHAR), i FROM t ORDER BY 1"));
        assert_eq!(asked("WITH a AS (SELECT 1 AS i) SELECT DISTINCT a.i AS v FROM a ORDER BY v DESC").as_deref(),
            Some("WITH a AS (SELECT 1 AS i) SELECT DISTINCT CAST(a.i AS VARCHAR), a.i AS v FROM a ORDER BY v DESC"));
        assert_eq!(asked("SELECT i FROM t"), None);
    }

    #[test]
    fn a_lists_names_are_told_by_its_text() {
        for (sql, told) in [
            ("WITH a AS (SELECT x, t.y, x + 1 AS \"Z\" FROM t), b AS (SELECT *, Q AS Q FROM a) SELECT 1 FROM b", "x y Z q; "),
            ("WITH a AS (SELECT x FROM t), b AS (SELECT a.*, u.* FROM a JOIN s.u AS u USING (x)) SELECT 1 FROM b", "x; s.u"),
            ("WITH a(p, q) AS (SELECT x + 1, sum(y), z FROM t) SELECT 1 FROM a, t", "p q z; t"),
            ("WITH a AS (SELECT * FROM t), b AS (SELECT * FROM a JOIN a AS o ON true) SELECT 1 FROM b, b AS c", "; t"),
            ("SELECT 1 FROM (SELECT x AS y FROM t UNION SELECT z FROM t) AS q, (a JOIN b ON true)", "y; a b"),
            // (a CTE hides a table of its name, but not from itself; one inside a subquery is that subquery's)
            ("WITH t AS (SELECT * FROM t) SELECT 1 FROM t", "; t"),
            ("SELECT 1 FROM (WITH t AS (SELECT 1 AS a) SELECT * FROM t) AS q, t", "a; t"),
            ("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 9) SELECT 1 FROM r", "n; "),
        ] {
            assert_eq!(names(sql).as_deref(), Some(told), "{sql}");
        }
        for sql in [
            "SELECT 1 FROM (SELECT x + 1 FROM t) q", "SELECT 1 FROM (SELECT * EXCLUDE (x) FROM t) q", "SELECT 1 FROM (SELECT COLUMNS('x') AS y FROM t) q",
            "SELECT 1 FROM (SELECT unnest(s) AS y FROM t) q", "SELECT 1 FROM t LEFT SEMI JOIN u ON t.a = u.a", "SELECT 1 FROM f(1)", "SELECT 1 FROM t AS q(a)",
            "SELECT 1 FROM (SELECT 1 AS a UNION BY NAME SELECT 2 AS b) q", "SELECT 1 FROM (SELECT * FROM t) AS q(a)", "SELECT 1 FROM (SELECT #1 FROM t) AS q", "WITH RECURSIVE a AS (SELECT 1 AS n) SELECT 1 FROM b",
        ] {
            assert_eq!(names(sql), None, "{sql}");
        }
    }
}
