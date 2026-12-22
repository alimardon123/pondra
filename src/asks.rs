//! What a rewrite of a statement's tree needs to know of the data: a FROM's columns, a PIVOT's values. A rewrite walks the
//! statements twice (`walk`): the first walk collects its questions, the second has their answers, in the same order. Each
//! question is a query of its own, run as the caller, under the WITHs it stands inside (`Asks::over`).
use anyhow::{ensure, Context, Result};
use datafusion::sql::sqlparser::ast::{Query, SetExpr, Statement, VisitorMut, With};
use std::collections::VecDeque;
use std::ops::ControlFlow;

/// What a rewrite asks the data: a query's distinct values (a PIVOT's), or a FROM's columns.
pub(crate) enum Ask {
    Values(String),
    Columns(String),
    /// Columns that would only help (a `SELECT unnest(s)` of a struct column): a probe that fails is no columns, so
    /// a query the probe can't plan alone (one inside a LATERAL that reads the row's columns, one over the catalog of
    /// the door it came by) goes on as written.
    Maybe(String),
}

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
        let mut ctes = vec![];
        for (k, level) in self.with.iter().enumerate() {
            let Some(w) = &level.with else { continue };
            match self.with.get(k + 1).and_then(|l| l.defines) {
                None => ctes.extend(w.cte_tables.iter().map(crate::text::print)),
                Some(i) => {
                    ctes.extend(w.cte_tables[..i].iter().map(crate::text::print));
                    if w.recursive {
                        let mut first = &*w.cte_tables[i].query.body;
                        while let SetExpr::SetOperation { left, .. } = first {
                            first = left;
                        }
                        ctes.push(format!("{} AS ({})", w.cte_tables[i].alias, crate::text::print(first)));
                    }
                }
            }
        }
        let recursive = self.with.iter().filter_map(|l| l.with.as_ref()).any(|w| w.recursive);
        match ctes.is_empty() {
            true => sql,
            false => format!("WITH {}{} {sql}", if recursive { "RECURSIVE " } else { "" }, ctes.join(", ")),
        }
    }

    /// The questions collected, as text (this module's and `friendly`'s tests, which have no host to answer them).
    #[cfg(test)]
    pub fn asked(&self) -> Vec<&str> {
        self.asked.iter().map(|a| match a {
            Ask::Values(q) | Ask::Columns(q) | Ask::Maybe(q) => q.as_str(),
        }).collect()
    }

    /// The second walk's, with these answers.
    #[cfg(test)]
    pub fn answered(answers: Vec<Vec<Column>>) -> Asks { Asks { answers: Some(answers.into()), ..Default::default() } }
}

/// A rewrite that asks (`Asks`) as it walks a statement.
pub(crate) trait Asking: VisitorMut<Break = anyhow::Error> {
    fn asks(&mut self) -> &mut Asks;
}

/// `v`'s two walks over `stmts`, leaving out the ones that keep their text (`friendly::kept_text`).
pub(crate) async fn walk<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement], v: &mut impl Asking) -> Result<()> {
    visit(stmts, v)?;
    let mut answers = VecDeque::new();
    for a in std::mem::take(&mut v.asks().asked) {
        answers.push_back(Box::pin(answer(host, a)).await?); // (its query is expanded too)
    }
    v.asks().answers = Some(answers);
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
    let depth = ASKING.try_with(|d| *d).unwrap_or(0);
    ensure!(depth < 8, "a query that needs its own columns to know its own columns (asked 8 deep)");
    ASKING.scope(depth + 1, answered(host, ask)).await
}

async fn answered<H: crate::front::Host + ?Sized>(host: &H, ask: Ask) -> Result<Vec<Column>> {
    let (sql, values, maybe) = match ask {
        Ask::Values(q) => (q, true, false),
        Ask::Columns(q) => (q, false, false),
        Ask::Maybe(q) => (q, false, true),
    };
    let df = match host.ask(&sql).await {
        Err(_) if maybe => return Ok(Vec::new()),
        df => df?,
    };
    if !values {
        let fields = |t: &datafusion::arrow::datatypes::DataType| match t {
            datafusion::arrow::datatypes::DataType::Struct(fs) => fs.iter().map(|f| f.name().clone()).collect(),
            _ => Vec::new(),
        };
        return Ok(df.schema().iter().map(|(q, f)| Column { table: q.map(|q| q.table().to_string()), name: f.name().clone(), numeric: f.data_type().is_numeric(), sql_type: crate::type_names::name(f.data_type()), nullable: f.is_nullable(), fields: fields(f.data_type()) }).collect());
    }
    let mut out = Vec::new();
    for b in host.collect(df).await? {
        let col = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8)?;
        let col = col.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().context("a pivot's values as text")?;
        out.extend(col.iter().flatten().map(|v| Column { table: None, name: v.to_string(), numeric: false, sql_type: String::new(), nullable: true, fields: Vec::new() }));
        ensure!(out.len() <= 1000, "PIVOT: more than 1,000 values; name them with IN (…)");
    }
    Ok(out)
}
