//! What a query says that DataFusion's planner leaves out without a word (55.1). It plans a function that adds no rows up from its
//! arguments alone, so `round(sum(x), 2) FILTER (WHERE paid)` was the sum of every row, and `upper(DISTINCT city)`, `abs(x) OVER ()`
//! and `lag(DISTINCT x) OVER w` gave what they give without the clause (12-26). Other databases' words that the parser reads and
//! the planner never looks at are of the kind: `PREWHERE id = 1` gave every row, `GROUP BY k WITH TOTALS` no total. Each is refused
//! before it is planned, a call's as Postgres refuses it, and the refusal says what to write. What Postgres does take is done: the
//! ORDER BY and LIMIT of a WITH RECURSIVE's query that doesn't read itself (`whole_queries`).

use crate::codes::coded;
use crate::text;
use anyhow::Result;
use datafusion::execution::SessionState;
use datafusion::sql::sqlparser::ast::{
    self, DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, GroupByWithModifier, PipeOperator, Query, Select, SetExpr, SetOperator, Statement,
    TableAlias, TableFactor, Values, Visitor, VisitorMut, WindowType,
};
use std::ops::ControlFlow;

/// Whether `sql` may have such a word. (A type in an alias's list of names, `f(1) AS g(a INT)`, has none of its own but the AS.)
pub fn wanted(sql: &str) -> bool {
    const WORDS: [&str; 19] =
        ["filter", "distinct", "over", "within", "order", "nulls", "as", "with", "into", "prewhere", "connect", "start", "partition", "settings", "format", "for", "trim", "lateral", "tablesample"];
    text::has_word_ci(sql, &WORDS) || sql.contains("|>") || sql.contains(")(") || sql.contains(") (")
}

/// Refuses `e`, an expression a table is declared with (a CHECK, a DEFAULT), where something in it would be left out.
pub fn refused_in(e: &Expr) -> Result<()> {
    match crate::walk::visit(e, &mut Unread(&crate::defaults::base().state_ref().read())) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// Would something in `sql`, an expression as text, be left out?
pub fn has(sql: &str, state: &SessionState) -> bool { wanted(sql) && crate::parsed::expression(sql).is_ok_and(|e| crate::walk::visit(&e, &mut Unread(state)).is_break()) }

/// Refuses `stmt`, `sql`'s, where something in it would be left out, and has a recursive WITH's plain queries planned whole.
pub fn refused(sql: &str, stmt: &mut Statement, state: &SessionState) -> Result<()> {
    let mut said = crate::walk::visit(&*stmt, &mut Unread(state));
    if said.is_continue() && text::has_word_ci(sql, &["recursive"]) {
        said = crate::walk::visit_mut(stmt, &mut Whole);
    }
    match said {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The first word that nothing reads, as its refusal.
struct Unread<'a>(&'a SessionState);

type Said = ControlFlow<anyhow::Error>;

fn no(said: impl Into<String>) -> Said { ControlFlow::Break(coded("0A000", said)) }

impl Visitor for Unread<'_> {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &Query) -> Said {
        if let Some(f) = &q.for_clause {
            return no(format!("{f} is SQL Server's: write to_json(…) and json_agg(…), or ask the door for JSON"));
        }
        if q.settings.is_some() {
            return no("SETTINGS is ClickHouse's: write SET name = value; before the statement");
        }
        if let Some(f) = &q.format_clause {
            return no(format!("{f} is ClickHouse's: write COPY (query) TO 'file' (FORMAT csv), or ask the door for the format"));
        }
        let ordered = |p: &PipeOperator| match p {
            PipeOperator::Aggregate { full_table_exprs, group_by_expr } => full_table_exprs.iter().chain(group_by_expr).any(|e| e.order_by.asc.is_some() || e.order_by.nulls_first.is_some()),
            _ => false,
        };
        if q.pipe_operators.iter().any(ordered) {
            return no("|> AGGREGATE … ASC or DESC: write |> ORDER BY … after it");
        }
        q.with.iter().flat_map(|w| &w.cte_tables).try_for_each(|c| untyped_list(&c.alias))
    }

    fn pre_visit_select(&mut self, s: &Select) -> Said {
        if s.into.is_some() {
            return ControlFlow::Break(coded("42601", "SELECT … INTO is not allowed here: INTO stands in the first SELECT of a statement, CREATE TABLE t AS SELECT … makes the same table"));
        }
        if s.prewhere.is_some() {
            return no("PREWHERE is ClickHouse's: write its condition in the WHERE");
        }
        if !s.connect_by.is_empty() {
            return no("START WITH … CONNECT BY is Oracle's: write WITH RECURSIVE");
        }
        let (GroupByExpr::All(more) | GroupByExpr::Expressions(_, more)) = &s.group_by;
        match more.first() {
            None => ControlFlow::Continue(()),
            Some(GroupByWithModifier::Rollup) => no("WITH ROLLUP rolls up the keys a GROUP BY names, none of them a set or ALL: write GROUP BY ROLLUP (k)"),
            Some(GroupByWithModifier::Cube) => no("WITH CUBE takes the keys a GROUP BY names, none of them a set or ALL: write GROUP BY CUBE (k)"),
            Some(GroupByWithModifier::Totals) => no("GROUP BY k WITH TOTALS is ClickHouse's: write GROUP BY GROUPING SETS ((k), ())"),
            Some(GroupByWithModifier::GroupingSets(_)) => no("GROUP BY a, b GROUPING SETS (…) is Hive's: write GROUP BY GROUPING SETS (…)"),
        }
    }

    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> Said {
        let alias = match t {
            TableFactor::Table { name, partitions, .. } if !partitions.is_empty() => return no(format!("{name} PARTITION (…) is MySQL's: name the partition's values in the WHERE")),
            TableFactor::Table { name, args: None, with_ordinality: true, .. } => {
                return ControlFlow::Break(coded("42601", format!("WITH ORDINALITY numbers a function's rows: write SELECT *, row_number() OVER () FROM {name}")))
            }
            TableFactor::Derived { sample: Some(_), .. } => return no("TABLESAMPLE of a LATERAL subquery isn't taken: put it on the table inside"),
            TableFactor::UNNEST { with_offset: true, .. } => return no("unnest(…) WITH OFFSET is BigQuery's: write unnest(…) WITH ORDINALITY AS u(x, n), whose n starts at 1"),
            TableFactor::Function { name, args, .. } if args.iter().any(|a| !matches!(a, FunctionArg::Unnamed(_))) => return no(format!("LATERAL {name}(name => value): give its arguments in their order, with no names")),
            TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } | TableFactor::UNNEST { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::TableFunction { alias, .. } => alias,
            _ => return ControlFlow::Continue(()),
        };
        alias.iter().try_for_each(untyped_list)
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> Said {
        match e {
            Expr::Function(f) if of_all(f) => ControlFlow::Break(coded("42601", "count(DISTINCT *) names nothing to count: count(DISTINCT t.*) counts the different rows of a table t")),
            Expr::Function(f) if !matches!(f.parameters, FunctionArguments::None) => no(format!("{}(…)(…) is ClickHouse's: a function takes one list of arguments", f.name)),
            Expr::Function(f) => dropped(f, self.0).map_or(ControlFlow::Continue(()), |(clause, name)| ControlFlow::Break(refusal(clause, &name, f))),
            Expr::Trim { trim_characters: Some(more), .. } if more.len() > 1 => ControlFlow::Break(coded("42883", "trim(text, characters) takes two arguments: give the characters as one text")),
            _ => ControlFlow::Continue(()),
        }
    }
}

/// An alias's list names columns, and gives them no types: in Postgres's words. (json_to_recordset's and its like are read before.)
fn untyped_list(alias: &TableAlias) -> Said {
    match alias.columns.iter().any(|c| c.data_type.is_some()) {
        true => ControlFlow::Break(coded("42601", format!("a column definition list is only allowed for functions returning \"record\": name {}'s columns alone, and cast them where they are read", alias.name))),
        false => ControlFlow::Continue(()),
    }
}

/// Each UNION in a WITH RECURSIVE's list that doesn't read itself, in brackets of its own: the planner reads the two sides of one
/// that stands there bare, and nothing of its ORDER BY, LIMIT, OFFSET, WITH or `|>`. One that does read itself takes none of them but
/// the WITH, as Postgres's doesn't.
struct Whole;

impl VisitorMut for Whole {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> Said {
        for c in q.with.iter_mut().filter(|w| w.recursive).flat_map(|w| &mut w.cte_tables) {
            let more = match &*c.query {
                Query { order_by: Some(_), .. } => "ORDER BY",
                Query { limit_clause: Some(_), .. } => "LIMIT and OFFSET",
                Query { fetch: Some(_), .. } => "FETCH FIRST",
                Query { with: Some(_), .. } => "WITH",
                Query { pipe_operators, .. } if !pipe_operators.is_empty() => "|>",
                _ => continue,
            };
            if !matches!(&*c.query.body, SetExpr::SetOperation { op: SetOperator::Union, .. }) {
                continue;
            }
            let own = text::ident(&c.alias.name);
            let reads_itself = crate::walk::visit_relations(&*c.query, |r| if text::object(r) == own { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
            match (reads_itself, more) {
                (true, "WITH") => {} // (Postgres takes it; the planner says that it doesn't know the name)
                (true, _) => return no(format!("{more} in a recursive query is not implemented: put it in the query that reads {}", c.alias.name)),
                (false, _) => {
                    let bare = Query { with: None, body: Box::new(SetExpr::Values(Values { explicit_row: false, value_keyword: false, rows: vec![] })), order_by: None, limit_clause: None, fetch: None, locks: vec![], for_clause: None, settings: None, format_clause: None, pipe_operators: vec![] };
                    let whole = std::mem::replace(&mut *c.query, bare);
                    c.query.body = Box::new(SetExpr::Query(Box::new(whole)));
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// `count(DISTINCT *)`, which the planner took for the one value it counts rows by, so it was 1.
fn of_all(f: &Function) -> bool {
    let FunctionArguments::List(l) = &f.args else { return false };
    l.duplicate_treatment == Some(DuplicateTreatment::Distinct) && matches!(l.args.as_slice(), [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])
}

/// The clause of `f` that its planner would leave out, and the function's name.
fn dropped(f: &Function, state: &SessionState) -> Option<(&'static str, String)> {
    let clause = clause(f)?;
    let name = text::object(&f.name);
    let has = |names: &[&str]| names.contains(&name.as_str());
    let alone = state.scalar_functions().contains_key(&name) || state.higher_order_functions().contains_key(&name) || has(&["unnest", "grouping"]);
    // (`first_value` is an aggregate too, but over a window it takes none of these either)
    let ranks = || state.window_functions().contains_key(&name) && (f.over.is_some() || !state.aggregate_functions().contains_key(&name));
    (alone || matches!(clause, "FILTER" | "DISTINCT" | "ORDER BY") && ranks()).then_some((clause, name))
}

/// The window that a call of the user's own function `name` is over, which its body is given (`over`): a macro's, whose body is
/// written in the call's place. Any other clause, and one beside a function made in SQL or Python, is refused, as Postgres and
/// DuckDB refuse it: with the call's place taken by the body, it was left out.
pub(crate) fn of_users(name: &str, f: &Function, a_macro: bool) -> Result<Option<WindowType>> {
    match clause(f) {
        None => Ok(None),
        Some("OVER") if a_macro => Ok(f.over.clone()),
        Some(clause) => Err(refusal(clause, name, f)),
    }
}

/// `body`, what the call `f` of the macro `name` was written as, over the window `w`: its one aggregate is, as in DuckDB.
pub(crate) fn over(name: &str, f: &Function, mut body: Expr, w: &WindowType) -> Result<Expr> {
    let mut one = Outermost { window: w, inside: 0, found: 0 };
    let _ = ast::VisitMut::visit(&mut body, &mut one);
    anyhow::ensure!(one.found == 1, coded("42809", format!("{:#}: a macro is one where its body holds one aggregate, as sum(x) + 1 does", refusal("OVER", name, f))));
    Ok(body)
}

/// The aggregates of a body that no other call of one holds, each put over `window`, and how many.
struct Outermost<'a> {
    window: &'a WindowType,
    inside: usize,
    found: usize,
}

impl Outermost<'_> {
    fn is(e: &Expr) -> bool { matches!(e, Expr::Function(f) if f.over.is_some() || crate::expander::totals(f)) || matches!(e, Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }) }
}

impl VisitorMut for Outermost<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if Self::is(e) {
            if let (0, Expr::Function(f @ Function { over: None, .. })) = (self.inside, &mut *e) {
                f.over = Some(self.window.clone());
                self.found += 1;
            }
            self.inside += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        self.inside -= Self::is(e) as usize;
        ControlFlow::Continue(())
    }
}

/// The first clause that `f` has beside its arguments, by the name it is refused under.
fn clause(f: &Function) -> Option<&'static str> {
    let list = match &f.args {
        FunctionArguments::List(l) => Some(l),
        _ => None,
    };
    let within = |is: fn(&FunctionArgumentClause) -> bool| list.is_some_and(|l| l.clauses.iter().any(is));
    Some(match f {
        _ if f.filter.is_some() => "FILTER",
        _ if list.is_some_and(|l| l.duplicate_treatment == Some(DuplicateTreatment::Distinct)) => "DISTINCT",
        _ if within(|c| matches!(c, FunctionArgumentClause::OrderBy(_))) => "ORDER BY",
        _ if !f.within_group.is_empty() => "WITHIN GROUP",
        _ if f.null_treatment.is_some() || within(|c| matches!(c, FunctionArgumentClause::IgnoreOrRespectNulls(_))) => "NULLS",
        _ if f.over.is_some() => "OVER",
        _ => return None,
    })
}

/// Postgres's words for it, and where the clause goes when `f` has a total among its arguments.
fn refusal(clause: &str, name: &str, f: &Function) -> anyhow::Error {
    let mut total = None;
    let _ = crate::walk::visit_expressions(&f.args, |e| match e {
        Expr::Function(inner) if crate::engine::own_aggregate(&text::object(&inner.name)) => {
            total = Some(text::object(&inner.name));
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    });
    let (said, takes) = match clause {
        "OVER" => (clause, "a window function nor an aggregate function"),
        "NULLS" => ("IGNORE NULLS or RESPECT NULLS", "a window function nor an aggregate function"),
        _ => (clause, "an aggregate function"),
    };
    let goes = match (clause, total) {
        ("FILTER", Some(total)) => format!(": put it inside, with the total, {total}(…) FILTER (WHERE …)"),
        (_, Some(total)) => format!(": put it inside, with {total}(…)"),
        _ => String::new(),
    };
    coded("42809", format!("{said} specified, but {name} is not {takes}{goes}"))
}

/// Refuses a call whose FILTER the front's rewrite of it left out: `before` is the name of the call that had one (`only`), `now` what
/// it was written as (`struct_pack(…)`, `json_extract(…)`: functions that add nothing up). A total's FILTER goes with it, or into what
/// a window's total takes (`arg_max(…) FILTER (WHERE …) OVER ()`, the first value of a CASE).
pub(crate) fn kept(before: &str, only: &Expr, now: &Expr) -> Result<()> {
    let still = crate::walk::visit_expressions(now, |e| match e {
        Expr::Function(f) if f.filter.is_some() || f.over.is_some() && asks(&f.args, only) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    anyhow::ensure!(still.is_break(), coded("42809", format!("FILTER specified, but {before} is not an aggregate function")));
    Ok(())
}

/// Is `only` among a call's arguments?
fn asks(args: &FunctionArguments, only: &Expr) -> bool {
    crate::walk::visit_expressions(args, |e| if e == only { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// What `sql` is refused with.
    async fn said(sql: &str) -> Option<String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        crate::engine::sql(&ctx, sql).await.err().map(|e| crate::codes::words(&e))
    }

    #[tokio::test]
    async fn a_clause_its_function_does_not_take_is_refused() {
        const T: &str = "FROM (VALUES (1, 'a'), (5, 'b')) t(x, k)";
        for (call, refused) in [
            ("round(sum(x), 2) FILTER (WHERE x > 1)", "FILTER specified, but round is not an aggregate function: put it inside, with the total, sum(…) FILTER (WHERE …)"),
            ("upper(k) FILTER (WHERE x > 1)", "FILTER specified, but upper is not an aggregate function"),
            ("upper(DISTINCT k)", "DISTINCT specified, but upper is not an aggregate function"),
            ("upper(k ORDER BY x)", "ORDER BY specified, but upper is not an aggregate function"),
            ("abs(x) OVER ()", "OVER specified, but abs is not a window function nor an aggregate function"),
            ("abs(x) WITHIN GROUP (ORDER BY x)", "WITHIN GROUP specified, but abs is not an aggregate function"),
            ("lag(DISTINCT x) OVER (ORDER BY x)", "DISTINCT specified, but lag is not an aggregate function"),
            ("row_number() FILTER (WHERE x > 1) OVER (ORDER BY x)", "FILTER specified, but row_number is not an aggregate function"),
            ("nth_value(DISTINCT x, 2) OVER ()", "DISTINCT specified, but nth_value is not an aggregate function"),
            ("last_value(x) FILTER (WHERE x < 5) OVER ()", "FILTER specified, but last_value is not an aggregate function"),
            ("count(DISTINCT *)", "count(DISTINCT *) names nothing to count"),
        ] {
            let sql = format!("SELECT {call} {T}");
            let got = said(&sql).await.unwrap_or_else(|| panic!("{sql}: answered"));
            assert!(got.contains(refused), "{sql}: {got}");
        }
        for call in [
            "round(sum(x) FILTER (WHERE x > 1), 2)", "count(DISTINCT k)", "string_agg(DISTINCT k, ',' ORDER BY k) FILTER (WHERE x > 0)", "first_value(x) IGNORE NULLS OVER (ORDER BY x)",
            "lag(x) IGNORE NULLS OVER (ORDER BY x)", "array_agg(x ORDER BY k)", "max(x) OVER ()", "percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 1)", "count(DISTINCT x) OVER ()",
        ] {
            let sql = format!("SELECT {call} {T}");
            assert_eq!(said(&sql).await, None, "{sql}");
        }
    }

    /// A macro over a window is its body with its one aggregate over it; a clause a body has no place for is refused.
    #[test]
    fn a_macros_window_is_its_aggregates() {
        let call = |sql: &str| match crate::parsed::expression(sql).unwrap() {
            Expr::Function(f) => f,
            e => panic!("{e}"),
        };
        let f = call("tot(x) OVER (PARTITION BY k)");
        let w = of_users("tot", &f, true).unwrap().unwrap();
        let written = |body: &str| over("tot", &f, crate::parsed::expression(body).unwrap(), &w).map(|e| e.to_string()).map_err(|e| e.to_string());
        for (body, said) in [
            ("(sum(x) + 1)", "(sum(x) OVER (PARTITION BY k) + 1)"),
            ("round(sum(max(x)), 2)", "round(sum(max(x)) OVER (PARTITION BY k), 2)"),
            ("count_if(x > 1)", "count_if(x > 1) OVER (PARTITION BY k)"),
        ] {
            assert_eq!(written(body).unwrap(), said);
        }
        for body in ["x + 1", "sum(x) / count(*)", "(SELECT sum(x) FROM t)", "row_number() OVER ()"] {
            let e = written(body).unwrap_err();
            assert!(e.contains("OVER specified, but tot is not a window function nor an aggregate function: a macro is one where"), "{body}: {e}");
        }
        for (sql, a_macro) in [("tot(DISTINCT x)", true), ("tot(x) FILTER (WHERE x > 1) OVER ()", true), ("tot(x ORDER BY k)", true), ("tot(x) IGNORE NULLS OVER ()", true), ("tot(x) OVER ()", false)] {
            assert!(of_users("tot", &call(sql), a_macro).is_err(), "{sql}");
        }
        assert!(of_users("tot", &call("tot(x)"), false).unwrap().is_none());
    }

    #[test]
    fn an_expression_alone_and_a_sql_functions_call_are_asked_too() {
        let state = crate::defaults::base().state();
        for (e, refused) in [("abs(x) FILTER (WHERE false)", true), ("abs(DISTINCT x)", true), ("abs(x) OVER ()", true), ("abs(x) + 1", false), ("CASE WHEN x > 1 THEN CAST(x AS TEXT) END", false)] {
            assert_eq!(has(e, &state), refused, "{e}");
            assert_eq!(refused_in(&crate::parsed::expression(e).unwrap()).is_err(), refused, "{e}");
        }
        let call = |sql: &str| match crate::parsed::expression(sql).unwrap() {
            Expr::Function(f) => of_users("tot", &f, false).map(|_| ()).map_err(|e| e.to_string()),
            _ => unreachable!(),
        };
        assert!(call("tot(x)").is_ok());
        assert!(call("tot(x) FILTER (WHERE y)").unwrap_err().contains("FILTER specified, but tot is not an aggregate function"));
        assert!(call("tot(DISTINCT x)").is_err() && call("tot(x) OVER (ORDER BY y)").is_err() && call("tot(x ORDER BY y)").is_err());
    }

    #[test]
    fn a_front_rewrite_keeps_a_filter_or_refuses_it() {
        let now = |sql: &str| crate::parsed::expression(sql).unwrap();
        assert!(kept("count_if", &now("b"), &now("CAST(count(*) FILTER (WHERE a AND b) AS BIGINT)")).is_ok());
        assert!(kept("arg_max", &now("y > 1"), &now("first_value(CASE WHEN (y > 1) AND (x) IS NOT NULL THEN x END) OVER (ORDER BY z)")).is_ok());
        assert!(kept("arg_max", &now("y > 1"), &now("first_value(x) OVER (ORDER BY z)")).is_err());
        let refused = kept("struct_pack", &now("a"), &now("{'a': 1}")).unwrap_err().to_string();
        assert!(refused.contains("FILTER specified, but struct_pack is not an aggregate function"), "{refused}");
    }
}
