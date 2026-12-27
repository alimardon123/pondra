//! What a call says that DataFusion's planner leaves out without a word (55.1). It plans a function that adds no rows up from its
//! arguments alone, so `round(sum(x), 2) FILTER (WHERE paid)` was the sum of every row, and `upper(DISTINCT city)`, `abs(x) OVER ()`
//! and `lag(DISTINCT x) OVER w` gave what they give without the clause (12-26). Each is refused before it is planned, as Postgres
//! refuses it, and where the call has a total inside, the words say that the clause goes there.

use crate::codes::coded;
use crate::text;
use anyhow::Result;
use datafusion::execution::SessionState;
use datafusion::sql::sqlparser::ast::{DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, Statement};
use std::ops::ControlFlow;

/// Whether `sql` may have such a clause.
pub fn wanted(sql: &str) -> bool { text::has_word_ci(sql, &["filter", "distinct", "over", "within", "order", "nulls"]) }

/// Refuses `stmt` where a call in it has a clause that its function doesn't take.
pub fn refused(stmt: &Statement, state: &SessionState) -> Result<()> {
    match crate::walk::visit_expressions(stmt, |e| match e {
        Expr::Function(f) if of_all(f) => ControlFlow::Break(coded("42601", "count(DISTINCT *) names nothing to count: count(DISTINCT t.*) counts the different rows of a table t")),
        Expr::Function(f) => dropped(f, state).map_or(ControlFlow::Continue(()), |(clause, name)| ControlFlow::Break(refusal(clause, &name, f))),
        _ => ControlFlow::Continue(()),
    }) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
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
    let ranks = || state.window_functions().contains_key(&name) && !state.aggregate_functions().contains_key(&name);
    (alone || matches!(clause, "FILTER" | "DISTINCT" | "ORDER BY") && ranks()).then_some((clause, name))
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
        _ if f.over.is_some() => "OVER",
        _ if f.null_treatment.is_some() || within(|c| matches!(c, FunctionArgumentClause::IgnoreOrRespectNulls(_))) => "NULLS",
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
