//! Spark's functions that are Pondra's SQL around their arguments (`count_if`, `equal_null`, `locate`, `sort_array`, …),
//! each written once, here, for both doors (audit M2): Spark SQL's turn names a call `spark_count_if` (`functions::names`),
//! and pondra.spark's F writes that name in the SQL it builds. The front's tree pass (`tree_pass`) writes each such call
//! out as its rule's SQL, in every session, so the planner types and coerces it as any expression, an aggregate's too.
use anyhow::{bail, Result};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement};
use std::ops::ControlFlow;
use crate::text::print;

/// The rules: a call's name, and its SQL for each number of arguments it takes, `$_1`, `$_2`, … standing for them
/// (`expander::filled`). An OVER, a FILTER, an ORDER BY or IGNORE NULLS on the call goes on the SQL's own call.
pub(crate) const RULES: &[(&str, &[(usize, &str)])] = &[
    ("spark_lcase", &[(1, "lower(CAST(spark_cast_text($_1) AS VARCHAR))")]),
    ("spark_ucase", &[(1, "upper(CAST(spark_cast_text($_1) AS VARCHAR))")]),
    ("spark_isnull", &[(1, "($_1 IS NULL)")]),
    ("spark_isnotnull", &[(1, "($_1 IS NOT NULL)")]),
    ("spark_equal_null", &[(2, "($_1 IS NOT DISTINCT FROM $_2)")]),
    ("spark_nullifzero", &[(1, "nullif($_1, 0)")]),
    ("spark_positive", &[(1, "$_1")]),
    ("spark_e", &[(0, "exp(1.0)")]),
    // (Spark's log of one number is its natural logarithm; of a base and a number, the base's: Pondra's `log` is base 10 alone)
    ("spark_log", &[(1, "ln($_1)"), (2, "log($_1, $_2)")]),
    // (Spark's functions of Pondra's own SQL: `levenshtein` past a threshold is -1, as pondra.spark's F writes it)
    ("spark_levenshtein", &[(2, "levenshtein($_1, $_2)"), (3, "(CASE WHEN levenshtein($_1, $_2) > $_3 THEN -1 ELSE levenshtein($_1, $_2) END)")]),
    // (the rank functions take no arguments: their window's ORDER BY is what they rank by, Spark ignores what is written)
    ("spark_rank", &[(0, "rank()"), (1, "rank()")]),
    ("spark_dense_rank", &[(0, "dense_rank()"), (1, "dense_rank()")]),
    ("spark_percent_rank", &[(0, "percent_rank()"), (1, "percent_rank()")]),
    ("spark_rint", &[(1, "rint(CAST($_1 AS DOUBLE))")]), // (of a DECIMAL, its DOUBLE)
    // (text that is no JSON is NULL, as Spark's answer is; DuckDB's json_array_length refuses it)
    ("spark_json_array_length", &[(1, "(CASE WHEN json_valid($_1) THEN json_array_length($_1) END)")]),
    // (the value at a path, as Spark's JSON writer gives it: `json_object` writes the path's keys)
    ("spark_get_json_object", &[(2, "spark_json_text(json_get_json($_1, $_2))")]),
    // (`timestamp_seconds` with a fraction: its microseconds, a DECIMAL's exact)
    ("spark_timestamp_seconds", &[(1, "to_timestamp_micros(CAST(($_1) * 1000000 AS BIGINT))")]),
    ("spark_array_prepend", &[(2, "(CASE WHEN $_1 IS NULL THEN NULL ELSE array_prepend($_2, $_1) END)")]), // (Spark's order: the array, then the element)
    // (a NULL array stays NULL; the element is appended to the others)
    ("spark_array_append", &[(2, "(CASE WHEN $_1 IS NULL THEN NULL ELSE array_append($_1, $_2) END)")]),
    // (the 1-based place of the element as a BIGINT, 0 where it isn't; NULL where the array or the element is)
    ("spark_array_position", &[(2, "(CASE WHEN $_1 IS NULL OR $_2 IS NULL THEN NULL ELSE CAST(coalesce(array_position($_1, $_2), 0) AS BIGINT) END)")]),
    // (every element equal to the one given goes, NULLs kept: DataFusion's array_remove drops the first only)
    ("spark_array_remove", &[(2, "(CASE WHEN $_1 IS NULL THEN NULL ELSE array_remove_all($_1, $_2) END)")]),
    // (the keys of a JSON object, in order; NULL where the text is no object)
    ("spark_json_object_keys", &[(1, "(CASE WHEN json_valid($_1) THEN CASE WHEN json_type($_1) = 'OBJECT' THEN json_keys($_1) END END)")]),
    // (Spark's seconds since 1970 as text in its pattern, the default one; the wall-clock time in UTC, as a call with no zone reads it)
    ("spark_from_unixtime", &[
        (1, "date_format(to_timestamp_seconds(CAST($_1 AS BIGINT)), 'yyyy-MM-dd HH:mm:ss')"),
        (2, "date_format(to_timestamp_seconds(CAST($_1 AS BIGINT)), $_2)"),
    ]),
    // (`make_ym_interval`: make_interval's months, its years then months; `try_make_interval` is make_interval with the parts left out 0,
    // and keeps its NULL for an interval out of range: `pondra_try_make_interval`, which `pg_functions` registers)
    ("spark_make_ym_interval", &[(1, "make_interval($_1, 0, 0, 0, 0, 0, 0)"), (2, "make_interval($_1, $_2, 0, 0, 0, 0, 0)")]),
    ("spark_try_make_interval", &[
        (0, "pondra_try_make_interval(0, 0, 0, 0, 0, 0, 0)"), (1, "pondra_try_make_interval($_1, 0, 0, 0, 0, 0, 0)"), (2, "pondra_try_make_interval($_1, $_2, 0, 0, 0, 0, 0)"),
        (3, "pondra_try_make_interval($_1, $_2, $_3, 0, 0, 0, 0)"), (4, "pondra_try_make_interval($_1, $_2, $_3, $_4, 0, 0, 0)"), (5, "pondra_try_make_interval($_1, $_2, $_3, $_4, $_5, 0, 0)"),
        (6, "pondra_try_make_interval($_1, $_2, $_3, $_4, $_5, $_6, 0)"), (7, "pondra_try_make_interval($_1, $_2, $_3, $_4, $_5, $_6, $_7)"),
    ]),
    // (a pattern is Java's, whose `.` stops at a newline and whose `^` and `$` are the text's ends: the flag `p`)
    // (`split(x, regex[, limit])`: each match marked with U+0001 and the text cut there (text that holds U+0001 is refused,
    // never cut in the wrong place); a limit above 0 keeps that many parts, the last the rest of the text (each match marked
    // on both sides, the parts after the (n-1)th joined back), 0 or below every part. pondra.spark's F calls it too.)
    ("spark_split", &[
        (2, "CASE WHEN $_1 = '' THEN make_array('') ELSE string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1), 'gp'), chr(1)) END"),
        (3, "CASE WHEN $_1 IS NULL OR $_2 IS NULL OR $_3 IS NULL THEN NULL WHEN $_1 = '' THEN make_array('') WHEN $_3 <= 0 OR array_length(string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1), 'gp'), chr(1))) <= $_3 THEN string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1), 'gp'), chr(1)) \
             ELSE array_append(array_slice(string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1), 'gp'), chr(1)), 1, $_3 - 1), \
             array_to_string(array_slice(string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1) || '\\&' || chr(1), 'gp'), chr(1)), 2 * $_3 - 1, CAST(array_length(string_to_array(regexp_replace((CASE WHEN CAST(CASE WHEN strpos($_1, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 THEN $_1 END), $_2, chr(1) || '\\&' || chr(1), 'gp'), chr(1))) AS BIGINT)), '')) END"),
    ]),
    // (ln of 1 + x alone loses a small x's digits: the log is scaled by x over the part of 1 + x that was kept; NULL at -1
    // and below)
    ("spark_log1p", &[(1, "CASE WHEN CAST($_1 AS DOUBLE) > -1 THEN (CASE WHEN 1 + CAST($_1 AS DOUBLE) = 1 THEN CAST($_1 AS DOUBLE) ELSE ln(1 + CAST($_1 AS DOUBLE)) * CAST($_1 AS DOUBLE) / ((1 + CAST($_1 AS DOUBLE)) - 1) END) END")]),
    ("spark_try_mod", &[(2, "CASE WHEN $_2 = 0 THEN NULL ELSE $_1 % $_2 END")]), // (NULL where the divisor is 0)
    // (the element at a 0-based index; NULL past the end or below 0, where Pondra's counts from the end)
    ("spark_get", &[(2, "CASE WHEN $_2 < 0 THEN NULL ELSE array_element($_1, CAST($_2 AS BIGINT) + 1) END")]),
    ("spark_map_contains_key", &[(2, "CASE WHEN $_1 IS NULL OR $_2 IS NULL THEN NULL ELSE array_has(map_keys($_1), $_2) END")]),
    // (the 1-based place of $_1 in $_2 from the place $_3 on, 0 where it isn't there; a NULL place is 0 and one below 1
    // finds nothing, as Spark's StringLocate; an empty text is found at once)
    ("spark_locate", &[
        (2, "CASE WHEN $_1 IS NULL OR $_2 IS NULL THEN NULL ELSE strpos($_2, $_1) END"),
        (3, "CASE WHEN $_3 IS NULL THEN 0 WHEN $_1 IS NULL OR $_2 IS NULL THEN NULL WHEN $_3 < 1 THEN 0 WHEN $_1 = '' THEN 1 \
             WHEN strpos(substr($_2, $_3), $_1) > 0 THEN strpos(substr($_2, $_3), $_1) + $_3 - 1 ELSE 0 END"),
    ]),
    // (ascending with the NULLs first, or descending with them last)
    // (text or bytes, as the input is: Spark's substring, `spark_substring`)
    ("spark_left", &[(2, "spark_substring($_1, 1, $_2)")]),
    ("spark_right", &[(2, "CASE WHEN $_2 <= 0 THEN spark_substring($_1, 1, 0) ELSE spark_substring($_1, -$_2, $_2) END")]),
    // (`overlay(input PLACING replace FROM pos [FOR len])`, of text or bytes; a len below 0, or none, is the replacement's length)
    ("spark_overlay", &[
        (3, "spark_concat(spark_substring($_1, 1, $_3 - 1), $_2, spark_substring($_1, $_3 + spark_length($_2)))"),
        (4, "spark_concat(spark_substring($_1, 1, $_3 - 1), $_2, spark_substring($_1, $_3 + CASE WHEN $_4 < 0 THEN spark_length($_2) ELSE $_4 END))"),
    ]),
    // (text: bytes are read as their text, as Spark casts them)
    ("spark_btrim", &[(1, "btrim(CAST(spark_cast_text($_1) AS VARCHAR))"), (2, "btrim(CAST(spark_cast_text($_1) AS VARCHAR), CAST(spark_cast_text($_2) AS VARCHAR))")]),
    ("spark_array_sort", &[(1, "array_sort($_1, 'ASC', 'NULLS LAST')")]), // (ascending with the NULLs last; a comparator is refused)
    ("spark_sort_array", &[
        (1, "array_sort($_1, 'ASC', 'NULLS FIRST')"),
        (2, "CASE WHEN $_2 THEN array_sort($_1, 'ASC', 'NULLS FIRST') ELSE array_sort($_1, 'DESC', 'NULLS LAST') END"),
    ]),
    ("spark_date_from_unix_date", &[(1, "date_add(CAST('1970-01-01' AS DATE), CAST($_1 AS INT))")]),
    ("spark_timestamp_millis", &[(1, "to_timestamp_millis($_1)")]),
    ("spark_timestamp_micros", &[(1, "to_timestamp_micros($_1)")]),
    ("spark_rlike", &[(2, "regexp_like($_1, $_2, 'p')")]),
    // (every match, as Java's replaceAll, a group named as Java names it; from a position, the text before it kept as it is)
    ("spark_regexp_replace", &[(3, "regexp_replace($_1, $_2, spark_replacement($_3), 'gp')"), (4, "(substring($_1, 1, $_4 - 1) || regexp_replace(substring($_1, $_4), $_2, spark_replacement($_3), 'gp'))")]),
    // (the first match, whole, or NULL: Pondra's first group, with the pattern in one more)
    ("spark_regexp_substr", &[(2, "CASE WHEN $_1 IS NULL OR $_2 IS NULL THEN NULL ELSE regexp_match($_1, '(' || $_2 || ')', 'p')[1] END")]),
    ("spark_count_if", &[(1, "count(CASE WHEN $_1 THEN 1 END)")]), // (the rows it is true for)
    // (the x at the greatest or least y, a NULL x too: Spark's; Pondra's max_by is DuckDB's, which leaves a NULL x out)
    ("spark_max_by", &[(2, "first_value(CASE WHEN $_2 IS NOT NULL THEN $_1 END ORDER BY $_2 DESC NULLS LAST)")]),
    ("spark_min_by", &[(2, "first_value(CASE WHEN $_2 IS NOT NULL THEN $_1 END ORDER BY $_2 ASC NULLS LAST)")]),
    ("spark_every", &[(1, "bool_and($_1)")]),
    ("spark_some", &[(1, "bool_or($_1)")]),
    ("spark_std", &[(1, "stddev_samp($_1)")]),
    ("spark_approx_count_distinct", &[(1, "approx_distinct($_1)")]),
    // (the group's first or last value, NULL too, or with a second argument true the first or last that isn't NULL:
    // `first_ignoring`; any_value is first)
    ("spark_first", &[(1, "first_value($_1)"), (2, "first_value($_1)")]),
    ("spark_last", &[(1, "last_value($_1)"), (2, "last_value($_1)")]),
    // (the exact percentile, between two values where it falls between them)
    ("spark_percentile", &[(2, "spark_percentile_cont($_2) WITHIN GROUP (ORDER BY $_1)")]),
    // (the values joined, by nothing or by $_2, NULLs left out; its WITHIN GROUP (ORDER BY …) is string_agg's ORDER BY)
    ("spark_listagg", &[(1, "string_agg($_1, '')"), (2, "string_agg($_1, $_2)")]),
];

/// Spark's other names of a rule's function, as Spark SQL calls it.
const ALSO: &[(&str, &str)] = &[
    ("signum", "spark_sign"), ("sign", "spark_sign"), ("position", "spark_locate"), ("regexp", "spark_rlike"), ("any", "spark_some"), ("first_value", "spark_first"),
    ("last_value", "spark_last"), ("any_value", "spark_first"), // (any_value is the first value, NULL too, as Spark's)
    ("string_agg", "spark_listagg"),
];

/// Spark's higher-order functions, each a lambda over an array's elements (and their 0-based index), two arrays' (zip_with)
/// or a map's entries, as Pondra's functions of one-parameter lambdas (`array_transform`, `array_filter`,
/// `array_any_match`) over a zip or the map's entries (`higher`). NULL where an array or a map is.
const HIGHER: &[&str] = &["spark_transform", "spark_filter", "spark_exists", "spark_forall", "spark_zip_with", "spark_map_filter", "spark_transform_keys", "spark_transform_values", "spark_map_zip_with", "spark_aggregate", "spark_reduce"];

/// Spark SQL's names of the rules (and their other names) → the call the turn writes.
pub(crate) fn names() -> impl Iterator<Item = (String, String)> {
    RULES.iter().map(|(n, _)| *n).chain(HIGHER.iter().copied()).map(|n| (n.trim_start_matches("spark_").to_string(), n.to_string()))
        .chain(ALSO.iter().map(|(n, to)| (n.to_string(), to.to_string())))
}

/// The front's look of this module (`passes.rs`): a rule's name in the text.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "sparksql.rules", order: 7, words: RULES.iter().map(|(n, _)| *n).chain(HIGHER.iter().copied()).collect(), marks: vec![], literals: true, run: crate::passes::Run::Wants(called) }
}

/// Whether a text names a rule's call.
fn called(sql: &str) -> bool {
    let (b, part) = (sql.as_bytes(), |c: u8| c.is_ascii_alphanumeric() || c == b'_');
    RULES.iter().map(|(n, _)| *n).chain(HIGHER.iter().copied()).any(|n| {
        // (a whole word, as the pass's trigger is: `spark_e` isn't in `spark_element_at`)
        let n = n.as_bytes();
        b.windows(n.len()).enumerate().any(|(i, w)| w.eq_ignore_ascii_case(n) && (i == 0 || !part(b[i - 1])) && b.get(i + n.len()).is_none_or(|&c| !part(c)))
    })
}

/// The front's tree pass of this module (`front::Trees`), after the expander (a function's body, a request's view may call
/// a rule): each rule's call written out as its SQL. A view's, a macro's or a function's own statement keeps its text,
/// which is written out where it is read.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "sparksql.rules", order: 35, looks: &["sparksql.rules"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move { written(stmts) })
}

/// Each rule's call in `stmts` written out as its SQL (an argument's own calls first): whether there was one.
pub(crate) fn written(stmts: &mut [Statement]) -> Result<bool> {
    let mut any = false;
    let kept = |s: &Statement| matches!(s, Statement::CreateMacro { .. } | Statement::CreateFunction(_) | Statement::CreateView(ast::CreateView { materialized: false, .. }));
    for s in stmts.iter_mut().filter(|s| !kept(s)) {
        if let ControlFlow::Break(e) = crate::walk::visit_expressions_mut(s, |e| match out(e) {
            Ok(Some(to)) => {
                *e = to;
                any = true;
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }) {
            return Err(e);
        }
    }
    Ok(any)
}

/// A rule's call as its SQL; None for any other expression.
fn out(e: &Expr) -> Result<Option<Expr>> {
    let Expr::Function(f) = e else { return Ok(None) };
    if f.name.0.len() != 1 {
        return Ok(None);
    }
    let name = crate::text::object(&f.name);
    let Some((name, forms)) = RULES.iter().find(|(n, _)| *n == name).map(|(n, f)| (*n, *f)).or_else(|| HIGHER.iter().find(|n| **n == name).map(|n| (*n, &[][..]))) else { return Ok(None) };
    let shown = name.trim_start_matches("spark_");
    let (given, list) = match &f.args {
        FunctionArguments::None => (vec![], None),
        FunctionArguments::List(l) => {
            let mut given = vec![];
            for a in &l.args {
                match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => given.push(x.clone()),
                    _ => bail!("{shown}({}): its arguments are values, by position", l.args.iter().map(|a| a.to_string()).collect::<Vec<_>>().join(", ")),
                }
            }
            (given, Some(l))
        }
        FunctionArguments::Subquery(_) => bail!("{shown}: its arguments are values, not a query"),
    };
    if HIGHER.contains(&name) || (name == "spark_array_sort" && given.len() == 2) {
        let plain = f.over.is_none() && f.filter.is_none() && f.null_treatment.is_none() && f.within_group.is_empty()
            && list.is_none_or(|l| l.duplicate_treatment.is_none() && l.clauses.is_empty());
        anyhow::ensure!(plain, "{shown}(…) takes no OVER, FILTER, DISTINCT, ORDER BY or IGNORE NULLS");
        return higher(name, &given).map(Some);
    }
    if name == "spark_percentile" && given.len() == 2 {
        if let Some(each) = percentiles(shown, &given)? {
            anyhow::ensure!(f.over.is_none() && f.filter.is_none() && f.null_treatment.is_none() && f.within_group.is_empty(), "{shown}(…, array(…)) takes no OVER, FILTER, IGNORE NULLS or WITHIN GROUP");
            return Ok(Some(each));
        }
    }
    if name == "spark_get_json_object" && given.len() == 2 {
        return json_object(shown, &given).map(Some);
    }
    let Some((_, sql)) = forms.iter().find(|(n, _)| *n == given.len()) else {
        let takes = forms.iter().map(|(n, _)| n.to_string()).collect::<Vec<_>>().join(" or ");
        bail!("{shown} takes {takes} argument{}, not {}", if takes == "1" { "" } else { "s" }, given.len())
    };
    let ignoring = matches!(name, "spark_first" | "spark_last") && given.len() == 2 && first_ignoring(shown, &given[1])?;
    let mut to = crate::expander::filled(sql, &given, crate::expander::grouped)?;
    let around = f.over.is_some() || f.filter.is_some() || f.null_treatment.is_some() || !f.within_group.is_empty() || ignoring
        || list.is_some_and(|l| l.duplicate_treatment.is_some() || !l.clauses.is_empty());
    if around {
        let Expr::Function(g) = &mut to else { bail!("{shown}(…) takes no OVER, FILTER, DISTINCT, ORDER BY or IGNORE NULLS") };
        g.over = f.over.clone().or(g.over.take());
        g.filter = f.filter.clone().or(g.filter.take());
        g.null_treatment = if ignoring { Some(ast::NullTreatment::IgnoreNulls) } else { f.null_treatment.clone().or(g.null_treatment.take()) };
        let sorted = name == "spark_listagg" && !f.within_group.is_empty(); // (an ordered call: string_agg's own ORDER BY)
        if !f.within_group.is_empty() && !sorted {
            g.within_group = f.within_group.clone();
        }
        if let (FunctionArguments::List(theirs), Some(l)) = (&mut g.args, list) {
            theirs.duplicate_treatment = l.duplicate_treatment.clone().or(theirs.duplicate_treatment.take());
            theirs.clauses.extend(l.clauses.iter().cloned());
            if sorted {
                theirs.clauses.push(ast::FunctionArgumentClause::OrderBy(f.within_group.clone()));
            }
        }
    }
    Ok(Some(to))
}

/// A higher-order function's call (`HIGHER`) as Pondra's: its lambda's parameters bound to the elements, their index, or
/// the entry's key and value, in a one-parameter lambda of a name its body has none of (`fresh`).
fn higher(name: &str, given: &[Expr]) -> Result<Expr> {
    let shown = name.trim_start_matches("spark_");
    if matches!(name, "spark_aggregate" | "spark_reduce") {
        return aggregated(shown, given);
    }
    if name == "spark_array_sort" {
        return sorted_by(shown, given);
    }
    let takes = if matches!(name, "spark_zip_with" | "spark_map_zip_with") { 3 } else { 2 };
    anyhow::ensure!(given.len() == takes, "{shown} takes {takes} arguments, the last a function (x -> …), not {}", given.len());
    let (params, body) = lambda_of(shown, &given[takes - 1])?;
    let z = fresh(&body);
    let at = |field: &str| crate::expander::parse_expr(&format!("{z}['{field}']"));
    let var = || crate::expander::parse_expr(&z);
    let one = |n: usize, way: &str| -> Result<()> {
        anyhow::ensure!(params.len() == n, "{shown}: its function takes {way}, not {} parameters", params.len());
        Ok(())
    };
    let (template, values): (&str, Vec<Expr>) = match (name, params.len()) {
        ("spark_transform", 1) => ("CASE WHEN $_1 IS NULL THEN NULL ELSE array_transform($_1, Z -> $_2) END", vec![var()?]),
        ("spark_transform", 2) => ("CASE WHEN $_1 IS NULL THEN NULL ELSE array_transform(arrays_zip($_1, range(0, cardinality($_1))), Z -> $_2) END", vec![at("1")?, at("2")?]),
        ("spark_filter", 1) => ("CASE WHEN $_1 IS NULL THEN NULL ELSE array_filter($_1, Z -> $_2) END", vec![var()?]),
        ("spark_filter", 2) => ("CASE WHEN $_1 IS NULL THEN NULL ELSE array_transform(array_filter(arrays_zip($_1, range(0, cardinality($_1))), Z -> $_2), Z -> Z['1']) END", vec![at("1")?, at("2")?]),
        ("spark_transform" | "spark_filter", _) => bail!("{shown}: its function takes an element, or an element and its index (x -> …, (x, i) -> …), not {} parameters", params.len()),
        // (three-valued, as Spark's: NULL where no element is true and one's answer is NULL)
        ("spark_exists", _) => {
            one(1, "one element (x -> …)")?;
            ("CASE WHEN $_1 IS NULL THEN NULL ELSE array_any_match($_1, Z -> $_2) END", vec![var()?])
        }
        ("spark_forall", _) => {
            one(1, "one element (x -> …)")?;
            ("CASE WHEN $_1 IS NULL THEN NULL ELSE (NOT array_any_match($_1, Z -> NOT $_2)) END", vec![var()?])
        }
        ("spark_zip_with", _) => {
            one(2, "an element of each array ((x, y) -> …)")?;
            ("CASE WHEN $_1 IS NULL OR $_3 IS NULL THEN NULL ELSE array_transform(arrays_zip($_1, $_3), Z -> $_2) END", vec![at("1")?, at("2")?])
        }
        ("spark_map_filter", _) => {
            one(2, "a key and its value ((k, v) -> …)")?;
            ("CASE WHEN $_1 IS NULL THEN NULL ELSE map_from_entries(array_filter(map_entries($_1), Z -> $_2)) END", vec![at("key")?, at("value")?])
        }
        ("spark_transform_keys", _) => {
            one(2, "a key and its value ((k, v) -> …)")?;
            ("CASE WHEN $_1 IS NULL THEN NULL ELSE map_from_entries(array_transform(map_entries($_1), Z -> named_struct('key', $_2, 'value', Z['value']))) END", vec![at("key")?, at("value")?])
        }
        ("spark_transform_values", _) => {
            one(2, "a key and its value ((k, v) -> …)")?;
            ("CASE WHEN $_1 IS NULL THEN NULL ELSE map_from_entries(array_transform(map_entries($_1), Z -> named_struct('key', Z['key'], 'value', $_2))) END", vec![at("key")?, at("value")?])
        }
        // (each key of either map, the first's in its order and then the second's new ones; a value a map lacks is NULL)
        _ => {
            one(3, "a key and its value in each map ((k, v1, v2) -> …)")?;
            let value = |m: &Expr| crate::expander::filled(&format!("array_element(map_extract($_1, {z}), 1)"), std::slice::from_ref(m), crate::expander::grouped);
            ("CASE WHEN $_1 IS NULL OR $_3 IS NULL THEN NULL ELSE map_from_entries(array_transform(array_distinct(array_concat(map_keys($_1), map_keys($_3))), \
              Z -> named_struct('key', Z, 'value', $_2))) END", vec![var()?, value(&given[0])?, value(&given[1])?])
        }
    };
    let body = bound(&named(body), &params.iter().cloned().zip(values).collect::<Vec<_>>());
    let other = given.get(1).filter(|_| takes == 3).cloned().unwrap_or_else(|| given[0].clone());
    crate::expander::filled(&template.replace('Z', &z), &[given[0].clone(), body, other], crate::expander::grouped)
}

/// Spark's `aggregate(array, start, (acc, x) -> …[, acc -> …])` (`reduce`): `spark_fold` of the array by the merge from
/// `start` (`list_reduce`'s fold, its accumulator of `start`'s type), which the finishing lambda, when there is one, takes the answer of (its `acc` the fold's). NULL where the array is.
fn aggregated(shown: &str, given: &[Expr]) -> Result<Expr> {
    anyhow::ensure!(given.len() == 3 || given.len() == 4, "{shown} takes an array, a start value, a merge ((acc, x) -> …) and a finish (acc -> …) if any");
    let (merge, body) = lambda_of(shown, &given[2])?;
    anyhow::ensure!(merge.len() == 2, "{shown}: its merge takes an accumulator and an element ((acc, x) -> …), not {} parameters", merge.len());
    let fold = crate::expander::parse_expr(&format!("spark_fold({}, ({}, {}) -> ({}), {})", print(&given[0]), merge[0], merge[1], print(&body), print(&given[1])))?;
    let answer = match given.get(3) {
        None => fold,
        Some(finish) => {
            let (params, body) = lambda_of(shown, finish)?;
            anyhow::ensure!(params.len() == 1, "{shown}: its finish takes the accumulator (acc -> …), not {} parameters", params.len());
            bound(&body, &[(params[0].clone(), fold)])
        }
    };
    crate::expander::parse_expr(&format!("CASE WHEN {} IS NULL THEN NULL ELSE ({}) END", print(&given[0]), print(&answer)))
}

/// Spark's `array_sort(array, (left, right) -> …)`, as `spark_sort_by` (`sort_by.rs`): a stable merge sort of the array by the
/// comparator's answers, n log n comparisons as Spark's sort makes (it was n², each element ranked against every other),
/// batched into one call of the lambda per merge step. A NULL array is NULL there.
fn sorted_by(shown: &str, given: &[Expr]) -> Result<Expr> {
    let (params, body) = lambda_of(shown, &given[1])?;
    anyhow::ensure!(params.len() == 2, "{shown}: its comparator takes two elements ((left, right) -> …), not {} parameters", params.len());
    crate::expander::parse_expr(&format!("spark_sort_by({}, ({}, {}) -> ({}))", print(&given[0]), params[0], params[1], print(&body)))
}

/// Spark's `percentile(col, array(p, …))`: one exact percentile of the column per p written in the array, as an array of them
/// (`make_array` of each `spark_percentile_cont`, so its answers are DOUBLEs). None where the second argument isn't an array
/// written out; its elements are then as many as they are written.
fn percentiles(shown: &str, given: &[Expr]) -> Result<Option<Expr>> {
    let Expr::Function(f) = &given[1] else { return Ok(None) };
    if !matches!(crate::text::object(&f.name).as_str(), "array" | "make_array") {
        return Ok(None);
    }
    let FunctionArguments::List(l) = &f.args else { return Ok(None) };
    let ps = l
        .args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(p)) => Ok(p.clone()),
            _ => bail!("{shown}: its percentiles are values in the array, by position"),
        })
        .collect::<Result<Vec<_>>>()?;
    anyhow::ensure!(!ps.is_empty(), "{shown}: its array of percentiles has none");
    let each = ps.iter().map(|p| -> Result<String> { Ok(print(&crate::expander::filled("spark_percentile_cont($_2) WITHIN GROUP (ORDER BY $_1)", &[given[0].clone(), p.clone()], crate::expander::grouped)?)) }).collect::<Result<Vec<_>>>()?;
    crate::expander::parse_expr(&format!("make_array({})", each.join(", "))).map(Some)
}

/// Spark's `get_json_object(json, path)`: the value at the path (a literal, `$.a.b`, `$.a[0]`; `crate::friendly::json_path`
/// reads it as Pondra's `get_json_object` does), as Spark's JSON writer gives it (`spark_json_text`: a string unquoted, a
/// number re-written, an object compact), NULL where it isn't there.
fn json_object(shown: &str, given: &[Expr]) -> Result<Expr> {
    let Expr::Value(ast::ValueWithSpan { value: ast::Value::SingleQuotedString(path), .. }) = &given[1] else {
        bail!("{shown}(json, path): the path is a literal, such as '$.a.b'")
    };
    let keys = crate::friendly::json_path(path)?;
    let at = if keys.is_empty() { "$_1".to_string() } else { format!("json_get_json($_1, {})", keys.join(", ")) };
    crate::expander::filled(&format!("spark_json_text({at})"), &given[..1], crate::expander::grouped)
}

/// A function argument as a lambda's parameters and body: Spark's grammar reads `x -> …` as one, Pondra's as JSON's arrow
/// (`friendly::lambda`).
fn lambda_of(shown: &str, e: &Expr) -> Result<(Vec<String>, Expr)> {
    let l = match e {
        Expr::Lambda(l) => l.clone(),
        Expr::Nested(x) => return lambda_of(shown, x),
        other => match crate::friendly::lambda(other) {
            Some(Expr::Lambda(l)) => l,
            _ => bail!("{shown}: its last argument is a function (x -> …), not {e}"),
        },
    };
    let params = match &l.params {
        ast::OneOrManyWithParens::One(p) => vec![p.name.value.clone()],
        ast::OneOrManyWithParens::Many(ps) => ps.iter().map(|p| p.name.value.clone()).collect(),
    };
    Ok((params, *l.body))
}

/// A lambda's parameter name that `body` has none of: `__spark<n>`, n past every one in it (an inner lambda's own, from a
/// rule written out first, takes fewer of them).
fn fresh(body: &Expr) -> String { format!("__spark{}", body.to_string().matches("__spark").count()) }

/// `body` with each parameter (in any case, as Spark reads names) as its value.
fn bound(body: &Expr, values: &[(String, Expr)]) -> Expr {
    let mut b = body.clone();
    let _ = crate::walk::visit_expressions_mut(&mut b, |e| {
        if let Expr::Identifier(i) = e {
            if let Some((_, v)) = values.iter().find(|(n, _)| n.eq_ignore_ascii_case(&i.value)) {
                *e = if matches!(v, Expr::CompoundFieldAccess { .. }) { v.clone() } else { crate::expander::grouped(v.clone()) }; // (`z['1']` binds tightly)
            }
        }
        ControlFlow::<()>::Continue(())
    });
    b
}

/// A body of a tuple, `(y, x)`, as Spark's struct of it: each field named by its column or parameter, else `col1`, … (as
/// `struct(…)` names them, `struct_of`).
fn named(body: Expr) -> Expr {
    match body {
        Expr::Tuple(items) => struct_of(&items),
        other => other,
    }
}

/// Spark's `struct(a, b, …)`: `named_struct`, each field named as Spark names it: one written `x AS n` by its name, a column
/// by its name (`t.a` is `a`), anything else `col` and its place (`col1`).
pub(crate) fn struct_of(items: &[Expr]) -> Expr {
    let name = |i: usize, e: &Expr| match e {
        Expr::Named { name, .. } | Expr::Identifier(name) => name.value.clone(),
        Expr::CompoundIdentifier(parts) => parts.last().map_or_else(|| format!("col{}", i + 1), |p| p.value.clone()),
        _ => format!("col{}", i + 1),
    };
    let values: Vec<Expr> = items.iter().map(|e| if let Expr::Named { expr, .. } = e { (**expr).clone() } else { e.clone() }).collect();
    let template = (0..items.len()).map(|i| format!("{}, $_{}", crate::friendly::quote(&name(i, &items[i])), i + 1)).collect::<Vec<_>>().join(", ");
    crate::expander::filled(&format!("named_struct({template})"), &values, crate::expander::grouped).expect("a template that parses")
}

/// first's (and last's) second argument, whether NULLs are passed over: true or false, as Spark takes it.
fn first_ignoring(name: &str, flag: &Expr) -> Result<bool> {
    match flag {
        Expr::Value(v) if matches!(v.value, ast::Value::Boolean(_)) => Ok(v.value == ast::Value::Boolean(true)),
        Expr::Nested(x) => first_ignoring(name, x),
        _ => bail!("{name}(x, {flag}): its second argument, whether NULLs are passed over, is true or false"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(sql: &str) -> String {
        let mut stmts = crate::parsed::pondra(sql).unwrap();
        written(&mut stmts).unwrap();
        stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")
    }

    #[test]
    fn spark_s_answers_written_out_for_the_names_pondra_refuses() {
        let fits = |sql: &str, part: &str| assert!(w(sql).contains(part), "{sql}: {}", w(sql));
        fits("SELECT spark_levenshtein('kitten', 'sitting', 2) FROM t", "CASE WHEN levenshtein('kitten', 'sitting') > 2 THEN -1 ELSE levenshtein('kitten', 'sitting') END");
        fits("SELECT spark_rank(b) OVER (PARTITION BY a ORDER BY b) FROM t", "rank() OVER (PARTITION BY a ORDER BY b)");
        fits("SELECT spark_percent_rank(b) OVER (ORDER BY b) FROM t", "percent_rank() OVER (ORDER BY b)");
        fits("SELECT spark_rint(12.3456) FROM t", "rint(CAST(12.3456 AS DOUBLE))");
        fits("SELECT spark_json_array_length('[1,2') FROM t", "CASE WHEN json_valid('[1,2') THEN json_array_length('[1,2') END");
        fits("SELECT spark_timestamp_seconds(1230219000.123) FROM t", "to_timestamp_micros(CAST((1230219000.123) * 1000000 AS BIGINT))");
        fits("SELECT spark_array_prepend(a, 'd') FROM t", "array_prepend('d', a)");
        fits("SELECT spark_make_ym_interval(-1, 1) FROM t", "make_interval((-1), 1, 0, 0, 0, 0, 0)");
        fits("SELECT spark_try_make_interval(100, null, 3) FROM t", "pondra_try_make_interval(100, NULL, 3, 0, 0, 0, 0)");
        fits("SELECT spark_split('oneAtwoBthreeC', '[ABC]', 2) FROM t", "ELSE array_append(array_slice(");
        fits("SELECT spark_split('oneAtwoBthreeC', '[ABC]', -1) FROM t", "WHEN (-1) <= 0 OR ");
    }

    /// Spark's answers for a NULL array, an absent element, every equal element, a JSON object's keys and the zone-less
    /// `from_unixtime` (each rule's SQL, and a look-alike whose answer stays: a 2-argument array_position that finds it).
    #[test]
    fn spark_s_array_json_and_time_answers_are_written_out() {
        let fits = |sql: &str, part: &str| assert!(w(sql).contains(part), "{sql}: {}", w(sql));
        fits("SELECT spark_array_append(a, 2) FROM t", "CASE WHEN a IS NULL THEN NULL ELSE array_append(a, 2) END");
        fits("SELECT spark_array_position(make_array(312, 773, 708, 708), 414) FROM t", "CAST(coalesce(array_position(make_array(312, 773, 708, 708), 414), 0) AS BIGINT)");
        fits("SELECT spark_array_position(a, 2) FROM t", "array_position(a, 2)");
        fits("SELECT spark_array_remove(a, 3) FROM t", "array_remove_all(a, 3)");
        fits("SELECT spark_json_object_keys('{}') FROM t", "CASE WHEN json_valid('{}') THEN CASE WHEN json_type('{}') = 'OBJECT' THEN json_keys('{}') END END");
        fits("SELECT spark_from_unixtime(0) FROM t", "date_format(to_timestamp_seconds(CAST(0 AS BIGINT)), 'yyyy-MM-dd HH:mm:ss')");
        fits("SELECT spark_from_unixtime(0, 'yyyy') FROM t", "date_format(to_timestamp_seconds(CAST(0 AS BIGINT)), 'yyyy')");
    }

    #[test]
    fn aggregate_is_a_fold_and_its_finish_is_applied_to_the_answer() {
        let fold = w("SELECT spark_aggregate(a, 0, (acc, x) -> acc + x) FROM t");
        assert!(fold.contains("spark_fold(a, (acc, x) -> (acc + x), 0)"), "{fold}");
        let finished = w("SELECT spark_reduce(a, 0, (acc, x) -> acc + x, acc -> acc * 10) FROM t");
        assert!(finished.contains("spark_fold(a, (acc, x) -> (acc + x), 0)") && finished.contains("* 10"), "{finished}");
    }

    /// Spark's `percentile` of an array of percentiles is the array of each one's exact percentile of DOUBLEs (of numbers).
    #[tokio::test]
    async fn percentile_of_an_array_is_an_array_of_doubles() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let mut stmts = crate::sparksql::statements("SELECT percentile(col, array(0.25, 0.75)) AS p FROM VALUES (0), (5), (10) AS tab(col)").unwrap();
        written(&mut stmts).unwrap();
        let sql = stmts.iter().map(|s| s.to_string()).collect::<String>();
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        assert!(matches!(batches[0].schema().field(0).data_type(), datafusion::arrow::datatypes::DataType::List(f) if f.data_type() == &datafusion::arrow::datatypes::DataType::Float64));
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), "[2.5, 7.5]");
    }

    /// Spark's `log(x)` is the natural logarithm, and `log(b, x)` the base-b one (both run through Pondra's SQL).
    #[tokio::test]
    async fn spark_log_of_one_number_is_the_natural_logarithm() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let mut stmts = crate::sparksql::statements("SELECT log(1000) AS a, log(10, 1000) = 3 AS b").unwrap();
        written(&mut stmts).unwrap();
        let sql = stmts.iter().map(|s| s.to_string()).collect::<String>();
        let batches = crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap();
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), "6.907755278982137");
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(1), 0).unwrap(), "true");
    }

    /// Spark's `array_sort` with a comparator sorts by the comparator's answers (a NULL first, a descending one, an element
    /// never compared with itself), each run through Pondra's SQL (a node's session: its lambdas read the outer one's
    /// parameter); a one-argument `array_sort` is the ascending sort it was.
    #[tokio::test]
    async fn array_sort_by_a_comparator_is_spark_s() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        for (spark, want) in [
            ("SELECT array_sort(array(5, 6, 1), (left, right) -> case when left < right then -1 when left > right then 1 else 0 end) AS s", "[1, 5, 6]"),
            ("SELECT array_sort(array('bc', 'ab', 'dc'), (x, y) -> case when x is null then -1 when y is null then 1 when x < y then 1 when x > y then -1 else 0 end) AS s", "[dc, bc, ab]"),
            ("SELECT array_sort(array(5, NULL, 1, 5), (x, y) -> case when x is null then -1 when y is null then 1 when x < y then -1 when x > y then 1 else 0 end) AS s", "[, 1, 5, 5]"),
            ("SELECT array_sort(array(3, NULL, 1)) AS s", "[1, 3, ]"),
        ] {
            let mut stmts = crate::sparksql::statements(spark).unwrap();
            written(&mut stmts).unwrap();
            let sql = stmts.iter().map(|s| s.to_string()).collect::<String>();
            let batches = crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap();
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{spark}");
        }
    }

    #[test]
    fn rules_are_written_out() {
        assert_eq!(w("SELECT spark_lcase(a) FROM t"), "SELECT lower(CAST(spark_cast_text(a) AS VARCHAR)) FROM t");
        // (Spark's get_json_object: the path's keys, the value as Spark's writer gives it; `$` is the whole text)
        assert_eq!(w("SELECT spark_get_json_object(j, '$.a.b[0]') FROM t"), "SELECT spark_json_text(json_get_json(j, 'a', 'b', 0)) FROM t");
        assert_eq!(w("SELECT spark_get_json_object(j, '$') FROM t"), "SELECT spark_json_text(j) FROM t");
        assert_eq!(w("SELECT spark_count_if(a > 1) FROM t"), "SELECT count(CASE WHEN (a > 1) THEN 1 END) FROM t");
        assert_eq!(w("SELECT spark_log(x), spark_log(b, x) FROM t"), "SELECT ln(x), log(b, x) FROM t");
        // (an argument's own call first; an OVER on the call goes on the SQL's call)
        assert_eq!(w("SELECT spark_lcase(spark_ucase(a)) FROM t"), "SELECT lower(CAST(spark_cast_text(upper(CAST(spark_cast_text(a) AS VARCHAR))) AS VARCHAR)) FROM t");
        assert_eq!(w("SELECT spark_count_if(a) OVER (PARTITION BY b) FROM t"), "SELECT count(CASE WHEN a THEN 1 END) OVER (PARTITION BY b) FROM t");
        assert_eq!(w("SELECT spark_first(a, true) FROM t"), "SELECT first_value(a) IGNORE NULLS FROM t");
        assert_eq!(w("SELECT spark_last(a ORDER BY b) FROM t"), "SELECT last_value(a ORDER BY b) FROM t");
        assert_eq!(w("SELECT spark_e()"), "SELECT exp(1.0)");
        // (`||`, not concat, which skips a NULL: any NULL argument is NULL, as Spark's; 12-04 audit M6)
        assert_eq!(w("SELECT spark_regexp_replace(a, 'b', 'X', 3) FROM t"), "SELECT (SUBSTRING(a, 1, 3 - 1) || regexp_replace(SUBSTRING(a, 3), 'b', spark_replacement('X'), 'gp')) FROM t");
        // (a lambda's parameters bound to the zip's fields; an inner rule's lambda first, the outer's of a name past it)
        assert_eq!(w("SELECT spark_transform(a, (x, i) -> x + i) FROM t"),
                   "SELECT CASE WHEN a IS NULL THEN NULL ELSE array_transform(arrays_zip(a, range(0, cardinality(a))), __spark0 -> (__spark0['1'] + __spark0['2'])) END FROM t");
        assert_eq!(w("SELECT spark_exists(a, x -> spark_exists(b, y -> y = x)) FROM t"),
                   "SELECT CASE WHEN a IS NULL THEN NULL ELSE array_any_match(a, __spark2 -> CASE WHEN b IS NULL THEN NULL ELSE array_any_match(b, __spark0 -> (__spark0 = __spark2)) END) END FROM t");
        assert_eq!(w("SELECT spark_zip_with(a, b, (x, y) -> (y, x)) FROM t"),
                   "SELECT CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE array_transform(arrays_zip(a, b), __spark0 -> named_struct('y', __spark0['2'], 'x', __spark0['1'])) END FROM t");
        assert_eq!(w("SELECT spark_listagg(a) WITHIN GROUP (ORDER BY a DESC) FROM t"), "SELECT string_agg(a, '' ORDER BY a DESC) FROM t");
        // (a comparator sorts by spark_sort_by's merge sort, one call per merge step: not the n² rank it was)
        assert_eq!(w("SELECT spark_array_sort(a, (x, y) -> x - y) FROM t"), "SELECT spark_sort_by(a, (x, y) -> (x - y)) FROM t");
        assert_eq!(w("SELECT spark_percentile(a, 0.3) OVER () FROM t"), "SELECT spark_percentile_cont(0.3) WITHIN GROUP (ORDER BY a) OVER () FROM t");
        assert_eq!(w("SELECT spark_max_by(a, b) FILTER (WHERE a > 0) FROM t"), "SELECT first_value(CASE WHEN b IS NOT NULL THEN a END ORDER BY b DESC NULLS LAST) FILTER (WHERE a > 0) FROM t");
        // (a view keeps its text: it is written out where it is read)
        assert_eq!(w("CREATE VIEW v AS SELECT spark_lcase(a) FROM t"), "CREATE VIEW v AS SELECT spark_lcase(a) FROM t");
    }

    #[test]
    fn a_call_rules_dont_take_is_refused() {
        let refused = |sql: &str| {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            written(&mut stmts).unwrap_err().to_string()
        };
        assert_eq!(refused("SELECT spark_lcase(a, b) FROM t"), "lcase takes 1 argument, not 2");
        assert_eq!(refused("SELECT spark_locate(a) FROM t"), "locate takes 2 or 3 arguments, not 1");
        assert!(refused("SELECT spark_first(a, b) FROM t").contains("true or false"));
        assert!(refused("SELECT spark_isnull(a) OVER () FROM t").contains("takes no OVER"));
        assert!(refused("SELECT spark_exists(a, (x, i) -> x > i) FROM t").contains("one element"));
        assert!(refused("SELECT spark_transform(a, 1) FROM t").contains("a function (x -> …)"));
        assert!(refused("SELECT spark_array_sort(a, (x) -> x) FROM t").contains("two elements"));
        assert!(refused("SELECT spark_percentile(a, array()) FROM t").contains("has none"));
        assert!(refused("SELECT spark_get_json_object(j, p) FROM t").contains("the path is a literal"));
    }

    #[test]
    fn each_rule_reads() {
        for (name, forms) in RULES {
            for (n, sql) in *forms {
                let parts: Vec<Expr> = (0..*n).map(|i| Expr::Identifier(ast::Ident::new(format!("a{i}")))).collect();
                crate::expander::filled(sql, &parts, crate::expander::grouped).unwrap_or_else(|e| panic!("{name}/{n}: {e}"));
                assert!(!sql.contains(&format!("$_{}", n + 1)), "{name}/{n} names an argument past its {n}");
            }
        }
    }

    /// `kept::SPARK_RULE_NAMES` (what a lean build refuses by name) is every rule's name, sorted.
    #[test]
    fn rule_names_are_listed() {
        let mut names: Vec<&str> = super::RULES.iter().map(|(n, _)| *n).collect();
        names.sort();
        assert_eq!(names, crate::kept::SPARK_RULE_NAMES, "kept::SPARK_RULE_NAMES is out of date");
    }
}
