//! A grant's filter on its rows (step 6 piece 5, `users::Grant::rows`): checked when it is set (`check`), and filled in
//! for whoever reads (`filled`), as `rights::Scope::rows` gives it to planning. It may use the table's own columns,
//! literals, `current_user` (and `current_role` and `session_user`, the same name here, as in Postgres with no SET ROLE),
//! `current_roles()` (the reader's roles, direct and inherited, an array of their names: one grant's
//! `array_has_any(groups, current_roles())` serves every group, R1), `current_claim('x')` (a claim of the token signed in with: until sign-in carries claims, step 7, a filter naming one
//! shows no row) and immutable functions. So one reader's filter answers alike for every reading of a row, and planning may push
//! it into a scan.

use crate::codes::coded;
use anyhow::{ensure, Result};
use core::ops::ControlFlow;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DFSchema;
use datafusion::logical_expr::{ExprSchemable, Volatility};
use datafusion::config::Dialect;
use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectNamePart, Value, ValueWithSpan};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;

/// The filter `text` on `table`'s rows (`schema`: its columns), if a grant may hold it: as it is kept (written again from
/// what was parsed), or why not. `ctx` names the functions it may call: the lake's own session's.
pub fn check(ctx: &SessionContext, table: &str, schema: &Schema, text: &str) -> Result<String> {
    let ctx = &filters_ctx(ctx);
    let e = parsed(text)?;
    let state = ctx.state();
    let mut refused = None;
    let _ = crate::walk::visit_expressions(&e, |x| match why_not(x, table, schema, &state) {
        Some(why) => {
            refused = Some(why);
            ControlFlow::Break(())
        }
        None => ControlFlow::Continue(()),
    });
    if let Some(why) = refused {
        return Err(why);
    }
    // (its type, planned over the table's columns as no one's reading: a condition, or NULL)
    let df = DFSchema::try_from(schema.clone())?;
    let planned = ctx.parse_sql_expr(&read_by_none(text)?, &df)?;
    let t = planned.get_type(&df)?;
    ensure!(matches!(t, DataType::Boolean | DataType::Null), coded("42804", format!("a filter on rows is a condition: {text} is a {t}")));
    Ok(crate::text::print(&e))
}

/// Who reads, as a filter names them (`filled`): its name (`current_user`), and its roles, direct and inherited, sorted
/// (`current_roles()`; never its own name or public).
pub struct Reader<'a> {
    pub name: &'a str,
    pub roles: &'a [String],
}

/// The filter `text` (as `check` keeps it) for `reader` (None: a scope made without a principal, which names no one): its
/// reader's words as literals. One that no longer parses shows no row (`FALSE`), and so does one that names a reader
/// when no one reads, or a claim, which sign-in doesn't carry yet (`unknowable`).
pub fn filled(text: &str, reader: Option<&Reader>) -> String {
    match parsed(text) {
        Ok(e) if unknowable(&e, reader.is_some()) => "FALSE".into(),
        Ok(e) => crate::text::print(&filled_expr(e, reader)),
        Err(_) => "FALSE".into(),
    }
}

/// The filter `text` with no one reading, its reader's words as NULLs: to plan it for the types in it (`write::condition_told`).
pub(crate) fn read_by_none(text: &str) -> Result<String> { Ok(crate::text::print(&filled_expr(parsed(text)?, None))) }

/// Does `e` name what isn't known of its reader: a reader when no one reads, or any claim? It shows no row then, as a
/// whole: filled in as NULL, `owner IS DISTINCT FROM current_user` or `current_claim('dept') IS NULL` would show every
/// row (11-20 audit L2).
fn unknowable(e: &Expr, known: bool) -> bool {
    let unknown = |x: &Expr| (!known && (names_reader(x) || names_roles(x))) || is_claim(x);
    crate::walk::visit_expressions(e, |x: &Expr| if unknown(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

/// A call of `current_claim`.
fn is_claim(x: &Expr) -> bool { matches!(x, Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("current_claim")) }

/// Do the rows a write gives `table` (`new`, under SQL's names) meet `filter`, its writer's filter on them for `privilege`
/// (as `Scope::rows` fills it in)? UPDATE's are its new versions (a row with a `_row_id`); INSERT's its new rows (none, or a
/// NULL one, as a MERGE's inserts beside its updates). Else the write is refused, 42501, naming no value: Postgres's WITH
/// CHECK, which is a policy's USING when it gives none. NULL fails it, as in a WHERE. `ctx` names the functions it may
/// call: the lake's own session's, as `check`'s.
pub async fn holds(ctx: &SessionContext, table: &str, new: &[RecordBatch], filter: &str, privilege: &str) -> Result<()> {
    held(ctx, table, new, filter, privilege == "UPDATE", privilege).await
}

/// `holds`, of an UPDATE's new versions (`versions`) or of new rows, under the filter of the `grant` named: an UPDATE's
/// versions meet SELECT's filter too (`change::rows_of`).
pub async fn held(ctx: &SessionContext, table: &str, new: &[RecordBatch], filter: &str, versions: bool, grant: &str) -> Result<()> {
    let ctx = &filters_ctx(ctx);
    let id = format!("\"{}\"", crate::text::ROW_ID);
    for b in new.iter().filter(|b| b.num_rows() > 0) {
        let which = match (versions, b.column_by_name(crate::text::ROW_ID).is_some()) {
            (true, false) => continue, // (new rows only: no version)
            (true, true) => format!("{id} IS NOT NULL AND "),
            (false, true) => format!("{id} IS NULL AND "),
            (false, false) => String::new(),
        };
        ctx.register_batch("__pondra_written", b.clone())?;
        let sql = format!("SELECT 1 FROM __pondra_written WHERE {which}NOT coalesce(({filter}), false) LIMIT 1");
        let failed = async { anyhow::Ok(crate::engine::sql(ctx, &sql).await?.collect().await?.iter().any(|b| b.num_rows() > 0)) }.await;
        ctx.deregister_table("__pondra_written")?; // (the lake's session is a copy, its tables its own: this one goes with the check)
        ensure!(!failed?, coded("42501", format!("new row violates the filter on {table}'s rows of your {grant} grant")));
    }
    Ok(())
}

/// `state` reading SQL as a filter is kept and read: in Postgres's dialect (`parsed`), or Pondra's own, which reads it the
/// same. A session may read its own statements in another (`SET datafusion.sql_parser.dialect`, or a node's
/// `PONDRA_SQL_OPTIONS`), where MySQL's would read a quoted `"Status"` as a string and a filter on it as always true: so a
/// filter is planned here, never in its reader's dialect (11-20 audit H2). None: `state`'s already reads it so.
pub(crate) fn in_filters_dialect(state: &SessionState) -> Option<SessionState> {
    if matches!(state.config().options().sql_parser.dialect, Dialect::Generic | Dialect::PostgreSQL) {
        return None;
    }
    let mut own = state.clone();
    own.config_mut().options_mut().sql_parser.dialect = Dialect::PostgreSQL;
    Some(own)
}

/// `text`, an expression Pondra printed and keeps (a filter, `live`'s condition, a MATCH_RECOGNIZE glue, an EMIT FINAL
/// view's bucket), planned over `schema` as it was printed: in a filter's dialect, never `state`'s other one
/// (`in_filters_dialect`; 12-18 audit M1).
pub(crate) fn printed_expr(state: &SessionState, text: &str, schema: &DFSchema) -> datafusion::common::Result<datafusion::logical_expr::Expr> {
    match in_filters_dialect(state) {
        Some(own) => own.create_logical_expr(text, schema),
        None => state.create_logical_expr(text, schema),
    }
}

/// `ctx`, or a copy of it reading SQL in a filter's dialect (`in_filters_dialect`): also the session a table's CHECKs,
/// DEFAULTs and expectations are planned in (`defaults::base`), each kept as `text::print` wrote it.
pub(crate) fn filters_ctx(ctx: &SessionContext) -> SessionContext {
    match in_filters_dialect(&ctx.state()) {
        Some(own) => SessionContext::new_with_state(own),
        None => ctx.clone(),
    }
}

/// The filter `text` as a grant keeps it (`check` gives the same): its parse printed, so spacing, keyword case and the
/// case of names unquoted never make two filters differ (`REVOKE … WHERE c` takes the grant whose filter is `c`'s).
pub fn kept(text: &str) -> Result<String> { Ok(crate::text::print(&parsed(text)?)) }

/// Are `a` and `b` one filter? Either may be another release's print: one kept before an upgrade, or one that a follower
/// not upgraded yet read and sent.
pub fn same(a: Option<&str>, b: Option<&str>) -> bool { a == b || a.zip(b).is_some_and(|(a, b)| kept(a).ok().zip(kept(b).ok()).is_some_and(|(a, b)| a == b)) }

/// One condition, and nothing after it: names unquoted in lower case (as SQL reads them), a minus before a minus
/// printed as one (`parsed::signed`: `- -1`'s print, `--1`, reads back as a comment), and its operators in parentheses where
/// Pondra's own dialect, which reads its print, would group them otherwise (`grouping::printable`).
fn parsed(text: &str) -> Result<Expr> {
    let dialect = PostgreSqlDialect {};
    let said = |e: &dyn std::fmt::Display| coded("42601", format!("a filter on rows is one SQL condition: {e}"));
    let mut p = Parser::new(&dialect).try_with_sql(text).map_err(|e| said(&e))?;
    let mut e = crate::parsed::next_expression(&mut p).map_err(|e| said(&e))?;
    ensure!(matches!(p.peek_token().token, Token::EOF), said(&format!("{text} goes on past {}", crate::text::print(&e))));
    let lower = |i: &mut Ident| {
        if i.quote_style.is_none() {
            i.value = i.value.to_lowercase();
        }
    };
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        match x {
            Expr::Identifier(i) => lower(i),
            Expr::Function(f) => f.name.0.iter_mut().filter_map(|p| match p {
                ObjectNamePart::Identifier(i) => Some(i),
                _ => None,
            }).for_each(lower),
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    crate::grouping::printable(&mut e);
    Ok(e)
}

/// Why `x`, a part of a filter on `table`'s rows, may not be in one (None: it may).
fn why_not(x: &Expr, table: &str, schema: &Schema, state: &datafusion::execution::SessionState) -> Option<anyhow::Error> {
    match x {
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => Some(coded("0A000", "a filter on rows reads its own row only: no subquery")),
        Expr::Value(ValueWithSpan { value: Value::Placeholder(p), .. }) => Some(coded("0A000", format!("a filter on rows takes no parameter ({p})"))),
        _ if names_reader(x) || names_roles(x) => None,
        Expr::Identifier(i) => {
            let name = if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() };
            schema.field_with_name(&name).is_err().then(|| coded("42703", format!("{table} has no column {name}")))
        }
        Expr::CompoundIdentifier(_) => Some(coded("42601", format!("a filter on rows names {table}'s columns by themselves: {x}"))),
        Expr::Function(f) => {
            let name = f.name.to_string().to_lowercase();
            if f.over.is_some() || state.window_functions().contains_key(&name) {
                return Some(coded("42P20", format!("a filter on rows may not use a window function: {name}")));
            }
            if name == "current_claim" {
                return claim(x).is_none().then(|| coded("42601", "current_claim takes the claim's name, as current_claim('dept')"));
            }
            if state.aggregate_functions().contains_key(&name) {
                return Some(coded("42803", format!("a filter on rows may not use an aggregate: {name}")));
            }
            match state.scalar_functions().get(&name) {
                None => Some(coded("42883", format!("no function {name}"))),
                Some(u) if u.signature().volatility != Volatility::Immutable => {
                    Some(coded("42P17", format!("{name} may answer otherwise each time it is called, so a filter on rows may not use it: only immutable functions")))
                }
                Some(_) => None,
            }
        }
        _ => None,
    }
}

/// `current_user`, `current_role` or `session_user`: whoever reads.
fn names_reader(x: &Expr) -> bool {
    let reader = |w: &str| ["current_user", "current_role", "session_user"].iter().any(|r| w.eq_ignore_ascii_case(r));
    match x {
        Expr::Identifier(i) => i.quote_style.is_none() && reader(&i.value),
        Expr::Function(f) => matches!(f.args, FunctionArguments::None) && reader(&f.name.to_string()),
        _ => false,
    }
}

/// `current_roles` or `current_roles()`: the reader's roles, an array of their names.
fn names_roles(x: &Expr) -> bool {
    let word = |w: &str| w.eq_ignore_ascii_case("current_roles");
    match x {
        Expr::Identifier(i) => i.quote_style.is_none() && word(&i.value),
        Expr::Function(f) => word(&f.name.to_string()) && match &f.args {
            FunctionArguments::None => true,
            FunctionArguments::List(l) => l.args.is_empty() && l.clauses.is_empty(),
            FunctionArguments::Subquery(_) => false,
        },
        _ => false,
    }
}

/// `roles` as a literal: an array of their names, an empty one typed as names, so a filter plans alike for every reader
/// (NULL, no row, if it ever failed to parse).
fn roles_literal(roles: &[String]) -> Expr {
    let text = match roles {
        [] => "CAST(ARRAY[] AS VARCHAR[])".to_string(),
        r => format!("ARRAY[{}]", r.iter().map(|n| format!("'{}'", n.replace('\'', "''"))).collect::<Vec<_>>().join(", ")),
    };
    parsed(&text).unwrap_or_else(|_| Expr::Value(Value::Null.into()))
}

/// `current_claim('x')`'s claim's name.
fn claim(x: &Expr) -> Option<&str> {
    let Expr::Function(f) = x else { return None };
    let FunctionArguments::List(l) = &f.args else { return None };
    match l.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(c), .. })))] if l.clauses.is_empty() => Some(c),
        _ => None,
    }
}

/// `e` with its reader's words as literals: the reader's name (NULL for no one's), its roles (none for no one), and NULL
/// for every claim, which `check` plans to see its type (`filled` shows no row for any: `unknowable`).
fn filled_expr(mut e: Expr, reader: Option<&Reader>) -> Expr {
    let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        if names_reader(x) {
            *x = Expr::Value(reader.map_or(Value::Null, |r| Value::SingleQuotedString(r.name.to_string())).into());
        } else if names_roles(x) {
            *x = roles_literal(reader.map_or(&[], |r| r.roles));
        } else if is_claim(x) {
            *x = Expr::Value(Value::Null.into());
        }
        ControlFlow::<()>::Continue(())
    });
    e
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;

    /// A write's new versions meet its filter or the write is refused, naming no value (step 6 piece 5c): NULL fails it, and
    /// a new row (no `_row_id`, or a NULL one where a MERGE's inserts are conformed to its updates) isn't a version.
    #[tokio::test]
    async fn a_new_version_meets_its_writers_filter_or_the_write_is_refused() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        let batch = |depts: &[Option<&str>], ids: Option<&[Option<i64>]>| {
            let mut columns: Vec<(&str, ArrayRef)> = vec![("dept", std::sync::Arc::new(StringArray::from(depts.to_vec())))];
            if let Some(ids) = ids {
                columns.push((crate::text::ROW_ID, std::sync::Arc::new(Int64Array::from(ids.to_vec()))));
            }
            RecordBatch::try_from_iter(columns).unwrap()
        };
        let said = |r: Result<()>| r.err().map_or("ok".into(), |e| format!("{}: {}", crate::codes::of(&e), crate::ext::said(&e)));
        let ctx = SessionContext::new();
        let held = |b: Vec<RecordBatch>| { let ctx = ctx.clone(); async move { said(holds(&ctx, "t", &b, "dept = 'x'", "UPDATE").await) } };
        assert_eq!(held(vec![batch(&[Some("x"), Some("x")], Some(&[Some(1), Some(2)]))]).await, "ok");
        let refused = "42501: new row violates the filter on t's rows of your UPDATE grant";
        assert_eq!(held(vec![batch(&[Some("x")], Some(&[Some(1)])), batch(&[Some("y")], Some(&[Some(2)]))]).await, refused);
        assert_eq!(held(vec![batch(&[None], Some(&[Some(1)]))]).await, refused, "NULL fails it");
        assert_eq!(held(vec![batch(&[Some("y")], None), batch(&[Some("y")], Some(&[None]))]).await, "ok", "new rows are INSERT's to check");
        assert_eq!(held(vec![]).await, "ok");
        // (INSERT's: the new rows, piece 5c-2)
        let inserted = |b: Vec<RecordBatch>| { let ctx = ctx.clone(); async move { said(holds(&ctx, "t", &b, "dept = 'x'", "INSERT").await) } };
        assert_eq!(inserted(vec![batch(&[Some("x")], None), batch(&[Some("x"), Some("y")], Some(&[None, Some(7)]))]).await, "ok", "a version is UPDATE's to check");
        assert_eq!(inserted(vec![batch(&[Some("x"), Some("y")], None)]).await, "42501: new row violates the filter on t's rows of your INSERT grant");
        assert_eq!(inserted(vec![batch(&[Some("y")], Some(&[None]))]).await, "42501: new row violates the filter on t's rows of your INSERT grant", "a MERGE's insert");
        assert!(ctx.table_exist("__pondra_written").is_ok_and(|e| !e), "the check's table goes with it");
    }

    /// A filter groups its operators as the same condition in a query does, Postgres's way (#1969's review H1): kept, it shows
    /// it in parentheses, and one that a release kept without them is filled in with them.
    #[tokio::test]
    async fn a_filter_groups_as_the_same_condition_in_a_query() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        for (text, grouped) in [
            ("n >> 2 & 1 = 1", "(n >> 2) & 1 = 1"),
            ("n > 0 AND n IS DISTINCT FROM 4 OR n = 9", "n > 0 AND (n IS DISTINCT FROM 4) OR n = 9"),
            ("NOT n IS NOT DISTINCT FROM 4 AND n > 0", "NOT (n IS NOT DISTINCT FROM 4) AND n > 0"),
            ("dept = 'x' OR n = 1", "dept = 'x' OR n = 1"),
        ] {
            assert_eq!(said(text), format!("ok: {grouped}"));
            assert_eq!((kept(text).unwrap().as_str(), kept(grouped).unwrap().as_str(), filled(text, None).as_str()), (grouped, grouped, grouped));
            assert!(same(Some(text), Some(grouped)) && same(Some(grouped), Some(text)) && same(None, None) && !same(None, Some(grouped)) && !same(Some("n = 1"), Some(grouped)));
        }
        let ctx = SessionContext::new();
        for (n, meets) in [(1, false), (4, true), (5, true), (0, false), (6, true)] {
            let row = RecordBatch::try_from_iter(vec![("n", std::sync::Arc::new(Int64Array::from(vec![n])) as ArrayRef)]).unwrap();
            assert_eq!(holds(&ctx, "t", &[row], &filled("n >> 2 & 1 = 1", None), "INSERT").await.is_ok(), meets, "{n}");
        }
    }

    /// 11-20 audit H2: a filter is read in its own dialect, never its reader's. MySQL's reads `"Dept"` as a string, so
    /// `"Dept" <> 'secret'` would be always true there, and every row would meet it.
    #[tokio::test]
    async fn a_filter_is_read_in_its_own_dialect_whatever_its_reader_reads() {
        use datafusion::arrow::array::{ArrayRef, StringArray};
        let ctx = SessionContext::new();
        ctx.sql("SET datafusion.sql_parser.dialect = 'mysql'").await.unwrap().collect().await.unwrap();
        let state = in_filters_dialect(&ctx.state()).expect("a MySQL session reads a filter in another");
        assert!(matches!(state.config().options().sql_parser.dialect, Dialect::PostgreSQL));
        assert!(in_filters_dialect(&SessionContext::new().state()).is_none(), "Pondra's own reads it as it is kept");
        let secret = RecordBatch::try_from_iter(vec![("Dept", std::sync::Arc::new(StringArray::from(vec![Some("secret")])) as ArrayRef)]).unwrap();
        let e = holds(&ctx, "t", &[secret], r#""Dept" <> 'secret'"#, "INSERT").await.expect_err("a row its filter doesn't hold, in a MySQL session");
        assert_eq!(format!("{}", crate::codes::of(&e)), "42501");
    }

    fn t() -> Schema {
        let groups = DataType::List(std::sync::Arc::new(Field::new("item", DataType::Utf8, true)));
        Schema::new(vec![Field::new("dept", DataType::Utf8, true), Field::new("owner", DataType::Utf8, true), Field::new("n", DataType::Int64, true), Field::new("groups", groups, true)])
    }

    fn said(text: &str) -> String {
        match check(&SessionContext::new(), "t", &t(), text) {
            Ok(kept) => format!("ok: {kept}"),
            Err(e) => format!("{}: {}", crate::codes::of(&e), crate::ext::said(&e)),
        }
    }

    #[test]
    fn a_filter_on_rows_reads_its_own_row_and_who_reads() {
        assert_eq!(said("dept = 'x'"), "ok: dept = 'x'");
        assert_eq!(said("owner = current_user OR n > 3"), "ok: owner = current_user OR n > 3");
        assert_eq!(said("owner = current_role"), "ok: owner = current_role");
        assert_eq!(said("dept = current_claim('dept')"), "ok: dept = current_claim('dept')");
        assert_eq!(said("array_has_any(groups, current_roles())"), "ok: array_has_any(groups, current_roles())");
        assert_eq!(said("'finance' = ANY(CURRENT_ROLES) OR dept = ANY(current_roles())"), "ok: 'finance' = ANY(current_roles) OR dept = ANY(current_roles())");
        assert_eq!(said("lower(dept) IN ('a', 'b') AND n BETWEEN 1 AND 9"), "ok: lower(dept) IN ('a', 'b') AND n BETWEEN 1 AND 9");
        assert_eq!(said("\"dept\" IS NOT NULL"), "ok: \"dept\" IS NOT NULL");
    }

    #[test]
    fn a_filter_on_rows_refuses_what_could_answer_otherwise() {
        assert_eq!(said("n IN (SELECT n FROM u)"), "0A000: a filter on rows reads its own row only: no subquery");
        assert_eq!(said("EXISTS (SELECT 1)"), "0A000: a filter on rows reads its own row only: no subquery");
        assert_eq!(said("n > (SELECT 1)"), "0A000: a filter on rows reads its own row only: no subquery");
        assert_eq!(said("n > $1"), "0A000: a filter on rows takes no parameter ($1)");
        assert_eq!(said("sum(n) > 3"), "42803: a filter on rows may not use an aggregate: sum");
        assert_eq!(said("row_number() OVER () > 3"), "42P20: a filter on rows may not use a window function: row_number");
        assert!(said("random() > 0.5").starts_with("42P17: random may answer otherwise"), "{}", said("random() > 0.5"));
        assert!(said("now() > '2026-01-01'").starts_with("42P17: now may answer otherwise"));
        assert_eq!(said("salary > 3"), "42703: t has no column salary");
        assert_eq!(said("t.dept = 'x'"), "42601: a filter on rows names t's columns by themselves: t.dept");
        assert_eq!(said("no_such(n)"), "42883: no function no_such");
        assert_eq!(said("current_claim(dept)"), "42601: current_claim takes the claim's name, as current_claim('dept')");
        assert_eq!(said("dept = ANY(current_roles('x'))"), "42883: no function current_roles", "the reader's roles take no argument");
        assert_eq!(said("n + 1"), "42804: a filter on rows is a condition: n + 1 is a Int64");
        assert!(said("dept = 'x'; DROP TABLE t").starts_with("42601: a filter on rows is one SQL condition"));
        assert!(said("").starts_with("42601: a filter on rows is one SQL condition"));
    }

    fn named(name: &'static str) -> Reader<'static> { Reader { name, roles: &[] } }

    #[test]
    fn a_filter_is_filled_in_for_whoever_reads() {
        assert_eq!(filled("owner = CURRENT_USER OR owner = current_role", Some(&named("ann"))), "owner = 'ann' OR owner = 'ann'");
        assert_eq!(filled("owner = current_user", Some(&named("o'brien"))), "owner = 'o''brien'");
        assert_eq!(filled("owner = current_user", None), "FALSE", "no one's reading names no one: no row");
        assert_eq!(filled("owner IS DISTINCT FROM current_user", None), "FALSE", "not every row (11-20 audit L2)");
        assert_eq!(filled("dept = 'x'", None), "dept = 'x'", "a filter that names no reader is the same for no one");
        assert_eq!(filled("dept = current_claim('dept')", Some(&named("ann"))), "FALSE", "no claim is carried yet: no row");
        assert_eq!(filled("current_claim('dept') IS NULL OR owner = current_user", Some(&named("ann"))), "FALSE", "not every row");
        assert_eq!(filled("not sql (", Some(&named("ann"))), "FALSE", "a filter that no longer parses shows no row");
    }

    /// `current_roles()` is the reader's roles, an array of their names (R1): one grant's filter serves every group. A
    /// reader with none has an empty one, typed as names, so the filter plans alike and holds for no row of a group; no
    /// one's reading shows no row.
    #[test]
    fn a_filter_names_its_readers_roles() {
        let roles = ["finance".to_string(), "o'neil".to_string()];
        let ann = Reader { name: "ann", roles: &roles };
        assert_eq!(filled("array_has_any(groups, current_roles())", Some(&ann)), "array_has_any(groups, ARRAY['finance', 'o''neil'])");
        assert_eq!(filled("'finance' = ANY(current_roles) AND owner = current_user", Some(&ann)), "'finance' = ANY(ARRAY['finance', 'o''neil']) AND owner = 'ann'");
        assert_eq!(filled("array_has_any(groups, current_roles())", Some(&named("bob"))), "array_has_any(groups, CAST(ARRAY[] AS VARCHAR[]))");
        assert_eq!(filled("NOT array_has_any(groups, current_roles())", None), "FALSE", "no one reads: no row, not every row");
    }
}
