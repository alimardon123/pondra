//! Forms DataFusion takes and answers wrongly, written as ones it answers as Postgres does: row values compared
//! (`row_values`), `ARRAY(SELECT …)` (`array_query`) and `generate_series` in a SELECT list (`series_rows`). Each is a rewrite of the
//! statement's tree in the base crate; this module is where the front runs them: after the casts (a JSON call's rows are an
//! `unnest` by then) and before DuckDB's forms. One DataFusion refuses is here too: an ORDER BY position of a grouped
//! SELECT's expression (`placed`). And two in an aggregate's call: `every`, Postgres's name for `bool_and`, and a number in
//! its own ORDER BY, which is a constant there and no position (`string_agg(name, ',' ORDER BY 1)` was in the order of the
//! table's first column). And a cast to `VARCHAR(n)` or `CHAR(n)`, which cuts its text to `n` characters, and one to a
//! `TIMESTAMP(p)` or a `TIME(p)`, which rounds its moment to `p` digits past the second. And a DISTINCT ON by an item's place
//! (`distinct_by_places`). A join that says no condition is refused (`joined`).
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, DataType, Delete, Distinct, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, ObjectName, OrderBy, OrderByExpr, OrderByKind, Query, Select, SelectItem, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins, TimezoneInfo, TypedString, UnaryOperator, Update, UpdateTableFromKind, Value, ValueWithSpan, Visitor, VisitorMut};
use regex::Regex;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The front's look for the three, by the text: true for every text that has one of them, and for few others.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass {
        name: "meant.forms",
        order: 32,
        words: vec!["array", "row", "group", "order", "distinct", "every", "varchar", "nvarchar", "char", "character", "timestamp", "timestamptz", "timestamp_s", "timestamp_ms", "time", "generate_series", "join"],
        // (a row compared, with a row or a query on the other side, and one that `IS NULL`)
        marks: vec![&[")", "="], &[")", "<"], &[")", ">"], &[")", "!"], &[")", "is"], &[")", "in"], &[")", "not"], &[")", "between"]],
        literals: false,
        run: crate::passes::Run::Wants(wants),
    }
}

fn wants(sql: &str) -> bool {
    // (a type with its digits past the second: a CREATE's columns too, which hold every one they are given)
    static PLACES: crate::text::Look = crate::text::Look::new(&["time"], || crate::text::look(r"(?i)\btimestamp(?:(?:tz)?\s*\(\s*[0-5]\s*\)|_m?s\b)|\btime\s*\(\s*\d"));
    if PLACES.is_match(sql) {
        return true;
    }

    // (a right side that opens a parenthesis: a comparison of rows whatever its items hold, or one with a subquery)
    static FORMS: LazyLock<Regex> = LazyLock::new(|| {
        // (what may stand between: any text, and any but a parenthesis. Neither has a case to look past, and asked to, the
        // regex crate folds every letter there is, 200 million instructions a pattern as this one)
        let (any, no_paren) = ("(?s-i:.)*", "(?-i:[^()])");
        let place = r"\d+\s*(?:$|[,);]|(?:asc|desc|nulls|limit|offset|fetch|for)\b)";
        Regex::new(&[
            r"(?i)\brow\s*\(|\barray\s*\(\s*(?:select|with|values|table|from|\()",
            r"|\)\s*(?:<>|!=|[<>]=?|=|is\s+(?:not\s+)?distinct\s+from\b|(?:not\s+)?between\b)\s*(?:(?:any|all|some)\s*)?\(",
            r"|\)\s*(?:not\s+)?in\s*\(\s*(?:\(|(?:select|with|values|table|from)\b)",
            r"|\bevery\s*\(",
            r"|\bgenerate_series\s*\(",
            r"|\bdistinct\s+on\s*\(",
            r"|(?:\bas|::)\s*(?:n?varchar|char(?:acter)?(?:\s+varying)?)\s*\(",
            &format!(r"|\border\s+by\b(?:{no_paren}*,)?\s*\d+(?:\s+(?:asc|desc)\b)?(?:\s+nulls\s+\w+)?\s*(?:,(?:{no_paren}|\({no_paren}*\))*)?\)"),
            &format!(r"|(?:\bgroup\s+by\b|\(){any}\border\s+by\b(?:{any},)?\s*{place}"),
            &format!(r"|\border\s+by\b(?:{any},)?\s*-\s*{place}"), // (a place no select list has)
        ].concat())
        .expect("a regex")
    });
    // (`(a, b) IS NULL`: a test after a parenthesis, and a parenthesis that no call opens)
    static NULL: crate::text::Look = crate::text::Look::new(&["null"], || Regex::new(r"(?i)\)\s*is\s+(?:not\s+)?null\b").expect("a regex"));
    static OPEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)(?:^|(?-i:[^\w"\s])|\b(?:select|distinct|where|and|or|not|on|when|having|then|else|by))\s*\("#).expect("a regex"));
    FORMS.is_match(sql) || (NULL.is_match(sql) && OPEN.is_match(sql)) || crate::friendly::unsaid(sql)
}

/// Whether `sql` may hold a DISTINCT ON by an item's place, `DISTINCT ON (1) *`: `friendly`'s look, whose pass writes a star
/// before the place out.
pub(crate) fn on_a_place(sql: &str) -> bool {
    static ON: crate::text::Look = crate::text::Look::new(&["distinct"], || crate::text::look(r"(?i)\bdistinct\s+on\s*\((?:(?s-i:.)*,)?\s*-?\s*\d+\s*[,)]"));
    ON.is_match(sql)
}

pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "meant.rewrite", order: 55, looks: &["meant.forms"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut changed = false;
        for s in stmts.iter_mut().filter(|s| !crate::friendly::kept_text(s)) {
            changed |= rewrite(s)?;
        }
        Ok(changed)
    })
}

/// `ORDER BY 2` where a grouped SELECT's second item is an expression with no name (`upper(city)` of `GROUP BY city`,
/// `round(avg(x), 2)`): DataFusion looks for it among the groups and refuses, so the item is named as it is written, and the key
/// reads that name. An item that is a column, an aggregate alone, named or a group itself is found, and is left as it is. A
/// DISTINCT ON's keys are held to its ORDER BY's as they are written, so there the expression is written in the place of both
/// (`distinct_by_places`, `distinct_order`).
struct Placed(bool);

impl VisitorMut for Placed {
    type Break = anyhow::Error;

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if rounded(e) {
            self.0 = true;
            return ControlFlow::Continue(());
        }
        if let Expr::Cast { .. } = e {
            return match cut(e) {
                Ok(changed) => {
                    self.0 |= changed;
                    ControlFlow::Continue(())
                }
                Err(e) => ControlFlow::Break(e),
            };
        }
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        if crate::text::object(&f.name) == "every" {
            f.name = ObjectName::from(vec![Ident::new("bool_and")]);
            self.0 = true;
        }
        let FunctionArguments::List(args) = &mut f.args else { return ControlFlow::Continue(()) };
        for clause in args.clauses.iter_mut() {
            let FunctionArgumentClause::OrderBy(keys) = clause else { continue };
            let before = keys.len();
            keys.retain(|k| !matches!(&k.expr, Expr::Value(v) if matches!(v.value, Value::Number(..))));
            self.0 |= keys.len() < before;
        }
        args.clauses.retain(|c| !matches!(c, FunctionArgumentClause::OrderBy(keys) if keys.is_empty()));
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<anyhow::Error> {
        let from = match s {
            Statement::Update(Update { from: Some(UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from)), .. }) | Statement::Delete(Delete { using: Some(from), .. }) => from,
            _ => return ControlFlow::Continue(()),
        };
        from.iter().try_for_each(joined).map_or_else(ControlFlow::Break, ControlFlow::Continue)
    }

    fn pre_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        match f {
            TableFactor::NestedJoin { table_with_joins: t, .. } => joined(t).map_or_else(ControlFlow::Break, ControlFlow::Continue),
            _ => ControlFlow::Continue(()),
        }
    }

    fn post_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        s.from.iter().try_for_each(joined).and_then(|_| distinct_by_places(s)).map_or_else(ControlFlow::Break, |changed| {
            self.0 |= changed;
            ControlFlow::Continue(())
        })
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        let (SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (&mut *q.body, &mut q.order_by) else { return ControlFlow::Continue(()) };
        if let Some(Distinct::On(_)) = &s.distinct {
            self.0 |= distinct_order(s, keys);
            return ControlFlow::Continue(());
        }
        // (a signed whole number is a position too, and none is one a select list has: Postgres refuses it, where DataFusion took it as a constant)
        if let Some(n) = keys.iter().find_map(|k| negative(&k.expr)) {
            return ControlFlow::Break(crate::codes::coded("42P10", format!("ORDER BY position -{n} is not in select list")));
        }
        for k in keys {
            let Some(at) = place(&k.expr) else { continue };
            let Some(SelectItem::UnnamedExpr(e)) = item(&s.projection, at) else { continue };
            let sums = holds(e, &aggregate);
            let found = match e {
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
                Expr::Function(f) if aggregate(f) => true,
                _ => match &s.group_by {
                    GroupByExpr::All(_) => !sums, // (each item with no aggregate is a group)
                    GroupByExpr::Expressions(by, _) if by.is_empty() => !sums && !s.having.as_ref().is_some_and(|h| holds(h, &aggregate)),
                    GroupByExpr::Expressions(by, _) => by.iter().any(|g| g == e || place(g) == Some(at)),
                },
            };
            if !found {
                let (expr, alias) = (e.clone(), Ident::with_quote('"', e.to_string()));
                s.projection[at] = SelectItem::ExprWithAlias { expr, alias };
                self.0 = true;
            }
        }
        ControlFlow::Continue(())
    }
}

/// Refuses a join that says neither ON nor USING: DataFusion gives each row beside each, so a condition left out was no error, and
/// neither Postgres nor DuckDB takes one. What the right side makes of each row (`JOIN unnest(t.l) AS u(x)`) needs none. And
/// ClickHouse's `a ANY JOIN b`, which was read as a table `a` called `any`, joined as if the word weren't there.
fn joined(t: &TableWithJoins) -> Result<()> {
    let mut left = &t.relation;
    for j in &t.joins {
        let (relation, join_operator) = (&j.relation, &j.join_operator);
        if let TableFactor::Table { alias: Some(TableAlias { explicit: false, name, .. }), .. } | TableFactor::Derived { alias: Some(TableAlias { explicit: false, name, .. }), .. } = left {
            if name.quote_style.is_none() && name.value.eq_ignore_ascii_case("positional") {
                return Ok(()); // (DuckDB's POSITIONAL JOIN: `friendly` refuses it by name)
            }
            if name.quote_style.is_none() && ["any", "all"].iter().any(|w| name.value.eq_ignore_ascii_case(w)) {
                let word = name.value.to_uppercase();
                anyhow::bail!(crate::codes::coded("42601", format!("{word} JOIN is ClickHouse's: for one match a row use a subquery with DISTINCT ON, or write AS \"{}\" where it is the table's name", name.value)));
            }
        }
        use JoinOperator::*;
        let each = matches!(relation, TableFactor::UNNEST { .. } | TableFactor::Function { .. } | TableFactor::TableFunction { .. } | TableFactor::Table { args: Some(_), .. } | TableFactor::Derived { lateral: true, .. });
        let unsaid = match join_operator {
            Join(on) | Inner(on) if !each => matches!(on, JoinConstraint::None),
            Left(on) | LeftOuter(on) | Right(on) | RightOuter(on) | FullOuter(on) => matches!(on, JoinConstraint::None),
            _ => false,
        };
        if unsaid {
            let of = crate::text::print(relation);
            anyhow::bail!(crate::codes::coded("42601", format!("JOIN {of} says no condition: write ON … or USING (…) after it, or CROSS JOIN {of} for each row beside each")));
        }
        left = relation;
    }
    Ok(())
}

/// `x::VARCHAR(3)` as `left(x::VARCHAR, 3)`: Postgres cuts a text a cast gives to the type's length (DuckDB and DataFusion take
/// the length and drop it). A literal is cut where it stands. A `CHAR(n)` is cut and gets no blanks after it. A list's texts
/// are cut too, each: `l::VARCHAR(3)[]`.
fn cut(e: &mut Expr) -> Result<bool> {
    let Expr::Cast { data_type, expr, .. } = &mut *e else { return Ok(false) };
    let listed = matches!(data_type, DataType::Array(_));
    let of = innermost(data_type);
    let Some(n) = crate::text::length_of(of)? else { return Ok(false) };
    *of = DataType::Varchar(None);
    if let (false, Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. })) = (listed, expr.as_mut()) {
        *s = s.chars().take(n as usize).collect();
        return Ok(true);
    }
    let text = std::mem::replace(e, Expr::value(Value::Null));
    *e = crate::text::function(if listed { ITEMS_CUT } else { "left" }, vec![text, Expr::value(Value::Number(n.to_string(), false))]);
    Ok(true)
}

/// The function a list's texts are cut by (`pg_text::items_cut`).
const ITEMS_CUT: &str = "pondra_items_cut";

/// The type of a list type's items, a list of lists' too; any other is itself.
fn innermost(mut t: &mut DataType) -> &mut DataType {
    while let DataType::Array(ArrayElemTypeDef::SquareBracket(item, _) | ArrayElemTypeDef::AngleBracket(item) | ArrayElemTypeDef::Parenthesis(item)) = t {
        t = item;
    }
    t
}

/// The function a moment is rounded by (`interval_math::in_places`).
pub(crate) const ROUNDED: &str = "pondra_in_places";

/// `x::TIMESTAMP(1)`, or a TIMESTAMPTZ's, as x's moment rounded to that many digits, as Postgres rounds it: DataFusion cuts what
/// is past them, and has no type of 1, 2, 4 or 5, nor a TIME(p). One it has a
/// type for stays of that type. Each of a list's moments is rounded too: `l::TIMESTAMP(0)[]`. Whether `e` was one, not written so
/// before.
fn rounded(e: &mut Expr) -> bool {
    let (Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. })) = &mut *e else { return false };
    let listed = matches!(data_type, DataType::Array(_));
    let to = short(innermost(data_type));
    let to = match &*e {
        Expr::Cast { expr, .. } => to.filter(|to| listed || !rounded_so(expr, to)),
        _ => to,
    };
    let (places, plain) = match &to {
        Some(DataType::Timestamp(Some(places), zone)) => (*places, DataType::Timestamp(Some(6), zone.clone())),
        Some(DataType::Time(Some(places), zone)) => (*places, DataType::Time(None, zone.clone())),
        _ => return false,
    };
    let mut moment = std::mem::replace(e, Expr::value(Value::Null));
    if let Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. }) = &mut moment {
        *innermost(data_type) = plain;
    }
    *e = crate::text::function(ROUNDED, vec![moment, Expr::value(Value::Number(places.to_string(), false))]);
    if let Some(to) = to.filter(|to| !listed && typed(to)) {
        *e = crate::text::cast(std::mem::replace(e, Expr::value(Value::Null)), to);
    }
    true
}

/// The cast that `rounded` wrote `f` for, as a stored text says it (`pg_casts::in_postgres`): `pondra_in_places(x::TIMESTAMP(6), 1)` is
/// `x::TIMESTAMP(1)`. None: `f` is no such call.
pub(crate) fn cast_of(f: &Function) -> Option<Expr> {
    let FunctionArguments::List(list) = &f.args else { return None };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(moment)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(places)))] = list.args.as_slice() else { return None };
    let Value::Number(places, _) = &places.value else { return None };
    let mut moment = moment.clone();
    let (Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. })) = &mut moment else { return None };
    let (DataType::Timestamp(held, _) | DataType::Time(held, _)) = innermost(data_type) else { return None };
    *held = Some(places.parse().ok()?);
    Some(moment)
}

/// Whether `e` is already of the type it is cast `to`, one DataFusion has: `rounded`'s own cast, once `cast_of` has said what is in it.
pub(crate) fn is_cast_to(e: &Expr, to: &DataType) -> bool {
    matches!(e, Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. }) if data_type == to) && typed(to)
}

/// The TIMESTAMP type `t` names, of fewer digits past the second than a moment has, by DuckDB's name for one too (TIMESTAMP_S),
/// or its TIME(p): of 6 digits at most, as Postgres takes one of more.
fn short(t: &DataType) -> Option<DataType> {
    let named = match t {
        DataType::Custom(name, args) if args.is_empty() => crate::friendly::duckdbs(&name.to_string())?,
        t => t.clone(),
    };
    match named {
        DataType::Timestamp(Some(0..=5), _) => Some(named),
        DataType::Time(Some(p), zone @ (TimezoneInfo::None | TimezoneInfo::WithoutTimeZone)) => Some(DataType::Time(Some(p.min(6)), zone)),
        _ => None,
    }
}

/// Whether DataFusion has the TIMESTAMP type `t`.
fn typed(t: &DataType) -> bool { matches!(t, DataType::Timestamp(Some(0 | 3), _)) }

/// Whether `e`, cast to `to`, is a moment `rounded` has rounded to as many digits: that cast is its own. (Another's is not:
/// `x::timestamp(1)::timestamp(0)` rounds twice.)
fn rounded_so(e: &Expr, to: &DataType) -> bool {
    let (Expr::Function(f), DataType::Timestamp(Some(places), _)) = (e, to) else { return false };
    let FunctionArguments::List(list) = &f.args else { return false };
    let last = |n: &str| matches!(list.args.last(), Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))) if matches!(&v.value, Value::Number(m, _) if m == n));
    typed(to) && crate::text::object(&f.name) == ROUNDED && last(&places.to_string())
}

/// Each key of a DISTINCT ON that is an item's place, as the item's expression. DataFusion read it as the number, the same for
/// every row, and gave one of them all: `SELECT DISTINCT ON (1) city, day FROM t`. A place behind a star is left, until
/// `friendly` has written the star out; one that no list has is refused, as Postgres refuses it.
pub(crate) fn distinct_by_places(s: &mut Select) -> Result<bool> {
    let Some(Distinct::On(on)) = &mut s.distinct else { return Ok(false) };
    let mut changed = false;
    for k in on {
        let at = place(k);
        let none = match &*k {
            Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) if n == "0" => Some(n.clone()),
            _ => negative(k).map(|n| format!("-{n}")).or_else(|| at.filter(|at| *at >= s.projection.len() && s.projection.iter().all(one)).map(|at| (at + 1).to_string())),
        };
        if let Some(n) = none {
            anyhow::bail!(crate::codes::coded("42P10", format!("DISTINCT ON position {n} is not in select list")));
        }
        if let Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = at.and_then(|at| item(&s.projection, at)) {
            // (an item that is a number itself, in parentheses: no place)
            *k = if place(e).is_some() { Expr::Nested(Box::new(e.clone())) } else { e.clone() };
            changed = true;
        }
    }
    Ok(changed)
}

/// Whether a DISTINCT ON has a key by a place behind a star (`distinct_by_places` left it).
pub(crate) fn behind_a_star(s: &Select) -> bool { matches!(&s.distinct, Some(Distinct::On(on)) if on.iter().any(|k| place(k).is_some())) }

/// `keys`, the ORDER BY of a DISTINCT ON, as DataFusion holds the two to each other: one by one, as they are written. A place of a
/// column or of a named item is found (written out, its name might be another item's), and any other is its item's expression.
/// Postgres takes the DISTINCT ON's keys in any order, and those the ORDER BY doesn't name after it: so they are put in the
/// ORDER BY's order, once each, and the rest is said there too. Where its first keys are others, the statement is refused.
pub(crate) fn distinct_order(s: &mut Select, keys: &mut Vec<OrderByExpr>) -> bool {
    let (items, Some(Distinct::On(on))) = (&s.projection, &mut s.distinct) else { return false };
    let mut changed = false;
    for k in keys.iter_mut() {
        let Some(SelectItem::UnnamedExpr(e)) = place(&k.expr).and_then(|at| item(items, at)) else { continue };
        if !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            k.expr = e.clone();
            changed = true;
        }
    }
    // (an item `count(*)` with no name: the ORDER BY's reads the item's column and the other the call, but for `count(1)`)
    if items.iter().any(|i| matches!(i, SelectItem::UnnamedExpr(e) if counts(e))) {
        for e in on.iter_mut().chain(keys.iter_mut().map(|k| &mut k.expr)).filter(|e| counts(e)) {
            if let Expr::Function(Function { args: FunctionArguments::List(list), .. }) = e {
                list.args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(Value::Number("1".into(), false))))];
                changed = true;
            }
        }
    }
    let mut left: Vec<Expr> = Vec::with_capacity(on.len());
    for k in on.iter() {
        if !left.iter().any(|l| same(items, l, k)) {
            left.push(k.clone());
        }
    }
    let mut put = Vec::with_capacity(left.len());
    let mut named = 0;
    for k in keys.iter() {
        let Some(at) = left.iter().position(|l| same(items, l, &k.expr)) else { break };
        put.push(left.remove(at));
        named += 1;
    }
    if named < keys.len() && !left.is_empty() {
        return changed; // (its first keys are others: the planner refuses it, or reads two spellings of one column)
    }
    keys.extend(left.iter().map(|e| OrderByExpr { expr: e.clone(), options: Default::default(), with_fill: None }));
    changed |= !left.is_empty();
    put.append(&mut left);
    if put != *on {
        *on = put;
        changed = true;
    }
    changed
}

/// Whether two keys over `items` are one: a place is its item's expression, and so is an item's own name.
fn same(items: &[SelectItem], a: &Expr, b: &Expr) -> bool {
    let read = |e: &Expr| -> Expr {
        let e = bare(e);
        let named = |n: &Ident| items.iter().find_map(|i| match i {
            SelectItem::ExprWithAlias { expr, alias } if alias.value == n.value => Some(expr),
            _ => None,
        });
        let of_item = match e {
            Expr::Identifier(n) => named(n),
            _ => place(e).and_then(|at| item(items, at)).and_then(|i| match i {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                _ => None,
            }),
        };
        bare(of_item.unwrap_or(e)).clone()
    };
    a == b || read(a) == read(b)
}

/// `e` without the parentheses around it.
fn bare(e: &Expr) -> &Expr {
    match e {
        Expr::Nested(e) => bare(e),
        e => e,
    }
}

/// Whether `e` is `count(*)`.
fn counts(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if crate::text::object(&f.name) == "count" && matches!(&f.args, FunctionArguments::List(l) if matches!(l.args[..], [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])))
}

/// Whether an item is one column: no `*`, no DuckDB's COLUMNS(…).
fn one(i: &SelectItem) -> bool {
    match i {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => !holds(e, &|f| crate::text::object(&f.name) == "columns"),
        _ => false,
    }
}

/// The item at `at`, where each before it is one column.
fn item(items: &[SelectItem], at: usize) -> Option<&SelectItem> {
    items.get(..=at).filter(|items| items.iter().all(one))?.last()
}

/// The item a position names, counted from 0.
pub(crate) fn place(e: &Expr) -> Option<usize> {
    let Expr::Value(v) = e else { return None };
    let Value::Number(n, _) = &v.value else { return None };
    n.parse::<usize>().ok()?.checked_sub(1)
}

/// The digits of a signed whole number, `-n` (as its unary minus, or written as one number), without the sign.
fn negative(e: &Expr) -> Option<&str> {
    let whole = |d: &str| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit());
    match e {
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => match &**expr {
            Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) if whole(n.as_str()) => Some(n.as_str()),
            _ => None,
        },
        Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) => n.strip_prefix('-').filter(|d| whole(*d)),
        _ => None,
    }
}

/// Whether `f` is an aggregate's call over the rows of a group, not over a window.
fn aggregate(f: &Function) -> bool {
    let name = crate::text::object(&f.name);
    f.over.is_none() && (name == "grouping" || crate::measure_views::is_aggregate(&name))
}

/// Whether `e` holds a call `is` says yes to, outside its subqueries.
pub(crate) fn holds(e: &Expr, is: &dyn Fn(&Function) -> bool) -> bool {
    struct Calls<'a>(&'a dyn Fn(&Function) -> bool, usize);
    impl Visitor for Calls<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.1 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.1 -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            match e {
                Expr::Function(f) if self.1 == 0 && (self.0)(f) => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    crate::walk::visit(e, &mut Calls(is, 0)).is_break()
}

fn placed(s: &mut Statement) -> Result<bool> {
    let mut p = Placed(false);
    match crate::walk::visit_mut(s, &mut p) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(p.0),
    }
}

/// `s` with each form written out, an item of a SELECT list with no name keeping the one it was written with; whether any was.
fn rewrite(s: &mut Statement) -> Result<bool> {
    let mut failed = None;
    let changed = crate::text::names_kept(s, |s| {
        written(s).unwrap_or_else(|e| {
            failed = Some(e);
            false
        })
    });
    failed.map_or(Ok(changed), Err)
}

fn written(s: &mut Statement) -> Result<bool> {
    let mut changed = crate::row_values::rewrite(s)?;
    // (before `array_query`: its `ARRAY(SELECT generate_series(…))` is then a query of rows, which it reads as one)
    changed |= crate::series_rows::rewrite(s)?;
    changed |= crate::array_query::rewrite(s, &crate::pg_functions::apart)?;
    Ok(placed(s)? | changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_look_finds_each_form() {
        for sql in [
            "SELECT (1, 2) = (1, NULL)",
            "SELECT * FROM t WHERE (lower(trim(a)), b) <= (f(g(h(1))), 2)",
            "SELECT * FROM t WHERE (a, b)\n  IN\n((1, 2), (3, 4))",
            "SELECT * FROM t WHERE (a, b) not in (select x, y from u)",
            "SELECT * FROM t WHERE (a, b) IS NOT DISTINCT FROM (1, 2)",
            "SELECT * FROM t WHERE (a, b) NOT BETWEEN (1, 2) AND (3, 4)",
            "SELECT * FROM t WHERE (a, f(g(h(b)))) IS NOT NULL",
            "SELECT ROW(a) IS NULL FROM t",
            "SELECT ARRAY(SELECT x FROM t)",
            "SELECT array ( (SELECT 1) UNION SELECT 2)",
            "SELECT g, round(avg(x), 2) FROM t GROUP BY g ORDER BY g, 2 DESC LIMIT 3",
            "SELECT every (x > 1) FROM t",
            "SELECT x::character varying (3), CAST(y AS CHAR(2)) FROM t",
            "SELECT x::timestamp(0) FROM t",
            "SELECT CAST(x AS TIMESTAMPTZ (3)) FROM t",
            "SELECT x::TIMESTAMP_S FROM t",
            "SELECT string_agg(s, ',' ORDER BY 1) FROM t",
            "SELECT array_agg(s ORDER BY s, 2 DESC NULLS LAST, lower(u)) FROM t",
            "SELECT generate_series(1, 3) AS g",
            "SELECT DISTINCT ON (1) a, b FROM t",
            "SELECT distinct on(f(a, 3), 2) * FROM t",
        ] {
            assert!(wants(sql), "{sql}");
        }
        for sql in ["SELECT x::timestamp(6), y::timestamp, timestamp, timestamp_seconds(z) FROM t", "SELECT count(*) = 1 FROM t WHERE lower(a) = 'x' AND f(a, b) IS NULL", "SELECT ARRAY[1, 2], arrays(1)", "SELECT max(a) < 3 FROM t WHERE upper(a) IN ('A', 'B')", "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY n LIMIT 10"] {
            assert!(!wants(sql), "{sql}");
        }
    }

    #[test]
    fn an_unnamed_item_keeps_its_name() {
        let mut stmts = crate::parsed::generic("SELECT (1, 2) = (x, 3), ARRAY(SELECT y FROM u) AS l FROM t").expect("parses");
        assert!(rewrite(&mut stmts[0]).expect("rewritten"));
        assert_eq!(crate::text::sql(&stmts[0]), "SELECT (1 = x AND 2 = 3) AS \"(1, 2) = (x, 3)\", coalesce((SELECT \"array_agg\"(y) FROM u), make_array()) AS l FROM t");
    }

    #[test]
    fn a_join_that_says_no_condition_is_refused() {
        let read = |sql: &str| {
            let mut stmts = crate::parsed::generic(sql).expect("parses");
            rewrite(&mut stmts[0]).map_err(|e| (crate::codes::of(&e), e.to_string()))
        };
        for sql in ["SELECT * FROM a JOIN b", "SELECT * FROM a INNER JOIN b JOIN c ON b.x = c.x", "SELECT * FROM (a JOIN b) CROSS JOIN c", "SELECT * FROM a LEFT JOIN b", "DELETE FROM c USING a JOIN b WHERE c.x = a.x", "UPDATE c SET y = 1 FROM a JOIN b WHERE c.x = a.x", "SELECT x IN (SELECT 1 FROM a JOIN (SELECT 1) AS s) FROM c"] {
            let (code, words) = read(sql).unwrap_err();
            assert!(wants(sql) && code == "42601" && words.contains("CROSS JOIN"), "{sql}: {code} {words}");
        }
        let any = "SELECT * FROM a ANY INNER JOIN b ON x = y";
        assert!(wants(any) && read(any).unwrap_err().1.starts_with("ANY JOIN is ClickHouse's"));
        for sql in ["SELECT * FROM a JOIN b ON f(a.x, 1) = b.x JOIN c USING (x), d WHERE a.x > 1", "SELECT * FROM a LEFT JOIN b JOIN c ON b.x = c.x ON a.x = b.x", "SELECT * FROM a NATURAL JOIN b CROSS JOIN c"] {
            assert!(!wants(sql), "each join says its condition, so the front has nothing to read it for: {sql}");
        }
        for sql in ["SELECT * FROM a JOIN b ON true", "SELECT * FROM a JOIN b USING (x)", "SELECT * FROM a NATURAL JOIN b", "SELECT * FROM a CROSS JOIN b", "SELECT * FROM a JOIN unnest(a.l) AS u(x)", "SELECT * FROM a AS any JOIN b ON true"] {
            assert_eq!(read(sql), Ok(false), "{sql}");
        }
    }

    #[test]
    fn a_cast_cuts_its_text_to_its_length() {
        let read = |sql: &str| {
            let mut stmts = crate::parsed::generic(sql).expect("parses");
            rewrite(&mut stmts[0]).map(|changed| changed.then(|| crate::text::sql(&stmts[0])))
        };
        for (sql, want) in [
            ("SELECT t.X::varchar(3), CAST(1 + 2 AS CHAR(1)) FROM t", "SELECT left(t.X::VARCHAR, 3) AS \"x\", left(CAST(1 + 2 AS VARCHAR), 1) AS \"CAST(1 + 2 AS CHAR(1))\" FROM t"),
            ("SELECT x FROM t WHERE x = 'aébc'::character varying(2)", "SELECT x FROM t WHERE x = 'aé'::VARCHAR"),
            ("CREATE TABLE u AS SELECT TRY_CAST(a AS NVARCHAR(5)) AS a FROM t", "CREATE TABLE u AS SELECT left(TRY_CAST(a AS VARCHAR), 5) AS a FROM t"),
            ("SELECT x::varchar(3)[] FROM t", "SELECT pondra_items_cut(x::VARCHAR[], 3) AS \"x\" FROM t"),
            ("SELECT CAST(x AS CHAR(2)[][]) AS x FROM t", "SELECT pondra_items_cut(CAST(x AS VARCHAR[][]), 2) AS x FROM t"),
        ] {
            assert_eq!(read(sql).unwrap().as_deref(), Some(want), "{sql}");
        }
        for sql in ["SELECT x::varchar, y::char, z::varchar[] FROM t", "CREATE TABLE t (a VARCHAR(3), b CHAR(2))"] {
            assert_eq!(read(sql).unwrap(), None, "{sql}");
        }
        let refused = read("SELECT x::varchar(0) FROM t").unwrap_err();
        assert_eq!(crate::codes::of(&refused), "22023", "{refused}");
    }

    #[test]
    fn a_cast_to_a_timestamp_of_fewer_places_rounds_it() {
        let read = |sql: &str| {
            let mut stmts = crate::parsed::generic(sql).expect("parses");
            rewrite(&mut stmts[0]).expect("rewritten").then(|| crate::text::sql(&stmts[0]))
        };
        for (sql, want) in [
            ("SELECT t.x::timestamp(0) FROM t", "SELECT CAST(pondra_in_places(t.x::TIMESTAMP(6), 0) AS TIMESTAMP(0)) AS \"x\" FROM t"),
            ("SELECT x::timestamp(0)[] AS a, y::time(2)[] AS b FROM t", "SELECT pondra_in_places(x::TIMESTAMP(6)[], 0) AS a, pondra_in_places(y::TIME[], 2) AS b FROM t"),
            ("SELECT TRY_CAST(x AS TIMESTAMP(1)) AS a FROM t", "SELECT pondra_in_places(TRY_CAST(x AS TIMESTAMP(6)), 1) AS a FROM t"),
            ("SELECT y FROM t WHERE y = timestamp(3) '2024-01-01 10:11:12.0005'", "SELECT y FROM t WHERE y = CAST(pondra_in_places(TIMESTAMP(6) '2024-01-01 10:11:12.0005', 3) AS TIMESTAMP(3))"),
            ("SELECT x::timestamp(1)::timestamp(0) AS a FROM t", "SELECT CAST(pondra_in_places(pondra_in_places(x::TIMESTAMP(6), 1)::TIMESTAMP(6), 0) AS TIMESTAMP(0)) AS a FROM t"),
            ("SELECT x::timestamp(2)::timestamp(1) AS a FROM t", "SELECT pondra_in_places(pondra_in_places(x::TIMESTAMP(6), 2)::TIMESTAMP(6), 1) AS a FROM t"),
            ("SELECT x::timestamp_ms AS a, CAST(y AS TIMESTAMP_S) AS b FROM t", "SELECT CAST(pondra_in_places(x::TIMESTAMP(6), 3) AS TIMESTAMP(3)) AS a, CAST(pondra_in_places(CAST(y AS TIMESTAMP(6)), 0) AS TIMESTAMP(0)) AS b FROM t"),
            ("SELECT x::time(2) AS a, TIME(0) '10:11:12.5' AS b FROM t", "SELECT pondra_in_places(x::TIME, 2) AS a, pondra_in_places(TIME '10:11:12.5', 0) AS b FROM t"),
            ("SELECT CAST(x AS TIMESTAMP(2) WITH TIME ZONE) AS a FROM t", "SELECT pondra_in_places(CAST(x AS TIMESTAMP(6) WITH TIME ZONE), 2) AS a FROM t"),
        ] {
            assert_eq!(read(sql).as_deref(), Some(want), "{sql}");
            assert_eq!(read(want), None, "{sql}, written so already");
        }
        for sql in ["SELECT x::timestamp, y::timestamp(6), z::timestamp(9) FROM t", "CREATE TABLE t (a TIMESTAMP(0))"] {
            assert_eq!(read(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_number_in_an_aggregates_order_is_no_position() {
        let mut stmts = crate::parsed::generic("SELECT string_agg(s, ',' ORDER BY 1) AS a, array_agg(s ORDER BY s DESC, 2) AS b, every(x > 1) AS c FROM t ORDER BY 1").expect("parses");
        assert!(rewrite(&mut stmts[0]).expect("rewritten"));
        assert_eq!(crate::text::sql(&stmts[0]), "SELECT string_agg(s, ',') AS a, array_agg(s ORDER BY s DESC) AS b, bool_and(x > 1) AS c FROM t ORDER BY 1");
    }

    #[test]
    fn a_position_reads_an_expression_around_an_aggregate() {
        let read = |sql: &str| {
            let mut stmts = crate::parsed::generic(sql).expect("parses");
            rewrite(&mut stmts[0]).expect("rewritten").then(|| crate::text::sql(&stmts[0]))
        };
        for (sql, want) in [
            ("SELECT g, sum(x) + 1 FROM t GROUP BY g ORDER BY 2 DESC, 1", "SELECT g, sum(x) + 1 AS \"sum(x) + 1\" FROM t GROUP BY g ORDER BY 2 DESC, 1"),
            ("SELECT upper(g), count(*) FROM t GROUP BY g ORDER BY 1", "SELECT upper(g) AS \"upper(g)\", count(*) FROM t GROUP BY g ORDER BY 1"),
            ("SELECT sum(x) + 1 FROM t ORDER BY 1", "SELECT sum(x) + 1 AS \"sum(x) + 1\" FROM t ORDER BY 1"),
            ("SELECT rank() OVER (ORDER BY g) FROM t GROUP BY g ORDER BY 1", "SELECT rank() OVER (ORDER BY g) AS \"rank() OVER (ORDER BY g)\" FROM t GROUP BY g ORDER BY 1"),
            ("SELECT DISTINCT ON (1) upper(g) AS u, x FROM t ORDER BY 1, 2", "SELECT DISTINCT ON (upper(g)) upper(g) AS u, x FROM t ORDER BY 1, 2"),
            ("SELECT DISTINCT ON (1) upper(g), x FROM t ORDER BY 1, 2", "SELECT DISTINCT ON (upper(g)) upper(g), x FROM t ORDER BY upper(g), 2"),
            // (its keys in any order, once each, and those the ORDER BY doesn't name after it)
            ("SELECT DISTINCT ON (upper(g), x) y FROM t ORDER BY x DESC, upper(g), y", "SELECT DISTINCT ON (x, upper(g)) y FROM t ORDER BY x DESC, upper(g), y"),
            ("SELECT DISTINCT ON (1, x) * FROM t ORDER BY x, 1", "SELECT DISTINCT ON (x, 1) * FROM t ORDER BY x, 1"),
            ("SELECT DISTINCT ON (x, x) x, y FROM t ORDER BY x, y", "SELECT DISTINCT ON (x) x, y FROM t ORDER BY x, y"),
            ("SELECT DISTINCT ON (x, y) x AS a, y FROM t ORDER BY y DESC", "SELECT DISTINCT ON (y, x) x AS a, y FROM t ORDER BY y DESC, x"),
            ("SELECT DISTINCT ON (2) g, count(*) FROM t GROUP BY g ORDER BY 2 DESC", "SELECT DISTINCT ON (count(1)) g, count(*) FROM t GROUP BY g ORDER BY count(1) DESC"),
        ] {
            assert_eq!(read(sql).as_deref(), Some(want), "{sql}");
        }
        for sql in [
            "SELECT g, sum(x) FROM t GROUP BY g ORDER BY 2",
            "SELECT g, sum(x) + 1 AS s FROM t GROUP BY g ORDER BY 2",
            "SELECT *, sum(x) + 1 FROM t GROUP BY ALL ORDER BY 2",
            "SELECT upper(g) || 'x', sum(x) FROM t GROUP BY upper(g) || 'x' ORDER BY 1",
            "SELECT upper(g), sum(x) FROM t GROUP BY 1 ORDER BY 1",
            "SELECT upper(g), sum(x) FROM t GROUP BY ALL ORDER BY 1",
            "SELECT upper(g), (SELECT max(x) FROM t) FROM t ORDER BY 1, 2",
            "SELECT DISTINCT ON (g) g, x FROM t ORDER BY g, x",
            "SELECT DISTINCT ON (g) g, x FROM t ORDER BY x",
            "SELECT DISTINCT ON (g, x) g, x FROM t ORDER BY g, y, x",
            "SELECT DISTINCT ON (g) g, x FROM t",
        ] {
            assert_eq!(read(sql), None, "{sql}");
        }
    }
}
