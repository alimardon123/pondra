//! The trace of a statement: which of its columns and parameters are uuids, json or jsonb, traced in the statement as written
//! back to a uuid, json or jsonb column of a table or view it reads, a cast to one, or a function that makes one; and the
//! rewrites that need the same trace (`rewrite`: a string read as a uuid or as jsonb, a JSON maker's arguments, a `||` of
//! jsonb). The Postgres port marks what the trace finds (`pg_types.rs`). The trace is the core's, built by every form: a host
//! (`front::Host`) answers each name it meets, so a node and a page trace a statement alike. A trace that can't tell marks nothing.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{self, Expr, ObjectName, Query, Select, SelectItem, SetExpr, SetQuantifier, Statement, TableFactor, TableWithJoins, Value, WildcardAdditionalOptions};

use crate::codes::coded;
use crate::front::{Host, Relation};
use crate::text::{at, ident, names_kept, object};
use crate::type_names::ENUM_MARK as ENUM; // (what a field's mark says before an enum type's name: `Ty::mark`)
use crate::using::{whose, Whose};

// The JSON makers: the functions that make JSON from values (`pg_json_make.rs`). A statement that calls one has its
// arguments changed where SQL comes in (`rewritten`): a JSON argument is marked as its type prints it, a whole row is
// made of its columns, and an aggregate is `pondra_json_agg` over `array_agg`. `makes_json` is the check that lets
// a statement without one pass.
/// The functions that make JSON: the Postgres port traces their arguments, so a JSON or
/// whole-row argument is written as JSON.
pub(crate) const JSON_MAKERS: &[&str] = &["to_json", "to_jsonb", "row_to_json", "json_build_object", "jsonb_build_object", "json_build_array",
    "jsonb_build_array", "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg"];

/// Whether `sql` calls a JSON maker (`JSON_MAKERS`), as a name followed by `(`. Only a statement with one has its arguments traced.
pub(crate) fn makes_json(sql: &str) -> bool { crate::text::calls_any(sql, |name| JSON_MAKERS.contains(&name)) }

/// What a maker's argument is, for the JSON it writes. A whole row is `Row`, a JSON value `Json` (wrapped as its type prints
/// it), anything else `Value`. An aggregate's elements are written by it: `json` and `row` elements are JSON text already.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Json,
    Row,
    Value,
}

impl Kind {
    /// The kind's name as `pondra_json_agg` reads it.
    fn name(self) -> &'static str {
        match self {
            Kind::Json => "json",
            Kind::Row => "row",
            Kind::Value => "value",
        }
    }
}

/// A relation an argument names as a whole row: the name its columns are qualified by, its columns, and whether an
/// outer join pads it with NULLs (`Rel::padded`).
struct Whole {
    name: String,
    cols: Cols,
    padded: bool,
}

/// The first character of an item's name when the item has no name of its own (an expression, which Postgres names by
/// its function or gives `?column?`). No identifier holds a NUL, so a lookup never finds such a name; the text follows it.
pub(crate) const UNNAMED: char = '\0';

/// A Postgres type the lake holds as text, which the port names: the `sql_types` a table keeps ("uuid", "json", "jsonb",
/// "varchar(n)"), and a named enum type a column is of. A column of one is sent as that type, so drivers hand its values
/// over as theirs.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Ty {
    Uuid,
    Json,
    Jsonb,
    /// A `varchar(n)` column of the lake's own table: every write keeps its values to `n` characters (`rules::typed`), so
    /// the port sends its length (`pg::field_type`). An expression of it keeps it only where Postgres's keeps the length
    /// (`same`: no literal taken).
    Varchar(u32),
    /// A column of a named enum type (`CREATE TYPE … AS ENUM`), by the type's name as the lake keeps it (`schema.name`, or
    /// `name` in public): sent as the type's oid (`pg_catalog::enum_oid`), as `pg_type` lists it.
    Enum(std::sync::Arc<str>),
}


impl Ty {
    /// The type a `sql_types` entry names, if the port names it.
    #[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a stored type's name: only a node keeps them)
    pub fn of(sql_type: &str) -> Option<Ty> {
        if let Some(n) = crate::rules::typed::length(sql_type) {
            return u32::try_from(n).ok().map(Ty::Varchar);
        }
        let t = crate::column_types::named(sql_type)?; // (the column type's entry: `pg_column_types`)
        [Ty::Uuid, Ty::Json, Ty::Jsonb].into_iter().find(|ty| ty.mark() == t.name)
    }

    /// The type a field's mark says (`mark`, `pg_types::marked`), if the port names it.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (an answer's marks: only the Postgres port reads them back)
    pub fn marked(mark: &str) -> Option<Ty> {
        match mark.strip_prefix(ENUM) {
            Some(name) => Some(Ty::Enum(name.into())),
            None => Ty::of(mark),
        }
    }

    /// Its name as `sql_types` and the field mark keep it: an enum's as `ENUM` and its type's name.
    pub fn mark(&self) -> std::borrow::Cow<'static, str> {
        match self {
            Ty::Uuid => "uuid".into(),
            Ty::Json => "json".into(),
            Ty::Jsonb => "jsonb".into(),
            Ty::Varchar(n) => format!("varchar({n})").into(),
            Ty::Enum(name) => format!("{ENUM}{name}").into(),
        }
    }

    /// Whether a table made from a query keeps it as its column's type (`write::query_types`): a uuid, json or jsonb. A
    /// varchar(n) or an enum the query takes is not kept: that column is text, as before.
    #[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a table's types: only a node keeps them)
    pub fn kept(&self) -> bool { matches!(self, Ty::Uuid | Ty::Json | Ty::Jsonb) }

    /// Its name as Postgres's `pg_typeof` says it (a regtype's text: no length).
    pub fn name(&self) -> String {
        match self {
            Ty::Varchar(_) => "character varying".into(),
            Ty::Enum(name) => name.to_string(),
            t => t.mark().into_owned(),
        }
    }
}

/// Which column of which table: the table's oid and the column's number in it, as Postgres's catalog lists them.
pub(crate) type Place = (u32, i16);

/// A relation's columns: each one's name in SQL, its type when the port names it, and which table's column it is, where the
/// relations are given theirs (`pg_types::placed`).
pub(crate) type Cols = Vec<(String, Option<Ty>, Option<Place>)>;

/// The columns of the tables and views a statement names, by name as written (None: not a table or
/// view here, so its columns are unknown).
pub(crate) type Known = HashMap<String, Option<Cols>>;

/// What Postgres reads by a uuid's type, read so where SQL comes in, at every door (the front calls it in every form:
/// `pg_casts::rewrite`): a string compared with a uuid, or written into a uuid column (`VALUES`, `SET`), is a
/// uuid (`id = 'A0EE…'` finds `a0ee…`, as the column holds it, and `SET id = 'A0EE…'` writes it so), and
/// `pg_typeof(x)` of one is 'uuid' (the planner sees text). A string compared with a jsonb column is read as
/// jsonb's text (`doc = '{ "b" : 1, "a" : 2 }'` finds `{"a": 2, "b": 1}`, and `doc = '1e2'` finds 100), and one that
/// isn't JSON is refused 22P02. A placeholder compared so is read the same way while its own value
/// would be read were it written there (`pg_casts::own_value_reads`): it is wrapped where it stands, `id =
/// pondra_uuid(CAST($1 AS TEXT))`, `doc = pondra_jsonb(CAST($1 AS TEXT))`, so a value a request sends typed
/// (`engine::bound`) is read as the same string written in its place would be. Only for a statement with such a string or
/// placeholder, a `pg_typeof`, a JSON maker or a `||`: a string compared by equality (`=`, `<>`, `IS [NOT] DISTINCT FROM`,
/// `IN`, a CASE's WHEN) counts as one, and a placeholder compared by those or by an order (`<`, `>=`). A string written
/// into a column is held as its column says (`rules::shape`). Whether it changed anything.
pub async fn rewrite<H: Host + ?Sized>(host: &H, stmt: &mut Statement) -> anyhow::Result<bool> {
    let asks = |e: &Expr| matches!(e, Expr::Function(f) if object(&f.name) == "pg_typeof");
    let spelled = |e: &Expr| string(e).is_some_and(|s| !crate::text::is_uuid(s) && crate::pg_casts::uuid_spelled(s).is_some());
    // (a string or a placeholder compared by equality, `doc = '…'`, `'…' <> doc`, `doc IN ('…', $1)`, `CASE doc WHEN $1`, and a
    // placeholder compared by an order, `id < $1`: each is read as the column it is compared with reads it, `comparison`)
    use ast::BinaryOperator as Op;
    // (a placeholder only while a value sent with the statement would be read were it written there: `pg_casts::placed_read`)
    let placed = crate::pg_casts::placed_read();
    let read = |e: &Expr| string(e).is_some() || (placed && placeholder(e));
    let compares = |e: &Expr| match e {
        Expr::BinaryOp { left, op: Op::Eq | Op::NotEq, right } | Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => read(left) || read(right),
        Expr::BinaryOp { left, op: Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, right } => placed && (placeholder(left) || placeholder(right)),
        Expr::InList { list, .. } => list.iter().any(read),
        Expr::Case { operand: Some(_), conditions, .. } => conditions.iter().any(|w| read(&w.condition)),
        _ => false,
    };
    let maker = |e: &Expr| matches!(e, Expr::Function(f) if JSON_MAKERS.contains(&object(&f.name).as_str()));
    let is_concat = |e: &Expr| matches!(e, Expr::BinaryOp { op: ast::BinaryOperator::StringConcat, .. });
    // (a `||` is read as jsonb's when JSON is in its text, or when a relation it names has a json or jsonb column: plain
    // text concatenation over other columns reads nothing more than the names it has)
    let (mut trigger, mut concatenates, mut json) = (false, false, false);
    let _ = crate::walk::visit_expressions(stmt, |e| {
        trigger |= asks(e) || spelled(e) || compares(e) || maker(e);
        concatenates |= is_concat(e);
        json |= visibly_json(e);
        ControlFlow::<()>::Continue(())
    });
    if !trigger && !concatenates {
        return Ok(false); // (nearly every statement)
    }
    let known = known(host, stmt).await;
    let has_json = known.values().flatten().flatten().any(|(_, t, _)| matches!(t, Some(Ty::Json | Ty::Jsonb)));
    if !trigger && !json && !has_json {
        return Ok(false);
    }
    rewritten(&known, stmt)
}

/// `rewrite`'s work, over the relations `known` describes. What it changes is found by its place in the
/// statement (`at`), never by its text: `name = 'A0EE…'` beside `id = 'A0EE…'` stays as written. A refusal (a whole
/// row that can't be made, DISTINCT over json) is found before anything changes.
fn rewritten(known: &Known, stmt: &mut Statement) -> anyhow::Result<bool> {
    let t = Trace::new(known);
    t.statement(stmt);
    if let Some(refusal) = t.refused.into_inner() {
        return Err(refusal);
    }
    // (read before anything changes, so a string that isn't JSON is refused with the statement as it was)
    let jsonb = jsonb_texts(stmt, &t.jsonb_strings.into_inner())?;
    let (asked, compared) = (t.typeof_.into_inner(), t.strings.into_inner());
    let (wraps, rows, aggregates, concats) = (t.wraps.into_inner(), t.rows.into_inner(), t.aggregates.into_inner(), t.concats.into_inner());
    let placed = t.placeholders.into_inner();
    if asked.is_empty() && compared.is_empty() && jsonb.is_empty() && placed.is_empty() && wraps.is_empty() && rows.is_empty() && aggregates.is_empty() && concats.is_empty() {
        return Ok(false);
    }
    // (`pg_typeof(id)` becomes 'uuid', whose own name would be `Utf8("uuid")`: `names_kept` names it as written)
    Ok(names_kept(stmt, |stmt| {
        let mut changed = false;
        let _ = crate::walk::visit_expressions_mut(stmt, |e| {
            let place = at(e);
            let to = match asked.iter().find(|(p, _)| *p == place) {
                Some((_, ty)) => Some(ty.name()),
                None if compared.contains(&place) => string(e).and_then(crate::pg_casts::uuid_spelled),
                None => jsonb.iter().find(|(p, _)| *p == place).map(|(_, text)| text.clone()),
            };
            if let Some(to) = to.filter(|to| string(e) != Some(to.as_str())) {
                *e = Expr::value(Value::SingleQuotedString(to));
                changed = true;
            }
            if let Some((_, ty)) = placed.iter().find(|(p, _)| *p == place) {
                *e = read_as(std::mem::replace(e, Expr::value(Value::Null)), ty);
                changed = true;
            }
            changed |= change_makers(e, place, &wraps, &rows, &aggregates, &concats);
            ControlFlow::<()>::Continue(())
        });
        changed
    }))
}

/// The jsonb text each string noted at `places` reads as (`pg_json_make::jsonb_text`), by place: what Postgres reads
/// `j = '…'` as. A string that isn't JSON is refused (22P02, or 54001 past the depth limit), as Postgres refuses it.
fn jsonb_texts(stmt: &Statement, places: &[usize]) -> anyhow::Result<Vec<(usize, String)>> {
    if places.is_empty() {
        return Ok(vec![]);
    }
    let mut texts = vec![];
    let _ = crate::walk::visit_expressions(stmt, |e| {
        if let Some(s) = string(e).filter(|_| places.contains(&at(e))) {
            texts.push((at(e), crate::pg_json_make::jsonb_text(s).map_err(anyhow::Error::from)));
        }
        ControlFlow::<()>::Continue(())
    });
    texts.into_iter().map(|(place, text)| text.map(|text| (place, text))).collect()
}

/// Changes the expression at `place` as the JSON makers' notes say (`Trace::maker`) and as `||`'s note says (`Trace::concat`).
/// A node's children are changed before the node (`visit_expressions_mut`), so an aggregate's arguments are already: the
/// aggregate is rebuilt, then, at the same place, wrapped if it is a JSON argument of a maker. A whole row is replaced by
/// `pondra_row`. Whether it changed.
fn change_makers(e: &mut Expr, place: usize, wraps: &[(usize, Ty)], rows: &[(usize, Whole)], aggregates: &[(usize, Kind)], concats: &[usize]) -> bool {
    let mut changed = false;
    if concats.contains(&place) {
        // (a `||` that is jsonb's becomes `jsonb_concat` of its two sides: it parses each as text, as Postgres reads them)
        if let Expr::BinaryOp { left, right, .. } = e {
            let parts = vec![std::mem::replace(&mut **left, Expr::value(Value::Null)), std::mem::replace(&mut **right, Expr::value(Value::Null))];
            *e = call("jsonb_concat", parts);
            changed = true;
        }
    }
    if let Some((_, kind)) = aggregates.iter().find(|(p, _)| *p == place) {
        *e = aggregate_expr(std::mem::replace(e, Expr::value(Value::Null)), *kind);
        changed = true;
    }
    if let Some((_, whole)) = rows.iter().find(|(p, _)| *p == place) {
        *e = row_expr(whole);
        changed = true;
    }
    if let Some((_, ty)) = wraps.iter().find(|(p, _)| *p == place) {
        *e = wrap_json(std::mem::replace(e, Expr::value(Value::Null)), Some(ty.clone()));
        changed = true;
    }
    changed
}

/// `pondra_row('a', "t"."a", 'b', "t"."b", …)`: a whole row's columns in order, each JSON one as its type prints it.
/// A row an outer join padded is NULL, as Postgres reads it: `pondra_as_json(CASE WHEN "t"."a" IS NULL AND … THEN NULL ELSE pondra_row(…) END)`.
/// A row an equi-join matched on one of its columns has that column non-null, so only a matched row whose every column is
/// NULL (`ON true`, or a condition on none of its columns) reads NULL where Postgres writes an object of NULLs.
fn row_expr(w: &Whole) -> Expr {
    let args = w.cols.iter().flat_map(|(col, ty, _)| [lit(col), wrap_json(column_of(&w.name, col), ty.clone())]);
    let row = call("pondra_row", args.collect());
    let all_null = w.cols.iter().map(|(col, ..)| Expr::IsNull(Box::new(column_of(&w.name, col)))).reduce(|a, b| Expr::BinaryOp { left: Box::new(a), op: ast::BinaryOperator::And, right: Box::new(b) });
    match all_null {
        // A CASE makes a field of its own, without the JSON mark the row's text carries, and a function given unmarked text
        // quotes it (`row_to_json` would answer a string). `pondra_as_json` passes the text through and marks it again.
        Some(condition) if w.padded => call(
            "pondra_as_json",
            vec![Expr::Case {
                case_token: ast::helpers::attached_token::AttachedToken::empty(),
                end_token: ast::helpers::attached_token::AttachedToken::empty(),
                operand: None,
                conditions: vec![ast::CaseWhen { condition, result: Expr::value(Value::Null) }],
                else_result: Some(Box::new(row)),
            }],
        ),
        _ => row,
    }
}

/// `"name"."col"`: a column of a relation, qualified as the statement names it.
fn column_of(name: &str, col: &str) -> Expr { Expr::CompoundIdentifier(vec![quoted(name), quoted(col)]) }

/// `json_agg(x …)` as `pondra_json_agg(array_agg(x …), 'kind')`, and `json_object_agg(k, v …)` as
/// `pondra_json_object_agg(array_agg(named_struct('k', k, 'v', v) …), 'kind')`; `jsonb` forms alike. The call's own clauses
/// (DISTINCT, ORDER BY, FILTER, OVER, IGNORE NULLS) move onto `array_agg`, which holds the elements.
fn aggregate_expr(e: Expr, kind: Kind) -> Expr {
    let Expr::Function(mut inner) = e else { return e };
    let name = object(&inner.name);
    let object = name.ends_with("object_agg");
    let outer = format!("pondra_{}{}", if name.starts_with("jsonb") { "jsonb" } else { "json" }, if object { "_object_agg" } else { "_agg" });
    if let (ast::FunctionArguments::List(list), true) = (&mut inner.args, object) {
        if let [k, v] = list.args.as_slice() {  // (`Trace::aggregate` asks for a key and a value only)
            let pair = call("named_struct", vec![lit("k"), arg_expr(k), lit("v"), arg_expr(v)]);
            list.args = vec![unnamed(pair)];
        }
    }
    inner.name = ObjectName::from(vec![ast::Ident::new("array_agg")]);
    call(&outer, vec![Expr::Function(inner), lit(kind.name())])
}

/// A function argument that is an unnamed expression, as the expression (`aggregate_expr` reads only those).
fn arg_expr(a: &ast::FunctionArg) -> Expr {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => e.clone(),
        _ => Expr::value(Value::Null),
    }
}

/// `e` as a JSON argument of a maker, wrapped in `pondra_as_json` or `pondra_as_jsonb` as its type prints it
/// (`pg_json_make.rs`): a json column's text is quoted otherwise, and a jsonb one's keys are sorted. Any other `e` as it is.
fn wrap_json(e: Expr, ty: Option<Ty>) -> Expr {
    match ty {
        Some(Ty::Json) => call("pondra_as_json", vec![e]),
        Some(Ty::Jsonb) => call("pondra_as_jsonb", vec![e]),
        _ => e,
    }
}

/// A call of `name` on `args`, as SQL writes it.
fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(ast::Function {
        name: ObjectName::from(vec![ast::Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList { duplicate_treatment: None, args: args.into_iter().map(unnamed).collect(), clauses: vec![] }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn unnamed(e: Expr) -> ast::FunctionArg { ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) }

fn lit(s: &str) -> Expr { Expr::value(Value::SingleQuotedString(s.to_string())) }

fn quoted(s: &str) -> ast::Ident { ast::Ident::with_quote('"', s) }

/// `sql` parsed as one statement, read as SQL comes in: Postgres's JSON operators first (`doc ? 'a'`, `doc ?& …`,
/// `doc @> …`), which the generic dialect can't parse, so every column traced here (Describe, the answer's names,
/// stored views) is the one the statement runs with (`grouping::text`, borrowed when it has no such operator); then as
/// the front reads it (`parsed::read`), so a form the fallback dialect's hooks read (a list comprehension, a lambda) is
/// a statement here too, and RETURNING and a WITH that writes are found in it (11-09 audit L11).
pub(crate) fn one(sql: &str) -> Option<Statement> {
    let mut parsed = crate::parsed::read(&crate::grouping::text(sql)).ok()?;
    (parsed.len() == 1).then(|| parsed.pop()).flatten()
}

/// The columns of every table and view `stmt` names, as `host` answers them (`look_up`).
pub(crate) async fn known<H: Host + ?Sized>(host: &H, stmt: &Statement) -> Known {
    let mut found = Known::new();
    look_up(host, stmt, &mut found, 0).await;
    found
}

/// The names of a relation's columns, as `host` answers them or its view's query traces; "" for one that has none. None: not known.
pub(crate) async fn columns<H: Host + ?Sized>(host: &H, name: &str) -> Option<Vec<String>> {
    let cols = traced(host, name, &mut Known::new(), 0).await?;
    Some(cols.into_iter().map(|(c, ..)| if c.starts_with(UNNAMED) { String::new() } else { c }).collect())
}

/// The columns of each table and view `stmt` names that `known` lacks. A view's are its query's,
/// traced the same way, four views deep at most; anything else (a CTE, a table function, a file) is
/// unknown. Boxed, because a view's query is looked up here again.
fn look_up<'a, H: Host + ?Sized>(host: &'a H, stmt: &'a Statement, known: &'a mut Known, depth: usize) -> futures::future::BoxFuture<'a, ()> {
    Box::pin(async move {
        let mut names = vec![];
        let _ = crate::walk::visit_relations(stmt, |n| {
            names.push(object(n));
            ControlFlow::<()>::Continue(())
        });
        for name in names {
            if !known.contains_key(&name) {
                known.insert(name.clone(), None); // (a view that names itself ends here)
                let cols = traced(host, &name, known, depth).await;
                known.insert(name, cols);
            }
        }
    })
}

/// The types of the columns of `into` that a row's values go to: those `columns` names, else all.
fn kept_as(into: &Rel, columns: &[ObjectName]) -> Vec<Option<Ty>> {
    match (&into.cols, columns.is_empty()) {
        (None, _) => vec![],
        (Some(cols), true) => cols.iter().map(|(_, t, _)| t.clone()).collect(),
        (Some(cols), false) => columns.iter().map(|c| cols.iter().find(|(n, ..)| *n == last(c)).and_then(|(_, t, _)| t.clone())).collect(),
    }
}

/// One name `look_up` meets, as its columns: a relation's as `host` answers them, a stored view's as its query traces
/// (`Trace::statement`). Another lake's view names its own lake's tables, so it is traced over those alone.
async fn traced<H: Host + ?Sized>(host: &H, name: &str, known: &mut Known, depth: usize) -> Option<Cols> {
    match host.relation(name).await? {
        Relation::Columns(cols) => Some(cols),
        Relation::View { sql, lake } => {
            if depth >= 4 {
                return None;
            }
            let stmt = one(&sql)?;
            let mut cols = match lake {
                Some(other) => {
                    let mut theirs = Known::new();
                    look_up(&*other, &stmt, &mut theirs, depth + 1).await;
                    Trace::new(&theirs).statement(&stmt)
                }
                None => {
                    look_up(host, &stmt, known, depth + 1).await;
                    Trace::new(known).statement(&stmt)
                }
            };
            for (c, ..) in cols.iter_mut().flatten() {
                if let Some(measure) = c.strip_prefix(crate::measure_views::MARK) {
                    *c = measure.to_string(); // (a view with measures shows each under its own name)
                }
            }
            cols
        }
    }
}

/// The lower-case names of the columns of the relations `stmt` names, for `pg_json_sets::sets`. None when a relation's
/// columns aren't known here (a CTE, a file, a table function), or when a FROM item names no relation at all (a CTE, or a
/// call of another kind): either may have a column of any name. A call of `pg_json_sets`' in a FROM is a call, not a relation, and is
/// left out. A derived table's own columns are handled where it is in scope, by `pg_json_sets`' scopes.
pub(crate) async fn columns_named<H: Host + ?Sized>(host: &H, stmt: &Statement) -> Option<HashSet<String>> {
    if !names_its_columns(stmt) {
        return None;
    }
    let known = known(host, stmt).await;
    let mut names = HashSet::new();
    for (name, cols) in &known {
        if crate::pg_json_sets::is_set_name(name) {
            continue;
        }
        names.extend(cols.as_ref()?.iter().map(|(column, ..)| column.to_lowercase()));
    }
    Some(names)
}

/// Whether every FROM item of `stmt` is a table, a view, a derived table or a call (`TableFactor::Table`, or a LATERAL
/// JSON call), and no query has a WITH: a CTE or a function of another kind hides columns that `look_up` can't see. A
/// derived table's own columns are handled where it is in scope, by `pg_json_sets`' scopes.
fn names_its_columns(stmt: &Statement) -> bool {
    struct Named;
    impl ast::Visitor for Named {
        type Break = ();

        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            if q.with.is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            // (LATERAL makes a call a `Function` factor, so a JSON call written CROSS JOIN LATERAL is one too)
            let json_call = matches!(factor, TableFactor::Function { name, .. } if crate::pg_json_sets::is_set_name(&name.to_string()));
            if json_call || matches!(factor, TableFactor::Table { .. } | TableFactor::Derived { .. }) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
    }
    crate::walk::visit(stmt, &mut Named).is_continue()
}

/// One relation of a FROM: the names its columns may be qualified by, its columns, whether an outer join pads it
/// with NULLs (`padding`), and which of its columns a join by names made one with another's (`share`): those are its own only
/// by its name.
struct Rel {
    names: Vec<String>,
    cols: Option<Cols>,
    padded: bool,
    shared: Vec<String>,
    /// Whether it is the side a SEMI or ANTI join only looks in: its ON reads its columns, and `*` has none of them.
    hidden: bool,
}

impl Rel {
    /// What `*` shows of it, in order.
    fn shown(&self) -> Option<impl Iterator<Item = &(String, Option<Ty>, Option<Place>)>> {
        let cols: &[_] = if self.hidden { &[] } else { self.cols.as_ref()? };
        Some(cols.iter().filter(move |(c, ..)| !self.shared.contains(c)))
    }
}

/// Which relations a join pads with NULLs, as Postgres's outer joins do: the joined relation (LEFT), every relation before
/// it in the same FROM (RIGHT), or both (FULL). Returns (the joined relation, the ones before it). Inner, cross, semi and
/// anti joins pad nothing.
fn padding(op: &ast::JoinOperator) -> (bool, bool) {
    match op {
        ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_) => (true, false),
        ast::JoinOperator::Right(_) | ast::JoinOperator::RightOuter(_) => (false, true),
        ast::JoinOperator::FullOuter(_) => (true, true),
        _ => (false, false),
    }
}

/// A statement's walk, over the relations `known` describes.
pub(crate) struct Trace<'a> {
    known: &'a Known,
    /// The CTEs in scope, innermost last.
    ctes: RefCell<Vec<(String, Option<Cols>)>>,
    /// The parameters found to be uuids, by number less one.
    pub(crate) params: RefCell<Vec<usize>>,
    /// The parameters compared with a jsonb column as its strings are (`jsonb_string`), by number less one: each is declared
    /// jsonb, so its value is read as jsonb's text where it is bound (`pg_values`), as such a string is read here.
    pub(crate) jsonb_params: RefCell<Vec<usize>>,
    /// The parameters written into a json or jsonb column, or a side of a jsonb's `@>`, `<@` or `||`, by number less one, with
    /// that type: what a Describe says of them (`pg_types::params`). The write, or the operator, reads their text itself.
    pub(crate) json_params: RefCell<Vec<(usize, Ty)>>,
    /// The calls `pg_typeof(x)` whose `x` is a uuid, json or jsonb, by place (`at`), with that type.
    typeof_: RefCell<Vec<(usize, Ty)>>,
    /// The string literals read as uuids (compared with one, or written into one), by place.
    strings: RefCell<Vec<usize>>,
    /// The string literals compared with a jsonb column (`=`, `<>`, `IS [NOT] DISTINCT FROM`, `IN`, a simple CASE's WHEN), by place:
    /// each is read as jsonb's text.
    jsonb_strings: RefCell<Vec<usize>>,
    /// The placeholders compared so with a uuid or a jsonb, by place, with that type: each is read as that column reads a
    /// string (`rewritten` wraps it), whatever value is bound to it.
    placeholders: RefCell<Vec<(usize, Ty)>>,
    /// The JSON makers' JSON arguments, by place, with their type: each is wrapped as its type prints it.
    wraps: RefCell<Vec<(usize, Ty)>>,
    /// The JSON makers' whole-row arguments, by place: each becomes `pondra_row` of its relation's columns.
    rows: RefCell<Vec<(usize, Whole)>>,
    /// The JSON makers' aggregates, by place, with their elements' kind: each is rebuilt over `array_agg`.
    aggregates: RefCell<Vec<(usize, Kind)>>,
    /// The `||`s that are jsonb's (`concat_rule`), by place: each becomes `jsonb_concat` of its two sides.
    concats: RefCell<Vec<usize>>,
    /// The first refusal the statement earns (`rewritten` returns it before anything changes).
    refused: RefCell<Option<anyhow::Error>>,
    /// The columns of each query nested in an expression, by place: `nested`.
    nested: RefCell<HashMap<usize, Option<Cols>>>,
}

impl<'a> Trace<'a> {
    pub(crate) fn new(known: &'a Known) -> Self {
        Trace { known, ctes: Default::default(), params: Default::default(), jsonb_params: Default::default(), json_params: Default::default(), typeof_: Default::default(), strings: Default::default(), jsonb_strings: Default::default(), placeholders: Default::default(), wraps: Default::default(), rows: Default::default(), aggregates: Default::default(), concats: Default::default(), refused: Default::default(), nested: Default::default() }
    }

    /// The columns `stmt` answers: a query's, or a write's RETURNING.
    pub(crate) fn statement(&self, stmt: &Statement) -> Option<Cols> {
        match stmt {
            Statement::Query(q) => self.query(q),
            Statement::Insert(i) => {
                let ast::TableObject::TableName(n) = &i.table else { return None };
                let (names, cols) = self.table(n);
                let into = Rel { names: i.table_alias.as_ref().map_or(names, |a| vec![ident(&a.alias)]), cols, padded: false, shared: vec![], hidden: false };
                if let Some(source) = &i.source {
                    self.inserted(source, &i.columns, &into);
                }
                let rels = [into];
                if let Some(ast::OnInsert::OnConflict(ast::OnConflict { action: ast::OnConflictAction::DoUpdate(to), .. })) = &i.on {
                    to.assignments.iter().for_each(|a| self.assigned(a, &rels, |e| self.params.borrow_mut().extend(param(e))));
                }
                self.walk_items(i.returning.as_deref().unwrap_or_default(), &rels);
                self.items(i.returning.as_deref()?, &rels)
            }
            Statement::Update(u) => {
                let mut rels = self.from(std::slice::from_ref(&u.table));
                if let Some(ast::UpdateTableFromKind::BeforeSet(f) | ast::UpdateTableFromKind::AfterSet(f)) = &u.from {
                    rels.extend(self.from(f));
                }
                for a in &u.assignments {
                    self.assigned(a, &rels[..1], |e| self.uuid(e));
                    self.walk(&a.value, &rels);
                }
                u.selection.iter().for_each(|e| self.walk(e, &rels));
                self.walk_items(u.returning.as_deref().unwrap_or_default(), &rels);
                self.items(u.returning.as_deref()?, &rels)
            }
            Statement::Delete(d) => {
                let (ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t)) = &d.from;
                let mut rels = self.from(t);
                rels.extend(self.from(d.using.as_deref().unwrap_or_default()));
                d.selection.iter().for_each(|e| self.walk(e, &rels));
                self.walk_items(d.returning.as_deref().unwrap_or_default(), &rels);
                self.items(d.returning.as_deref()?, &rels)
            }
            // (A materialized view and `CREATE TABLE … AS` run their query when made and when refreshed, so their
            // makers change now. A plain view is read as it was made, and changed where it is read: `expand_stored`.)
            Statement::CreateView(v) if v.materialized => self.query(&v.query),
            Statement::CreateTable(t) => self.query(t.query.as_deref()?),
            Statement::Merge(m) => {
                self.merge(m);
                None
            }
            // (and a statement that holds another)
            Statement::Explain { statement, .. } | Statement::Prepare { statement, .. } => self.statement(statement),
            Statement::Declare { stmts } => stmts.iter().find_map(|d| self.query(d.for_query.as_deref()?)),
            Statement::Copy { source: ast::CopySource::Query(q), .. } => self.query(q),
            _ => None,
        }
    }

    /// A MERGE: its source, what it finds its rows by, and what each clause writes.
    fn merge(&self, m: &ast::Merge) {
        let mut rels = vec![];
        self.factor(&m.table, false, &mut rels);
        let own = rels.len();
        self.factor(&m.source, false, &mut rels);
        self.walk(&m.on, &rels);
        for clause in &m.clauses {
            clause.predicate.iter().for_each(|e| self.walk(e, &rels));
            match &clause.action {
                ast::MergeAction::Insert(ast::MergeInsertExpr { columns, kind: ast::MergeInsertKind::Values(v), .. }) => {
                    if let [into] = &rels[..own] {
                        let types = kept_as(into, columns);
                        v.rows.iter().for_each(|row| self.written(&mut row.iter(), &types));
                    }
                    v.rows.iter().flat_map(|row| row.iter()).for_each(|e| self.walk(e, &rels));
                }
                ast::MergeAction::Update(u) => u.assignments.iter().for_each(|a| {
                    self.assigned(a, &rels[..own], |e| self.uuid(e));
                    self.walk(&a.value, &rels);
                }),
                _ => {}
            }
        }
    }

    /// The JSON makers and comparisons in SELECT items or a write's RETURNING items, over their relations.
    fn walk_items(&self, items: &[SelectItem], rels: &[Rel]) {
        for item in items {
            if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
                self.walk(e, rels);
            }
        }
    }

    fn query(&self, q: &Query) -> Option<Cols> {
        let depth = self.ctes.borrow().len();
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            let cols = self.query(&cte.query).and_then(|c| renamed(c, &cte.alias.columns));
            self.ctes.borrow_mut().push((ident(&cte.alias.name), cols));
        }
        let out = self.body(&q.body);
        self.ctes.borrow_mut().truncate(depth);
        out
    }

    /// The columns of a query nested in an expression, traced once: where its place is walked (`Walk`), or where its type is
    /// asked (`expr`), whichever comes first.
    fn nested(&self, q: &Query) -> Option<Cols> {
        let place = std::ptr::from_ref(q) as usize;
        if let Some(cols) = self.nested.borrow().get(&place) {
            return cols.clone();
        }
        let cols = self.query(q);
        self.nested.borrow_mut().insert(place, cols.clone());
        cols
    }

    fn body(&self, s: &SetExpr) -> Option<Cols> {
        match s {
            SetExpr::Select(s) => self.select(s),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Values(v) => {
                self.values(v);
                Some(self.values_cols(v))
            }
            // (a column keeps its type only where both sides have the same one, as Postgres takes a UNION; it is no table's)
            SetExpr::SetOperation { left, right, set_quantifier, .. } => {
                let (l, r) = (self.body(left), self.body(right));
                let l = l?;
                if matches!(set_quantifier, SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName) {
                    // (BY NAME: each of the left's beside the right's of its name, then those that the right alone has)
                    let mut r = r?;
                    let mut cols: Cols = vec![];
                    for (n, a, _) in l {
                        let there = r.iter().position(|(c, ..)| *c == n).map(|i| r.remove(i).1);
                        cols.push((n, a.filter(|a| there.is_none_or(|b| b.as_ref() == Some(a))), None));
                    }
                    cols.extend(r.into_iter().map(|(n, t, _)| (n, t, None)));
                    return Some(cols);
                }
                Some(match r {
                    Some(r) if r.len() == l.len() => l.into_iter().zip(r).map(|((n, a, _), (_, b, _))| (n, if a == b { a } else { None }, None)).collect(),
                    _ => l.into_iter().map(|(n, ..)| (n, None, None)).collect(),
                })
            }
            _ => None,
        }
    }

    fn select(&self, s: &Select) -> Option<Cols> {
        let rels = self.from(&s.from);
        self.walk_select(s, &rels);
        self.items(&s.projection, &rels)
    }

    /// The JSON makers and comparisons in a SELECT's own expressions, over its relations: its items, WHERE, GROUP BY, HAVING,
    /// QUALIFY and its joins' conditions.
    fn walk_select(&self, s: &Select, rels: &[Rel]) {
        self.walk_items(&s.projection, rels);
        s.selection.iter().chain(&s.having).chain(&s.qualify).for_each(|e| self.walk(e, rels));
        if let ast::GroupByExpr::Expressions(exprs, _) = &s.group_by {
            exprs.iter().for_each(|e| self.walk(e, rels));
        }
        on_conditions(&s.from).into_iter().for_each(|e| self.walk(e, rels));
    }

    /// The JSON makers and comparisons in a VALUES list (no relations: a row's values are its own).
    fn values(&self, v: &ast::Values) {
        for e in v.rows.iter().flat_map(|row| row.iter()) {
            self.walk(e, &[]);
        }
    }

    /// The columns of a VALUES list, named as Postgres names them (`column1`, `column2`, …), as many as its first row has. Each
    /// has the one type its values have (`same_taking_literals`: a NULL or a plain string doesn't lose it).
    fn values_cols(&self, v: &ast::Values) -> Cols {
        let width = v.rows.first().map_or(0, |row| row.len());
        (0..width)
            .map(|c| {
                let items = v.rows.iter().filter_map(|row| row.get(c)).filter(|e| !null(e)).map(|e| (string(e).is_some(), self.expr(e, &[])));
                (format!("column{}", c + 1), same_taking_literals(items), None)
            })
            .collect()
    }

    /// The relations of a FROM, each with whether an outer join pads it (`padding`): the joined relation of a LEFT join, the
    /// relations before it in the same FROM for a RIGHT one, both sides of a FULL one. A nested join passes its own padding
    /// down to the relations inside it. The columns a join by names makes one of two come before its sides (`share`), and the side
    /// a SEMI or ANTI join only looks in is hidden.
    fn from(&self, from: &[TableWithJoins]) -> Vec<Rel> {
        let mut rels = vec![];
        for t in from {
            let start = rels.len();
            self.factor(&t.relation, false, &mut rels);
            for j in &t.joins {
                let (joined, before) = padding(&j.join_operator);
                if before {
                    rels[start..].iter_mut().for_each(|r| r.padded = true);
                }
                let at = rels.len();
                self.factor(&j.relation, joined, &mut rels);
                match whose(&j.join_operator) {
                    Whose::LeftAlone => rels[at..].iter_mut().for_each(|r| r.hidden = true),
                    Whose::RightAlone => rels[start..at].iter_mut().for_each(|r| r.hidden = true),
                    _ => share(&j.join_operator, start, at, &mut rels),
                }
            }
        }
        rels
    }

    fn factor(&self, f: &TableFactor, padded: bool, rels: &mut Vec<Rel>) {
        let (names, cols, alias) = match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                let (names, cols) = self.table(name);
                (names, cols, alias)
            }
            TableFactor::Derived { subquery, alias, .. } => (vec![], self.query(subquery), alias),
            TableFactor::NestedJoin { table_with_joins, .. } => {
                let inner = self.from(std::slice::from_ref(table_with_joins));
                return rels.extend(inner.into_iter().map(|r| Rel { padded: r.padded || padded, ..r }));
            }
            // (a table function or a file read by name: its columns are unknown, but its alias still names it)
            TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::TableFunction { alias, .. } => (vec![], None, alias),
            _ => (vec![], None, &None),
        };
        rels.push(match alias {
            Some(a) => Rel { names: vec![ident(&a.name)], cols: cols.and_then(|c| renamed(c, &a.columns)), padded, shared: vec![], hidden: false },
            None => Rel { names, cols, padded, shared: vec![], hidden: false },
        });
    }

    /// A table's (or view's, or CTE's) names to qualify its columns by (`s.t` and `t`), and its columns.
    fn table(&self, name: &ObjectName) -> (Vec<String>, Option<Cols>) {
        let n = object(name);
        let cte = self.ctes.borrow().iter().rev().find(|(c, _)| name.0.len() == 1 && *c == n).map(|(_, cols)| cols.clone());
        let cols = cte.unwrap_or_else(|| self.known.get(&n).cloned().flatten());
        let parts: Vec<&str> = n.split('.').collect();
        ((0..parts.len()).map(|i| parts[i..].join(".")).collect(), cols)
    }

    fn items(&self, items: &[SelectItem], rels: &[Rel]) -> Option<Cols> {
        let mut out = vec![];
        for item in items {
            match item {
                // (`COLUMNS('a|b')`, or an expression over one: as many columns as it finds, which aren't counted here)
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if crate::headings::of_columns(e) => return None,
                SelectItem::UnnamedExpr(e) => out.push((name_of(e), self.expr(e, rels), place(e, rels))),
                SelectItem::ExprWithAlias { expr, alias } => out.push((ident(alias), self.expr(expr, rels), place(expr, rels))),
                SelectItem::Wildcard(o) => {
                    let mut all = vec![];
                    for r in rels {
                        all.extend(r.shown()?.cloned());
                    }
                    out.extend(self.starred(o, all, rels)?);
                }
                // (`t.* EXCLUDE (k)` is what the front writes for a join's `*`: `using.rs`)
                SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                    let cols = rels.iter().find(|r| r.names.contains(&object(n)))?.cols.clone()?;
                    out.extend(self.starred(o, cols, rels)?);
                }
                _ => return None, // (`(s).*`: a struct's fields aren't counted here)
            }
        }
        Some(out)
    }

    /// `cols` as a star's EXCLUDE, REPLACE and RENAME leave them; None for a star that says anything else (`* ILIKE 'a%'`).
    fn starred(&self, o: &WildcardAdditionalOptions, mut cols: Cols, rels: &[Rel]) -> Option<Cols> {
        if (&o.opt_ilike, &o.opt_except, &o.opt_alias) != (&None, &None, &None) {
            return None;
        }
        let without = excluded(o);
        cols.retain(|(c, ..)| !without.contains(c));
        for with in o.opt_replace.iter().flat_map(|r| &r.items) {
            let name = ident(&with.column_name);
            if let Some(c) = cols.iter_mut().find(|c| c.0 == name) {
                *c = (name, self.expr(&with.expr, rels), place(&with.expr, rels));
            }
        }
        let renames = match &o.opt_rename {
            Some(ast::RenameSelectItem::Single(one)) => std::slice::from_ref(one),
            Some(ast::RenameSelectItem::Multiple(all)) => all,
            None => &[],
        };
        for (name, ..) in &mut cols {
            if let Some(r) = renames.iter().find(|r| ident(&r.ident) == *name) {
                *name = ident(&r.alias);
            }
        }
        Some(cols)
    }

    /// The type of `e` when it is a uuid, json or jsonb: a column of one, a cast to one, a function that
    /// makes one, or a choice among them. None for anything else, or when the choice's parts differ.
    fn expr(&self, e: &Expr, rels: &[Rel]) -> Option<Ty> {
        match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => column_name(e).and_then(|(q, c)| self.column(q.as_deref(), &c, rels)),
            Expr::Cast { data_type, .. } => of_type(data_type),
            Expr::Nested(e) => self.expr(e, rels),
            Expr::Subquery(q) => self.nested(q).and_then(|cols| cols.into_iter().next()).and_then(|(_, t, _)| t),
            // (`doc -> 'a'` and `doc #> '{a}'` answer a document's own type; `->>` and `#>>` answer text)
            // (and `doc #- '{a}'` the document without a part; `b - 'a'` deletes from a jsonb, and json has no `-`)
            Expr::BinaryOp { left, op: ast::BinaryOperator::Arrow | ast::BinaryOperator::HashArrow | ast::BinaryOperator::HashMinus, .. } => self.document(left, rels),
            Expr::BinaryOp { left, op: ast::BinaryOperator::Minus, .. } => self.expr(left, rels).filter(|t| *t == Ty::Jsonb),
            // (`a || b` is jsonb's when Postgres's operator is: `concat_rule`; any other is text, or refused)
            Expr::BinaryOp { left, op: ast::BinaryOperator::StringConcat, right } => matches!(self.concat_of(left, right, rels), Ok(true)).then_some(Ty::Jsonb),
            Expr::Function(f) => match object(&f.name).as_str() {
                "gen_random_uuid" | "uuid_generate_v4" | "uuidv4" | "uuidv7" | "uuid" | "pondra_uuid" => Some(Ty::Uuid),
                "json_object_field" | "jsonb_object_field" | "json_array_element" | "jsonb_array_element" | "pondra_json_path" | "pondra_jsonb_subscript" => first_arg(f).and_then(|a| self.document(a, rels)),
                "nullif" => first_arg(f).and_then(|a| self.expr(a, rels)),
                "coalesce" => args(f).and_then(|a| same_taking_literals(a.iter().filter(|a| !null(a)).map(|a| (string(a).is_some(), self.expr(a, rels))))),
                name => json_type(name),
            },
            Expr::Case { conditions, else_result, .. } => same_taking_literals(conditions.iter().map(|w| &w.result).chain(else_result.as_deref()).filter(|e| !null(e)).map(|e| (string(e).is_some(), self.expr(e, rels)))),
            _ => None,
        }
    }

    /// The type of a JSON operator's document: json or jsonb as the document is, and none for anything else.
    fn document(&self, e: &Expr, rels: &[Rel]) -> Option<Ty> { self.expr(e, rels).filter(|t| matches!(t, Ty::Json | Ty::Jsonb)) }

    /// Which operator `left || right` is, by its operands (`concat_rule`): Ok(true) for jsonb's, Ok(false) for text's, and the
    /// refusal's words for the operator Postgres lacks.
    fn concat_of(&self, left: &Expr, right: &Expr, rels: &[Rel]) -> Result<bool, String> { concat_rule(self.operand(left, rels), self.operand(right, rels)) }

    /// One side of a `||`, as Postgres types it for the operator (`concat_rule`).
    fn operand(&self, e: &Expr, rels: &[Rel]) -> Side {
        match e {
            Expr::Value(v) => match &v.value {
                Value::Null | Value::SingleQuotedString(_) | Value::EscapedStringLiteral(_) | Value::DollarQuotedString(_) => Side::Untyped,
                Value::Boolean(_) => Side::Other("boolean"),
                Value::Number(n, _) => Side::Other(number_type(n)),
                _ => Side::Unknown,
            },
            Expr::Nested(e) => self.operand(e, rels),
            Expr::UnaryOp { op: ast::UnaryOperator::Minus | ast::UnaryOperator::Plus, expr } => match self.operand(expr, rels) {
                Side::Other(name) => Side::Other(name),
                _ => Side::Unknown,
            },
            Expr::Cast { data_type, .. } => match scalar_type(data_type) {
                Some(name) => Side::Other(name),
                None => self.typed_operand(e, rels),
            },
            _ => self.typed_operand(e, rels),
        }
    }

    /// A side the trace types by `expr`: a json or jsonb document, a uuid, or none of them (unknown to the trace).
    fn typed_operand(&self, e: &Expr, rels: &[Rel]) -> Side {
        match self.expr(e, rels) {
            Some(t @ (Ty::Json | Ty::Jsonb)) => Side::Document(t),
            Some(Ty::Uuid) => Side::Other("uuid"),
            Some(Ty::Varchar(_) | Ty::Enum(_)) | None => Side::Unknown, // (text's operator, as for a text column)
        }
    }

    /// Notes a `pg_typeof(x)` whose `x` is a uuid, json or jsonb, by place, wherever it stands (`pg_typeof(id)::text`).
    fn asked(&self, e: &Expr, rels: &[Rel]) {
        let Expr::Function(f) = e else { return };
        if object(&f.name) != "pg_typeof" {
            return;
        }
        if let Some(t) = first_arg(f).and_then(|a| self.expr(a, rels)) {
            self.typeof_.borrow_mut().push((at(e), t));
        }
    }

    /// Notes a `||` that is jsonb's, by place, and refuses one Postgres refuses (`concat_of`, 42883).
    fn concat(&self, e: &Expr, rels: &[Rel]) {
        let Expr::BinaryOp { left, op: ast::BinaryOperator::StringConcat, right } = e else { return };
        match self.concat_of(left, right, rels) {
            Ok(true) => self.concats.borrow_mut().push(at(e)),
            Ok(false) => {}
            Err(words) => self.refuse(coded("42883", words)),
        }
    }

    /// The type of column `c` (qualified by `q`): only when it is found, and of the same type wherever it is
    /// (a join's USING names it on both sides). Relations whose columns are unknown don't count: the
    /// query would be ambiguous if one had it too.
    fn column(&self, q: Option<&str>, c: &str, rels: &[Rel]) -> Option<Ty> {
        same(holding(q, c, rels).map(|(_, (_, t, _))| t.clone()))
    }

    /// The comparison `e` is, if it is one, read as Postgres reads it: a uuid or a jsonb compared with a parameter or a string
    /// (`c = $1`, `'…' <> c`, `c IN ($1, '…')`, `c IS DISTINCT FROM '…'`), and a simple CASE's WHEN values as `c = '…'` would
    /// be (`CASE c WHEN '…'`); a uuid between two strings, or beside one among a COALESCE's or a CASE's values (`one_of`). The
    /// strings a jsonb is compared with by equality are noted too (`jsonb_string`). One expression only: `walk` visits the rest.
    fn comparison(&self, e: &Expr, rels: &[Rel]) {
        use ast::BinaryOperator as Op;
        match e {
            Expr::BinaryOp { left, op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, right } | Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                let equality = !matches!(e, Expr::BinaryOp { op: Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, .. });
                for (a, b) in [(left, right), (right, left)] {
                    self.compared_with(a, b, rels, equality);
                }
            }
            Expr::InList { expr, list, .. } => {
                if let Some(ty @ (Ty::Uuid | Ty::Jsonb)) = self.expr(expr, rels) {
                    list.iter().for_each(|e| self.compared(e, ty.clone()));
                }
            }
            Expr::Between { expr, low, high, .. } => [low, high].into_iter().for_each(|b| self.compared_with(expr, b, rels, false)),
            Expr::Case { operand, conditions, else_result, .. } => {
                if let Some(operand) = operand {
                    conditions.iter().for_each(|w| self.compared_with(operand, &w.condition, rels, true));
                }
                self.one_of(conditions.iter().map(|w| &w.result).chain(else_result.as_deref()), rels);
            }
            Expr::Function(f) if ["coalesce", "nullif", "ifnull", "greatest", "least"].contains(&object(&f.name).as_str()) => self.one_of(args(f).into_iter().flatten(), rels),
            // (`id = ANY($1)`: a list of uuids, `pg::param_types`)
            Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                if let Some(i) = param(right).filter(|_| self.expr(left, rels) == Some(Ty::Uuid)) {
                    self.params.borrow_mut().push(i);
                }
            }
            Expr::BinaryOp { left, op: Op::AtArrow | Op::ArrowAt | Op::StringConcat, right } => {
                for (a, b) in [(left, right), (right, left)] {
                    if let Some(i) = param(b).filter(|_| self.expr(a, rels) == Some(Ty::Jsonb)) {
                        self.json_params.borrow_mut().push((i, Ty::Jsonb));
                    }
                }
            }
            _ => {}
        }
    }

    /// `values`, of which one is the expression's own (a COALESCE's, a CASE's): where one is a uuid, each string and parameter of
    /// them is read as one.
    fn one_of<'e>(&self, values: impl Iterator<Item = &'e Expr>, rels: &[Rel]) {
        let values: Vec<&Expr> = values.collect();
        if values.iter().any(|e| self.expr(e, rels) == Some(Ty::Uuid)) {
            values.iter().filter(|e| placeholder(e) || string(e).is_some()).for_each(|e| self.compared(e, Ty::Uuid));
        }
    }

    /// `SET c = e`, an UPDATE's or an ON CONFLICT's, into the first of `rels`: `uuid(e)` where `c` is a uuid, and a parameter
    /// noted where it is json or jsonb.
    fn assigned(&self, a: &ast::Assignment, rels: &[Rel], uuid: impl Fn(&Expr)) {
        let ast::AssignmentTarget::ColumnName(c) = &a.target else { return };
        match self.column(None, &last(c), rels) {
            Some(Ty::Uuid) => uuid(&a.value),
            Some(ty @ (Ty::Json | Ty::Jsonb)) => self.json_params.borrow_mut().extend(param(&a.value).map(|i| (i, ty))),
            _ => {}
        }
    }

    /// `b`, compared with `a` (`equality`: by `=`, not an order comparison): a placeholder or a string that `a`, a uuid, reads
    /// as a uuid, or that `a`, a jsonb, reads as jsonb's text.
    fn compared_with(&self, a: &Expr, b: &Expr, rels: &[Rel], equality: bool) {
        if !placeholder(b) && string(b).is_none() {
            return;
        }
        match self.expr(a, rels) {
            Some(Ty::Uuid) => self.compared(b, Ty::Uuid),
            Some(Ty::Jsonb) if equality => self.compared(b, Ty::Jsonb),
            _ => {}
        }
    }

    /// `e`, compared with a column of type `ty`, a uuid or a jsonb: read as that column reads it, a string by place
    /// (`uuid`, `jsonb_string`), and a placeholder wrapped where it stands (`placeholders`) while its own value would be read
    /// were it written there (`pg_casts::own_value_reads`).
    fn compared(&self, e: &Expr, ty: Ty) {
        match ty {
            Ty::Uuid => self.uuid(e),
            _ => self.jsonb_string(e),
        }
        if placeholder_name(e).is_some_and(|n| crate::pg_casts::own_value_reads(n, ty == Ty::Uuid)) {
            self.placeholders.borrow_mut().push((at(e), ty));
        }
    }

    /// A string compared with a jsonb column is noted, by place, to be read as jsonb's text (`rewritten`), and a parameter
    /// to be declared jsonb (`jsonb_params`).
    fn jsonb_string(&self, e: &Expr) {
        self.jsonb_params.borrow_mut().extend(param(e));
        if string(e).is_some() {
            self.jsonb_strings.borrow_mut().push(at(e));
        }
    }

    /// An INSERT's values for uuid columns, by place: `VALUES ($1, '…')`, or a `SELECT $1, '…'`'s items
    /// (and its query's own); and its parameters for json and jsonb ones.
    fn inserted(&self, source: &Query, columns: &[ObjectName], into: &Rel) {
        let types = kept_as(into, columns);
        match source.body.as_ref() {
            SetExpr::Values(v) => {
                v.rows.iter().for_each(|row| self.written(&mut row.iter(), &types));
                self.values(v);
            }
            SetExpr::Select(s) => {
                let mut row = s.projection.iter().map_while(|i| match i {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                    _ => None, // (a `*`: the places after it aren't known)
                });
                self.written(&mut row, &types);
                self.query(source);
            }
            _ => {
                self.query(source);
            }
        }
    }

    /// The values of a row that is written, over the types of the columns they go to.
    fn written<'e>(&self, row: &mut dyn Iterator<Item = &'e Expr>, types: &[Option<Ty>]) {
        row.zip(types).for_each(|(e, t)| match t {
            Some(Ty::Uuid) => self.uuid(e),
            Some(ty @ (Ty::Json | Ty::Jsonb)) => self.json_params.borrow_mut().extend(param(e).map(|i| (i, ty.clone()))),
            _ => {}
        })
    }

    /// `e` is read as a uuid (compared with one, or written into a uuid column): a parameter is declared
    /// one, and a string is read as Postgres reads it, `'A0EE…'` as `a0ee…`.
    fn uuid(&self, e: &Expr) {
        self.params.borrow_mut().extend(param(e));
        if string(e).is_some() {
            self.strings.borrow_mut().push(at(e));
        }
    }

    /// Notes what the trace reads in `e`, where it is: the JSON makers (`maker`, which `change_makers` changes), the `||`s
    /// (`concat`), the `pg_typeof`s (`asked`) and the comparisons (`comparison`). A query nested in `e` is traced with its own relations, which note their
    /// own: this walk leaves its expressions alone (`Walk`).
    fn walk(&self, e: &Expr, rels: &[Rel]) {
        let _ = crate::walk::visit(e, &mut Walk { trace: self, rels, depth: 0 });
    }

    /// Notes what a JSON maker's arguments need, when `e` is a call of one: an aggregate (`aggregate`), or each argument of a
    /// builder, whose object keys must be scalars (`key`).
    fn maker(&self, e: &Expr, rels: &[Rel]) {
        let Expr::Function(f) = e else { return };
        let name = object(&f.name);
        if !JSON_MAKERS.contains(&name.as_str()) {
            return;
        }
        let Some(args) = args(f) else { return };
        if name.ends_with("_agg") {
            self.aggregate(e, f, &args, rels);
        } else {
            let object_keys = name.ends_with("build_object");
            for (i, a) in args.iter().enumerate() {
                if object_keys && i % 2 == 0 {
                    self.key(a, rels);
                } else {
                    self.argument(f, a, rels);
                }
            }
        }
    }

    /// What an argument `a` of the maker call `f` is, for the JSON it writes. A whole row is noted for `pondra_row`, or
    /// refused by name; a JSON value is noted for its wrapper, unless it is one already; any other value needs nothing.
    fn argument(&self, f: &ast::Function, a: &Expr, rels: &[Rel]) -> Kind {
        if let Expr::Identifier(i) = a {
            if let Some(whole) = self.whole(i, rels) {
                return match whole {
                    Ok(w) => {
                        self.rows.borrow_mut().push((at(a), w));
                        Kind::Row
                    }
                    Err(why) => {
                        self.refuse(coded("0A000", format!("{}({}) of a whole row {why}", f.name, i.value)));
                        Kind::Value
                    }
                };
            }
        }
        match self.expr(a, rels) {
            Some(ty @ (Ty::Json | Ty::Jsonb)) => {
                if !is_marked(a) {
                    self.wraps.borrow_mut().push((at(a), ty));
                }
                Kind::Json
            }
            _ => Kind::Value,
        }
    }

    /// An object's key must be a scalar: a whole row or a JSON value is refused, as Postgres refuses it.
    fn key(&self, a: &Expr, rels: &[Rel]) {
        let row = matches!(a, Expr::Identifier(i) if self.whole(i, rels).is_some());
        if row || matches!(self.expr(a, rels), Some(Ty::Json | Ty::Jsonb)) {
            self.refuse(coded("22023", "key value must be scalar, not array, composite, or json"));
        }
    }

    /// An aggregate maker, `json_agg(x)` or `json_object_agg(k, v)`, noted with its elements' kind. The kind is worked out
    /// here, from the trace, before anything changes. DISTINCT over json is refused as Postgres refuses it.
    fn aggregate(&self, e: &Expr, f: &ast::Function, args: &[&Expr], rels: &[Rel]) {
        let name = object(&f.name);
        let object = name.ends_with("object_agg");
        if object && args.len() != 2 {
            return; // (DataFusion refuses the call: it has no such form)
        }
        let Some(&value) = args.last() else { return };
        if object {
            self.key(args[0], rels);
        }
        let kind = self.argument(f, value, rels);
        let distinct = matches!(&f.args, ast::FunctionArguments::List(l) if l.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct));
        if distinct && kind == Kind::Json && !name.starts_with("jsonb") {
            self.refuse(coded("42883", "could not identify an equality operator for type json"));
        }
        self.aggregates.borrow_mut().push((at(e), kind));
    }

    /// The relation `i` names as a whole row: a bare name of a relation of this FROM, when no relation of it has a column of
    /// that name (a column wins, as in Postgres). Refused with why (the words after the call's text) when the row can't be
    /// made: its columns aren't known, or one has no name of its own. None when `i` isn't a whole row.
    fn whole(&self, i: &ast::Ident, rels: &[Rel]) -> Option<Result<Whole, String>> {
        let name = ident(i);
        let rel = rels.iter().find(|r| r.names.contains(&name))?;
        let has_column = |r: &Rel| r.cols.as_ref().is_some_and(|cols| cols.iter().any(|(c, ..)| *c == name));
        if rels.iter().any(|r| has_column(r)) {
            return None;
        }
        // (every relation's columns must be known: one that isn't could have a column of this name too)
        let known = rels.iter().all(|r| r.cols.is_some());
        let cols = match (&rel.cols, known) {
            (Some(cols), true) => cols.clone(),
            _ => return Some(Err(format!("needs {name}'s columns: name them, as json_build_object('a', {name}.a, …)"))),
        };
        if let Some((col, ..)) = cols.iter().find(|(c, ..)| c.starts_with(UNNAMED)) {
            return Some(Err(format!("needs a name for each of {name}'s columns: give {} an alias", &col[UNNAMED.len_utf8()..])));
        }
        Some(Ok(Whole { name, cols, padded: rel.padded }))
    }

    /// Keeps the first refusal: the statement fails with it, and nothing is changed.
    fn refuse(&self, e: anyhow::Error) { self.refused.borrow_mut().get_or_insert(e); }
}

/// Visits one query's expressions (`Trace::walk`). At depth 0 it notes each maker, `||` and comparison, and traces each query
/// nested in an expression with its own relations; deeper, it skips a nested query, which is traced that way.
struct Walk<'t, 'k> {
    trace: &'t Trace<'k>,
    rels: &'t [Rel],
    depth: usize,
}

impl ast::Visitor for Walk<'_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if self.depth == 0 {
            let _ = self.trace.nested(q);
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if self.depth == 0 {
            self.trace.maker(e, self.rels);
            self.trace.concat(e, self.rels);
            self.trace.asked(e, self.rels);
            self.trace.comparison(e, self.rels);
        }
        ControlFlow::Continue(())
    }
}

/// Whether an argument already marks its JSON as the maker reads it: a call of `pondra_as_json`, `pondra_as_jsonb`,
/// `pondra_row` or `jsonb_concat` (a `||` a rewrite made), which marks its answer. So a second rewrite wraps nothing again.
fn is_marked(a: &Expr) -> bool {
    matches!(a, Expr::Function(f) if ["pondra_as_json", "pondra_as_jsonb", "pondra_row", "jsonb_concat"].contains(&object(&f.name).as_str()))
}

/// One side of a `||`, as Postgres types it for the operator (`Trace::operand`).
#[derive(Clone, PartialEq, Debug)]
enum Side {
    /// A json or jsonb document, by the trace.
    Document(Ty),
    /// A string literal or NULL: an unknown, which takes the other side's type.
    Untyped,
    /// A value of a type that is neither (a uuid, an integer literal): the name Postgres gives the type.
    Other(&'static str),
    /// Anything the trace can't type (a text column, a function it doesn't know): text, as before.
    Unknown,
}

/// What `left || right` is in Postgres 16, by its operands (`jsonedits` checks the table against Postgres): Ok(true) for
/// jsonb's operator, which `jsonb_concat` answers; Ok(false) for text's, and for a side the trace can't type; and the words
/// of the 42883 Postgres gives for an operator it lacks (json with json or jsonb, jsonb with a number, a uuid).
fn concat_rule(left: Side, right: Side) -> Result<bool, String> {
    use Side::{Document, Other, Untyped};
    match (left, right) {
        (Document(Ty::Jsonb), Document(Ty::Jsonb)) | (Document(Ty::Jsonb), Untyped) | (Untyped, Document(Ty::Jsonb)) => Ok(true),
        (Document(a), Document(b)) => Err(format!("operator does not exist: {} || {}", a.name(), b.name())),
        (Document(a), Other(b)) => Err(format!("operator does not exist: {} || {b}", a.name())),
        (Other(a), Document(b)) => Err(format!("operator does not exist: {a} || {}", b.name())),
        _ => Ok(false),
    }
}

/// The name Postgres gives a number literal's type: `1` is an integer, a big one a bigint, `1.5` and `1e3` numeric.
fn number_type(n: &str) -> &'static str {
    if n.contains(['.', 'e', 'E']) {
        "numeric"
    } else if n.parse::<i32>().is_ok() {
        "integer"
    } else if n.parse::<i64>().is_ok() {
        "bigint"
    } else {
        "numeric"
    }
}

/// The name Postgres gives a scalar type a cast names (the types a `||` refuses beside json), if it is one of them.
fn scalar_type(t: &ast::DataType) -> Option<&'static str> {
    match t {
        ast::DataType::Int(_) | ast::DataType::Integer(_) => Some("integer"),
        ast::DataType::BigInt(_) => Some("bigint"),
        ast::DataType::Boolean | ast::DataType::Bool => Some("boolean"),
        ast::DataType::Numeric(_) | ast::DataType::Decimal(_) => Some("numeric"),
        _ => None,
    }
}

/// Whether `e` is JSON by its own text: a cast to json or jsonb, a call of one of the JSON functions (`json_type`), or a
/// document's operator (`->`, `#>`, `#-`). A column's type is the catalog's, so it isn't; `rewrite` reads the catalog for it.
fn visibly_json(e: &Expr) -> bool {
    match e {
        Expr::Cast { data_type, .. } => matches!(of_type(data_type), Some(Ty::Json | Ty::Jsonb)),
        Expr::Function(f) => json_type(&object(&f.name)).is_some(),
        Expr::BinaryOp { op: ast::BinaryOperator::Arrow | ast::BinaryOperator::HashArrow | ast::BinaryOperator::HashMinus, .. } => true,
        _ => false,
    }
}

/// The conditions of a FROM's joins (`ON`, an as-of join's match condition), nested joins' too.
fn on_conditions(from: &[TableWithJoins]) -> Vec<&Expr> {
    let mut out = vec![];
    for t in from {
        if let TableFactor::NestedJoin { table_with_joins, .. } = &t.relation {
            out.extend(on_conditions(std::slice::from_ref(table_with_joins)));
        }
        for j in &t.joins {
            if let TableFactor::NestedJoin { table_with_joins, .. } = &j.relation {
                out.extend(on_conditions(std::slice::from_ref(table_with_joins)));
            }
            out.extend(join_conditions(&j.join_operator));
        }
    }
    out
}

/// The conditions a join operator carries.
fn join_conditions(op: &ast::JoinOperator) -> Vec<&Expr> {
    if let ast::JoinOperator::AsOf { match_condition, constraint } = op {
        return std::iter::once(match_condition).chain(on_constraint(constraint)).collect();
    }
    constraint(op).and_then(on_constraint).into_iter().collect()
}

/// The constraint in a join operator (`&` or `&mut`): one list of the joins that have one, read and written.
macro_rules! constraint_in {
    ($op:expr) => {{
        use ast::JoinOperator as J;
        match $op {
            J::Join(c) | J::Inner(c) | J::Left(c) | J::LeftOuter(c) | J::Right(c) | J::RightOuter(c) | J::FullOuter(c) | J::CrossJoin(c) | J::Semi(c)
            | J::LeftSemi(c) | J::RightSemi(c) | J::Anti(c) | J::LeftAnti(c) | J::RightAnti(c) | J::StraightJoin(c) => Some(c),
            _ => None,
        }
    }};
}

/// How a join's rows are matched. None: an as-of join's, which has rules of its own, or a join that says nothing.
pub(crate) fn constraint(op: &ast::JoinOperator) -> Option<&ast::JoinConstraint> { constraint_in!(op) }

pub(crate) fn constraint_mut(op: &mut ast::JoinOperator) -> Option<&mut ast::JoinConstraint> { constraint_in!(op) }

/// Whether a join is by its columns' names (`USING (k)`, NATURAL), so makes one column of two.
pub(crate) fn by_names(op: &ast::JoinOperator) -> bool { matches!(constraint(op), Some(ast::JoinConstraint::Using(_) | ast::JoinConstraint::Natural)) }

/// The columns a join by names makes one of two, put before its sides (`rels` from `start`, and from `at`) as a relation
/// with no name, as Postgres shows them: each of its two sides' type where they have one, and the table's column it is, the
/// right side's for a RIGHT join and none's for a FULL one. A key that either side isn't known to have is left out.
fn share(op: &ast::JoinOperator, start: usize, at: usize, rels: &mut Vec<Rel>) {
    let shown = |side: &[Rel]| side.iter().filter_map(Rel::shown).flatten().map(|(c, ..)| c.clone()).collect::<Vec<_>>();
    let keys: Vec<String> = match constraint(op) {
        Some(ast::JoinConstraint::Using(names)) => names.iter().map(object).collect(),
        Some(ast::JoinConstraint::Natural) => {
            let right = shown(&rels[at..]);
            shown(&rels[start..at]).into_iter().filter(|c| right.contains(c)).collect()
        }
        _ => return,
    };
    let mut one: Cols = vec![];
    for k in keys {
        let (Some((i, (_, l, from_left))), Some((j, (_, r, from_right)))) = (only(&rels[start..at], &k), only(&rels[at..], &k)) else { continue };
        rels[start + i].shared.push(k.clone());
        rels[at + j].shared.push(k.clone());
        let place = match whose(op) {
            Whose::Both => None,
            Whose::Right => from_right,
            _ => from_left,
        };
        one.push((k, if l == r { l } else { None }, place));
    }
    rels.insert(start, Rel { names: vec![], cols: Some(one), padded: false, shared: vec![], hidden: false });
}

/// The one column of `side` that is `name`, and which of its relations shows it.
fn only(side: &[Rel], name: &str) -> Option<(usize, (String, Option<Ty>, Option<Place>))> {
    let mut found = side.iter().enumerate().filter_map(|(i, r)| r.shown()?.find(|(c, ..)| c == name).map(|c| (i, c.clone())));
    found.next().filter(|_| found.next().is_none())
}

/// The columns a `*` is without (`EXCLUDE k`, `EXCLUDE (k, v)`).
pub(crate) fn excluded(o: &WildcardAdditionalOptions) -> Vec<String> {
    match &o.opt_exclude {
        Some(ast::ExcludeSelectItem::Single(n)) => vec![object(n)],
        Some(ast::ExcludeSelectItem::Multiple(names)) => names.iter().map(object).collect(),
        None => vec![],
    }
}

fn on_constraint(c: &ast::JoinConstraint) -> Option<&Expr> {
    match c {
        ast::JoinConstraint::On(e) => Some(e),
        _ => None,
    }
}

/// The type a cast to `t` makes its value, when the port names it.
/// What a function that makes or changes a whole JSON document answers, json or jsonb, by its name: one list,
/// which the trace reads (a column's type at the Postgres port, `pg_typeof`, what a JSON maker nests). A new
/// such function adds its name here. (`->` and its functions answer their document's type: `Trace::expr`.)
pub(crate) fn json_type(name: &str) -> Option<Ty> {
    match name {
        "pondra_json" | "json_get_json" | "pondra_json_at" | "pondra_as_json" | "to_json" | "row_to_json" | "pondra_row" | "json_build_object" | "json_build_array"
        | "json_agg" | "json_object_agg" | "pondra_json_agg" | "pondra_json_object_agg" | "json_extract_path" | "json_array_elements" | "json_strip_nulls" => Some(Ty::Json),
        "pondra_jsonb" | "pondra_as_jsonb" | "to_jsonb" | "jsonb_build_object" | "jsonb_build_array" | "jsonb_agg" | "jsonb_object_agg" | "pondra_jsonb_agg"
        | "pondra_jsonb_object_agg" | "jsonb_object" | "jsonb_extract_path" | "jsonb_array_elements" | "jsonb_strip_nulls" | "jsonb_set" | "jsonb_set_lax" | "jsonb_insert" | "jsonb_delete"
        | "jsonb_delete_path" | "jsonb_concat" => Some(Ty::Jsonb),
        _ => None,
    }
}

fn of_type(t: &ast::DataType) -> Option<Ty> {
    match t {
        ast::DataType::Uuid => Some(Ty::Uuid),
        ast::DataType::JSON => Some(Ty::Json),
        ast::DataType::JSONB => Some(Ty::Jsonb),
        _ => None,
    }
}

/// The one type the items that aren't string literals have. A plain string literal takes its neighbours' type, as Postgres
/// reads an unknown literal beside a value: `coalesce(json_agg(t), '[]')` is json.
fn same_taking_literals(items: impl Iterator<Item = (bool, Option<Ty>)>) -> Option<Ty> {
    let (mut took, mut typed) = (false, vec![]);
    for (literal, t) in items {
        match literal {
            true => took = true,
            false => typed.push(t),
        }
    }
    // (a literal's value isn't a `varchar(n)`'s nor checked against an enum's labels: Postgres's answer has no length there)
    same(typed.into_iter()).filter(|t| !(took && matches!(t, Ty::Varchar(_) | Ty::Enum(_))))
}

/// The one type all of `types` have: none when they differ, or when there are none.
fn same(types: impl Iterator<Item = Option<Ty>>) -> Option<Ty> {
    let types: Vec<Option<Ty>> = types.collect();
    match types.split_first() {
        Some((first, rest)) if rest.iter().all(|t| t == first) => first.clone(),
        _ => None,
    }
}

/// `$n`'s number less one.
pub(crate) fn param(e: &Expr) -> Option<usize> {
    placeholder_name(e)?.parse::<usize>().ok()?.checked_sub(1)
}

/// The name of `e`, a placeholder (`$1`, `$name`), without its `$`, in parentheses or not.
fn placeholder_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Placeholder(p) => Some(p.strip_prefix('$').unwrap_or(p)),
            _ => None,
        },
        Expr::Nested(e) => placeholder_name(e),
        _ => None,
    }
}

/// Is `e` a placeholder (`$1`, `$name`), in parentheses or not?
pub(crate) fn placeholder(e: &Expr) -> bool { placeholder_name(e).is_some() }

/// What a placeholder compared with a uuid, or a jsonb, is wrapped in (`read_as`): each reads the value bound to it as that
/// column reads a string.
const READS: [&str; 2] = ["pondra_uuid", "pondra_jsonb"];

/// `e`, a placeholder compared with a column of type `ty` (a uuid or a jsonb), read as that column reads a string:
/// `pondra_uuid(CAST($1 AS TEXT))`, `pondra_jsonb(CAST($1 AS TEXT))`. The value bound to it is text first, so a placeholder is
/// wrapped only when its own value reads (`pg_casts::own_value_reads`); a number or a boolean sent beside it, whatever the
/// other values are, is left as written.
fn read_as(e: Expr, ty: &Ty) -> Expr {
    let text = Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(e), data_type: ast::DataType::Text, array: false, format: None };
    call(READS[if *ty == Ty::Uuid { 0 } else { 1 }], vec![text])
}

/// Is `e` a placeholder as `read_as` reads one? Its function reads a value bound typed as it reads the same value written in
/// (`routines::binds_typed`): as text.
pub(crate) fn read_placeholder(e: &Expr) -> bool {
    let Expr::Function(f) = e else { return false };
    let text = |a: &Expr| matches!(a, Expr::Cast { kind: ast::CastKind::Cast, expr, data_type: ast::DataType::Text, .. } if placeholder(expr));
    READS.contains(&object(&f.name).as_str()) && args(f).is_some_and(|a| matches!(a[..], [one] if text(one)))
}

/// A string literal's text.
fn string(e: &Expr) -> Option<&str> { crate::untyped::quoted(e) }

fn null(e: &Expr) -> bool { matches!(e, Expr::Value(v) if v.value == Value::Null) }

pub(crate) fn args(f: &ast::Function) -> Option<Vec<&Expr>> {
    let ast::FunctionArguments::List(l) = &f.args else { return None };
    l.args.iter().map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }).collect()
}

pub(crate) fn first_arg(f: &ast::Function) -> Option<&Expr> { args(f)?.first().copied() }

/// A name's last part, as SQL reads it.
fn last(n: &ObjectName) -> String { n.0.last().and_then(|p| p.as_ident()).map(ident).unwrap_or_default() }

/// The name an item without an alias goes by in a query around it: a column's own name. An expression has none of its
/// own, so it is named by its text after `UNNAMED` (`whole` refuses a row with such a column).
fn name_of(e: &Expr) -> String {
    match e {
        Expr::Identifier(i) => ident(i),
        Expr::CompoundIdentifier(p) => p.last().map(ident).unwrap_or_default(),
        e => format!("{UNNAMED}{e}"),
    }
}

/// The name of a column `e` is, and what qualifies it (`s.t.c`: `s.t`).
fn column_name(e: &Expr) -> Option<(Option<String>, String)> {
    match e {
        Expr::Identifier(i) => Some((None, ident(i))),
        Expr::CompoundIdentifier(p) if p.len() >= 2 => Some((Some(p[..p.len() - 1].iter().map(ident).collect::<Vec<_>>().join(".")), ident(&p[p.len() - 1]))),
        _ => None,
    }
}

/// Each of `rels` that has a column `c` (qualified by `q`), with that column. A bare name isn't a side's of a join that made
/// it one column (`share`).
fn holding<'r>(q: Option<&'r str>, c: &'r str, rels: &'r [Rel]) -> impl Iterator<Item = (&'r Rel, &'r (String, Option<Ty>, Option<Place>))> + 'r {
    let named = move |r: &&Rel| q.map_or_else(|| !r.shared.iter().any(|s| s == c), |q| r.names.iter().any(|n| n == q));
    rels.iter().filter(named).filter_map(move |r| Some((r, r.cols.as_ref()?.iter().find(|(n, ..)| n == c)?)))
}

/// Which table's column `e` is, where it is one as it stands: no expression's is.
fn place(e: &Expr, rels: &[Rel]) -> Option<Place> {
    if let Expr::Nested(e) = e {
        return place(e, rels);
    }
    let (q, c) = column_name(e)?;
    let all: Vec<_> = holding(q.as_deref(), &c, rels).collect();
    all.iter().find(|(r, _)| all.len() == 1 || !r.padded).and_then(|(_, (.., at))| *at)
}

/// `cols` under the names an alias gives them (`AS x(a, b)`), by place. None where it names more than are counted here: an item
/// is several columns then (`unnest` of a struct).
fn renamed(cols: Cols, aliases: &[ast::TableAliasColumnDef]) -> Option<Cols> {
    let known = aliases.len() <= cols.len();
    known.then(|| cols.into_iter().enumerate().map(|(i, (n, u, at))| (aliases.get(i).map_or(n, |a| ident(&a.name)), u, at)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known() -> Known {
        let t = vec![("id".to_string(), Some(Ty::Uuid)), ("name".to_string(), None), ("parent".to_string(), Some(Ty::Uuid)), ("doc".to_string(), Some(Ty::Json))];
        let o = vec![("id".to_string(), None), ("ref".to_string(), Some(Ty::Uuid)), ("b".to_string(), Some(Ty::Jsonb))];
        let m = Ty::Enum("mood".into());
        let w = vec![("v".to_string(), Some(Ty::Varchar(3))), ("m".to_string(), Some(m.clone())), ("v5".to_string(), Some(Ty::Varchar(5))), ("n".to_string(), Some(m))];
        let listed = |oid: u32, cols: Vec<(String, Option<Ty>)>| Some(cols.into_iter().zip(1..).map(|((c, t), n)| (c, t, Some((oid, n)))).collect::<Cols>());
        Known::from([("t".to_string(), listed(1, t)), ("s.o".to_string(), listed(2, o)), ("f".to_string(), None), ("w".to_string(), listed(3, w))])
    }

    fn cols(sql: &str) -> Vec<Option<Ty>> {
        let k = known();
        Trace::new(&k).statement(&one(sql).unwrap()).map(|c| c.into_iter().map(|(_, t, _)| t).collect()).unwrap_or_default()
    }

    /// Which table's column each column of an answer is, as Postgres 16 says it: through an alias, a subquery, a CTE and a join,
    /// and of no expression, a UNION's column among them.
    #[test]
    fn a_column_is_its_tables_only_as_it_stands() {
        let k = known();
        let places = |sql: &str| Trace::new(&k).statement(&one(sql).unwrap()).unwrap().into_iter().map(|(.., at)| at).collect::<Vec<_>>();
        for (sql, want) in [
            ("SELECT name AS n, (id), x.doc FROM t x", [Some((1, 2)), Some((1, 1)), Some((1, 4))]),
            ("SELECT id::uuid, coalesce(name, name), 1 FROM t", [None; 3]),
            ("SELECT q.a, q.b, r.b FROM (SELECT id, name || 'x' FROM t) q(a, b), s.o AS r", [Some((1, 1)), None, Some((2, 3))]),
            ("WITH c AS (SELECT v, m FROM w) SELECT m, v, upper(v) FROM c", [Some((3, 2)), Some((3, 1)), None]),
            ("SELECT id, name, ref FROM t JOIN s.o USING (id)", [Some((1, 1)), Some((1, 2)), Some((2, 2))]),
            ("SELECT id, name, ref FROM t RIGHT JOIN s.o USING (id)", [Some((2, 1)), Some((1, 2)), Some((2, 2))]),
            ("SELECT id, name, ref FROM t FULL JOIN s.o USING (id)", [None, Some((1, 2)), Some((2, 2))]),
            ("SELECT t.name, o.* EXCLUDE (id) FROM t JOIN s.o USING (id)", [Some((1, 2)), Some((2, 2)), Some((2, 3))]),
            ("SELECT id, name, parent FROM t UNION ALL SELECT id, name, parent FROM t", [None; 3]),
            ("SELECT * FROM s.o", [Some((2, 1)), Some((2, 2)), Some((2, 3))]),
            ("INSERT INTO s.o VALUES (1) RETURNING b, id, id + 1", [Some((2, 3)), Some((2, 1)), None]),
        ] {
            assert_eq!(places(sql), want, "{sql}");
        }
    }

    /// A join by names shows its one column first, once, in `*` (USING's in its order, a later join's before), so what an
    /// alias's list names by place, and a view's columns, are the answer's own; `t.*` has it as before.
    #[test]
    fn a_join_by_names_shows_its_column_once() {
        let k = known();
        let shown = |sql: &str| Trace::new(&k).statement(&one(sql).unwrap()).unwrap().into_iter().map(|(c, _, at)| (c, at.map_or(0, |(t, _)| t))).collect::<Vec<_>>();
        let list = |names: &str| names.split(' ').map(|n| n.split_once(':').map(|(c, t)| (c.to_string(), t.parse::<u32>().unwrap())).unwrap()).collect::<Vec<_>>();
        for (sql, want) in [
            ("SELECT * FROM t JOIN s.o USING (id)", "id:1 name:1 parent:1 doc:1 ref:2 b:2"),
            ("SELECT * FROM t NATURAL RIGHT JOIN s.o", "id:2 name:1 parent:1 doc:1 ref:2 b:2"),
            ("SELECT * FROM t FULL JOIN s.o USING (id)", "id:0 name:1 parent:1 doc:1 ref:2 b:2"),
            ("SELECT * FROM t JOIN s.o USING (id) JOIN t u USING (id, name)", "id:1 name:1 parent:1 doc:1 ref:2 b:2 parent:1 doc:1"),
            ("SELECT * FROM t JOIN s.o USING (id) JOIN t u USING (name)", "name:1 id:1 parent:1 doc:1 ref:2 b:2 id:1 parent:1 doc:1"),
            ("SELECT o.* FROM t JOIN s.o USING (id)", "id:2 ref:2 b:2"),
            // (a star's options: what is left out, an expression's column, another name)
            ("SELECT * EXCLUDE (b) REPLACE (ref + 1 AS ref) RENAME (id AS n) FROM s.o", "n:2 ref:0"),
            ("SELECT o.* RENAME (id AS b, b AS id) FROM s.o", "b:2 ref:2 id:2"),
            ("SELECT q.b, q.a FROM (SELECT * FROM s.o JOIN (SELECT name, id FROM t) t USING (id)) q(a, r, b, n)", "b:2 a:2"),
            // (a SEMI or ANTI join shows the one side it keeps, whose `id` is that side's own, first or not)
            ("SELECT * FROM t LEFT SEMI JOIN s.o USING (id)", "id:1 name:1 parent:1 doc:1"),
            ("SELECT * FROM (SELECT name, id FROM t) t LEFT ANTI JOIN s.o USING (id) JOIN s.o u ON true", "name:1 id:1 id:2 ref:2 b:2"),
            ("SELECT * FROM t RIGHT ANTI JOIN s.o ON t.id = o.ref", "id:2 ref:2 b:2"),
        ] {
            assert_eq!(shown(sql), list(want), "{sql}");
        }
        // (its ON still reads the side it doesn't show)
        assert_eq!(params("SELECT * FROM s.o LEFT SEMI JOIN t ON t.id = $1"), [0]);
        assert_eq!(cols("SELECT * FROM t x JOIN t y USING (id, doc)"), [Some(Ty::Uuid), Some(Ty::Json), None, Some(Ty::Uuid), None, Some(Ty::Uuid)]);
    }

    fn params(sql: &str) -> Vec<usize> { traced(sql).0 }

    /// The uuid parameters and the jsonb ones `sql` traces to, sorted.
    fn traced(sql: &str) -> (Vec<usize>, Vec<usize>) {
        let k = known();
        let t = Trace::new(&k);
        t.statement(&one(sql).unwrap());
        let sorted = |mut p: Vec<usize>| {
            p.sort();
            p
        };
        (sorted(t.params.into_inner()), sorted(t.jsonb_params.into_inner()))
    }

    #[test]
    fn traced_columns() {
        assert_eq!(cols("SELECT id, name, parent FROM t"), [Some(Ty::Uuid), None, Some(Ty::Uuid)]);
        assert_eq!(cols("SELECT * FROM t"), [Some(Ty::Uuid), None, Some(Ty::Uuid), Some(Ty::Json)]);
        assert_eq!(cols("SELECT x.id AS a, o.ref, o.id FROM t AS x JOIN s.o ON x.id = o.ref"), [Some(Ty::Uuid), Some(Ty::Uuid), None]);
        assert_eq!(cols("SELECT t.* FROM t, s.o"), [Some(Ty::Uuid), None, Some(Ty::Uuid), Some(Ty::Json)]);
        assert_eq!(cols("SELECT name::uuid, gen_random_uuid(), uuidv7(), 'x', CAST(name AS UUID) FROM t"), [Some(Ty::Uuid), Some(Ty::Uuid), Some(Ty::Uuid), None, Some(Ty::Uuid)]);
        assert_eq!(cols("SELECT doc, name::json, '{}'::json, CAST(name AS JSONB), pondra_json(name), json_get_json(doc, 'a') FROM t"), [Some(Ty::Json), Some(Ty::Json), Some(Ty::Json), Some(Ty::Jsonb), Some(Ty::Json), Some(Ty::Json)]);
        // (`->` and `#>` answer their document's type, json or jsonb; `->>` and `#>>` text; a text document has none)
        assert_eq!(cols("SELECT doc -> 'a', doc #> '{a}', doc ->> 'a', doc #>> '{a}', name -> 'a' FROM t"), [Some(Ty::Json), Some(Ty::Json), None, None, None]);
        assert_eq!(cols("SELECT b -> 'a', b -> 'a' -> 'b', (b #> '{a}') -> 0 FROM s.o"), [Some(Ty::Jsonb), Some(Ty::Jsonb), Some(Ty::Jsonb)]);
        assert_eq!(cols("SELECT json_object_field(doc, 'a'), jsonb_array_element(b, 0), pondra_json_path(doc, '{a}') FROM t, s.o"), [Some(Ty::Json), Some(Ty::Jsonb), Some(Ty::Json)]);
        assert_eq!(cols("WITH c AS (SELECT parent AS p FROM t) SELECT p FROM c"), [Some(Ty::Uuid)]);
        assert_eq!(cols("WITH c AS (SELECT doc FROM t) SELECT doc FROM c"), [Some(Ty::Json)]);
        assert_eq!(cols("SELECT q.a FROM (SELECT id FROM t) AS q(a)"), [Some(Ty::Uuid)]);
        assert_eq!(cols("SELECT id FROM t UNION ALL SELECT ref FROM s.o"), [Some(Ty::Uuid)]);
        assert_eq!(cols("SELECT id FROM t UNION ALL SELECT name FROM t"), [None]);
        assert_eq!(cols("SELECT id, name FROM t UNION ALL BY NAME SELECT name, id, doc FROM t"), [Some(Ty::Uuid), None, Some(Ty::Json)]); // (each beside its own name, the right's others after)
        // (a json and a jsonb side are two types: neither is kept)
        assert_eq!(cols("SELECT doc FROM t UNION ALL SELECT b FROM s.o"), [None]);
        assert_eq!(cols("SELECT coalesce(id, parent), coalesce(id, name), CASE WHEN true THEN id ELSE NULL END FROM t"), [Some(Ty::Uuid), None, Some(Ty::Uuid)]);
        // (unknown relations and ambiguous names mark nothing)
        assert_eq!(cols("SELECT * FROM f"), Vec::<Option<Ty>>::new());
        assert_eq!(cols("SELECT f.id FROM f, t"), [None]);
        assert_eq!(cols("SELECT id FROM t JOIN s.o USING (id)"), [None]);
        assert_eq!(cols("INSERT INTO t (id, name) VALUES ('a', 'b') RETURNING id, name"), [Some(Ty::Uuid), None]);
        assert_eq!(cols("UPDATE t AS x SET name = 'a' FROM s.o WHERE x.id = o.ref RETURNING x.*, o.ref"), [Some(Ty::Uuid), None, Some(Ty::Uuid), Some(Ty::Json), Some(Ty::Uuid)]);
        assert_eq!(cols("DELETE FROM t WHERE true RETURNING *"), [Some(Ty::Uuid), None, Some(Ty::Uuid), Some(Ty::Json)]);
    }

    #[test]
    fn traced_json_operators() {
        // (Postgres's JSON operators the generic dialect can't parse, `?`, `?|`, `?&`, read as Postgres reads them, so the
        // statement's columns keep their types: the one the port sends as json or jsonb)
        assert_eq!(cols("SELECT b FROM s.o WHERE b ? 'a'"), [Some(Ty::Jsonb)]);
        assert_eq!(cols("SELECT doc FROM t WHERE doc ?| array['a', 'b']"), [Some(Ty::Json)]);
        assert_eq!(cols("SELECT doc, id FROM t WHERE doc ?& array['a']"), [Some(Ty::Json), Some(Ty::Uuid)]);
        assert_eq!(cols("SELECT doc FROM t WHERE doc @> '{\"a\": 1}'"), [Some(Ty::Json)]);
    }

    #[test]
    fn traced_json_functions() {
        assert_eq!(cols("SELECT to_json(name), row_to_json(t), json_build_object('a', 1), json_agg(name), pondra_as_json(name), pondra_jsonb(name), to_jsonb(1), jsonb_agg(1), jsonb_set(b, '{a}', '1') FROM t, s.o"), [Some(Ty::Json), Some(Ty::Json), Some(Ty::Json), Some(Ty::Json), Some(Ty::Json), Some(Ty::Jsonb), Some(Ty::Jsonb), Some(Ty::Jsonb), Some(Ty::Jsonb)]);
        // (`#-` answers its document's type; `-` only a jsonb's: a number minus a number is no document)
        assert_eq!(cols("SELECT doc #- '{a}', b #- '{a}', b - 'a', name #- '{a}', doc - 'a', id - 1 FROM t, s.o"), [Some(Ty::Json), Some(Ty::Jsonb), Some(Ty::Jsonb), None, None, None]);
        assert_eq!(cols("SELECT jsonb_pretty(b), json_typeof(doc), upper(name) FROM t, s.o"), [None, None, None]);
        // (a subquery's one value is of its column's type, also inside COALESCE and CASE: how query builders nest a table's rows)
        assert_eq!(cols("SELECT (SELECT coalesce(json_agg(p), '[]') FROM (SELECT name FROM t WHERE t.id = o.ref) p), coalesce((SELECT jsonb_agg(name) FROM t), '[]'), CASE WHEN o.id = 1 THEN (SELECT id FROM t) END, (SELECT name FROM t) FROM s.o AS o"), [Some(Ty::Json), Some(Ty::Jsonb), Some(Ty::Uuid), None]);
        assert_eq!(rewrite_text("SELECT json_build_object('d', (SELECT doc FROM t)), (SELECT b FROM s.o) || '{\"a\": 1}'"), "SELECT json_build_object('d', pondra_as_json((SELECT doc FROM t))) AS \"json_build_object('d', (SELECT doc FROM t))\", jsonb_concat((SELECT b FROM s.o), '{\"a\": 1}') AS \"(SELECT b FROM s.o) || '{\"\"a\"\": 1}'\"");
    }

    #[test]
    fn traced_params() {
        assert_eq!(params("SELECT name FROM t WHERE id = $1 AND name = $2 OR $3 = parent"), [0, 2]);
        assert_eq!(params("SELECT * FROM t AS x WHERE x.id IN ($1, $2) AND x.name IN ($3)"), [0, 1]);
        assert_eq!(params("INSERT INTO t (name, id) VALUES ($1, $2), ($3, $4)"), [1, 3]);
        assert_eq!(params("INSERT INTO t VALUES ($1, $2, $3)"), [0, 2]);
        assert_eq!(params("UPDATE t SET parent = $1, name = $2 WHERE id = $3"), [0, 2]);
        assert_eq!(params("DELETE FROM s.o WHERE ref = $1 AND id = $2"), [0]);
        assert_eq!(params("SELECT name FROM t WHERE id = $1 UNION SELECT name FROM t WHERE parent <> $2"), [0, 1]);
        // (a json column's parameters are the client's type, not a uuid)
        assert_eq!(params("SELECT name FROM t WHERE doc = $1"), Vec::<usize>::new());
        // (a uuid compared in a CASE, and in a join's ON, is read as one as well)
        assert_eq!(params("SELECT CASE WHEN id = $1 THEN 1 END FROM t"), [0]);
        assert_eq!(params("SELECT 1 FROM t JOIN s.o ON o.ref = $1"), [0]);
        // (one compared with a jsonb column by equality is a jsonb, as its string would be read: not by an order, not a json's)
        let jsonb = |sql| traced(sql).1;
        assert_eq!(jsonb("SELECT id FROM s.o WHERE b = $1 OR $2 <> b OR b IN ($3, '[1]') OR b IS DISTINCT FROM ($4)"), [0, 1, 2, 3]);
        assert_eq!(jsonb("SELECT CASE b WHEN $1 THEN 1 END FROM s.o"), [0]);
        assert_eq!(jsonb("SELECT id FROM s.o WHERE b < $1 OR id = $2"), Vec::<usize>::new());
        assert_eq!(jsonb("SELECT name FROM t WHERE doc = $1"), Vec::<usize>::new());
    }

    /// What a Describe says besides (`json_params`), and the uuids beside a list or in an ON CONFLICT's SET.
    #[test]
    fn traced_params_a_describe_names() {
        let k = known();
        let json = |sql: &str| {
            let t = Trace::new(&k);
            t.statement(&one(sql).unwrap());
            let mut found = t.json_params.into_inner();
            found.sort_by_key(|(i, _)| *i);
            found
        };
        assert_eq!(json("INSERT INTO t (name, doc) VALUES ($1, $2)"), [(1, Ty::Json)]);
        assert_eq!(json("INSERT INTO s.o SELECT $1, $2, $3"), [(2, Ty::Jsonb)]);
        assert_eq!(json("UPDATE t SET doc = $1, name = $2 WHERE id = $3"), [(0, Ty::Json)]);
        assert_eq!(json("INSERT INTO s.o VALUES ('a', $1, '1') ON CONFLICT (id) DO UPDATE SET b = $2"), [(1, Ty::Jsonb)]);
        assert_eq!(json("SELECT id FROM s.o WHERE b @> $1 AND $2 <@ b AND b || $3 = '1'"), [(0, Ty::Jsonb), (1, Ty::Jsonb), (2, Ty::Jsonb)]);
        assert!(json("SELECT name || $1 FROM t").is_empty(), "a text's");
        assert_eq!(params("SELECT name FROM t WHERE id = ANY($1) AND name = ANY($2) AND parent <> ALL($3)"), [0, 2]);
        assert_eq!(params("INSERT INTO t (id) VALUES ('a') ON CONFLICT (id) DO UPDATE SET parent = $1, name = $2"), [0]);
    }

    #[test]
    fn types_by_name() {
        assert_eq!(Ty::of("uuid"), Some(Ty::Uuid));
        assert_eq!(Ty::of("jsonb"), Some(Ty::Jsonb));
        assert_eq!(Ty::of("varchar(3)"), Some(Ty::Varchar(3)));
        assert_eq!(Ty::of("text"), None);
        assert_eq!(Ty::Jsonb.name(), "jsonb");
        // (a field's mark names an enum by its type's name; a length is no part of the regtype's name)
        assert_eq!(Ty::marked("enum:s.mood"), Some(Ty::Enum("s.mood".into())));
        assert_eq!(Ty::marked(&Ty::Varchar(3).mark()), Some(Ty::Varchar(3)));
        assert_eq!(Ty::Varchar(3).name(), "character varying");
        assert_eq!(Ty::Enum("mood".into()).name(), "mood");
    }

    #[test]
    fn traced_lengths_and_enums() {
        let (v, m) = (Some(Ty::Varchar(3)), Some(Ty::Enum("mood".into())));
        assert_eq!(cols("SELECT v, m, w.v FROM w"), [v.clone(), m.clone(), v.clone()]);
        // (a function's answer is text; a choice keeps the type only where Postgres keeps the length: the same column's
        // type on every side, and no literal taken, which Postgres would hold as unbounded varchar or as the enum)
        assert_eq!(cols("SELECT upper(v), v || 'a', v::text, CAST(v AS VARCHAR(2)), nullif(v, 'a'), coalesce(v, v), coalesce(v, 'x'), coalesce(v, v5) FROM w"), [None, None, None, None, v.clone(), v.clone(), None, None]);
        assert_eq!(cols("SELECT coalesce(m, n), coalesce(m, 'happy'), CASE WHEN true THEN m ELSE n END, CASE WHEN true THEN v ELSE 'a' END FROM w"), [m.clone(), None, m.clone(), None]);
        assert_eq!(cols("SELECT v, m FROM w UNION ALL SELECT v, m FROM w"), [v.clone(), m]);
        assert_eq!(cols("SELECT v FROM w UNION ALL SELECT v5 FROM w"), [None]);
        assert_eq!(cols("WITH c AS (SELECT v AS x FROM w) SELECT x FROM c"), [v]);
        // (a `||` of one is text's operator, as for a text column; and its comparisons read no parameter as a uuid)
        assert_eq!(params("SELECT v FROM w WHERE v = $1 AND m = $2"), Vec::<usize>::new());
    }

    #[test]
    fn rewritten_by_place() {
        let k = known();
        let u = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
        let mut s = one(&format!("SELECT pg_typeof(id), pg_typeof(name), pg_typeof(uuidv7()) AS v, pg_typeof('x') FROM t WHERE id = '{u}' OR name = '{u}' OR parent IN ('{{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12}}', $1) UNION ALL SELECT pg_typeof(ref), 'x', 'y', 'z' FROM s.o")).unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), format!("SELECT 'uuid' AS \"pg_typeof(id)\", pg_typeof(name), 'uuid' AS v, pg_typeof('x') FROM t WHERE id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' OR name = '{u}' OR parent IN ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', $1) UNION ALL SELECT 'uuid' AS \"pg_typeof(ref)\", 'x', 'y', 'z' FROM s.o"));
        let mut s = one("SELECT pg_typeof(doc), pg_typeof(name) FROM t").unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), "SELECT 'json' AS \"pg_typeof(doc)\", pg_typeof(name) FROM t");
        let mut s = one("SELECT pg_typeof(b) FROM s.o").unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), "SELECT 'jsonb' AS \"pg_typeof(b)\" FROM s.o");
        // (wherever it stands in an expression, and in a WHERE)
        let mut s = one("SELECT pg_typeof(b)::text AS a, upper(pg_typeof(ref)) AS r FROM s.o WHERE pg_typeof(b) = 'jsonb'").unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), "SELECT 'jsonb'::TEXT AS a, upper('uuid') AS r FROM s.o WHERE 'jsonb' = 'jsonb'");
        let mut s = one(&format!("INSERT INTO t (name, id) VALUES ('{u}', '{u}'), ('x', 'nope')")).unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), format!("INSERT INTO t (name, id) VALUES ('{u}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), ('x', 'nope')"));
        let mut s = one(&format!("INSERT INTO t (parent, name) SELECT '{u}' AS p, '{u}' FROM s.o")).unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), format!("INSERT INTO t (parent, name) SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' AS p, '{u}' FROM s.o"));
        let mut s = one(&format!("UPDATE t SET parent = '{u}', name = '{u}'")).unwrap();
        assert!(rewritten(&k, &mut s).unwrap());
        assert_eq!(s.to_string(), format!("UPDATE t SET parent = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', name = '{u}'"));
        let mut s = one(&format!("SELECT name FROM t WHERE name = '{u}' AND id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'")).unwrap();
        assert!(!rewritten(&k, &mut s).unwrap()); // (a string compared with text, and a uuid already written its way)
    }

    /// `sql` rewritten, as its text (the statement as it is, when nothing changes).
    fn rewrite_text(sql: &str) -> String {
        let k = known();
        let mut s = one(sql).unwrap();
        rewritten(&k, &mut s).unwrap();
        s.to_string()
    }

    /// The SQLSTATE and the words of the refusal `sql` earns.
    fn refusal(sql: &str) -> (&'static str, String) {
        let k = known();
        let mut s = one(sql).unwrap();
        let e = rewritten(&k, &mut s).unwrap_err();
        (crate::codes::of(&e), e.to_string())
    }

    /// `t`'s whole row, as `pondra_row` makes it for the relation named `n`.
    fn t_row(n: &str) -> String {
        format!(r#"pondra_row('id', "{n}"."id", 'name', "{n}"."name", 'parent', "{n}"."parent", 'doc', pondra_as_json("{n}"."doc"))"#)
    }

    #[test]
    fn makes_json_gate() {
        assert!(makes_json("SELECT json_agg(x) FROM t"));
        assert!(makes_json("select TO_JSONB ( doc ) FROM t"));
        assert!(makes_json("SELECT json_build_object('a', 1)"));
        assert!(!makes_json("SELECT pondra_json_agg(array_agg(x), 'value') FROM t")); // (a rewrite's own name is no maker)
        assert!(!makes_json("SELECT doc::json, doc -> 'a' FROM t"));
    }

    #[test]
    fn json_column_in_a_builder() {
        assert_eq!(rewrite_text("SELECT json_build_object('id', name, 'doc', doc) FROM t"), r#"SELECT json_build_object('id', name, 'doc', pondra_as_json(doc)) AS "json_build_object('id', name, 'doc', doc)" FROM t"#);
        assert_eq!(rewrite_text("SELECT jsonb_build_array(b, doc -> 'a') FROM s.o, t"), r#"SELECT jsonb_build_array(pondra_as_jsonb(b), pondra_as_json(doc -> 'a')) AS "jsonb_build_array(b, doc -> 'a')" FROM s.o, t"#);
        assert_eq!(rewrite_text("SELECT to_json(doc) FROM t"), r#"SELECT to_json(pondra_as_json(doc)) AS "to_json(doc)" FROM t"#);
    }

    #[test]
    fn whole_rows_from_a_table_an_alias_a_cte_and_a_subquery() {
        assert_eq!(rewrite_text("SELECT json_agg(t) FROM t"), format!(r#"SELECT pondra_json_agg(array_agg({r}), 'row') AS "json_agg(t)" FROM t"#, r = t_row("t")));
        assert_eq!(rewrite_text("SELECT to_json(u), row_to_json(u) FROM t AS u"), format!(r#"SELECT to_json({r}) AS "to_json(u)", row_to_json({r}) AS "row_to_json(u)" FROM t AS u"#, r = t_row("u")));
        assert_eq!(rewrite_text("SELECT json_agg(x) FROM (SELECT id, name FROM t) x"), r#"SELECT pondra_json_agg(array_agg(pondra_row('id', "x"."id", 'name', "x"."name")), 'row') AS "json_agg(x)" FROM (SELECT id, name FROM t) x"#);
        assert_eq!(rewrite_text("WITH c AS (SELECT id, doc FROM t) SELECT to_json(c) FROM c"), r#"WITH c AS (SELECT id, doc FROM t) SELECT to_json(pondra_row('id', "c"."id", 'doc', pondra_as_json("c"."doc"))) AS "to_json(c)" FROM c"#);
    }

    /// A LATERAL JSON call in a FROM is a call, not a relation: the columns of the others are known beside it, so a bare
    /// value name is still rewritten (`pg_json_sets::sets`). Another LATERAL function is not one of those calls.
    #[test]
    fn a_lateral_json_call_is_a_call_not_a_relation() {
        assert!(names_its_columns(&one("SELECT e FROM t CROSS JOIN LATERAL jsonb_array_elements(t.doc) e").unwrap()));
        assert!(!names_its_columns(&one("SELECT e FROM t CROSS JOIN LATERAL generate_series(1, 2) e").unwrap()));
    }

    /// A derived table is no reason to leave the columns unnamed: a JSON call inside it names none, and `pg_json_sets`
    /// decides where a bare name in it may be a value.
    #[test]
    fn a_derived_table_names_its_columns() {
        assert!(names_its_columns(&one("SELECT 1 FROM (SELECT e FROM jsonb_array_elements('[1]') e) s").unwrap()));
    }

    /// A statement that holds another, and a MERGE: its source, its condition and what it writes.
    #[test]
    fn a_statement_in_another_and_a_merge_are_traced() {
        let made = r#"SELECT pondra_json_agg(array_agg(name), 'value') AS "json_agg(name)" FROM t"#;
        for of in ["EXPLAIN ", "EXPLAIN ANALYZE ", "PREPARE p AS ", "DECLARE c CURSOR WITH HOLD FOR "] {
            assert_eq!(rewrite_text(&format!("{of}SELECT json_agg(name) FROM t")), format!("{of}{made}"));
        }
        let id = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
        assert_eq!(
            rewrite_text(&format!(
                "MERGE INTO t USING (SELECT ref, to_json(b) AS j FROM s.o) AS q ON t.id = q.ref AND t.parent = '{id}' WHEN MATCHED AND t.id <> '{id}' THEN UPDATE SET parent = '{id}', name = to_json(t.doc) \
                 WHEN NOT MATCHED THEN INSERT (name, id) VALUES (to_json(q.j), '{id}')"
            )),
            format!(
                "MERGE INTO t USING (SELECT ref, to_json(pondra_as_jsonb(b)) AS j FROM s.o) AS q ON t.id = q.ref AND t.parent = '{id}' WHEN MATCHED AND t.id <> '{id}' THEN UPDATE SET parent = '{id}', name = to_json(pondra_as_json(t.doc)) \
                 WHEN NOT MATCHED THEN INSERT (name, id) VALUES (to_json(pondra_as_json(q.j)), '{id}')",
                id = id.to_lowercase()
            )
        );
    }

    #[test]
    fn a_column_named_like_its_table_stays_a_column() {
        assert_eq!(rewrite_text("SELECT json_agg(doc) FROM t AS doc"), r#"SELECT pondra_json_agg(array_agg(pondra_as_json(doc)), 'json') AS "json_agg(doc)" FROM t AS doc"#);
        assert_eq!(rewrite_text("SELECT to_json(name) FROM t AS name"), "SELECT to_json(name) FROM t AS name");
    }

    #[test]
    fn json_agg_keeps_its_order_filter_distinct_and_window() {
        assert_eq!(rewrite_text("SELECT json_agg(name ORDER BY name DESC) FROM t"), r#"SELECT pondra_json_agg(array_agg(name ORDER BY name DESC), 'value') AS "json_agg(name ORDER BY name DESC)" FROM t"#);
        assert_eq!(rewrite_text("SELECT json_agg(name) FILTER (WHERE id IS NOT NULL) FROM t"), r#"SELECT pondra_json_agg(array_agg(name) FILTER (WHERE id IS NOT NULL), 'value') AS "json_agg(name) FILTER (WHERE id IS NOT NULL)" FROM t"#);
        assert_eq!(rewrite_text("SELECT jsonb_agg(DISTINCT name), json_agg(name) OVER (PARTITION BY parent) FROM t"), r#"SELECT pondra_jsonb_agg(array_agg(DISTINCT name), 'value') AS "jsonb_agg(DISTINCT name)", pondra_json_agg(array_agg(name) OVER (PARTITION BY parent), 'value') AS "json_agg(name) OVER (PARTITION BY parent)" FROM t"#);
        // (jsonb's elements are its own text, so DISTINCT is fine and the element is printed as jsonb)
        assert_eq!(rewrite_text("SELECT jsonb_agg(DISTINCT b) FROM s.o"), r#"SELECT pondra_jsonb_agg(array_agg(DISTINCT pondra_as_jsonb(b)), 'json') AS "jsonb_agg(DISTINCT b)" FROM s.o"#);
    }

    #[test]
    fn json_object_agg_takes_its_key_and_value() {
        assert_eq!(rewrite_text("SELECT json_object_agg(name, doc), jsonb_object_agg(name, id ORDER BY name) FROM t"), r#"SELECT pondra_json_object_agg(array_agg(named_struct('k', name, 'v', pondra_as_json(doc))), 'json') AS "json_object_agg(name, doc)", pondra_jsonb_object_agg(array_agg(named_struct('k', name, 'v', id) ORDER BY name), 'value') AS "jsonb_object_agg(name, id ORDER BY name)" FROM t"#);
    }

    #[test]
    fn whole_rows_and_columns_inside_an_aggregate_both_change() {
        let expected = format!(r#"SELECT pondra_json_agg(array_agg({r}), 'row') AS "json_agg(t)", pondra_json_agg(array_agg(pondra_as_json(json_build_object('a', pondra_as_json(doc)))), 'json') AS "json_agg(json_build_object('a', doc))" FROM t"#, r = t_row("t"));
        assert_eq!(rewrite_text("SELECT json_agg(t), json_agg(json_build_object('a', doc)) FROM t"), expected);
        assert_eq!(rewrite_text("SELECT json_build_object('n', name, 'row', t) FROM t AS t"), format!(r#"SELECT json_build_object('n', name, 'row', {r}) AS "json_build_object('n', name, 'row', t)" FROM t AS t"#, r = t_row("t")));
    }

    #[test]
    fn a_maker_in_a_where_is_changed() {
        assert_eq!(rewrite_text("SELECT id FROM t WHERE json_build_object('d', doc)::text <> '{}'"), "SELECT id FROM t WHERE json_build_object('d', pondra_as_json(doc))::TEXT <> '{}'");
    }

    #[test]
    fn a_table_or_materialized_view_made_from_a_query_changes_its_makers() {
        // (both run their query when they are made, so their makers change then; a plain view is changed where it is read)
        let made = rewrite_text("CREATE TABLE d AS SELECT name, json_agg(name) AS names FROM t GROUP BY name");
        assert!(made.contains("pondra_json_agg(array_agg(name), 'value') AS names") && !made.contains("json_agg(name)"), "{made}");
        let view = rewrite_text("CREATE MATERIALIZED VIEW m AS SELECT json_agg(x) AS j FROM (SELECT id, name FROM t) x");
        assert!(view.contains(r#"pondra_json_agg(array_agg(pondra_row('id', "x"."id", 'name', "x"."name")), 'row') AS j"#), "{view}");
        let plain = rewrite_text("CREATE VIEW v AS SELECT json_agg(name) AS names FROM t");
        assert!(plain.contains("json_agg(name) AS names") && !plain.contains("pondra_"), "{plain}");
    }

    #[test]
    fn a_row_an_outer_join_pads_is_null_where_postgres_pads_it() {
        // (LEFT pads its joined side, RIGHT the sides before it, FULL both; an inner join's row is an object as before)
        let left = rewrite_text("SELECT json_agg(c), json_agg(t) FROM t LEFT JOIN s.o AS c ON c.ref = t.id");
        assert!(left.contains(r#"pondra_as_json(CASE WHEN "c"."id" IS NULL AND "c"."ref" IS NULL AND "c"."b" IS NULL THEN NULL ELSE pondra_row("#), "{left}");
        assert_eq!(left.matches("CASE WHEN").count(), 1, "{left}");
        let right = rewrite_text("SELECT json_agg(t) FROM t RIGHT JOIN s.o AS c ON c.ref = t.id");
        assert!(right.contains(r#"pondra_as_json(CASE WHEN "t"."id" IS NULL AND "t"."name" IS NULL AND "t"."parent" IS NULL AND "t"."doc" IS NULL THEN NULL ELSE pondra_row("#), "{right}");
        assert!(!rewrite_text("SELECT json_agg(c) FROM t RIGHT JOIN s.o AS c ON c.ref = t.id").contains("CASE"));
        let full = rewrite_text("SELECT json_agg(t), json_agg(c) FROM t FULL JOIN s.o AS c ON c.ref = t.id");
        assert_eq!(full.matches("CASE WHEN").count(), 2, "{full}");
        let inner = rewrite_text("SELECT json_agg(c) FROM t JOIN s.o AS c ON c.ref = t.id");
        assert!(!inner.contains("CASE") && inner.contains(r#"pondra_row('id', "c"."id", 'ref', "c"."ref", 'b', pondra_as_jsonb("c"."b"))"#), "{inner}");
        // (a join in parentheses passes the outer join's padding to both of its relations)
        let nested = rewrite_text("SELECT json_agg(c), json_agg(u) FROM t LEFT JOIN (s.o AS c JOIN t AS u ON u.id = c.ref) ON c.ref = t.id");
        assert_eq!(nested.matches("CASE WHEN").count(), 2, "{nested}");
        let sub = rewrite_text("SELECT json_agg(x) FROM t LEFT JOIN (SELECT id, name FROM t) AS x ON x.id = t.id");
        assert!(sub.contains(r#"pondra_as_json(CASE WHEN "x"."id" IS NULL AND "x"."name" IS NULL THEN NULL ELSE pondra_row('id', "x"."id", 'name', "x"."name") END)"#), "{sub}");
        let once = rewrite_text("SELECT json_agg(c) FROM t LEFT JOIN s.o AS c ON c.ref = t.id");
        assert_eq!(rewrite_text(&once), once);
    }

    #[test]
    fn whole_row_refused_by_name() {
        assert_eq!(refusal("SELECT json_agg(t) FROM (SELECT upper(name) FROM t) t"), ("0A000", "json_agg(t) of a whole row needs a name for each of t's columns: give upper(name) an alias".to_string()));
        assert_eq!(refusal("SELECT json_agg(f) FROM f"), ("0A000", "json_agg(f) of a whole row needs f's columns: name them, as json_build_object('a', f.a, …)".to_string()));
        // (an item that is several columns: how many isn't known here, so none is left out)
        for q in ["SELECT COLUMNS('id|name'), parent FROM t) f(a, b, c", "SELECT COLUMNS('id|name'), parent FROM t) f(a, b", "SELECT sum(COLUMNS(*)) FROM t) f(a", "SELECT unnest(named_struct('a', 1, 'b', 2)), 5) f(a, b, c"] {
            assert_eq!(refusal(&format!("SELECT to_json(f) FROM ({q})")).0, "0A000", "{q}");
        }
        assert_eq!(refusal("SELECT json_agg(DISTINCT doc) FROM t"), ("42883", "could not identify an equality operator for type json".to_string()));
        assert_eq!(refusal("SELECT json_object_agg(doc, name) FROM t"), ("22023", "key value must be scalar, not array, composite, or json".to_string()));
    }

    /// A VALUES list in a FROM names its columns column1, column2, … (or its alias's names), so a whole row of it is made. Its
    /// columns' JSON type is kept past a NULL, and a plain select of it or a count of its rows is as it was.
    #[test]
    fn a_values_list_is_a_whole_row_with_its_columns_named() {
        let row = r#"pondra_row('x', "t"."x", 'y', "t"."y")"#;
        assert!(rewrite_text("SELECT row_to_json(t) FROM (VALUES (1, 'a')) t(x, y)").contains(row));
        assert!(rewrite_text("WITH t(x, y) AS (VALUES (1, 'a')) SELECT json_agg(t) FROM t").contains(&format!("array_agg({row})")));
        assert!(rewrite_text("SELECT to_json(t) FROM (VALUES (1, 'a')) t(x)").contains(r#"pondra_row('x', "t"."x", 'column2', "t"."column2")"#));
        assert!(rewrite_text("SELECT row_to_json(t) FROM (VALUES (1, 'a')) t").contains(r#"pondra_row('column1', "t"."column1", 'column2', "t"."column2")"#));
        assert!(rewrite_text("SELECT row_to_json(t) FROM (VALUES (NULL), ('{\"a\":1}'::json)) t(j)").contains(r#"pondra_as_json("t"."j")"#));
        assert!(!rewrite_text("SELECT t FROM (VALUES (1, 'a')) t(x, y)").contains("pondra_row"));
        assert!(!rewrite_text("SELECT count(t.*) FROM (VALUES (1, 'a')) t(x, y)").contains("pondra_row"));
    }

    #[test]
    fn coalesce_and_case_let_a_literal_take_json() {
        assert_eq!(cols("SELECT coalesce(doc, '{}'), CASE WHEN name = 'a' THEN '[]' ELSE doc END, coalesce(json_agg(name), '[]') FROM t"), [Some(Ty::Json), Some(Ty::Json), Some(Ty::Json)]);
        assert_eq!(cols("SELECT coalesce(name, 'x') FROM t"), [None]);
        assert_eq!(rewrite_text("SELECT coalesce(json_agg(name), '[]') FROM t"), r#"SELECT coalesce(pondra_json_agg(array_agg(name), 'value'), '[]') AS "coalesce(json_agg(name), '[]')" FROM t"#);
    }

    #[test]
    fn a_second_rewrite_changes_nothing() {
        for sql in ["SELECT json_agg(t) FROM t", "SELECT json_build_object('d', doc), json_agg(json_build_object('a', doc)) FROM t", "SELECT coalesce(json_agg(name), '[]') FROM t", "SELECT jsonb_agg(DISTINCT b) FROM s.o", "SELECT json_object_agg(name, doc) FROM t", "SELECT o.b || '{\"c\": 3}' || '{}' FROM s.o AS o", "SELECT json_build_object('d', o.b || '{}') FROM s.o AS o"] {
            let once = rewrite_text(sql);
            assert_eq!(rewrite_text(&once), once, "{sql}");
        }
    }

    #[test]
    fn a_statement_without_makers_stays_as_it_is() {
        assert_eq!(rewrite_text("SELECT name, id, doc FROM t WHERE name = 'x' AND doc IS NOT NULL"), "SELECT name, id, doc FROM t WHERE name = 'x' AND doc IS NOT NULL");
    }

    /// A string a jsonb column is compared with is read as jsonb's text, on either side of `=`, `<>`, `IN` and `IS DISTINCT
    /// FROM`: `b = '{ "b" : 1, "a" : 2 }'` finds `{"a": 2, "b": 1}`, and a second rewrite changes nothing. A string that isn't
    /// JSON is refused 22P02. A json column, a text column and an order comparison keep their strings as written.
    #[test]
    fn a_string_compared_with_a_jsonb_column_is_read_as_jsonb() {
        let (doc, read) = ("'{ \"b\" : 1, \"a\" : 2 }'", "'{\"a\": 2, \"b\": 1}'");
        for (sql, want) in [
            (format!("SELECT id FROM s.o WHERE b = {doc}"), format!("SELECT id FROM s.o WHERE b = {read}")),
            (format!("SELECT id FROM s.o WHERE {doc} = b"), format!("SELECT id FROM s.o WHERE {read} = b")),
            (format!("SELECT id FROM s.o WHERE b <> {doc}"), format!("SELECT id FROM s.o WHERE b <> {read}")),
            (format!("SELECT id FROM s.o WHERE b IN ({doc}, '[1]')"), format!("SELECT id FROM s.o WHERE b IN ({read}, '[1]')")),
            (format!("SELECT id FROM s.o WHERE b IS DISTINCT FROM {doc}"), format!("SELECT id FROM s.o WHERE b IS DISTINCT FROM {read}")),
        ] {
            assert_eq!(rewrite_text(&sql), want, "{sql}");
            assert_eq!(rewrite_text(&want), want, "{want}");
        }
        assert_eq!(refusal("SELECT id FROM s.o WHERE b = 'x'").0, "22P02");
        for sql in ["SELECT id FROM s.o WHERE b < '{ \"a\" : 1 }'", "SELECT id FROM t WHERE doc = '{ \"b\" : 1, \"a\" : 2 }'", "SELECT id FROM t WHERE name = '{ \"b\" : 1 }'"] {
            assert_eq!(rewrite_text(sql), sql);
        }
    }

    /// A placeholder a uuid is compared with (by any comparison), or a jsonb is by equality, is read as that column reads a
    /// string, wrapped where it stands: `id = $1` bound to 'A0EE…' finds `a0ee…`, as `id = 'A0EE…'` does, whatever door binds
    /// it. A second rewrite changes nothing. One compared with text, a json or a jsonb by an order, one written into a
    /// column (its value is cast to the column) and one that is a call's argument stay as written.
    #[test]
    fn a_placeholder_compared_with_a_uuid_or_a_jsonb_is_read_as_a_string_there_is() {
        let read = |p: &str, f: &str| format!("{f}(CAST({p} AS TEXT))");
        let (u, j) = (|p: &str| read(p, "pondra_uuid"), |p: &str| read(p, "pondra_jsonb"));
        // (while its own value would be read were it written there: `pg_casts::own_value_reads`; every name the cases use is read in both)
        let all = || vec!["1".to_string(), "2".into(), "u".into(), "doc".into()];
        let with = |r: crate::pg_casts::Read, sql: &str| crate::pg_casts::PLACED_READ.sync_scope(r, || self::rewrite_text(sql));
        let rewrite_text = |sql: &str| with(crate::pg_casts::Read { uuid: all(), jsonb: all() }, sql);
        assert_eq!(self::rewrite_text("SELECT name FROM t WHERE id = $1"), "SELECT name FROM t WHERE id = $1", "no value read there: as it was");
        for (sql, want) in [
            ("SELECT name FROM t WHERE id = $1".to_string(), format!("SELECT name FROM t WHERE id = {}", u("$1"))),
            ("SELECT name FROM t WHERE $1 <> id AND parent < $2".to_string(), format!("SELECT name FROM t WHERE {} <> id AND parent < {}", u("$1"), u("$2"))),
            ("SELECT name FROM t WHERE id IN ($1, $u) OR parent IS DISTINCT FROM ($2)".to_string(), format!("SELECT name FROM t WHERE id IN ({}, {}) OR parent IS DISTINCT FROM {}", u("$1"), u("$u"), u("($2)"))),
            ("SELECT id FROM s.o WHERE b = $doc OR b IN ($1, '[1]') OR CASE b WHEN $2 THEN true END".to_string(), format!("SELECT id FROM s.o WHERE b = {} OR b IN ({}, '[1]') OR CASE b WHEN {} THEN true END", j("$doc"), j("$1"), j("$2"))),
            ("SELECT 1 FROM t JOIN s.o ON o.ref = $1 WHERE t.name = $2".to_string(), format!("SELECT 1 FROM t JOIN s.o ON o.ref = {} WHERE t.name = $2", u("$1"))),
        ] {
            assert_eq!(rewrite_text(&sql), want, "{sql}");
            assert_eq!(rewrite_text(&want), want, "{want}");
        }
        for sql in ["SELECT id FROM t WHERE name = $1 AND doc = $2", "SELECT id FROM s.o WHERE b < $1", "UPDATE t SET parent = $1 WHERE name = $2", "INSERT INTO t (id) VALUES ($1)", "SELECT id FROM t WHERE id = upper($1)"] {
            assert_eq!(rewrite_text(sql), sql);
        }
        // (each placeholder by its own value: a uuid-read `$2` alone, a jsonb-read `$1` alone; a uuid-read value met by a jsonb column stays as written)
        let only = |uuid: &[&str], jsonb: &[&str]| crate::pg_casts::Read { uuid: uuid.iter().map(|n| n.to_string()).collect(), jsonb: jsonb.iter().map(|n| n.to_string()).collect() };
        assert_eq!(with(only(&["2"], &[]), "SELECT name FROM t WHERE parent = $1 OR id = $2"), format!("SELECT name FROM t WHERE parent = $1 OR id = {}", u("$2")));
        assert_eq!(with(only(&[], &["1"]), "SELECT id FROM s.o WHERE b = $1 OR b = $2"), format!("SELECT id FROM s.o WHERE b = {} OR b = $2", j("$1")));
        assert_eq!(with(only(&["1"], &[]), "SELECT id FROM s.o WHERE b = $1"), "SELECT id FROM s.o WHERE b = $1");
        assert_eq!(with(only(&[], &["1"]), "SELECT name FROM t WHERE id = $1"), "SELECT name FROM t WHERE id = $1");
        let reads = |sql: &str| crate::walk::visit_expressions(&one(sql).unwrap(), |e| if read_placeholder(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
        assert!(reads(&format!("SELECT 1 FROM t WHERE id = {}", u("$1"))) && reads(&format!("SELECT 1 FROM t WHERE b = {}", j("($a)"))));
        for not in ["pondra_uuid($1)", "pondra_uuid(CAST($1 AS TEXT), true)", "pondra_json(CAST($1 AS TEXT))", "pondra_uuid(CAST('x' AS TEXT))", "pondra_uuid(TRY_CAST($1 AS TEXT))", "pondra_uuid(CAST($1 AS INT))"] {
            assert!(!reads(&format!("SELECT 1 FROM t WHERE id = {not}")), "{not}");
        }
    }

    /// `left || right` over `t AS x` (x.doc json, x.id uuid, x.name text) and `s.o AS o` (o.b jsonb): changed, or refused.
    fn concat_of_pair(left: &str, right: &str) -> Result<String, (&'static str, String)> {
        let k = known();
        let mut s = one(&format!("SELECT {left} || {right} FROM t AS x, s.o AS o")).unwrap();
        match rewritten(&k, &mut s) {
            Ok(_) => Ok(s.to_string()),
            Err(e) => Err((crate::codes::of(&e), e.to_string())),
        }
    }

    #[test]
    fn concat_of_each_operand_type_as_postgres_has_it() {
        // jsonb with jsonb, or with an untyped literal or NULL: jsonb's operator, both ways round (a literal the text of no
        // JSON is 22P02 when it is parsed, as Postgres parses it: `'x'` beside jsonb)
        for (l, r) in [("o.b", "o.b"), ("o.b", "'{\"c\": 3}'"), ("'{\"c\": 3}'", "o.b"), ("o.b", "NULL"), ("NULL", "o.b"), ("o.b", "'x'"), ("'x'", "o.b")] {
            assert!(concat_of_pair(l, r).is_ok_and(|s| s.contains("jsonb_concat(")), "{l} || {r}");
        }
        // json with an untyped literal, and anything that is text or unknown to the trace: text, as it was
        for (l, r) in [("x.doc", "'{}'"), ("'{}'", "x.doc"), ("x.doc", "x.name"), ("o.b", "x.name"), ("x.name", "o.b"), ("'x'", "'y'"), ("'x'", "x.id"), ("'x'", "1"), ("x.name", "x.id")] {
            assert!(concat_of_pair(l, r).is_ok_and(|s| !s.contains("jsonb_concat(")), "{l} || {r}");
        }
        // the operators Postgres lacks, with its words
        for (l, r, words) in [
            ("x.doc", "x.doc", "operator does not exist: json || json"),
            ("x.doc", "o.b", "operator does not exist: json || jsonb"),
            ("o.b", "x.doc", "operator does not exist: jsonb || json"),
            ("o.b", "1", "operator does not exist: jsonb || integer"),
            ("1", "o.b", "operator does not exist: integer || jsonb"),
            ("o.b", "1.5", "operator does not exist: jsonb || numeric"),
            ("o.b", "TRUE", "operator does not exist: jsonb || boolean"),
            ("o.b", "CAST(1 AS BIGINT)", "operator does not exist: jsonb || bigint"),
            ("o.b", "-1", "operator does not exist: jsonb || integer"),
            ("o.b", "x.id", "operator does not exist: jsonb || uuid"),
            ("x.id", "o.b", "operator does not exist: uuid || jsonb"),
            ("x.doc", "x.id", "operator does not exist: json || uuid"),
            ("x.doc", "CAST(1 AS INT)", "operator does not exist: json || integer"),
        ] {
            assert_eq!(concat_of_pair(l, r), Err(("42883", words.to_string())), "{l} || {r}");
        }
    }

    #[test]
    fn concat_nests_and_is_found_in_every_place_a_walk_reaches() {
        // a chain: both of its operators are jsonb's, the inner one is the left side of the outer
        assert!(rewrite_text("SELECT o.b || '{\"c\": 3}' || '{\"d\": 4}' FROM s.o AS o").contains("jsonb_concat(jsonb_concat(o.b, '{\"c\": 3}'), '{\"d\": 4}')"));
        // (each operator is its own: a jsonb with an untyped literal is jsonb's, whatever the literal says, as Postgres takes it)
        assert_eq!(rewrite_text("SELECT o.b || '{}' || o.b || 'x' FROM s.o AS o").matches("jsonb_concat(").count(), 3);
        assert_eq!(rewrite_text("SELECT o.b || '{}' FROM s.o AS o").matches("jsonb_concat(").count(), 1);
        // UPDATE's SET and RETURNING, a WHERE, an INSERT … SELECT, a CTE, a subquery in FROM, a materialized view
        assert_eq!(rewrite_text("UPDATE s.o AS o SET b = o.b || '{\"x\": 1}' WHERE o.b || '{}' IS NOT NULL RETURNING o.b || '{}'").matches("jsonb_concat(").count(), 3);
        assert_eq!(rewrite_text("INSERT INTO s.o (b) SELECT o.b || '{\"y\": 2}' FROM s.o AS o").matches("jsonb_concat(").count(), 1);
        assert!(rewrite_text("WITH c AS (SELECT o.b || '{}' AS d FROM s.o AS o) SELECT d FROM c").contains("jsonb_concat(o.b, '{}')"));
        assert!(rewrite_text("SELECT d FROM (SELECT o.b || '{}' AS d FROM s.o AS o) AS q").contains("jsonb_concat(o.b, '{}')"));
        assert!(rewrite_text("CREATE MATERIALIZED VIEW m AS SELECT o.b || '{}' AS d FROM s.o AS o").contains("jsonb_concat(o.b, '{}')"));
        // a maker's argument: the concatenation is the JSON it nests, wrapped as jsonb's makers wrap one
        assert!(rewrite_text("SELECT json_build_object('d', o.b || '{}') FROM s.o AS o").contains("pondra_as_jsonb(jsonb_concat(o.b, '{}'))"));
        // a plain view is changed where it is read, not when it is made; a text concatenation changes nothing
        assert!(!rewrite_text("CREATE VIEW v AS SELECT o.b || '{}' AS d FROM s.o AS o").contains("jsonb_concat"));
        assert_eq!(rewrite_text("SELECT x.name || '{}' FROM t AS x"), "SELECT x.name || '{}' FROM t AS x");
        // a refusal in a WHERE is refused before anything changes
        assert_eq!(refusal("SELECT x.id FROM t AS x, s.o AS o WHERE x.doc || o.b IS NULL").0, "42883");
    }

    /// A comparison is noted in a join's ON, a CASE, an item and a simple CASE, as it is in a WHERE: a jsonb is read as its text, a
    /// uuid spelled as the column holds it. A comparison of a text column is left as written.
    #[test]
    fn a_comparison_is_noted_in_a_join_a_case_and_an_item() {
        let (doc, read) = (r#"'{ "b" : 1, "a" : 2 }'"#, r#"'{"a": 2, "b": 1}'"#);
        assert!(rewrite_text(&format!("SELECT t.id FROM t JOIN s.o AS o ON o.b = {doc}")).contains(&format!("ON o.b = {read}")));
        assert!(rewrite_text(&format!("SELECT CASE WHEN o.b = {doc} THEN 1 END FROM s.o AS o")).contains(&format!("WHEN o.b = {read} THEN 1")));
        assert!(rewrite_text(&format!("SELECT CASE o.b WHEN {doc} THEN 1 END FROM s.o AS o")).contains(&format!("CASE o.b WHEN {read} THEN 1")));
        assert!(rewrite_text(&format!("SELECT o.b = {doc} FROM s.o AS o")).contains(&format!("SELECT o.b = {read} AS")));
        let (u, spelled) = ("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        assert!(rewrite_text(&format!("SELECT 1 FROM t JOIN s.o AS o ON o.ref = '{u}'")).contains(&format!("ON o.ref = '{spelled}'")));
        assert!(rewrite_text(&format!("SELECT CASE WHEN id = '{u}' THEN 1 END FROM t")).contains(&format!("WHEN id = '{spelled}'")));
        assert!(rewrite_text(&format!("SELECT id = '{u}' FROM t")).contains(&format!("SELECT id = '{spelled}' AS")));
        assert_eq!(rewrite_text("SELECT CASE name WHEN 'x' THEN 1 END FROM t"), "SELECT CASE name WHEN 'x' THEN 1 END FROM t");
        // (between two; and beside a uuid among the values a call or a CASE gives one of)
        for (sql, is) in [
            ("SELECT 1 FROM t WHERE id BETWEEN '{u}' AND '{u}'", "SELECT 1 FROM t WHERE id BETWEEN '{s}' AND '{s}'"),
            ("SELECT 1 FROM t WHERE coalesce(id, '{u}') = '{u}'", "SELECT 1 FROM t WHERE coalesce(id, '{s}') = '{s}'"),
            ("SELECT 1 FROM t WHERE coalesce(name, '{u}') = '{u}'", "SELECT 1 FROM t WHERE coalesce(name, '{u}') = '{u}'"),
            ("SELECT 1 FROM t WHERE nullif(id, '{u}') IS NULL", "SELECT 1 FROM t WHERE nullif(id, '{s}') IS NULL"),
            ("SELECT 1 FROM t WHERE CASE WHEN name = '{u}' THEN '{u}' ELSE id END = '{u}'", "SELECT 1 FROM t WHERE CASE WHEN name = '{u}' THEN '{s}' ELSE id END = '{s}'"),
        ] {
            let filled = |text: &str| text.replace("{u}", u).replace("{s}", spelled);
            assert_eq!(rewrite_text(&filled(sql)), filled(is));
        }
    }
}
