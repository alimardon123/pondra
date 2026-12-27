//! Where JSON is inside a value. JSON is text whose field carries a mark (`pg_functions::MARK`), and a list, a struct or a
//! map is made of its items' types alone, so the mark is lost in one: `array_to_json(array_agg(row_to_json(t)))` wrote each
//! row as a string (`["{\"a\":1}"]`), where Postgres and DuckDB write `[{"a":1}]`. `Inside` follows each argument of a
//! function that makes JSON back to what it was made of, through the plan's steps, and gives the call its arguments' fields
//! with the marks where the JSON is (`pg_json_make::with_fields`). Nothing else of the plan changes: a list of JSON is a
//! list of text to every other function, and to a client.
use crate::pg_json::is_text;
use crate::pg_json_make::{field_marked, input_schema, is_json_field, jsonb_text_if, makes, with_fields};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, DFSchemaRef, Result, ScalarValue};
use datafusion::logical_expr::expr::{HigherOrderFunction, Lambda, ScalarFunction};
use datafusion::logical_expr::{Distinct, Expr, ExprSchemable, JoinType, LogicalPlan, WindowFunctionDefinition};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::Arc;

/// Gives each call of a function that makes JSON the marks inside its arguments. After type coercion, which gives an
/// argument its type.
#[derive(Debug)]
pub struct Inside;

impl AnalyzerRule for Inside {
    fn name(&self) -> &str { "pondra_json_inside" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans make no JSON: they are handed back as they came, never rebuilt)
        if !crate::optimize::any_step(&plan, &mut |p| crate::optimize::any_expr(p, &mut calls)) {
            return Ok(plan);
        }
        crate::optimize::plans_told(plan, &mut |plan| {
            if !crate::optimize::any_expr(&plan, &mut calls) {
                return Ok(Transformed::no(plan));
            }
            let inputs: Vec<LogicalPlan> = plan.inputs().into_iter().cloned().collect();
            let from = From { schema: input_schema(&plan), inputs: inputs.iter().collect(), known: &Known::default(), lambda: false };
            crate::optimize::named_exprs(plan, &mut |e| crate::optimize::expr_up(e, &mut |e| Ok(told(e, &from))))
        })
        .data()
    }
}

/// Whether `e` calls a function that makes JSON of an argument that may hold some, or a lambda, which may hold such a call.
fn calls(e: &Expr) -> bool {
    match e {
        Expr::ScalarFunction(f) => makes(&f.func) && !f.args.is_empty(),
        Expr::AggregateFunction(a) => crate::duck_json::groups(&a.func),
        Expr::WindowFunction(w) => matches!(&w.fun, WindowFunctionDefinition::AggregateUDF(f) if crate::duck_json::groups(f)),
        Expr::HigherOrderFunction(_) => true,
        _ => false,
    }
}

/// The columns already followed, each by its step and its place there: one read in many places is followed once.
type Known = RefCell<HashMap<(*const LogicalPlan, usize), FieldRef>>;

/// What a step's expressions read: its inputs, and their columns as one schema.
struct From<'a> {
    schema: DFSchemaRef,
    inputs: Vec<&'a LogicalPlan>,
    known: &'a Known,
    /// Whether what is read is a lambda's body whose variable has its marks only while its calls are told (`told`): what an
    /// argument's own field says is given to the call too.
    lambda: bool,
}

/// `e`, a call told its arguments' marks where some are inside them, or lost on their way to it.
fn told(mut e: Expr, from: &From<'_>) -> Transformed<Expr> {
    if !calls(&e) {
        return Transformed::no(e);
    }
    match &mut e {
        // (`list_transform(docs, x -> to_json(x))`: the calls in the lambda are told once more, with what its `x` is)
        Expr::HigherOrderFunction(f) => {
            let Some((at, item)) = read_by(f, from) else { return Transformed::no(e) };
            let Expr::Lambda(l) = &mut f.args[at] else { return Transformed::no(e) };
            let was = Cell::new(None);
            let body = named(l, &mut |own| {
                was.set(Some(own.clone()));
                marked(own, &item)
            });
            let within = From { schema: from.schema.clone(), inputs: from.inputs.clone(), known: from.known, lambda: true };
            let Some(Ok(body)) = body.map(|b| crate::optimize::expr_up(b, &mut |e| Ok(told(e, &within)))) else { return Transformed::no(e) };
            if !body.transformed {
                return Transformed::no(e);
            }
            // (its variable is again as the function gives it: a call holds what it was told)
            *l.body = body.data;
            let was = was.take();
            if let Some(body) = named(l, &mut |own| was.clone().unwrap_or_else(|| own.clone())) {
                *l.body = body;
            }
        }
        Expr::ScalarFunction(f) => {
            let Some((fields, true)) = marks(&f.args, from) else { return Transformed::no(e) };
            f.func = Arc::new(with_fields(&f.func, fields).expect("a function that makes JSON"));
        }
        // (`json_group_array(x)` reads its rows by their field alone: it is given each value as JSON)
        Expr::AggregateFunction(a) => {
            if !quoted(&mut a.params.args, from) {
                return Transformed::no(e);
            }
        }
        Expr::WindowFunction(w) => {
            if !quoted(&mut w.params.args, from) {
                return Transformed::no(e);
            }
        }
        _ => return Transformed::no(e),
    }
    Transformed::yes(e)
}

/// Writes the value among `args`, `json_group_array`'s or `json_group_object`'s, as JSON where it holds some. Whether it did.
fn quoted(args: &mut [Expr], from: &From<'_>) -> bool {
    let Some(last) = args.last_mut() else { return false };
    let Some((fields, true)) = marks(std::slice::from_ref(last), from) else { return false };
    let quote = with_fields(&crate::duck_json::quote(), fields).expect("a function that makes JSON");
    *last = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(quote), vec![std::mem::take(last)]));
    true
}

/// Each argument's field with its marks, and whether any has more than its own field says. None where a type can't be told.
fn marks(args: &[Expr], from: &From<'_>) -> Option<(Vec<FieldRef>, bool)> {
    let mut more = false;
    let fields = args.iter().map(|a| {
        let own = a.to_field(&*from.schema).ok()?.1;
        let found = of(a, from)?;
        more |= found.data_type() != own.data_type() || is_json_field(&found) != is_json_field(&own) || from.lambda && holds_json(&found);
        Some(found)
    });
    Some((fields.collect::<Option<_>>()?, more))
}

/// The field of `e`'s values, with the marks of what they are made of.
fn of(e: &Expr, from: &From<'_>) -> Option<FieldRef> {
    let own = e.to_field(&*from.schema).ok()?.1;
    if is_json_field(&own) || !holds_text(own.data_type()) {
        return Some(own);
    }
    let found = match e {
        Expr::Alias(a) => of(&a.expr, from),
        Expr::Column(c) => column(c, from),
        Expr::Case(c) => shared(c.when_then_expr.iter().map(|(_, then)| &**then).chain(c.else_expr.as_deref()), from),
        // (a cast of a list to the other kind of text is coercion's: a query's own cast to TEXT[] is named, by `AsText`)
        Expr::Cast(c) if c.field.name().is_empty() && !is_text(own.data_type()) && c.expr.get_type(&*from.schema).is_ok_and(|t| &t != own.data_type()) => of(&c.expr, from),
        Expr::ScalarSubquery(s) => output(&s.subquery, 0, from.known),
        Expr::ScalarFunction(f) => call(f.name(), &f.args, &own, from),
        Expr::AggregateFunction(a) => gathered(a.func.name(), &a.params.args, &own, from),
        Expr::HigherOrderFunction(f) => mapped(f, from),
        Expr::WindowFunction(w) => match &w.fun {
            WindowFunctionDefinition::AggregateUDF(f) => gathered(f.name(), &w.params.args, &own, from),
            WindowFunctionDefinition::WindowUDF(f) => gathered(f.name(), &w.params.args, &own, from),
        },
        _ => None,
    };
    Some(found.map_or_else(|| own.clone(), |f| marked(&own, &f)))
}

/// Whether a value of type `t` is text, or has some in it.
fn holds_text(t: &DataType) -> bool {
    match t {
        DataType::Struct(fields) => fields.iter().any(|f| holds_text(f.data_type())),
        t => is_text(t) || item(t).is_some_and(|i| holds_text(i.data_type())),
    }
}

/// Whether `f` is JSON, or holds some in its parts.
fn holds_json(f: &Field) -> bool {
    match f.data_type() {
        DataType::Struct(fields) => fields.iter().any(|f| holds_json(f)),
        t => is_json_field(f) || item(t).is_some_and(|i| holds_json(i)),
    }
}

/// A list's item, or a map's entry.
fn item(t: &DataType) -> Option<&FieldRef> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => Some(f),
        _ => None,
    }
}

/// `own` with the JSON marks `found` has, there and in its parts, where the two are alike.
fn marked(own: &FieldRef, found: &Field) -> FieldRef {
    let (o, f) = (own.data_type(), found.data_type());
    if is_text(o) && is_text(f) {
        return match is_json_field(found) && !is_json_field(own) {
            true => Arc::new(own.as_ref().clone().with_metadata(found.metadata().clone())),
            false => own.clone(),
        };
    }
    let t = match (o, f) {
        (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => DataType::Struct(a.iter().zip(b).map(|(a, b)| marked(a, b)).collect()),
        (DataType::List(a), _) => match item(f) { Some(b) => DataType::List(marked(a, b)), None => return own.clone() },
        (DataType::LargeList(a), _) => match item(f) { Some(b) => DataType::LargeList(marked(a, b)), None => return own.clone() },
        (DataType::FixedSizeList(a, n), _) => match item(f) { Some(b) => DataType::FixedSizeList(marked(a, b), *n), None => return own.clone() },
        (DataType::Map(a, sorted), DataType::Map(b, _)) => DataType::Map(marked(a, b), *sorted),
        _ => return own.clone(),
    };
    if &t == o { own.clone() } else { Arc::new(own.as_ref().clone().with_data_type(t)) }
}

/// The marks `a` and `b` both have: a list's items are JSON where each of them is. A NULL's type has every mark.
fn both(a: &FieldRef, b: &FieldRef) -> FieldRef {
    let with = |t: DataType| Arc::new(a.as_ref().clone().with_data_type(t));
    match (a.data_type(), b.data_type()) {
        (DataType::Null, _) => b.clone(),
        (_, DataType::Null) => a.clone(),
        (x, y) if is_text(x) && is_text(y) => if is_json_field(a) { b.clone() } else { a.clone() },
        (DataType::Struct(x), DataType::Struct(y)) if x.len() == y.len() => with(DataType::Struct(x.iter().zip(y).map(|(x, y)| both(x, y)).collect())),
        (DataType::Map(i, sorted), DataType::Map(j, _)) => with(DataType::Map(both(i, j), *sorted)),
        (x, y) => match (item(x), item(y)) {
            (Some(i), Some(j)) => with(DataType::List(both(i, j))),
            _ => a.clone(),
        },
    }
}

/// The marks all of `es` have.
fn shared<'a>(es: impl Iterator<Item = &'a Expr>, from: &From<'_>) -> Option<FieldRef> { every(es.map(|e| beside(e, from))) }

/// The marks all of `fields` have; None where one can't be told, or where each has every mark.
fn every(fields: impl Iterator<Item = Option<FieldRef>>) -> Option<FieldRef> {
    let all = fields.collect::<Option<Vec<_>>>()?.into_iter().reduce(|a, b| both(&a, &b))?;
    (!any_mark(&all)).then_some(all)
}

/// Whether a value of `f` has every mark, as far as it is known.
fn any_mark(f: &Field) -> bool { f.data_type().is_null() || item(f.data_type()).is_some_and(|i| any_mark(i)) }

/// The marks of `e` as one of several values. A NULL and an empty list have every mark; so has a constant text that can be
/// read as JSON, as Postgres reads a constant beside JSON.
fn beside(e: &Expr, from: &From<'_>) -> Option<FieldRef> {
    let json = |e: &Expr| said(e).and_then(jsonb_text_if).is_some() && e.get_type(&*from.schema).is_ok_and(|t| is_text(&t));
    match e {
        Expr::Alias(a) => beside(&a.expr, from),
        e if empty(e, &from.inputs) || json(e) => null(),
        e => of(e, from),
    }
}

/// A NULL's field.
fn null() -> Option<FieldRef> { Some(Arc::new(Field::new("", DataType::Null, true))) }

/// Whether `e`, over `inputs`, is a value with nothing in it: a NULL, or a list with no items (`ARRAY[]`, `'{}'` in a list's
/// place).
fn empty(e: &Expr, inputs: &[&LogicalPlan]) -> bool {
    match e {
        Expr::ScalarFunction(f) if f.name() == "make_array" => f.args.is_empty(),
        Expr::Alias(a) => empty(&a.expr, inputs),
        Expr::Cast(c) if item(c.field.data_type()).is_some() && said(e).is_some_and(|t| matches!(t.trim(), "{}" | "[]")) => true,
        Expr::Cast(c) => empty(&c.expr, inputs),
        Expr::Column(c) => inputs.iter().find_map(|p| Some((p, p.schema().maybe_index_of_column(c)?))).is_some_and(|(p, i)| nothing(p, i)),
        e => constant(e).is_some_and(|v| v.is_null()),
    }
}

/// Whether `plan`'s column `i` is written as such a value.
fn nothing(plan: &LogicalPlan, i: usize) -> bool {
    match plan {
        LogicalPlan::Projection(p) => empty(&p.expr[i], &[&p.input]),
        LogicalPlan::SubqueryAlias(a) => nothing(&a.input, i),
        _ => false,
    }
}

/// The constant `e` is, under the casts type coercion puts round one, and under what reads a text as a list (`leaves`).
fn constant(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(v, _) => Some(v),
        Expr::Cast(c) => constant(&c.expr),
        Expr::Alias(a) => constant(&a.expr),
        Expr::ScalarFunction(f) if f.name() == crate::leaves::NAME => constant(f.args.first()?),
        _ => None,
    }
}

/// The constant text `e` is written as.
fn said(e: &Expr) -> Option<&str> { constant(e)?.try_as_str()? }

/// A list whose items are as `item`.
fn list_of(item: &FieldRef) -> FieldRef { Arc::new(Field::new("", DataType::List(item.clone()), true)) }

/// The marks of a call's answer (`own`: its field).
fn call(name: &str, args: &[Expr], own: &Field, from: &From<'_>) -> Option<FieldRef> {
    let row = |fields: Option<Vec<FieldRef>>| Some(Arc::new(Field::new("", DataType::Struct(fields?.into()), true)) as FieldRef);
    let items = |e: &Expr| item(of(e, from)?.data_type()).cloned();
    match name {
        "make_array" => Some(list_of(&shared(args.iter(), from)?)),
        "pondra_jsons" => Some(list_of(&Arc::new(field_marked("", DataType::Utf8, "json")))),
        "pondra_jsonbs" => Some(list_of(&Arc::new(field_marked("", DataType::Utf8, "jsonb")))),
        "named_struct" => row(args.iter().skip(1).step_by(2).map(|e| of(e, from)).collect()),
        "struct" => row(args.iter().map(|e| of(e, from)).collect()),
        "struct_concat" | "struct_insert" | "struct_update" => {
            // (each field is what the last to give it says: a struct, or a name and its value)
            let (structs, named) = args.split_at(if name == "struct_concat" { args.len() } else { 1 });
            let mut given: Vec<FieldRef> = vec![];
            for s in structs {
                let of = of(s, from)?;
                let DataType::Struct(fields) = of.data_type() else { return None };
                given.extend(fields.iter().cloned());
            }
            for pair in named.chunks_exact(2) {
                given.push(Arc::new(of(&pair[1], from)?.as_ref().clone().with_name(said(&pair[0])?)));
            }
            let DataType::Struct(fields) = own.data_type() else { return None };
            row(fields.iter().map(|f| given.iter().rfind(|g| g.name() == f.name()).cloned()).collect())
        }
        "list_zip" | "arrays_zip" => Some(list_of(&row(args.iter().filter(|a| a.get_type(&*from.schema).is_ok_and(|t| item(&t).is_some())).map(items).collect())?)),
        "coalesce" => shared(args.iter(), from),
        "nullif" | "pondra_nulls_pushed" => shared(args.iter().take(1), from),
        "if" | "nvl2" => shared(args.iter().skip(1), from),
        // (an item of a list, a field of a struct, a value of a map)
        "array_element" | "array_first" | "array_any_value" => items(args.first()?),
        "flatten" => items(args.first()?),
        "get_field" | "map_extract_value" => match of(args.first()?, from)?.data_type() {
            DataType::Struct(fields) => fields.find(said(args.get(1)?)?).map(|(_, f)| f.clone()),
            DataType::Map(entry, _) => pair(entry).map(|(_, v)| v.clone()),
            _ => None,
        },
        "map_entries" => match of(args.first()?, from)?.data_type() {
            DataType::Map(entry, _) => Some(list_of(entry)),
            _ => None,
        },
        "map_from_entries" => Some(Arc::new(Field::new("", DataType::Map(items(args.first()?)?, false), true))),
        "map_extract" | "map_values" => match of(args.first()?, from)?.data_type() {
            DataType::Map(entry, _) => pair(entry).map(|(_, v)| list_of(v)),
            _ => None,
        },
        // (a map of two lists, its keys and its values)
        "map" => {
            let DataType::Map(entry, sorted) = own.data_type() else { return None };
            let (k, v) = pair(entry)?;
            let value = items(args.get(1)?)?;
            let pair = DataType::Struct([k.clone(), marked(v, &value)].into_iter().collect());
            Some(Arc::new(Field::new("", DataType::Map(Arc::new(entry.as_ref().clone().with_data_type(pair)), *sorted), true)))
        }
        // (any other that gives back a list it is given, or some of its items, in another order or beside another list's: with
        // the item it is given to put among them)
        _ if item(own.data_type()).is_some() => {
            let put = match name {
                "array_prepend" => args.first(),
                "array_append" => args.get(1),
                "array_replace" | "array_replace_n" | "array_replace_all" | "array_resize" => args.get(2),
                _ => None,
            };
            let lists = args.iter().filter(|a| a.get_type(&*from.schema).is_ok_and(|t| t.equals_datatype(own.data_type())));
            every(lists.map(|a| beside(a, from)).chain(put.map(|e| Some(list_of(&beside(e, from)?)))))
        }
        _ => None,
    }
}

/// A map's key and value, of its entry.
fn pair(entry: &FieldRef) -> Option<(&FieldRef, &FieldRef)> {
    match entry.data_type() {
        DataType::Struct(f) => Some((f.first()?, f.get(1)?)),
        _ => None,
    }
}

/// The marks of what a function with a lambda answers: the items a filter keeps, or what a lambda makes of each.
fn mapped(f: &HigherOrderFunction, from: &From<'_>) -> Option<FieldRef> {
    match f.func.name() {
        "array_filter" => of(f.args.first()?, from),
        "array_transform" => {
            let told = read_by(f, from).and_then(|(at, item)| if let Expr::Lambda(l) = &f.args[at] { named(l, &mut |own| marked(own, &item)) } else { None });
            let body = told.as_ref().or_else(|| f.args.iter().find_map(|a| if let Expr::Lambda(l) = a { Some(&*l.body) } else { None }))?;
            Some(list_of(&of(body, from)?))
        }
        _ => None,
    }
}

/// The place of `f`'s lambda among its arguments, and the items of the list `f` reads, where there is JSON in them.
fn read_by(f: &HigherOrderFunction, from: &From<'_>) -> Option<(usize, FieldRef)> {
    let list = f.args.first()?;
    let read = of(list, from)?;
    let item = item(read.data_type()).filter(|item| from.lambda && holds_json(item) || list.get_type(&*from.schema).is_ok_and(|own| &own != read.data_type()))?;
    Some((f.args.iter().position(|a| matches!(a, Expr::Lambda(_)))?, item.clone()))
}

/// `l`'s body, whose first variable (an item of the list read) has the field `f` makes of its own. None where a lambda inside
/// has a variable of that name too.
fn named(l: &Lambda, f: &mut dyn FnMut(&FieldRef) -> FieldRef) -> Option<Expr> {
    let name = l.params.first()?;
    if crate::optimize::any_in(&l.body, &mut |e| matches!(e, Expr::Lambda(inner) if inner.params.contains(name))) {
        return None;
    }
    let body = crate::optimize::expr_up(l.body.as_ref().clone(), &mut |e| {
        Ok(match e {
            Expr::LambdaVariable(mut v) if &v.name == name => {
                v.field = v.field.map(|own| f(&own));
                Transformed::yes(Expr::LambdaVariable(v))
            }
            e => Transformed::no(e),
        })
    });
    Some(body.ok()?.data)
}

/// The marks of an aggregate's answer, or a window's.
fn gathered(name: &str, args: &[Expr], own: &Field, from: &From<'_>) -> Option<FieldRef> {
    let first = args.first()?;
    match name {
        "array_agg" => Some(list_of(&of(first, from)?)),
        "first_value" | "last_value" | "nth_value" | "any_value" | "max" | "min" | "mode" | "lag" | "lead" | "arg_max" | "arg_min" | "max_by" | "min_by" => of(first, from),
        _ if !is_text(own.data_type()) && first.get_type(&*from.schema).is_ok_and(|t| &t == own.data_type()) => of(first, from),
        _ => None,
    }
}

/// The marks of the column `c` names, from the input that gives it.
fn column(c: &Column, from: &From<'_>) -> Option<FieldRef> {
    from.inputs.iter().find_map(|input| Some((input, input.schema().maybe_index_of_column(c)?))).and_then(|(input, i)| output(input, i, from.known))
}

/// The marks of `plan`'s column `i`.
fn output(plan: &LogicalPlan, i: usize, known: &Known) -> Option<FieldRef> {
    let own = plan.schema().fields().get(i)?;
    if is_json_field(own) || !holds_text(own.data_type()) {
        return Some(own.clone());
    }
    let place = (std::ptr::from_ref(plan), i);
    if let Some(found) = known.borrow().get(&place) {
        return Some(found.clone());
    }
    let from = || From { schema: input_schema(plan), inputs: plan.inputs(), known, lambda: false };
    let made = |e: &Expr| of(e, &from());
    let found = match plan {
        LogicalPlan::Projection(p) => made(&p.expr[i]),
        LogicalPlan::Aggregate(a) => match i.checked_sub(a.schema.fields().len() - a.aggr_expr.len()) {
            Some(n) => made(&a.aggr_expr[n]),
            None => datafusion::logical_expr::utils::grouping_set_to_exprlist(&a.group_expr).ok().and_then(|keys| keys.get(i).copied()).and_then(made),
        },
        LogicalPlan::Window(w) => match i.checked_sub(w.input.schema().fields().len()) {
            Some(n) => made(&w.window_expr[n]),
            None => output(&w.input, i, known),
        },
        LogicalPlan::Distinct(Distinct::On(d)) => made(&d.select_expr[i]),
        // (a branch may have no value there: `… UNION ALL SELECT NULL`)
        LogicalPlan::Union(u) => every(u.inputs.iter().map(|p| if nothing(p, i) { null() } else { output(p, i, known) })),
        // (its columns are its first rows', but one that begins as an empty list)
        LogicalPlan::RecursiveQuery(r) => output(if nothing(&r.static_term, i) { &r.recursive_term } else { &r.static_term }, i, known),
        LogicalPlan::Values(v) => shared(v.values.iter().map(|row| &row[i]), &from()),
        LogicalPlan::Join(j) => {
            let n = j.left.schema().fields().len();
            match j.join_type {
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => output(&j.right, i, known),
                _ if i < n => output(&j.left, i, known),
                _ => output(&j.right, i - n, known),
            }
        }
        // (a list's items, or a column beside them)
        LogicalPlan::Unnest(u) => {
            let read = u.dependency_indices.get(i).and_then(|&at| output(&u.input, at, known));
            std::iter::successors(read, |f| item(f.data_type()).cloned()).find(|f| f.data_type().equals_datatype(own.data_type()))
        }
        LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Distinct(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Repartition(_) | LogicalPlan::Subquery(_) => {
            plan.inputs().first().and_then(|p| output(p, i, known))
        }
        _ => None,
    };
    let found = found.map_or_else(|| own.clone(), |f| marked(own, &f));
    known.borrow_mut().insert(place, found.clone());
    Some(found)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::AsArray;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    fn session() -> SessionContext { crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default())) }

    /// `sql`'s one text, over `d (id, doc, t)`: two rows of a JSONB `doc` and a text `t` that looks like one.
    async fn answer(sql: &str) -> String {
        let docs = r#"WITH d AS (SELECT column1 AS id, pondra_as_jsonb(column2) AS doc, column2 AS t FROM (VALUES (1, '{"a": 1.50}'), (2, '[2]')))"#;
        let batches = crate::engine::sql(&session(), &format!("{docs} {sql}")).await.unwrap().collect().await.unwrap();
        batches.iter().find(|b| b.num_rows() > 0).unwrap().column(0).as_string::<i32>().value(0).to_string()
    }

    #[tokio::test]
    async fn json_inside_a_value_stays_json() {
        for (sql, expected) in [
            ("SELECT to_json(array_agg(doc ORDER BY id)) FROM d", r#"[{"a": 1.50},[2]]"#),
            ("SELECT to_json(make_array(doc, NULL)) FROM d WHERE id = 1", r#"[{"a": 1.50},null]"#),
            // (a constant text beside JSON is JSON where it can be read as it)
            (r#"SELECT to_json(make_array(doc, '{"k": 1}')) FROM d WHERE id = 1"#, r#"[{"a": 1.50},{"k": 1}]"#),
            ("SELECT to_json(named_struct('m', doc, 't', t)) FROM d WHERE id = 2", r#"{"m":[2],"t":"[2]"}"#),
            ("SELECT to_json(l) FROM (SELECT array_agg(doc ORDER BY id) AS l FROM d) WHERE true ORDER BY 1 LIMIT 1", r#"[{"a": 1.50},[2]]"#),
            ("SELECT to_json(x) FROM (SELECT unnest(make_array(doc)) AS x, id FROM d) WHERE id = 1", r#"{"a": 1.50}"#),
            ("SELECT to_json(l) FROM (SELECT make_array(doc) AS l FROM d WHERE id = 1 UNION ALL SELECT make_array(doc) FROM d WHERE id = 3)", r#"[{"a": 1.50}]"#),
            ("SELECT to_json(coalesce(array_agg(doc) FILTER (WHERE id = 1), make_array())) FROM d", r#"[{"a": 1.50}]"#),
            ("SELECT to_json(coalesce(array_agg(doc) FILTER (WHERE id = 1), '{}')) FROM d", r#"[{"a": 1.50}]"#),
            ("SELECT to_json(l) FROM (SELECT make_array(doc) AS l FROM d WHERE id = 1 UNION ALL SELECT NULL WHERE false)", r#"[{"a": 1.50}]"#),
            ("SELECT to_json(l) FROM (SELECT make_array(doc) AS l FROM d WHERE id = 1 UNION ALL SELECT make_array(to_jsonb(id)) FROM d WHERE id = 3)", r#"[{"a": 1.50}]"#),
            ("SELECT to_json(CASE WHEN id = 1 THEN make_array(doc) ELSE make_array(to_jsonb(id)) END) FROM d WHERE id = 1", r#"[{"a": 1.50}]"#),
            // (what makes JSON answers another kind of text than a column has: coercion's cast keeps the mark)
            ("SELECT to_json(make_array(doc, to_jsonb(id))) FROM d WHERE id = 2", "[[2],2]"),
            ("SELECT to_json(list_transform(make_array(doc), x -> x)) FROM d WHERE id = 2", "[[2]]"),
            ("SELECT to_json(list_transform(make_array(doc), x -> to_json(x))) FROM d WHERE id = 2", "[[2]]"),
            ("SELECT to_json(list_transform(make_array(make_array(doc)), x -> list_transform(x, y -> to_json(make_array(y))))) FROM d WHERE id = 2", "[[[[2]]]]"),
            ("SELECT to_json(list_transform(make_array(named_struct('m', doc)), x -> to_json(x))) FROM d WHERE id = 2", r#"[{"m":[2]}]"#),
            ("SELECT json_build_object('l', (SELECT array_agg(doc ORDER BY id) FROM d))", r#"{"l" : [{"a": 1.50},[2]]}"#),
        ] {
            assert_eq!(answer(sql).await, expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn text_inside_a_value_stays_a_string() {
        for (sql, expected) in [
            ("SELECT to_json(array_agg(t ORDER BY id)) FROM d", r#"["{\"a\": 1.50}","[2]"]"#),
            ("SELECT to_json(make_array(CAST(doc AS TEXT))) FROM d WHERE id = 2", r#"["[2]"]"#),
            // (a list with one text that is no JSON, or one column of plain text, is a list of texts)
            ("SELECT to_json(make_array(doc, 'x')) FROM d WHERE id = 2", r#"["[2]","x"]"#),
            ("SELECT to_json(array_append(make_array(doc), 'x')) FROM d WHERE id = 2", r#"["[2]","x"]"#),
            ("SELECT to_json(make_array(doc, t)) FROM d WHERE id = 2", r#"["[2]","[2]"]"#),
            ("SELECT to_json(l) FROM (SELECT make_array(doc) AS l FROM d WHERE id = 2 UNION ALL SELECT make_array(t) FROM d WHERE id = 3)", r#"["[2]"]"#),
        ] {
            assert_eq!(answer(sql).await, expected, "{sql}");
        }
    }

    /// A column that twenty steps each read four times is followed once a step, not 2^40 times.
    #[tokio::test]
    async fn a_column_read_in_many_places_is_followed_once() {
        let steps = (1..=20).fold("SELECT make_array(doc) AS a, make_array(doc) AS b FROM d WHERE id = 2".to_string(), |from, _| {
            format!("SELECT coalesce(a, b, a, b) AS a, coalesce(b, a, b, a) AS b FROM ({from})")
        });
        assert_eq!(answer(&format!("SELECT to_json(a) FROM ({steps})")).await, "[[2]]");
    }
}
