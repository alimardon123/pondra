//! A UNIQUE over expressions of a row, and over some of a table's rows (ADR-189): `CREATE UNIQUE INDEX … ON users (lower(email), org)
//! WHERE deleted_at IS NULL`.
//!
//! A part that isn't a column alone stands among its UNIQUE's columns (`Constraint::columns`) as a computed column, whose name says how
//! it is shown and worked out (`name`). No column of a table is called so: whatever goes by a UNIQUE's columns (a FOREIGN KEY's parent, a
//! plan's keys) finds none and passes it by, and what checks rows takes the column from them by its name as it takes any other (`column`,
//! `rows`), or says it over the table's row in a query (`of_row`). The WHERE is in the parts themselves, a CASE each: they are NULL for a
//! row that doesn't meet it, and a NULL meets no other row's. Its texts are in SQL's names, as a CHECK's are, and follow a rename.
use crate::store::TableMeta;
use crate::table_record::{Constraint, Over};
use anyhow::{ensure, Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::sql::sqlparser::ast;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

mod target;
pub(crate) use target::{as_index, matched, meant, pass};

/// What stands before a computed column's name, and between its two parts: a sign that no name in SQL has.
const MARK: char = '\u{1}';

fn name(shown: &str, worked: &str) -> String { format!("{MARK}{shown}{MARK}{worked}") }

/// How the computed column `column` is shown (`lower(email)`), and the expression that works it out. None: a column of its table's.
fn parts(column: &str) -> Option<(&str, &str)> { column.strip_prefix(MARK)?.split_once(MARK) }

pub(crate) fn is_computed(column: &str) -> bool { parts(column).is_some() }

/// The table's column that a UNIQUE's column holds the value of: itself, or the one a WHERE is asked before. None: an expression.
pub(crate) fn alone(column: &str) -> Option<String> {
    let Some((shown, _)) = parts(column) else { return Some(column.to_string()) };
    match crate::parsed::expression(shown) {
        Ok(ast::Expr::Identifier(i)) => Some(crate::text::ident(&i)),
        _ => None,
    }
}

/// A UNIQUE's column as an index's list and a refusal's DETAIL write it: its name, or the expression it is over.
pub(crate) fn shown(column: &str) -> Cow<'_, str> {
    match parts(column) {
        Some((shown, _)) => Cow::Borrowed(shown),
        None => Cow::Owned(crate::pg_text::quote_ident(column).to_string()),
    }
}

/// A UNIQUE's columns as `CREATE UNIQUE INDEX` writes its keys, and the statement that makes it: `index` and `table` as they are to be
/// written, `over` what it has beside its columns.
pub(crate) fn keys(columns: &[String]) -> Vec<String> { columns.iter().map(|c| parts(c).map_or_else(|| crate::objects::ident(c), |(shown, _)| shown.to_string())).collect() }

pub(crate) fn create_sql(index: &str, table: &str, columns: &[String], over: Option<&Over>) -> String {
    let rows = over.and_then(|over| over.rows.as_ref()).map(|rows| format!(" WHERE {}", crate::index::shown(rows))).unwrap_or_default();
    format!("CREATE UNIQUE INDEX {index} ON {table} USING btree ({}){rows}", keys(columns).join(", "))
}

/// `column` in an index's name that Postgres makes up: its name, a call's function, or `expr`.
pub(crate) fn word(column: &str) -> String {
    let Some((shown, _)) = parts(column) else { return column.to_string() };
    match crate::parsed::expression(shown) {
        Ok(ast::Expr::Identifier(i)) => crate::text::ident(&i),
        Ok(ast::Expr::Function(f)) => crate::text::object(&f.name),
        _ => "expr".into(),
    }
}

/// `text`, an expression of a table's row, with each column it names said by `to`.
fn said(text: &str, to: &dyn Fn(&str) -> Result<String>) -> Result<String> { crate::index::rewrite(text, false, to) }

/// The columns of a UNIQUE over `keys` for the rows that meet `rows`, and what they are over: None where each is a column alone, for every
/// row. `table`: what its refusals name.
pub(crate) fn unique(keys: &[ast::Expr], rows: Option<&ast::Expr>, table: &str) -> Result<(Vec<String>, Option<Over>)> {
    let reads = RefCell::new(vec![]);
    let text = |e: &ast::Expr, what: &str| -> Result<String> {
        let e = match e {
            ast::Expr::Nested(e) => e,
            e => e,
        };
        let text = crate::text::print(e);
        let refused = crate::rules::who_asks(what, &text).map(|_| not_lasting(what));
        match refused.or_else(|| crate::rules::not_a_row_rule(&text, what)) {
            Some(refused) => Err(refused),
            None => said(&text, &|column| {
                if !reads.borrow().iter().any(|c| c == column) {
                    reads.borrow_mut().push(column.to_string());
                }
                Ok(crate::objects::ident(column))
            }),
        }
    };
    let rows = rows.map(|e| text(e, PREDICATE)).transpose()?;
    let alone = |e: &ast::Expr| match e {
        ast::Expr::Identifier(i) => Some(crate::text::ident(i)),
        _ => None,
    };
    let plain = keys.iter().all(|k| alone(k).is_some());
    let mut columns = vec![];
    for (i, key) in keys.iter().enumerate() {
        // (the WHERE is asked before an expression is worked out, which may refuse a row that doesn't meet it, and once at least)
        let asked = rows.as_ref().filter(|_| i == 0 || alone(key).is_none());
        columns.push(match (alone(key), asked) {
            (Some(column), None) => {
                text(key, EXPRESSION)?; // (read, as an expression's columns are)
                column
            }
            (_, asked) => {
                let key = text(key, EXPRESSION)?;
                let worked = asked.map_or_else(|| key.clone(), |rows| format!("CASE WHEN {rows} THEN {key} END"));
                name(&crate::index::shown(&key), &worked)
            }
        });
    }
    ensure!(!columns.is_empty(), "CREATE UNIQUE INDEX on {table}: it is over no column");
    let mut each = BTreeSet::new();
    columns.retain(|c| each.insert(c.clone())); // (a key given twice says no more than once)
    let over = (!plain || rows.is_some()).then(|| Over { rows, reads: reads.into_inner(), planned: Default::default() });
    Ok((columns, over))
}

/// Refuses `e`, over `table`'s rows, where it names another table's column.
pub(crate) fn of_table(e: &ast::Expr, table: &str) -> Result<()> {
    let own = table.rsplit('.').next().unwrap_or(table);
    let mut other = None;
    let _ = crate::walk::visit_expressions(e, |x| match x {
        ast::Expr::CompoundIdentifier(p) if p.len() > 1 && crate::text::ident(&p[p.len() - 2]) != own => {
            other = Some(crate::text::ident(&p[p.len() - 2]));
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    });
    match other {
        Some(other) => Err(crate::codes::coded("42P01", format!("missing FROM-clause entry for table \"{other}\""))),
        None => Ok(()),
    }
}

/// Postgres's refusal of an index over what may change while its row doesn't: the time, who asks, a zone's clock.
fn not_lasting(what: &str) -> anyhow::Error { crate::codes::coded("42P17", format!("functions in {what} must be marked IMMUTABLE")) }

/// What Postgres calls an index's expression, and its WHERE, in a refusal.
const EXPRESSION: &str = "index expression";
const PREDICATE: &str = "index predicate";

/// The computed columns of one UNIQUE as they are worked out: the columns they read, as its table types them, and each one's plan.
struct Plans {
    reads: SchemaRef,
    each: Vec<(String, Arc<dyn PhysicalExpr>)>,
}

/// The columns that `over` reads, as `meta`'s table types them.
fn read_of(meta: &TableMeta, over: &Over) -> Result<SchemaRef> {
    let typed = meta.to_rules()?.typed;
    let read = |n: &String| typed.field_with_name(n).cloned().map_err(|_| crate::codes::coded("42703", format!("column \"{n}\" does not exist")));
    Ok(Arc::new(Schema::new(over.reads.iter().map(read).collect::<Result<Vec<Field>>>()?)))
}

/// `c`'s computed columns planned for `meta`'s rows (under SQL's names), and refused where Postgres refuses an index over them: a column
/// that isn't there, a function whose answer may change (42P17).
fn plans(meta: &TableMeta, c: &Constraint, over: &Over) -> Result<Plans> {
    let reads = read_of(meta, over)?;
    let each = c.columns.iter().filter_map(|n| Some((n, parts(n)?.1))).map(|(n, worked)| {
        let (plan, lasting) = crate::rules::fit::plan(crate::defaults::base(), &reads, worked)?;
        ensure!(lasting, not_lasting(EXPRESSION));
        Ok((n.clone(), plan))
    }).collect::<Result<_>>()?;
    Ok(Plans { reads, each })
}

/// The lake format that a table with `constraints` needs, where one is over more than columns: a node from before can't check it.
pub(crate) async fn format(lake: &crate::store::Lake, constraints: &[Constraint]) -> Result<()> {
    match constraints.iter().any(|c| c.over.is_some()) {
        true => crate::format::require_ahead(lake, crate::format::COMPUTED_KEYS, "a UNIQUE over expressions, or for some rows").await,
        false => Ok(()),
    }
}

/// Refuses a UNIQUE that `meta`'s table can't have: `plans`; one whose value is another in another zone, where a query of the table
/// would look for it (42P17, as Postgres); and one over a JSON value, whose texts aren't what says that two are one.
pub(crate) fn planned(meta: &TableMeta, c: &Constraint) -> Result<()> {
    let (Some(over), meta) = (&c.over, &meta.logical_ref()) else { return Ok(()) };
    crate::set::by_node(|| {
        plans(meta, c, over)?;
        let schema = datafusion::common::DFSchema::try_from(read_of(meta, over)?.as_ref().clone())?;
        let base = crate::defaults::base();
        for (text, what) in c.columns.iter().filter_map(|n| Some((parts(n)?.0, EXPRESSION))).chain(over.rows.as_deref().map(|rows| (rows, PREDICATE))) {
            let e = crate::rules::fit::analyzed(base, base.parse_sql_expr(text, &schema)?, &schema)?;
            ensure!(crate::zones::same_anywhere(&e, &schema), not_lasting(what));
            let of = crate::type_names::of_field(datafusion::logical_expr::ExprSchemable::to_field(&e, &schema)?.1.as_ref());
            match of.as_str() {
                of if what == PREDICATE && of != "boolean" => return Err(crate::codes::coded("42804", format!("argument of WHERE must be type boolean, not type {of}"))),
                "json" => return Err(crate::codes::coded("42704", "data type json has no default operator class for access method \"btree\"")),
                "jsonb" => return Err(crate::codes::coded("0A000", format!("a UNIQUE over {text}: a jsonb value has several texts here; make it over a text instead (data ->> 'id'), or over the whole column"))),
                _ => {}
            }
        }
        Ok(())
    })
}

/// The column `name` of `rows` (under SQL's names): theirs, or else a computed one of a UNIQUE of `meta`'s, worked out of them in the
/// node's own time zone, as a query of the table's rows does (`of_row`). None: they have none, and it is no computed one.
pub(crate) fn column(meta: &TableMeta, rows: &RecordBatch, name: &str) -> Result<Option<(Field, ArrayRef)>> {
    if let Some((i, field)) = rows.schema_ref().column_with_name(name) {
        return Ok(Some((field.clone(), rows.column(i).clone())));
    }
    if parts(name).is_none() {
        return Ok(None);
    }
    let of = |c: &&Constraint| c.over.is_some() && c.columns.iter().any(|n| n == name);
    let c = meta.constraints.iter().find(of).context("a computed column of no UNIQUE")?;
    let over = c.over.as_ref().context("a UNIQUE over its columns alone")?;
    crate::set::by_node(|| {
        let made = match over.planned.0.get() {
            Some(made) => made.clone(),
            None => {
                let made: Arc<dyn std::any::Any + Send + Sync> = Arc::new(plans(meta, c, over)?);
                over.planned.0.get_or_init(|| made).clone()
            }
        };
        let plans = made.downcast_ref::<Plans>().context("a UNIQUE's plans")?;
        let (_, plan) = plans.each.iter().find(|(n, _)| n == name).context("a computed column with no plan")?;
        let read = crate::rules::fit::conform(rows, &plans.reads)?;
        let values = plan.evaluate(&read)?.into_array(read.num_rows())?;
        Ok(Some((Field::new(name, values.data_type().clone(), true), values)))
    })
}

/// `rows` (under SQL's names) with each of `columns` that is a computed one of `meta`'s UNIQUEs beside theirs.
pub(crate) fn rows<'a>(meta: &TableMeta, rows: &'a RecordBatch, columns: &[String]) -> Result<Cow<'a, RecordBatch>> {
    let more: Vec<&String> = columns.iter().filter(|c| parts(c).is_some() && rows.schema_ref().column_with_name(c).is_none()).collect();
    if more.is_empty() {
        return Ok(Cow::Borrowed(rows));
    }
    let mut fields: Vec<_> = rows.schema_ref().fields().iter().cloned().collect();
    let mut values = rows.columns().to_vec();
    for name in more {
        let (field, column) = column(meta, rows, name)?.with_context(|| format!("no column {}", shown(name)))?;
        fields.push(Arc::new(field));
        values.push(column);
    }
    Ok(Cow::Owned(RecordBatch::try_new(Arc::new(Schema::new(fields)), values)?))
}

/// The columns of the table that `keys` (a row a value of a UNIQUE's, by its columns) holds the values of as they are (`alone`), which its
/// rows are found by. None: it is over expressions alone.
pub(crate) fn as_they_are(keys: &RecordBatch) -> Result<Option<RecordBatch>> {
    let schema = keys.schema();
    let of = |(f, v): (&Arc<Field>, &ArrayRef)| Some((alone(f.name())?, v.clone()));
    let held: Vec<(String, ArrayRef)> = schema.fields().iter().zip(keys.columns()).filter_map(of).collect();
    Ok(if held.is_empty() { None } else { Some(RecordBatch::try_from_iter_with_nullable(held.into_iter().map(|(n, v)| (n, v, true)))?) })
}

/// What a table's column is called in a query (None: it isn't there).
pub(crate) type Called<'a> = &'a dyn Fn(&str) -> Result<Option<String>>;

/// The ON that joins the table's rows to others over `columns`, a UNIQUE's: `to` says a column of the table's, `from` one of theirs, or
/// they are rows `n` that have `columns` themselves, each by its name. A column that a WHERE is asked before is compared as it is too:
/// the files' ranges prune by it.
pub(crate) fn on(columns: &[String], to: Called<'_>, from: Option<Called<'_>>) -> Result<Option<String>> {
    let Some(there) = of_row(columns, to)? else { return Ok(None) };
    let given = match from {
        Some(from) => of_row(columns, from)?,
        None => Some(columns.iter().map(|c| format!("n.{}", crate::text::quoted(c))).collect()),
    };
    let Some(given) = given else { return Ok(None) };
    let mut on = vec![];
    for ((column, there), given) in columns.iter().zip(there).zip(given) {
        if let Some(t) = alone(column).filter(|_| is_computed(column)).map(|c| to(&c)).transpose()?.flatten() {
            on.push(format!("{t} = {given}"));
        }
        on.push(format!("{there} = {given}"));
    }
    Ok(Some(on.join(" AND ")))
}

/// `columns`, a UNIQUE's, as a query says each of a row of the table: `to` gives a column of the table's as it is called there. None where
/// `to` finds one of them missing.
fn of_row(columns: &[String], to: Called<'_>) -> Result<Option<Vec<String>>> {
    let mut said_so = vec![];
    for column in columns {
        let lacks = std::cell::Cell::new(false);
        let text = match parts(column) {
            None => to(column)?,
            Some((_, worked)) => {
                let worked = said(worked, &|c| to(c).map(|n| n.unwrap_or_else(|| { lacks.set(true); String::new() })))?;
                Some(format!("({worked})"))
            }
        };
        match text.filter(|_| !lacks.get()) {
            Some(text) => said_so.push(text),
            None => return Ok(None),
        }
    }
    Ok(Some(said_so))
}

/// `columns` as a query of the table alone says them, by its own names.
pub(crate) fn in_table(columns: &[String]) -> Vec<String> {
    let to = |c: &str| Ok(Some(crate::text::quoted(c)));
    of_row(columns, &to).ok().flatten().unwrap_or_else(|| columns.iter().map(|c| crate::text::quoted(c)).collect())
}

/// `c`'s columns, those that its computed ones read said by their stored names in `m`, whose UNIQUE it is: the same before a rename and after.
pub(crate) fn by_stored<'a>(c: &'a Constraint, m: &TableMeta) -> Vec<Cow<'a, str>> {
    let of = |n: &'a String| match parts(n) {
        Some((_, worked)) => Cow::Owned(crate::rules::alter::check_by_stored(worked, m.live().map(|(s, n, _)| (n, s)))),
        None => Cow::Borrowed(n.as_str()),
    };
    c.columns.iter().map(of).collect()
}

/// The table's columns (under the names `c` has them by) whose change may change the value a row has in `c`.
pub(crate) fn reads(c: &Constraint) -> &[String] { c.over.as_ref().map_or(&c.columns, |over| &over.reads) }

/// `c` once the table's column `from` is called `to`.
pub(crate) fn renamed(c: &mut Constraint, from: &str, to: &str) {
    said_by(c, &|text| crate::rules::alter::check_renamed(text, from, to));
    if let Some(over) = &mut c.over {
        over.reads.iter_mut().filter(|c| *c == from).for_each(|c| *c = to.to_string());
    }
}

/// The expressions of `c`, each once: how its computed columns are shown and worked out, and its WHERE.
pub(crate) fn texts(c: &Constraint) -> BTreeSet<String> {
    let rows = c.over.as_ref().and_then(|over| over.rows.as_deref());
    c.columns.iter().filter_map(|n| parts(n)).flat_map(|(shown, worked)| [shown, worked]).chain(rows).map(str::to_string).collect()
}

/// `c` with each of its expressions (`texts`) said as `to` says it.
pub(crate) fn said_by(c: &mut Constraint, to: &dyn Fn(&str) -> String) {
    let Some(over) = &mut c.over else { return };
    for column in &mut c.columns {
        if let Some((shown, worked)) = parts(column) {
            *column = name(&to(shown), &to(worked));
        }
    }
    over.rows = over.rows.as_deref().map(to);
    over.planned = Default::default();
}
