//! How a write's rows are fitted to a table's columns, by position or by name, and cast to its types, refusing what won't go.
//! How a CHECK condition is evaluated over rows, in the session it is planned in.
use anyhow::{bail, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// `b` with `s`'s columns, by name: older rows (written before an ALTER TABLE … ADD COLUMN) get
/// nulls for the columns added since.
pub fn conform(b: &RecordBatch, s: &SchemaRef) -> Result<RecordBatch> { conform_with(b, s, |_| None) }

/// `conform`, a column `b` doesn't hold taken from `made` (of its type already: a DEFAULT's values, `rules::shape`), else NULL.
pub fn conform_with(b: &RecordBatch, s: &SchemaRef, mut made: impl FnMut(&str) -> Option<ArrayRef>) -> Result<RecordBatch> {
    if b.schema().fields() == s.fields() {
        return Ok(b.clone());
    }
    let columns = s.fields().iter().map(|f| match b.schema().index_of(f.name()) {
        Ok(i) => strict_from(b.column(i), b.schema().field(i), f),
        Err(_) => Ok(made(f.name()).unwrap_or_else(|| datafusion::arrow::array::new_null_array(f.data_type(), b.num_rows()))),
    });
    // (onto no columns, the count of the rows is kept: `count(*)` reads it)
    let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
    Ok(RecordBatch::try_new_with_options(s.clone(), columns.collect::<Result<Vec<_>>>()?, &options)?)
}

/// `batches` of `given`'s columns, `bytes` of rows, as one of `s`'s, as `conform` makes each. A column at a time: its pieces go once
/// they are joined, so what a load sent is held once, and one column of it twice, on each core that the process has free
/// (`spawns::helpers`).
pub fn joined(given: &SchemaRef, batches: Vec<RecordBatch>, s: &SchemaRef, bytes: usize) -> Result<RecordBatch> {
    use datafusion::arrow::array::{new_empty_array, new_null_array, Array};
    let rows = batches.iter().map(|b| b.num_rows()).sum();
    let mut pieces: Vec<Vec<ArrayRef>> = given.fields().iter().map(|_| Vec::with_capacity(batches.len())).collect();
    for b in batches {
        pieces.iter_mut().zip(b.columns()).for_each(|(of, c)| of.push(c.clone()));
    }
    let parts: Vec<_> = s.fields().iter().map(|f| given.index_of(f.name()).ok().map(|i| (given.field(i), std::mem::take(&mut pieces[i])))).collect();
    let mut columns: Vec<Option<ArrayRef>> = vec![None; parts.len()];
    let helpers = crate::spawns::helpers(if bytes < crate::answer::OWNED_APART { 0 } else { parts.len().saturating_sub(1) });
    crate::spawns::share(1 + helpers.count, s.fields().iter().zip(parts).zip(&mut columns), bytes, |((f, part), column)| {
        *column = Some(match part {
            None => new_null_array(f.data_type(), rows),
            Some((_, of)) if of.is_empty() => new_empty_array(f.data_type()),
            Some((from, mut of)) => {
                if from != &**f {
                    for c in &mut of {
                        *c = strict_from(c, from, f)?;
                    }
                }
                datafusion::arrow::compute::concat(&of.iter().map(|c| &**c as &dyn Array).collect::<Vec<_>>())?
            }
        });
        Ok(())
    })?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(s.clone(), columns.into_iter().flatten().collect(), &options)?)
}

/// A column as type `t`, or an error saying which value wouldn't go (never a quiet NULL), each value and each part of a
/// list, a struct or a map read as a query's cast reads it (`leaves::cast_as`, 12-08 audit H1).
pub fn strict(c: &ArrayRef, t: &DataType) -> Result<ArrayRef> {
    taken(c, t, || "a column".into())?;
    Ok(crate::leaves::cast_as(c, t, false)?)
}

/// Refuses values whose type no cast takes to the column's (`casts::apart`: a number for a DATE, a TIME or a timestamp, or one of
/// those for a number), in Postgres's words. NULLs of any type go into every column.
fn taken(c: &ArrayRef, t: &DataType, column: impl Fn() -> String) -> Result<()> {
    if c.null_count() == c.len() || !crate::casts::apart(c.data_type(), t) {
        return Ok(());
    }
    let (of, given) = (crate::type_names::name(t), crate::type_names::name(c.data_type()));
    Err(crate::codes::coded("42804", format!("{} is of type {of} but expression is of type {given}: {}", column(), crate::casts::instead(c.data_type(), t))))
}

/// `strict`, into a column of `f`: text given for a column type whose storage isn't text (INET, its field marked) is read as
/// that type, or refused in its words (`column_types::parsed`). No session gave the rows: their times are UTC's (`zones::in_utc`).
pub fn strict_to(c: &ArrayRef, f: &datafusion::arrow::datatypes::Field) -> Result<ArrayRef> { parsed_or_cast(&crate::zones::in_utc(c, f.data_type())?, f) }

fn parsed_or_cast(c: &ArrayRef, f: &datafusion::arrow::datatypes::Field) -> Result<ArrayRef> {
    match crate::column_types::parsed(c, f) {
        Some(read) => read,
        None => {
            taken(c, f.data_type(), || format!("column \"{}\"", f.name()))?;
            strict(c, f.data_type())
        }
    }
}

/// `strict_to`, from a column of field `from`: text or a date marked with a zone (`casts::ZONE_MARK`, what a Spark session's
/// write gives) going into a TIMESTAMP column is its instant there (`casts::zoned`), and a value marked with the zone of the
/// session whose statement gave it (`zones::given`) is read there (`zones::given_in`: a text or a date for a TIMESTAMPTZ
/// column, as Postgres reads one); anything else as `strict_to` casts it.
pub fn strict_from(c: &ArrayRef, from: &datafusion::arrow::datatypes::Field, f: &datafusion::arrow::datatypes::Field) -> Result<ArrayRef> {
    if let Some(read) = crate::casts::zoned(c, from, f.data_type()) {
        return read;
    }
    let Some(zone) = from.metadata().get(crate::zones::GIVEN_IN) else { return strict_to(c, f) };
    // (a list's text, `{2024-03-01 00:00}`, first as the list of texts it writes)
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
    let listed = text(c.data_type()) && !matches!(f.data_type(), DataType::Timestamp(..)) && crate::zones::holds_instants(f.data_type());
    let c = if listed { &lists(c)? } else { c };
    parsed_or_cast(&crate::zones::given_in(c, zone, f.data_type())?, f)
}

/// Text meant as lists, each read as a list's text (`casts::list_literal`): Postgres's `{1,2}`, or pgvector's and
/// DuckDB's `[1,2,3]`, a VECTOR's text form. A list of text, which `casts::into` casts to the column's (refusing a list of
/// another length for a VECTOR's, in pgvector's words). Arrow's cast made a list of one value of the whole text.
fn lists(c: &ArrayRef) -> Result<ArrayRef> {
    use datafusion::arrow::array::{ListBuilder, StringBuilder};
    let text = datafusion::arrow::compute::cast(c, &DataType::Utf8)?;
    let mut out = ListBuilder::new(StringBuilder::new());
    for s in text.as_string::<i32>() {
        match s {
            Some(s) => {
                out.values().extend(crate::casts::list_literal(s)?);
                out.append(true);
            }
            None => out.append_null(),
        }
    }
    Ok(Arc::new(out.finish()) as ArrayRef)
}

/// The columns an INSERT without a column list fills, as Postgres takes them: the first `width` of the table's (all of
/// them when the width isn't known, or isn't smaller). The rest take their DEFAULTs (`rules::shape`).
pub fn implicit(columns: &[String], width: Option<usize>) -> &[String] {
    match width {
        Some(n) if n < columns.len() => &columns[..n],
        _ => columns,
    }
}

/// A query's rows as the table's columns, in its order and types (`shape` fits them, by position; the tests of `literals.rs`
/// fit a literal's rows with this, where no table has defaults to fill).
#[cfg(test)]
pub fn fit(target: &SchemaRef, all: &RecordBatch) -> Result<RecordBatch> { fit_with(target, all).map(|(batch, _)| batch) }

/// The columns a row fills by position: the table's, but its delete marker (`_deleted`), which SQL has no column for. A
/// row gives a marker only by name (a change's rows name it, and so does a column list naming it): by position a row one
/// value too wide made a delete of an INSERT, which answered `INSERT 0 1` and wrote nothing.
pub fn by_position(target: &datafusion::arrow::datatypes::Schema) -> impl Iterator<Item = &datafusion::arrow::datatypes::FieldRef> {
    target.fields().iter().filter(|f| f.name() != "_deleted")
}

/// `fit`, and the names of the columns the rows left out at the end: NULL in the batch until `shape` gives them their
/// DEFAULTs. A batch's `_deleted` column is the table's marker, by name; its other columns fill the table's others in
/// order (`by_position`).
pub fn fit_with(target: &SchemaRef, all: &RecordBatch) -> Result<(RecordBatch, Vec<String>)> {
    // An UPDATE's rows end with the ids they keep (`sys.rs`): those go along, by name.
    let kept: Vec<usize> = (0..all.num_columns()).filter(|&i| [crate::text::ROW_ID, crate::text::CREATED].contains(&all.schema().field(i).name().as_str())).collect();
    // (the marker is taken only where the table has one: a table without one takes a `_deleted` column by position, as before)
    let marker = target.fields().iter().any(|f| f.name() == "_deleted").then(|| (0..all.num_columns()).find(|&i| all.schema().field(i).name() == "_deleted")).flatten();
    let values: Vec<usize> = (0..all.num_columns()).filter(|i| !kept.contains(i) && Some(*i) != marker).collect();
    let (ids, given_cols) = (all.project(&kept)?, all.project(&values)?);
    // The given columns fill the table's others in order, the first few (later ones, such as added columns, are null).
    let from = given_cols.schema().fields().clone(); // (each one's field: a Spark session's zone marks it, `strict_from`)
    let mut given = given_cols.columns().iter().zip(from.iter());
    let mut padded = vec![];
    let columns = target.fields().iter().map(|f| {
        if f.name() == "_deleted" {
            // (a row without a marker gives NULL: a missing marker is never a default, so it isn't padded)
            return match marker {
                Some(i) => strict(all.column(i), f.data_type()),
                None => Ok(datafusion::arrow::array::new_null_array(f.data_type(), all.num_rows())),
            };
        }
        match given.len() > 0 {
            true => {
                let (c, from) = given.next().expect("counted");
                strict_from(c, from, f)
            }
            false => {
                padded.push(f.name().clone()); // (left out by the row: its DEFAULT, if it has one, in `shape`)
                Ok(datafusion::arrow::array::new_null_array(f.data_type(), all.num_rows()))
            }
        }
    }).collect::<Result<Vec<_>, _>>()?;
    if given.len() > 0 {
        // (one value too many for a table with a marker is most likely the marker, declared or not: say how it's written)
        let hint = if given.len() == 1 && marker.is_none() && target.fields().iter().any(|f| f.name() == "_deleted") { "; its delete marker _deleted is written only by name: INSERT INTO t (…, _deleted)" } else { "" };
        return Err(crate::codes::coded("42601", format!("INSERT has more expressions than target columns ({} given, the table has {}){hint}", given_cols.num_columns(), by_position(target).count())));
    }
    let (mut fields, mut columns) = (target.fields().to_vec(), columns);
    fields.extend(ids.schema().fields().iter().cloned());
    columns.extend(ids.columns().iter().cloned());
    Ok((RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(fields)), columns)?, padded))
}

/// `expr` over `rows` (their columns by name), a value for each row; None if it doesn't plan
/// over them alone (a qualified name, a subquery: SQL works it out instead).
#[cfg(test)]
pub fn evaluate(base: &SessionContext, rows: &RecordBatch, expr: &str) -> Result<Option<ArrayRef>> {
    use datafusion::common::DFSchema;
    let schema = DFSchema::try_from(rows.schema().as_ref().clone())?;
    evaluate_in(base, rows, &schema, expr, crate::clock::wall())
}

/// `expr` over `rows`, whose columns `schema` names: qualified names among them (`t.v` and `excluded.v` for an upsert's
/// old and proposed row, one batch of both), so the same name may be in it twice. It is analyzed as a query's expression
/// is (`analyzed`), unless the analyzer's rules can't change it (`optimize::analyzed_alone`), so it answers what SQL answers:
/// a cast of a fraction to an integer rounds (invariant 293). `at` is its statement's start, which `now()` is. None if it doesn't
/// plan over them (an unqualified name the schema holds twice is ambiguous, and SQL works it out instead).
pub fn evaluate_in(base: &SessionContext, rows: &RecordBatch, schema: &datafusion::common::DFSchema, expr: &str, at: chrono::DateTime<chrono::Utc>) -> Result<Option<ArrayRef>> {
    let Some(phys) = planned(base, schema, expr, at)? else { return Ok(None) };
    Ok(Some(phys.evaluate(rows)?.into_array(rows.num_rows())?))
}

/// `evaluate_in`'s plan of `expr` over rows `schema` names, `now()` in it `at`. None where it doesn't plan over them.
pub(crate) fn planned(base: &SessionContext, schema: &datafusion::common::DFSchema, expr: &str, at: chrono::DateTime<chrono::Utc>) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    if crate::dropped_clauses::has(expr, &base.state_ref().read()) {
        return Ok(None); // (`abs(x) FILTER (WHERE …)`: SQL refuses it)
    }
    let Ok(e) = base.parse_sql_expr(expr, schema) else { return Ok(None) };
    let Ok(e) = (match crate::optimize::analyzed_alone(&e, schema) {
        true => Ok(e),
        false => analyzed(base, e, schema),
    }) else {
        return Ok(None);
    };
    // (some functions run only as what the optimizer's simplifier makes of them: `now()` its literal, COALESCE its CASE)
    let calls = crate::optimize::any_in(&e, &mut |x| matches!(x, datafusion::logical_expr::Expr::ScalarFunction(_)));
    let Ok(e) = (if calls { simplified(base, e, &Arc::new(schema.clone()), at) } else { Ok(e) }) else { return Ok(None) };
    // (a float IN list's zero, a CASE's and NULLIF's, as a query's plan has them: `ZerosIn`, 11-06 audit M5)
    let Ok(e) = crate::zeros_in::alone(e, schema) else { return Ok(None) };
    Ok(crate::checked::physical(&*base.state_ref().read(), e, schema).ok())
}

/// `e` over `schema` as a query's optimizer simplifies it, for a statement that started `at`: `now()` a literal, every function
/// it writes as another expression (COALESCE) as that.
fn simplified(base: &SessionContext, e: datafusion::logical_expr::Expr, schema: &Arc<datafusion::common::DFSchema>, at: chrono::DateTime<chrono::Utc>) -> datafusion::common::Result<datafusion::logical_expr::Expr> {
    use datafusion::logical_expr::simplify::SimplifyContext;
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    let options = Arc::clone(base.state_ref().read().config_options());
    let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(Arc::clone(schema)).with_config_options(options).with_query_execution_start_time(Some(at)).build());
    crate::optimize::simplified(e, schema, &simplifier)
}

/// `expr`, an expression of no column (a DEFAULT), parsed and analyzed as a query's projection is (`analyzed`): what
/// `values_of` works out. None where it doesn't plan alone (a subquery): SQL works it out instead.
pub fn alone(base: &SessionContext, expr: &str) -> Option<datafusion::logical_expr::Expr> {
    let schema = datafusion::common::DFSchema::empty();
    analyzed(base, base.parse_sql_expr(expr, &schema).ok()?, &schema).ok()
}

/// `n` values of `e` (`alone`'s): each row its own where it calls a volatile function (`uuid()`, `random()`), one instant
/// for `now()`. What `SELECT expr FROM range(n)` answers, without planning a query (a load that leaves a column out planned
/// one for each batch: two DEFAULTs took a 100-row `/append` from 2.6 to 4.6 ms, 12-01): simplified with the time now, as a
/// query's optimizer does, `at` (a statement's start, when given) or the time now: one value for every row where it is
/// one (a constant, `now()`), for `of_type` to cast once. None where it doesn't run alone (an asynchronous function, such
/// as `nextval`).
pub fn values_of(base: &SessionContext, e: datafusion::logical_expr::Expr, n: usize, at: Option<chrono::DateTime<chrono::Utc>>) -> Result<Option<datafusion::logical_expr::ColumnarValue>> {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::record_batch::RecordBatchOptions;
    use datafusion::common::DFSchema;
    let schema = Arc::new(DFSchema::empty());
    let Ok(e) = simplified(base, e, &schema, at.unwrap_or_else(crate::clock::wall)) else { return Ok(None) };
    let Ok(e) = crate::zeros_in::alone(e, &schema) else { return Ok(None) };
    let Ok(phys) = crate::checked::physical(&*base.state_ref().read(), e, &schema) else { return Ok(None) };
    let rows = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(n)))?;
    match phys.evaluate(&rows) {
        Ok(v) => Ok(Some(v)),
        // (an asynchronous function is planned, but runs only in a query: `nextval` is an `AsyncScalarUDF`)
        Err(e) if e.to_string().contains("async functions should not be called directly") => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// `n` values of `v` (`values_of`'s) as type `t` (`strict`): one value for every row cast once, then repeated (a
/// `DEFAULT now()` into a TIMESTAMP column cast each row's copy, 21 instructions a row).
pub fn of_type(v: datafusion::logical_expr::ColumnarValue, n: usize, t: &DataType) -> Result<ArrayRef> {
    use datafusion::logical_expr::ColumnarValue;
    match v {
        ColumnarValue::Array(a) => strict(&a, t),
        ColumnarValue::Scalar(one) => Ok(datafusion::common::ScalarValue::try_from_array(&strict(&one.to_array_of_size(1)?, t)?, 0)?.to_array_of_size(n)?),
    }
}

/// `e` as the analyzer leaves it in a query over `schema`: DataFusion's rules and Pondra's (`optimize::analyzer_rules`),
/// which planning an expression alone (`create_physical_expr`) doesn't run.
pub(crate) fn analyzed(base: &SessionContext, e: datafusion::logical_expr::Expr, schema: &datafusion::common::DFSchema) -> datafusion::common::Result<datafusion::logical_expr::Expr> {
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan, Projection};
    use datafusion::optimizer::analyzer::Analyzer;
    static ANALYZER: std::sync::LazyLock<Analyzer> = std::sync::LazyLock::new(|| Analyzer::with_rules(crate::optimize::analyzer_rules()));
    let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema: Arc::new(schema.clone()) }));
    let plan = LogicalPlan::Projection(Projection::try_new(vec![e], input)?);
    let state = base.state_ref();
    let plan = ANALYZER.execute_and_check(plan, state.read().config_options(), |_, _| {})?;
    match plan {
        LogicalPlan::Projection(mut p) if p.expr.len() == 1 => Ok(p.expr.remove(0).unalias()),
        _ => datafusion::common::internal_err!("an expression's projection analyzed into another plan"),
    }
}

/// Which of `rows` break `check`, a condition over their columns by name: those it is false for
/// (NULL passes, as with Postgres's CHECK). Expectations (`views::Expect`) and tables' CHECKs.
pub fn breaking(base: &SessionContext, rows: &RecordBatch, check: &str) -> Result<BooleanArray> {
    refused(&plan(base, &rows.schema(), check)?.0, rows, check)
}

/// `check` planned in `base` for rows of `schema`, and whether that plan holds for later rows: not when the condition calls a
/// function whose answer can change (`now()`, `random()`), which planning fixes at one value (`read`). Its arithmetic is checked
/// (`checked::physical`), so a row a SELECT of the condition refuses or keeps, the CHECK does too.
pub fn plan(base: &SessionContext, schema: &SchemaRef, check: &str) -> Result<(Arc<dyn PhysicalExpr>, bool)> {
    let schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
    let (expr, lasting) = read(base, &schema, check)?;
    Ok((crate::checked::physical(&*base.state_ref().read(), expr, &schema)?, lasting))
}

/// What `text` says of rows of `schema`, as `plan` reads it in `base`, and whether that holds for later rows. It is analyzed as a
/// query's WHERE is (`analyzed`: a DECIMAL quotient's places, SIMILAR TO, a text's '0x1F' read as a number, 12-07 audit H3). `now()`
/// is the time of the planning, as a query's is its start (planned without it, a CHECK calling `now()` was refused at CREATE
/// with an internal error).
pub(crate) fn read(base: &SessionContext, schema: &datafusion::common::DFSchema, text: &str) -> Result<(datafusion::logical_expr::Expr, bool)> {
    use datafusion::logical_expr::{simplify::SimplifyContext, Expr, Volatility};
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    let expr = base.parse_sql_expr(text, schema)?;
    let changing = crate::optimize::any_in(&expr, &mut |e| matches!(e, Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable));
    let expr = match crate::optimize::analyzed_alone(&expr, schema) {
        true => expr,
        false => analyzed(base, expr, schema)?,
    };
    let options = Arc::new(datafusion::config::ConfigOptions::clone(base.state_ref().read().config_options()));
    let now = ExprSimplifier::new(SimplifyContext::builder().with_schema(Arc::new(schema.clone())).with_config_options(options).with_current_time().build());
    let expr = crate::optimize::simplified(now.coerce(expr, schema)?, schema, &now)?;
    // (as a query's WHERE has it after the simplifier: a float IN list's zero is an `=`, which takes -0.0 too, 11-06 audit M5)
    Ok((crate::zeros_in::alone(expr, schema)?, !changing))
}

/// Which of `rows` break a CHECK planned for their schema (`plan`): as `breaking`.
pub fn refused(planned: &Arc<dyn PhysicalExpr>, rows: &RecordBatch, check: &str) -> Result<BooleanArray> {
    let value = planned.evaluate(rows)?.into_array(rows.num_rows())?;
    let Some(b) = value.as_boolean_opt() else { bail!("CHECK ({check}) is not a condition: it gives {}, not true or false (a condition, such as CHECK (amount > 0))", value.data_type()) };
    Ok(b.iter().map(|v| Some(v == Some(false))).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Int32Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};

    /// A table of `a`, `b`, `c` and a delete marker, as a keyed table has them.
    fn target() -> SchemaRef {
        let int = |n: &str| Field::new(n, DataType::Int32, true);
        Arc::new(Schema::new(vec![int("a"), int("b"), int("c"), Field::new("_deleted", DataType::Boolean, true)]))
    }

    /// One row of the named columns: `_deleted` a Boolean, the others Int32.
    fn row(names: &[&str]) -> RecordBatch {
        let fields: Vec<Field> = names.iter().map(|n| Field::new(*n, if *n == "_deleted" { DataType::Boolean } else { DataType::Int32 }, true)).collect();
        let columns: Vec<ArrayRef> = names.iter().map(|n| -> ArrayRef { if *n == "_deleted" { Arc::new(BooleanArray::from(vec![false])) } else { Arc::new(Int32Array::from(vec![1])) } }).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a row")
    }

    /// Text written into a list column is read as a list (Postgres's `{…}`, pgvector's and DuckDB's `[…]`), into a VECTOR's
    /// only of its length, refused in pgvector's words otherwise.
    #[test]
    fn text_into_a_list_column_reads_as_a_list() {
        use datafusion::arrow::util::display::array_value_to_string;
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("[1,2,3]"), Some("{4, 5.5,6}"), None]));
        let vector = DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Float32, true)), 3);
        let out = strict(&text, &vector).expect("three of each");
        assert_eq!(out.data_type(), &vector);
        let shown: Vec<String> = (0..3).map(|i| array_value_to_string(&out, i).unwrap()).collect();
        assert_eq!(shown, ["[1.0, 2.0, 3.0]", "[4.0, 5.5, 6.0]", ""]);
        let list = DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)));
        let ints: ArrayRef = Arc::new(StringArray::from(vec!["{4, 5,NULL}"]));
        assert_eq!(array_value_to_string(&strict(&ints, &list).unwrap(), 0).unwrap(), "[4, 5, ]", "a list of any length");
        let short: ArrayRef = Arc::new(StringArray::from(vec!["[1,2]"]));
        let e = anyhow::Error::from(strict(&short, &vector).unwrap_err());
        assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), ("expected 3 dimensions, not 2", "22000"));
        let bad: ArrayRef = Arc::new(StringArray::from(vec!["[1,2"]));
        assert_eq!(crate::codes::of(&strict(&bad, &vector).unwrap_err()), "22P02", "malformed");
    }

    #[test]
    fn a_short_row_pads_what_it_leaves_out_but_not_a_delete_marker() {
        let (out, padded) = fit_with(&target(), &row(&["a"])).expect("fits");
        assert_eq!(padded, ["b", "c"]);
        assert_eq!((out.column(0).null_count(), out.column(1).null_count(), out.column(3).null_count()), (0, 1, 1));
    }

    #[test]
    fn a_full_row_pads_nothing() {
        assert!(fit_with(&target(), &row(&["a", "b", "c"])).expect("fits").1.is_empty());
        assert!(fit_with(&target(), &row(&["a", "b", "c", "_deleted"])).expect("fits").1.is_empty());
    }

    #[test]
    fn a_row_wider_than_the_table_is_refused_as_42601() {
        let err = fit(&target(), &row(&["a", "b", "c", "_deleted", "x"])).expect_err("too wide");
        assert_eq!(crate::codes::of(&err), "42601");
    }

    #[test]
    fn a_row_gives_a_delete_marker_only_by_name() {
        // one value too many, none of them named `_deleted`: refused, not written as a delete
        let err = fit(&target(), &row(&["a", "b", "c", "x"])).expect_err("one value too many");
        assert_eq!(crate::codes::of(&err), "42601");
        // named, the marker fits
        assert!(fit_with(&target(), &row(&["a", "b", "c", "_deleted"])).expect("fits").1.is_empty());
        // a row of a value and a marker: b and c are padded, the marker is the row's own
        let (out, padded) = fit_with(&target(), &row(&["a", "_deleted"])).expect("fits");
        assert_eq!(padded, ["b", "c"]);
        assert_eq!((out.column(1).null_count(), out.column(2).null_count(), out.column(3).null_count()), (1, 1, 0));
    }

    #[test]
    fn text_into_a_bytea_column_is_read_as_postgres_reads_a_bytea() {
        use datafusion::arrow::array::StringArray;
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("\\x00ff"), Some("a\\\\b"), Some("plain"), None]));
        let bytes = strict(&text, &DataType::Binary).unwrap();
        let bytes = bytes.as_binary::<i32>();
        assert_eq!((bytes.value(0), bytes.value(1), bytes.value(2), bytes.is_null(3)), (&[0x00, 0xff][..], &b"a\\b"[..], &b"plain"[..], true));
        // (refused as byteain refuses it: an odd hex digit 22023, a backslash before anything else 22P02)
        let said = |s: &str| crate::codes::of(&strict(&(Arc::new(StringArray::from(vec![s])) as ArrayRef), &DataType::Binary).unwrap_err()).to_string();
        assert_eq!((said("\\xf"), said("a\\qb")), ("22023".to_string(), "22P02".to_string()));
    }

    #[test]
    fn text_into_a_timestamp_or_an_interval_column_is_read_as_a_query_reads_it() {
        // (12-08 audit H1: a zone after a TIMESTAMP's text is dropped, as Postgres reads it; an INTERVAL's text is Postgres's,
        // '5' 5 seconds and '1 day 02:00:00' the text Pondra writes, where Arrow's cast read 5 months and refused the clock)
        use datafusion::arrow::datatypes::{IntervalMonthDayNano, IntervalUnit, TimeUnit};
        let text = |xs: &[Option<&str>]| -> ArrayRef { Arc::new(StringArray::from(xs.to_vec())) };
        let ts = strict(&text(&[Some("2024-01-02 03:04:05+02"), Some("2024-01-02 10:00"), None]), &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
        let ts = ts.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>();
        let at = |h: i64, m: i64, s: i64| (1_704_153_600 + h * 3600 + m * 60 + s) * 1_000_000; // (2024-01-02 at h:m:s, in µs)
        assert_eq!((ts.value(0), ts.value(1), ts.is_null(2)), (at(3, 4, 5), at(10, 0, 0), true));
        let zoned = strict(&text(&[Some("2024-01-02 03:04:05+02")]), &DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))).unwrap();
        assert_eq!(zoned.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().value(0), at(1, 4, 5), "a TIMESTAMPTZ's is the instant");
        let iv = strict(&text(&[Some("5"), Some("1 day 02:00:00"), None]), &DataType::Interval(IntervalUnit::MonthDayNano)).unwrap();
        let iv = iv.as_primitive::<datafusion::arrow::datatypes::IntervalMonthDayNanoType>();
        assert_eq!((iv.value(0), iv.value(1), iv.is_null(2)), (IntervalMonthDayNano::new(0, 0, 5_000_000_000), IntervalMonthDayNano::new(0, 1, 7_200_000_000_000), true));
        assert_eq!(crate::codes::of(&strict(&text(&[Some("soon")]), &DataType::Interval(IntervalUnit::MonthDayNano)).unwrap_err()), "22007");
    }

    #[test]
    fn text_into_a_date_or_a_time_column_drops_its_zone() {
        use datafusion::arrow::util::display::array_value_to_string;
        let read = |xs: Vec<&str>, t: DataType| -> Vec<String> {
            let c = strict(&(Arc::new(StringArray::from(xs.clone())) as ArrayRef), &t).unwrap();
            (0..xs.len()).map(|i| array_value_to_string(&c, i).unwrap()).collect()
        };
        // (pgjdbc's setDate, the day the text writes, not UTC's; beside one with no zone)
        assert_eq!(read(vec!["2026-01-31 +00", "2026-01-31 23:00:00-02", "2026-02-01"], DataType::Date32), ["2026-01-31", "2026-01-31", "2026-02-01"]);
        assert_eq!(read(vec!["10:11:12+02", "10:11:13"], DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond)), ["10:11:12", "10:11:13"]);
        assert!(strict(&(Arc::new(StringArray::from(vec!["2026-01-31 soon"])) as ArrayRef), &DataType::Date32).is_err(), "what isn't a zone is no date");
    }

    #[test]
    fn strict_refuses_a_text_past_an_integer_as_22003() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["2147483648"]));
        let err = strict(&text, &DataType::Int32).expect_err("past the range");
        assert_eq!(crate::codes::of(&err), "22003");
        assert_eq!(crate::codes::words(&err), "value \"2147483648\" is out of range for type integer");
    }

    #[test]
    fn conform_gives_nulls_for_a_column_the_batch_lacks() {
        let target: SchemaRef = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Int32, true)]));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)])), vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef]).expect("a batch");
        let out = conform(&batch, &target).expect("conforms");
        assert_eq!(out.schema(), target);
        assert_eq!((out.column(0).null_count(), out.column(1).null_count()), (0, 2));
    }

    #[test]
    fn breaking_finds_the_rows_a_check_is_false_for_and_passes_a_null() {
        let n: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(0), None, Some(-1)]));
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)])), vec![n]).expect("rows");
        let broke = breaking(&SessionContext::new(), &rows, "n > 0").expect("plans");
        assert_eq!(broke.iter().collect::<Vec<_>>(), [Some(false), Some(true), Some(false), Some(true)]);
    }

    /// The batches of one stream joined a column at a time, on one thread or several, are the rows `conform` makes of each, one after another: a column cast,
    /// moved, left out or not the table's, and no batch at all; a value that won't go is refused in the same words.
    #[test]
    fn batches_joined_a_column_at_a_time_are_each_conformed() {
        use datafusion::arrow::array::{DictionaryArray, Int64Array, LargeStringArray};
        use datafusion::arrow::datatypes::Int32Type;
        let s: SchemaRef = Arc::new(Schema::new([("a", DataType::Int32), ("t", DataType::Utf8), ("d", DataType::Utf8), ("none", DataType::Boolean), ("same", DataType::Int64)].map(|(n, t)| Field::new(n, t, true)).to_vec()));
        let batch = |from: i64, n: i64| {
            let ids = || Int64Array::from_iter((from..from + n).map(|i| (i % 5 > 0).then_some(i)));
            let words = || (from..from + n).map(|i| (i % 3 > 0).then(|| format!("w{}", i % 7))).collect::<Vec<_>>();
            let d: DictionaryArray<Int32Type> = words().iter().map(|w| w.as_deref()).collect();
            let columns: [(&str, ArrayRef); 5] = [("same", Arc::new(ids())), ("d", Arc::new(d)), ("other", Arc::new(ids())), ("t", Arc::new(LargeStringArray::from(words()))), ("a", Arc::new(ids()))];
            RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true))).expect("a batch")
        };
        let given = batch(0, 1).schema();
        for sent in [vec![], vec![batch(0, 9)], vec![batch(0, 40), batch(40, 0), batch(40, 3)]] {
            let each = sent.iter().map(|b| conform(b, &s).expect("conforms")).collect::<Vec<_>>();
            for bytes in [0, crate::answer::OWNED_APART] { // (on this thread, and on as many as are free)
                assert_eq!(joined(&given, sent.clone(), &s, bytes).expect("joins"), datafusion::arrow::compute::concat_batches(&s, &each).expect("concat"));
            }
        }
        let wide = [batch(1, 3), batch(1 << 40, 3)];
        let one = conform(&wide[1], &s).expect_err("past an INTEGER").to_string();
        assert_eq!(joined(&given, wide.to_vec(), &s, 0).expect_err("past an INTEGER").to_string(), one);
    }

    /// A float's zero is one value in a CHECK, an expectation, an upsert's condition and a DEFAULT, as in a query's WHERE:
    /// `CHECK (x NOT IN (0.0))` refuses -0.0, as Postgres does (11-06 audit M5; `zeros_in`).
    #[test]
    fn a_float_zero_is_one_value_in_a_check_and_an_expression_alone() {
        use datafusion::arrow::array::Float64Array;
        let x: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), Some(2.0), Some(1.0), None]));
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, true)])), vec![x]).expect("rows");
        let base = SessionContext::new();
        let broke = |check: &str| breaking(&base, &rows, check).expect("plans").iter().map(|b| b == Some(true)).collect::<Vec<_>>();
        // (a list of more than 3: the simplifier makes a shorter one ORed `=`s, which never compared bits)
        assert_eq!(broke("x NOT IN (2.0, 3.0, 4.0, 0.0)"), [true, true, true, false, false], "-0.0 is 0.0");
        assert_eq!(broke("x NOT IN (2.0, 3.0, 4.0, -0.0)"), [true, true, true, false, false]);
        assert_eq!(broke("x IN (2.0, 3.0, 4.0, 0.0)"), [false, false, false, true, false]);
        assert_eq!(broke("x NOT IN (0.0)"), [true, true, false, false, false]);
        let value = |e: &str| evaluate(&base, &rows, e).expect("evaluates").expect("plans");
        assert_eq!(value("x IN (2.0, 0.0)").as_boolean().iter().collect::<Vec<_>>(), [Some(true), Some(true), Some(true), Some(false), None]);
        let case = value("CASE x WHEN 0.0 THEN 1 ELSE 2 END");
        let case = datafusion::arrow::compute::cast(&case, &DataType::Int64).expect("a number");
        assert_eq!(case.as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().to_vec(), [1, 1, 2, 2, 2]);
        assert_eq!(value("NULLIF(x, 0)").null_count(), 3, "both zeros, and the NULL");
    }
}
