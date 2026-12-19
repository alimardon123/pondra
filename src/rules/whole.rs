//! A table's whole-table rules (step 9 Q1b, M19): `EXPECT (sum(amount) >= 0)`, `EXPECT (max(placed_at) > now() -
//! INTERVAL '1 hour')`, a condition over the table's aggregates. They are kept as running totals, the way a materialized
//! view keeps its groups (`finish.rs`, ADR-055): the rule is split once into what a partial row adds up (counts, sums,
//! mins and maxes) and a finish over it, `holds`. Each write's rows give one partial row (`Partials::of`), committed with
//! them; a change's old rows give one that takes theirs back (`Partials::taken`). The partial rows add up as they are read,
//! in the rule's hidden merge table (`table`), whose finish says whether the rule holds then (`now()` is the read's). A
//! min or a max can't be taken back: once a change took rows back (`TAKEN`), such a rule is worked out from the table as
//! it is read. Nothing here reads storage, so the rules run alike in every form.
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
use crate::rules_of_change::ChangeRules;
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use super::{Expect, Expected};

/// The name a rule's partial query reads its table by.
pub const SOURCE: &str = "__t";
/// The partial row's key: one group, the whole table.
pub const KEY: &str = "whole";
/// The finish's answer: does the rule hold (`cond IS NOT FALSE`: a NULL passes, as a CHECK's does)?
pub const HOLDS: &str = "holds";
/// The partial row's count of the rows a change took back.
pub const TAKEN: &str = "__taken";

/// What the hidden tables of whole-table rules are named from (`table`).
pub const PREFIX: &str = "pondra$rule$";

/// The hidden merge table rule `id`'s partial rows add up in (named by the rule's id: a rename moves nothing).
pub fn table(id: &str) -> String { format!("{PREFIX}{id}") }

/// A whole-table rule, split (`finish::split`) once from its condition: the partial query over `SOURCE` (its keys, then
/// what it adds up, `split.columns`) and the finish over the partial table, whose `holds` says whether the rule holds.
pub struct Whole {
    pub split: crate::finish::Split,
    /// Does it keep a min or a max (bool_and, bool_or), which a change can't take back?
    pub picks: bool,
}

impl Whole {
    /// What its hidden table answers as it is read (`TableMeta::finish`): `KEY`, `HOLDS` (`now()` the read's) and `TAKEN`,
    /// over the partial rows `p` adds up.
    pub fn finish(&self, p: &Partials) -> Result<crate::table_record::Finish> {
        let decimal = |c: &str| p.schema.field_with_name(c).is_ok_and(|f| matches!(f.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..)));
        let sql = self.split.finish(decimal, &[]);
        let mut q = match Parser::parse_sql(&GenericDialect {}, &sql)?.pop() {
            Some(ast::Statement::Query(q)) => q,
            _ => bail!("a rule's finish is a query: {sql}"),
        };
        let ast::SetExpr::Select(s) = q.body.as_mut() else { bail!("a rule's finish is a SELECT: {sql}") };
        s.projection.push(ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(ast::Ident::with_quote('"', TAKEN)))); // (a pick taken back: worked out from the table)
        let columns = [(KEY, "Boolean"), (HOLDS, "Boolean"), (TAKEN, "Int64")].map(|(c, t)| (c.to_string(), t.to_string())).to_vec();
        Ok(crate::table_record::Finish { sql: crate::text::print(&*q), columns, ..Default::default() })
    }
}

/// The hidden table rule `id`'s partial rows add up in, as the commit that makes the rule makes it (`views::checked_tables`):
/// keyed by `KEY`, so its rows merge into one as it is read, each partial column by its kind, then finished by `w`.
pub fn kept_in(w: &Whole, p: &Partials, visible: u64) -> Result<crate::store::TableMeta> {
    let columns = p.schema.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    let mut m = crate::store::TableMeta::with_columns(columns);
    m.key = vec![KEY.to_string()];
    m.merge = p.merges().map(|(c, kind)| (c, kind.to_string())).collect();
    m.finish = Some(w.finish(p)?);
    m.tiered = visible;
    Ok(m)
}

/// Is `e` a whole-table rule (an EXPECT over the table's aggregates: `of`)?
pub fn is_whole(e: &Expect) -> bool { e.on == super::OnViolation::Keep && matches!(of(&e.check, crate::defaults::base()), Ok(Some(_))) }

/// The entries of `rules`' whole-table rules' hidden tables (`table`): deleted with the rules, or with a table that isn't
/// kept to be undropped.
pub fn tables_of(rules: &[Expect]) -> Vec<String> { rules.iter().filter(|e| is_whole(e)).map(|e| crate::store::table_key(&table(&e.id))).collect() }

/// The entries of the hidden tables of `before`'s whole-table rules that `after` hasn't (by id): deleted in the commit that
/// writes `after` (a DROP CONSTRAINT's, a DROP COLUMN's).
pub fn gone(before: &[Expect], after: &[Expect]) -> Vec<String> {
    let left: Vec<Expect> = before.iter().filter(|e| !after.iter().any(|a| a.id == e.id)).cloned().collect();
    tables_of(&left)
}

/// The lake format `rules`, a table's checks that keep or leave out a row, need: `WHOLE_RULES` with a whole-table rule
/// among them, else `RULES`.
pub fn format(rules: &[Expect]) -> u32 {
    match rules.iter().any(is_whole) {
        true => crate::format::WHOLE_RULES,
        false => crate::format::RULES,
    }
}

/// Whether aggregate `name` is kept as a rule's running total (`rules_of_change::Partial::totals`).
fn kept(name: &str) -> bool { ChangeRules::get().aggregate(name).is_some_and(|a| a.kept.totals()) }

/// The session's aggregate functions' names (`finish::split` takes them as a set).
fn aggregates(base: &SessionContext) -> HashSet<String> { base.state_ref().read().aggregate_functions().keys().cloned().collect() }

fn lower(n: &ast::ObjectName) -> String { n.0.last().map(|p| p.to_string().trim_matches('"').to_lowercase()).unwrap_or_default() }

/// `check` as a whole-table rule, when it reads an aggregate (None: a row's rule). Refused, in Postgres's codes: a column
/// read outside an aggregate (42803: the table is one group), an aggregate inside another (42803), a window function
/// (42P20), a subquery (0A000, step 9 Q1c), and an aggregate that can't be kept as a running total (0A000: DISTINCT, a
/// variance, …, which `finish::split` and the change rules' `totals` name).
pub fn of(check: &str, base: &SessionContext) -> Result<Option<Whole>> {
    let Ok(mut e) = Parser::new(&GenericDialect {}).try_with_sql(check).and_then(|mut p| p.parse_expr()) else { return Ok(None) }; // (its planning says why)
    let is_aggregate = |f: &ast::Function| f.over.is_none() && base.state_ref().read().aggregate_functions().contains_key(&lower(&f.name));
    let mut any = false;
    let mut why: Option<anyhow::Error> = None;
    let _ = crate::walk::visit_expressions(&e, |x| {
        why = match x {
            ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. } => Some(crate::codes::coded("0A000", "cannot use subquery in a rule (a rule reading another table comes with step 9 Q1c)")),
            ast::Expr::Function(f) if f.over.is_some() => Some(crate::codes::coded("42P20", "window functions are not allowed in a rule")),
            ast::Expr::Function(f) if is_aggregate(f) && matches!(&f.args, ast::FunctionArguments::List(l) if l.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct)) => {
                Some(crate::codes::coded("0A000", format!("{}(DISTINCT …) needs every row, not a running total ({} are kept): for no repeats, declare UNIQUE (…); to check the distinct values, give a view that groups by them its own EXPECT", lower(&f.name), ChangeRules::get().totals())))
            }
            ast::Expr::Function(f) if is_aggregate(f) && !kept(&lower(&f.name)) => {
                Some(crate::codes::coded("0A000", format!("{}() isn't kept as a rule's running total: write one of {} instead", lower(&f.name), ChangeRules::get().totals())))
            }
            ast::Expr::Function(f) if is_aggregate(f) => {
                any = true;
                let mut nested = false;
                let _ = crate::walk::visit_expressions(&f.args, |y| match y {
                    ast::Expr::Function(g) if is_aggregate(g) => {
                        nested = true;
                        ControlFlow::Break(())
                    }
                    _ => ControlFlow::Continue(()),
                });
                nested.then(|| crate::codes::coded("42803", "aggregate function calls cannot be nested"))
            }
            _ => None,
        };
        if why.is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    });
    if let Some(why) = why {
        return Err(why);
    }
    if !any {
        return Ok(None);
    }
    // (every column inside an aggregate: what's left once they are taken out names none)
    let mut rest = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut rest, |x| {
        if matches!(x, ast::Expr::Function(f) if is_aggregate(f)) {
            *x = ast::Expr::value(ast::Value::Null);
        }
        ControlFlow::<()>::Continue(())
    });
    let mut outside = None;
    let _ = crate::walk::visit_expressions(&rest, |x| match x {
        ast::Expr::Identifier(i) => {
            outside = Some(crate::text::ident(i));
            ControlFlow::Break(())
        }
        ast::Expr::CompoundIdentifier(p) => {
            outside = p.last().map(crate::text::ident);
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    });
    if let Some(c) = outside {
        return Err(crate::codes::coded("42803", format!("column \"{c}\" must appear in an aggregate: a whole-table rule reads the table as one group (as in EXPECT (max({c}) > …))")));
    }
    // (a sum is NULL once no value is left, as its query's: kept beside the count of its values, which a change takes back too)
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if let ast::Expr::Function(f) = x {
            if f.over.is_none() && lower(&f.name) == "sum" {
                let mut count = f.clone();
                count.name = ast::ObjectName::from(vec![ast::Ident::new("count")]);
                let guarded = format!("(CASE WHEN {} = 0 THEN NULL ELSE {} END)", crate::text::print(&count), crate::text::print(&*f));
                if let Ok(g) = Parser::new(&GenericDialect {}).try_with_sql(&guarded).and_then(|mut p| p.parse_expr()) {
                    *x = g;
                    return ControlFlow::<()>::Continue(()); // (not into what it put: the sum inside is the one it guards)
                }
            }
        }
        ControlFlow::Continue(())
    });
    let sql = format!("SELECT true AS {KEY}, (({}) IS NOT FALSE) AS {HOLDS} FROM {SOURCE} GROUP BY {KEY}", crate::text::print(&e));
    let split = match crate::finish::split(&sql, &[KEY.to_string(), HOLDS.to_string()], &aggregates(base), false) {
        Ok(Some(s)) => s,
        Ok(None) => bail!("EXPECT ({check}): its aggregates couldn't be split into running totals"),
        Err(e) => return Err(crate::codes::coded("0A000", format!("EXPECT ({check}): {e:#}"))),
    };
    if let Some((call, _, _)) = split.columns.iter().find(|(_, _, kind)| !matches!(*kind, "count" | "sum" | "min" | "max")) {
        return Err(crate::codes::coded("0A000", format!("{call} isn't kept as a rule's running total: write one of {} instead", ChangeRules::get().totals())));
    }
    let picks = split.columns.iter().any(|(_, _, kind)| matches!(*kind, "min" | "max"));
    Ok(Some(Whole { split, picks }))
}

/// What a whole-table rule adds up, planned for a table's rows (`rows`): each partial column's aggregate, with its FILTER,
/// and its merge kind; and the partial row's schema (`KEY`, the columns, `TAKEN`), as the rule's hidden table keeps it.
pub struct Partials {
    aggs: Vec<(Arc<AggregateFunctionExpr>, Option<Arc<dyn PhysicalExpr>>, &'static str)>,
    schema: SchemaRef,
}

impl Partials {
    /// `w`'s aggregates planned over `rows`, in `base` (DataFusion's own accumulators: a sum's type, a decimal's places and
    /// an overflow as its query's). Refused: a function whose value changes from call to call (`now()`, `random()`) inside
    /// an aggregate, which a running total would judge each row by at its own write.
    pub fn plan(base: &SessionContext, rows: &SchemaRef, w: &Whole) -> Result<Partials> {
        use datafusion::common::{tree_node::TreeNode, DFSchema};
        use datafusion::logical_expr::{simplify::SimplifyContext, Expr, Volatility};
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;
        let schema = Arc::new(DFSchema::try_from(rows.as_ref().clone())?);
        let options = Arc::new(datafusion::config::ConfigOptions::clone(base.state_ref().read().config_options()));
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(schema.clone()).with_config_options(options).build());
        // (each aggregate's arguments and FILTER planned as a query's are: analyzed, and `+ - *` checked, so a running
        // total's argument past BIGINT is refused, not wrapped round: `checked::physical`, 12-08 audit M4)
        let planned_expr = |e: &Expr| -> Result<Arc<dyn PhysicalExpr>> {
            let e = match crate::optimize::analyzed_alone(e, &schema) {
                true => e.clone(),
                false => super::fit::analyzed(base, e.clone(), &schema)?,
            };
            let e = crate::zeros_in::alone(e, &schema)?;
            Ok(crate::checked::physical(&*base.state_ref().read(), e, &schema)?)
        };
        let mut aggs = vec![];
        let mut fields = vec![Field::new(KEY, DataType::Boolean, false)];
        for (call, name, kind) in &w.split.columns {
            let expr = simplifier.coerce(base.parse_sql_expr(call, &schema)?, &schema)?;
            let Expr::AggregateFunction(f) = expr.unalias() else { bail!("{call} is not an aggregate") }; // (count(*) comes named)
            let changing = |e: &Expr| e.exists(|e| Ok(matches!(e, Expr::ScalarFunction(s) if s.func.signature().volatility != Volatility::Immutable)));
            if f.params.args.iter().chain(f.params.filter.as_deref()).map(changing).collect::<datafusion::error::Result<Vec<bool>>>()?.into_iter().any(|c| c) {
                return Err(crate::codes::coded("0A000", format!("{call}: a value that changes as time goes (now(), random()) can't be inside a running total; compare the aggregate with it instead, as in max(placed_at) > now() - INTERVAL '1 hour'")));
            }
            let args = f.params.args.iter().map(planned_expr).collect::<Result<Vec<_>>>()?;
            let filter = f.params.filter.as_deref().map(planned_expr).transpose()?;
            let built = datafusion::physical_expr::aggregate::AggregateExprBuilder::new(f.func.clone(), args).schema(rows.clone()).alias(name).build()?;
            let field = built.field();
            fields.push(Field::new(name, field.data_type().clone(), true));
            aggs.push((Arc::new(built), filter, *kind));
        }
        fields.push(Field::new(TAKEN, DataType::Int64, false));
        Ok(Partials { aggs, schema: Arc::new(Schema::new(fields)) })
    }

    /// Each partial column's merge kind (`finish::merged`), by name: the hidden table's `merge`.
    pub fn merges(&self) -> impl Iterator<Item = (String, &'static str)> + '_ {
        self.schema.fields()[1..=self.aggs.len()].iter().zip(&self.aggs).map(|(f, (_, _, kind))| (f.name().clone(), *kind)).chain([(TAKEN.to_string(), "sum")])
    }

    /// The partial row of `rows` (a table's rows, as it holds them): what each aggregate adds up over them.
    pub fn of(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let mut columns: Vec<ArrayRef> = vec![Arc::new(BooleanArray::from(vec![true]))];
        for ((agg, filter, _), field) in self.aggs.iter().zip(&self.schema.fields()[1..]) {
            // The FILTER cuts the rows first (a row it drops can't overflow a total): the arguments see only the rows kept.
            let kept;
            let batch = match filter {
                Some(f) => {
                    let mask = f.evaluate(rows)?.into_array(rows.num_rows())?;
                    let mask = mask.as_boolean_opt().context("a FILTER that is not a condition")?;
                    let mask = if mask.null_count() > 0 { datafusion::arrow::compute::prep_null_mask_filter(mask) } else { mask.clone() };
                    kept = datafusion::arrow::compute::filter_record_batch(rows, &mask)?;
                    &kept
                }
                None => rows,
            };
            let args = agg.expressions().iter().map(|e| e.evaluate(batch)?.into_array(batch.num_rows())).collect::<datafusion::error::Result<Vec<ArrayRef>>>()?;
            let mut acc = agg.create_accumulator()?;
            acc.update_batch(&args)?;
            let value = acc.evaluate()?.to_array_of_size(1)?;
            columns.push(match value.data_type() == field.data_type() {
                true => value,
                false => datafusion::arrow::compute::cast(&value, field.data_type())?,
            });
        }
        columns.push(Arc::new(Int64Array::from(vec![0])));
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    /// The partial row of the rows a table has as the rule is added to it, from what its partial query (`Whole::split`'s,
    /// over the table) answered, `totals`: each column as this keeps it, none taken.
    pub fn started(&self, totals: &RecordBatch) -> Result<RecordBatch> {
        let mut columns: Vec<ArrayRef> = vec![Arc::new(BooleanArray::from(vec![true]))];
        for f in &self.schema.fields()[1..=self.aggs.len()] {
            let c = totals.column_by_name(f.name()).with_context(|| format!("a rule's partial query gave no {}", f.name()))?;
            columns.push(datafusion::arrow::compute::cast(&c.slice(0, 1), f.data_type())?);
        }
        columns.push(Arc::new(Int64Array::from(vec![0])));
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    /// The partial row that takes `rows` back (a change's old rows): their counts and sums negated, their mins and maxes
    /// none (a pick can't be taken back), and how many rows were taken (`TAKEN`).
    pub fn taken(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let p = self.of(rows)?;
        let mut columns: Vec<ArrayRef> = vec![p.column(0).clone()];
        for (i, (_, _, kind)) in self.aggs.iter().enumerate() {
            let c = p.column(i + 1);
            columns.push(match *kind {
                "count" | "sum" => datafusion::arrow::compute::kernels::numeric::neg_wrapping(c)?,
                _ => datafusion::arrow::array::new_null_array(c.data_type(), 1),
            });
        }
        columns.push(Arc::new(Int64Array::from(vec![rows.num_rows() as i64])));
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

/// Partial rows of one rule (`Partials::of`, `taken`), added up into one, as its hidden table would add them as it is read
/// (`finish::merged`): counts, sums and `TAKEN` summed, mins and maxes taken, a column's kind by the name `finish` gave it
/// (`__count…`, `__sum…`, `__min…`, `__max…`). A bulk write's batches then commit one row, not one a batch.
pub fn combined(rows: &RecordBatch) -> Result<RecordBatch> {
    use datafusion::common::ScalarValue;
    if rows.num_rows() <= 1 {
        return Ok(rows.clone());
    }
    let mut columns: Vec<ArrayRef> = vec![];
    for (field, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let name = field.name();
        let pick = |take: std::cmp::Ordering| -> Result<ScalarValue> {
            let mut best = ScalarValue::try_from(c.data_type())?;
            for i in 0..c.len() {
                let v = ScalarValue::try_from_array(c, i)?;
                if !v.is_null() && (best.is_null() || v.partial_cmp(&best) == Some(take)) {
                    best = v;
                }
            }
            Ok(best)
        };
        let value = if name == KEY {
            ScalarValue::Boolean(Some(true))
        } else if name.starts_with("__min") {
            pick(std::cmp::Ordering::Less)?
        } else if name.starts_with("__max") {
            pick(std::cmp::Ordering::Greater)?
        } else if name.starts_with("__count") || name.starts_with("__sum") || name == TAKEN {
            let mut total = ScalarValue::try_from(c.data_type())?;
            for i in 0..c.len() {
                let v = ScalarValue::try_from_array(c, i)?;
                total = match (total.is_null(), v.is_null()) {
                    (_, true) => total,
                    (true, false) => v,
                    (false, false) => total.add_checked(&v)?,
                };
            }
            total
        } else {
            bail!("{name}: a partial column of no kind it knows");
        };
        columns.push(value.to_array_of_size(1)?);
    }
    Ok(RecordBatch::try_new(rows.schema(), columns)?)
}

/// Each of `rules`' plan as a whole-table rule (None: a row's rule), for rows of `schema`: kept with the table (`memo`),
/// made once in `base`'s session.
pub(crate) fn planned(rules: &[Expect], base: &SessionContext, schema: &SchemaRef, memo: &crate::table_record::Memo) -> Result<Arc<Vec<Option<Arc<Partials>>>>> {
    type Made = (String, std::result::Result<Arc<Vec<Option<Arc<Partials>>>>, String>);
    let make = || -> Result<Arc<Vec<Option<Arc<Partials>>>>> {
        Ok(Arc::new(rules.iter().map(|e| of(&e.check, base)?.map(|w| Partials::plan(base, schema, &w).map(Arc::new)).transpose()).collect::<Result<Vec<_>>>()?))
    };
    let kept = memo.0.get_or_init(|| Arc::new((base.session_id(), make().map_err(|e| format!("{e:#}"))) as Made));
    match kept.downcast_ref::<Made>() {
        Some((session, Ok(p))) if *session == base.session_id() && p.len() == rules.len() => Ok(p.clone()),
        Some((session, Err(e))) if *session == base.session_id() => bail!("{e}"),
        _ => make(), // (another session's plans, as `Planned::of` has it: made again, not kept)
    }
}

/// `found`'s partial rows for `rules`' whole-table rules (`plans`, as `planned` made them) over `kept`, the rows a write
/// keeps: a delete marker's row adds nothing (its key's old row is what it takes back). `back`: `kept` are a change's old
/// rows, which take theirs back (`Partials::taken`).
pub(crate) fn add(found: &mut Expected, rules: &[Expect], plans: &[Option<Arc<Partials>>], kept: &RecordBatch, back: bool) -> Result<()> {
    if plans.iter().all(Option::is_none) || kept.num_rows() == 0 {
        return Ok(());
    }
    let kept = match kept.column_by_name("_deleted").and_then(|d| d.as_boolean_opt()) {
        Some(d) if d.true_count() > 0 => datafusion::arrow::compute::filter_record_batch(kept, &datafusion::arrow::compute::not(&datafusion::arrow::compute::prep_null_mask_filter(d))?)?,
        _ => kept.clone(),
    };
    let mut more = Expected::default();
    for (e, p) in rules.iter().zip(plans) {
        if let Some(p) = p {
            more.wholes.push((e.clone(), if back { p.taken(&kept)? } else { p.of(&kept)? }));
        }
    }
    found.add(more)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, StringArray};

    fn base() -> &'static SessionContext { crate::defaults::base() }

    fn rows() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("amount", DataType::Int64, true), Field::new("price", DataType::Float64, true), Field::new("country", DataType::Utf8, true)]));
        RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![Some(5), Some(-3), None])),
            Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), Some(4.0)])),
            Arc::new(StringArray::from(vec![Some("uz"), None, Some("de")])),
        ]).unwrap()
    }

    fn code(check: &str) -> Option<String> { of(check, base()).err().map(|e| crate::codes::of(&e).to_string()) }

    /// A row's rule is none; each aggregate is a column of the partial row, its kind as a view keeps it; what can't be a
    /// running total, or reads a column outside an aggregate, is refused in Postgres's codes.
    #[test]
    fn a_condition_over_aggregates_splits_into_running_totals() {
        assert!(of("amount > 0", base()).unwrap().is_none());
        let w = of("sum(amount) >= 0 AND count(country) >= 0.5 * count(*)", base()).unwrap().expect("a whole-table rule");
        let kinds: Vec<&str> = w.split.columns.iter().map(|(_, _, k)| *k).collect();
        assert!(kinds.contains(&"sum") && kinds.contains(&"count") && !w.picks, "{:?}", w.split.columns);
        assert!(of("max(amount) < 100", base()).unwrap().unwrap().picks);
        assert_eq!(code("sum(amount) > amount").as_deref(), Some("42803"));
        assert_eq!(code("sum(max(amount)) > 0").as_deref(), Some("42803"));
        assert_eq!(code("count(DISTINCT amount) > 0").as_deref(), Some("0A000"));
        assert_eq!(code("variance(amount) < 4").as_deref(), Some("0A000"));
        assert_eq!(code("row_number() OVER () > 0").as_deref(), Some("42P20"));
        assert_eq!(code("sum(amount) > (SELECT 1)").as_deref(), Some("0A000"));
    }

    /// A batch's partial row adds up what its query would (a FILTER's rows only); the row that takes the same rows back
    /// adds up to nothing but its picks, and counts them taken; a value that changes as time goes can't be inside a total.
    #[test]
    fn a_batch_adds_up_as_its_query_and_its_old_rows_take_it_back() {
        let b = rows();
        let w = of("sum(amount) FILTER (WHERE price > 2) <= 0 AND max(price) < 10 AND count(*) = 3", base()).unwrap().unwrap();
        let p = Partials::plan(base(), &b.schema(), &w).unwrap();
        let row = p.of(&b).unwrap();
        assert_eq!(row.num_rows(), 1);
        let by = |r: &RecordBatch, kind: &str| -> Vec<String> {
            p.merges().filter(|(_, k)| *k == kind).map(|(n, _)| datafusion::arrow::util::display::array_value_to_string(r.column_by_name(&n).unwrap(), 0).unwrap()).collect()
        };
        assert!(by(&row, "sum").contains(&"-3".to_string()), "the filtered sum: {row:?}");
        assert!(by(&row, "max").contains(&"4.0".to_string()), "{row:?}");
        let back = p.taken(&b).unwrap();
        assert!(by(&back, "sum").iter().all(|v| v == "3" || v == "-3" || v.starts_with('-') || v == "0"), "{back:?}");
        assert_eq!(back.column_by_name(TAKEN).unwrap().as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 3);
        assert!(by(&back, "max").iter().all(|v| v.is_empty()), "a pick isn't taken back: {back:?}");
        let both = combined(&datafusion::arrow::compute::concat_batches(&row.schema(), &[row.clone(), p.of(&b.slice(0, 1)).unwrap(), back.clone()]).unwrap()).unwrap();
        assert_eq!(both.num_rows(), 1);
        assert_eq!(both.column_by_name("__count").unwrap().as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 1, "three rows, one more, three taken back: {both:?}");
        assert!(by(&both, "max").contains(&"4.0".to_string()), "the greatest pick stays: {both:?}");
        let err = Partials::plan(base(), &b.schema(), &of("count(*) FILTER (WHERE price > random()) > 0", base()).unwrap().unwrap()).err().expect("refused");
        assert_eq!(crate::codes::of(&err), "0A000", "{err:#}");
    }

    /// A rule's running totals plan their arguments as a query does (12-08 audit M4): a `*` past BIGINT inside one is
    /// refused as an overflow, as its query's is, not wrapped round into a total that still passes.
    #[test]
    fn a_rules_running_totals_are_planned_as_a_query_is() {
        let schema = Arc::new(Schema::new(vec![Field::new("amount", DataType::Int64, true)]));
        let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![Some(i64::MAX / 2 + 1)]))]).unwrap();
        let p = Partials::plan(base(), &schema, &of("sum(amount * 2) >= 0", base()).unwrap().unwrap()).unwrap();
        let err = p.of(&b).err().expect("an overflow refused, not wrapped round");
        assert!(format!("{err:#}").to_lowercase().contains("overflow"), "{err:#}");
        let fine = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![Some(5), None]))]).unwrap();
        assert_eq!(p.of(&fine).unwrap().num_rows(), 1, "and a batch within BIGINT adds up as before");
    }

    /// 12-09 audit M7: a FILTER cuts the rows before a running total adds them, so a row it drops can't overflow the total
    /// (`a = 2^62` under `sum(a * 2) FILTER (WHERE a < 10)` answers, as its query does); unfiltered, the overflow is refused.
    #[test]
    fn a_rules_filter_cuts_rows_before_its_totals_add_them() {
        let schema = Arc::new(Schema::new(vec![Field::new("amount", DataType::Int64, true)]));
        let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![Some(i64::MAX / 2 + 1), Some(3), None]))]).unwrap();
        let p = Partials::plan(base(), &schema, &of("sum(amount * 2) FILTER (WHERE amount < 10) >= 0", base()).unwrap().unwrap()).unwrap();
        let part = p.of(&b).expect("the row the FILTER drops is not added");
        assert_eq!(part.num_rows(), 1);
        let sum = p.merges().find(|(_, k)| *k == "sum").map(|(n, _)| n).expect("a sum column");
        let got = datafusion::arrow::util::display::array_value_to_string(part.column_by_name(&sum).unwrap(), 0).unwrap();
        assert_eq!(got, "6", "3 * 2: {part:?}");
        let p = Partials::plan(base(), &schema, &of("sum(amount * 2) >= 0", base()).unwrap().unwrap()).unwrap();
        let err = p.of(&b).err().expect("unfiltered, the same overflow refused");
        assert!(format!("{err:#}").to_lowercase().contains("overflow"), "{err:#}");
    }
}
