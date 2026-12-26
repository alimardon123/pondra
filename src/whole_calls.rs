//! A call with a lambda (`list_filter(l, x -> x > n)`) as the steps of a plan run it. DataFusion numbers a lambda's variables
//! after the columns of the rows it plans the call over, and its rules take a lambda for an expression like any other. So a call
//! over rows that got more columns since read one of them in its variable's place (a table with changed rows, whose scan reads
//! `_row_id` too: XX000 "Field of physical LambdaVariable … doesn't match"), a join's ON lost its lambda to a projection under
//! the join, and a sort by one was not seen to be sorted. A `Whole` call's variables are numbered past any column, and it shows
//! the rules the columns it reads, which is all they may move.
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::Result;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{Column, LambdaVariable};
use datafusion::physical_expr::HigherOrderFunctionExpr;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::PhysicalExpr;
use std::sync::Arc;

/// What a variable's number starts from: past any column's, and a page's 32 bits hold it.
const PAST: usize = 4_000_000_000;

/// Whether `e` is a call with a lambda.
pub(crate) fn takes_lambda(e: &Arc<dyn PhysicalExpr>) -> bool { e.is::<HigherOrderFunctionExpr>() }

/// `e` with each call that takes a lambda whole, the outermost where one holds another.
pub(crate) fn whole(e: Arc<dyn PhysicalExpr>) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    crate::optimize::values_down(e, &mut |e| {
        if !takes_lambda(&e) {
            return Ok(Transformed::no(e));
        }
        let call = crate::optimize::values_up(e, &mut |e| {
            Ok(match e.downcast_ref::<LambdaVariable>().filter(|v| v.index() < PAST) {
                Some(v) => Transformed::yes(Arc::new(LambdaVariable::new(PAST + v.index(), Arc::clone(v.field()))) as _),
                None => Transformed::no(e),
            })
        });
        let mut reads: Vec<Arc<dyn PhysicalExpr>> = vec![];
        let call = call.data()?;
        crate::optimize::values_seen(&call, &mut |e| {
            if e.is::<Column>() && !reads.contains(e) {
                reads.push(Arc::clone(e));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(Transformed::new(Arc::new(Whole { call, reads }) as _, true, TreeNodeRecursion::Jump))
    })
}

/// A call with a lambda (`call`), whose parts are the columns it reads.
#[derive(Debug, Eq)]
struct Whole {
    call: Arc<dyn PhysicalExpr>,
    reads: Vec<Arc<dyn PhysicalExpr>>,
}

impl PartialEq for Whole {
    fn eq(&self, other: &Self) -> bool { self.call.eq(&other.call) }
}

impl std::hash::Hash for Whole {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { self.call.hash(state) }
}

impl std::fmt::Display for Whole {
    /// The call, each variable by its name alone.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = self.call.to_string();
        let mut parts = text.split("@40000");
        f.write_str(parts.next().unwrap_or_default())?;
        parts.try_for_each(|p| f.write_str(p.trim_start_matches(|c: char| c.is_ascii_digit())))
    }
}

impl PhysicalExpr for Whole {
    fn data_type(&self, schema: &Schema) -> Result<DataType> { self.call.data_type(schema) }
    fn nullable(&self, schema: &Schema) -> Result<bool> { self.call.nullable(schema) }
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> { self.call.return_field(schema) }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> { self.call.evaluate(batch) }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { self.reads.iter().collect() }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        if children == self.reads {
            return Ok(self);
        }
        let call = crate::optimize::values_down(Arc::clone(&self.call), &mut |e| {
            Ok(match self.reads.iter().position(|r| r == &e) {
                Some(i) => Transformed::new(Arc::clone(&children[i]), true, TreeNodeRecursion::Jump),
                None => Transformed::no(e),
            })
        });
        Ok(Arc::new(Whole { call: call.data()?, reads: children }))
    }
    // (what is inside isn't seen from here: a lambda that calls random())
    fn is_volatile_node(&self) -> bool { is_volatile(&self.call) }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { std::fmt::Display::fmt(self, f) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, ListArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::SessionConfig;

    /// `l` is [1, 2] and [3], `n` 10 and 20.
    fn columns() -> (ArrayRef, ArrayRef) {
        let l = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1), Some(2)]), Some(vec![Some(3)])]);
        (Arc::new(l), Arc::new(Int64Array::from(vec![10, 20])))
    }

    /// The first item of `sql`'s SELECT, as its plan runs it over `t (l, n)`.
    async fn item(sql: &str) -> Arc<dyn PhysicalExpr> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(1), Default::default());
        let (l, n) = columns();
        ctx.register_batch("t", RecordBatch::try_from_iter_with_nullable([("l", l, true), ("n", n, true)]).unwrap()).unwrap();
        let plan = crate::engine::sql(&ctx, sql).await.unwrap().create_physical_plan().await.unwrap();
        Arc::clone(&plan.downcast_ref::<ProjectionExec>().unwrap_or_else(|| panic!("{plan:?}")).expr()[0].expr)
    }

    fn text(e: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> String {
        let a = e.evaluate(batch).unwrap().into_array(batch.num_rows()).unwrap();
        (0..a.len()).map(|i| datafusion::arrow::util::display::array_value_to_string(&a, i).unwrap()).collect::<Vec<_>>().join(" ")
    }

    #[tokio::test]
    async fn a_lambda_reads_its_item_whatever_columns_its_rows_have() {
        for (sql, want) in [
            ("SELECT list_transform(l, x -> x + n) FROM t", "[11, 12] [23]"),
            ("SELECT list_transform(l, x -> list_sum(list_transform(l, y -> x * y + n))) FROM t", "[23, 26] [29]"),
        ] {
            let call = item(sql).await;
            assert!(call.is::<Whole>(), "{call:?}");
            let (l, n) = columns();
            let more: ArrayRef = Arc::new(Int64Array::from(vec![-1, -2]));
            // (a row's own columns, and columns after them that nothing here reads)
            for wide in [0, 1, 3] {
                let more = (0..wide).map(|i| (format!("c{i}"), Arc::clone(&more), true));
                let columns = [("l".to_string(), Arc::clone(&l), true), ("n".to_string(), Arc::clone(&n), true)].into_iter().chain(more);
                assert_eq!(text(&call, &RecordBatch::try_from_iter_with_nullable(columns).unwrap()), want, "{sql}, {wide} more");
            }
            // (its columns moved, as a projection under a join moves them)
            let parts = call.children().into_iter().map(|c| {
                let c = c.downcast_ref::<Column>().unwrap();
                Arc::new(Column::new(c.name(), 2 - c.index())) as Arc<dyn PhysicalExpr>
            }).collect();
            let moved = Arc::clone(&call).with_new_children(parts).unwrap();
            assert_ne!(&moved, &call);
            let batch = RecordBatch::try_from_iter_with_nullable([("more", more, true), ("n", n, true), ("l", l, true)]).unwrap();
            assert_eq!(text(&moved, &batch), want, "{sql}, moved");
        }
    }

    #[tokio::test]
    async fn a_call_is_shown_by_its_variables_names() {
        let call = item("SELECT list_transform(l, x -> x + n) FROM t").await;
        let shown = call.to_string();
        assert!(shown.contains("x") && !shown.contains("40000"), "{shown}");
        assert!(!is_volatile(&call));
        assert!(is_volatile(&item("SELECT list_transform(l, x -> x + random()) FROM t").await));
    }
}
