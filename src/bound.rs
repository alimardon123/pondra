//! A statement's parameters put into its plan: each placeholder (`$1`) the value its door was sent, before the analyzer sees
//! the plan, so its types and casts are worked out as for the same value written in the text (`routines::typed` makes each
//! one that constant).
//!
//! Only the steps that read one are made anew, and those over them. DataFusion's `with_param_values` makes every step of the
//! plan anew, from the step below it, and a table's name (`FROM customers c`) then told its key no longer
//! (`true_keys::Relations`): `(SELECT c.name FROM customers c WHERE c.id = o.customer)` grouped the whole table in a prepared
//! statement alone, for a `$1` that stood outside it.
use crate::engine::Params;
use crate::optimize::{any_expr, expr_up, inputs_mapped, named_exprs, subqueries_mapped};
use datafusion::common::tree_node::Transformed;
use datafusion::common::Result;
use datafusion::logical_expr::{expr::Placeholder, Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::scalar::ScalarValue;
use std::collections::{BTreeSet, HashMap};

/// `plan` with each placeholder the value `params` gives it. None given: the plan as it came. A placeholder given no value is
/// refused as text binding refuses one (`routines::unbound`).
pub(crate) fn bound(plan: LogicalPlan, params: &Params) -> anyhow::Result<LogicalPlan> {
    if params.is_empty() {
        return Ok(plan);
    }
    let given: HashMap<&str, &ScalarValue> = params.iter().map(|(name, v)| (name.as_str(), v)).collect(); // (an `IN` of 30,000 names each)
    let mut missing = BTreeSet::new(); // (the placeholders given none, said in one order)
    let plan = replaced(plan, &mut |_, p| {
        let value = p.id.strip_prefix('$').and_then(|name| given.get(name));
        if value.is_none() {
            missing.insert(p.id.clone());
        }
        value.map(|v| Expr::Literal(ScalarValue::clone(v), None))
    })?;
    #[cfg(feature = "lake")] // (a page's doors send none)
    if !missing.is_empty() {
        return Err(crate::routines::unbound(&missing.into_iter().collect::<Vec<_>>(), None));
    }
    Ok(plan.data)
}

/// `plan` with what `f` gives in each placeholder's place (told whether a LIMIT or an OFFSET reads it), from the lowest step up, its subqueries' steps
/// too.
pub(crate) fn replaced(plan: LogicalPlan, f: &mut dyn FnMut(bool, &Placeholder) -> Option<Expr>) -> Result<Transformed<LogicalPlan>> {
    let below = inputs_mapped(plan, &mut |p| replaced(p, f))?.transform_data(|p| subqueries_mapped(p, &mut |p| replaced(p, f)))?;
    let reads = any_expr(&below.data, &mut |e| matches!(e, Expr::Placeholder(_)));
    let limit = matches!(below.data, LogicalPlan::Limit(_));
    let mut value = |e: Expr| {
        let new = match &e {
            Expr::Placeholder(p) => f(limit, p),
            _ => None,
        };
        Ok(new.map_or_else(|| Transformed::no(e), Transformed::yes))
    };
    let own = below.transform_data(|p| if reads { named_exprs(p, &mut |e| expr_up(e, &mut value)) } else { Ok(Transformed::no(p)) })?;
    if !own.transformed {
        return Ok(own);
    }
    own.map_data(|p| match p {
        LogicalPlan::Values(v) => LogicalPlanBuilder::values(v.values)?.build(), // (its columns' types are its values')
        p => p.recompute_schema(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::DFSchemaRef;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// A step that reads no parameter, over none that does, is the one it was, with what its schema tells (a key); every
    /// other has the types of the values, in a subquery and a VALUES too.
    #[tokio::test]
    async fn a_parameter_makes_only_the_steps_over_it_anew() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t AS SELECT 1 AS id, 'a' AS name").await?.collect().await?;
        let sql = "SELECT $2 AS said, (SELECT c.name FROM t c WHERE c.id = 1) AS name, (SELECT max(d.id) FROM t d WHERE d.id < $1) AS least FROM (SELECT * FROM t x WHERE x.id = $1) o, (VALUES ($1)) v";
        let plan = ctx.state().create_logical_plan(sql).await?;
        let schemas = |plan: &LogicalPlan| {
            let mut named: HashMap<String, DFSchemaRef> = HashMap::new();
            crate::optimize::any_step(plan, &mut |p| {
                if let LogicalPlan::SubqueryAlias(a) = p {
                    named.insert(a.alias.to_string(), a.schema.clone());
                }
                false
            });
            named
        };
        let was = schemas(&plan);
        let plan = bound(plan, &[("1".into(), ScalarValue::Int64(Some(7))), ("2".into(), ScalarValue::from("b"))])?;
        let now = schemas(&plan);
        for (name, kept) in [("c", true), ("d", true), ("x", true), ("o", false), ("v", false)] {
            assert_eq!(Arc::ptr_eq(&was[name], &now[name]), kept, "{name}");
        }
        assert!(plan.get_parameter_names()?.is_empty());
        assert_eq!((plan.schema().field(0).name().as_str(), plan.schema().field(0).data_type()), ("said", &DataType::Utf8));
        assert_eq!(now["v"].field(0).data_type(), &DataType::Int64);
        Ok(())
    }
}
