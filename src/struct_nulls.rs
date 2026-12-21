//! A field of a NULL struct reads NULL. Arrow lets a struct's child hold any value where the struct is NULL, and
//! arrow-rs's Parquet reader leaves a REQUIRED child under a nullable struct with arbitrary values there (a nullable
//! child is clean: its NULLs come from the definition levels). DataFusion's `get_field` and its struct `unnest` read
//! the child as it is, so `s['lat']` and `s.lat` gave 51.5074 or 0.0 where `s` was NULL, and an Unnest's batch failed
//! on a NULL in a required field. Foreign Parquet and Iceberg files have such structs; Pondra's own tables make every
//! field NULL-able, and so do the structs Pondra builds (CASE, LEFT JOIN, named_struct), which carry NULL children.
//!
//! `nulls_pushed` pushes each struct's NULLs into its fields, at every depth, and keeps the type as it was. The
//! analyzer rule `StructNulls` calls it where a value can hide there: under a `get_field` that reads a field of a
//! struct which can be NULL and has a field that can't, under a cast to a struct of such a value, and under an Unnest
//! of such a column, whose input it opens (each field nullable) so the NULLs fit. `get_field` itself stays
//! DataFusion's, so a struct the rule leaves alone keeps its Parquet leaf pruning and the scan's rewrites. Cost: where
//! the call is added, the scan reads every leaf of that struct, and each batch makes one pass over the struct's NULLs
//! per field. A second run finds nothing to change.
//!
//! Not covered: a list of such structs CAST as a whole (the cast arm reads struct casts only); a file whose field is
//! required where the table's is optional (the scan's own cast); Arrow handed in with values under NULL structs in
//! NULL-able fields; expressions planned outside a plan (`zeros_in::alone`'s callers); a flattened `get_field(m, 'k',
//! 'f')` through a map (SQL's nested form is covered: the map lookup becomes the base); a required RunEndEncoded or
//! Union field (`under` leaves it as it is).

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StructArray};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{Projection, Unnest};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::{wants, Looks};
use std::sync::{Arc, LazyLock};

/// Pushes a struct's NULLs into its fields where a value can hide there (the module's doc).
#[derive(Debug)]
pub struct StructNulls;

/// Whether `get_field(base, path..)` can read a value its struct hides: a struct on the path that can be NULL whose next
/// field can't (a Parquet reader's arbitrary values). `nullable` is the base's. A path name it can't read says yes.
fn on_path(mut t: &DataType, mut nullable: bool, path: &[Expr]) -> bool {
    for p in path {
        let fields = match t {
            DataType::Struct(f) => f,
            DataType::Dictionary(_, v) => match v.as_ref() { DataType::Struct(f) => { nullable = true; f } _ => return false },
            _ => return false, // (a map's key or a NULL: not a struct's field)
        };
        let Some(name) = (match p { Expr::Literal(v, _) => v.try_as_str().flatten(), _ => None }) else { return true };
        let Some(f) = fields.iter().find(|f| f.name() == name) else { return false }; // (get_field's own error says so)
        if nullable && !f.is_nullable() { return true; }
        (t, nullable) = (f.data_type(), f.is_nullable());
    }
    false
}

/// Whether a value of type `t` (NULL-able when `nullable`) is a struct that can be NULL holding a field that can't, at
/// any depth.
fn hides(t: &DataType, nullable: bool) -> bool {
    match t {
        DataType::Struct(fields) => fields.iter().any(|f| (nullable && !f.is_nullable()) || hides(f.data_type(), f.is_nullable())),
        DataType::Dictionary(_, v) => hides(v, true),
        _ => false,
    }
}

/// Whether `e`'s struct NULLs are pushed already: a `pondra_nulls_pushed` call, or a field, cast or try-cast of one.
fn pushed_already(e: &Expr) -> bool {
    match e {
        Expr::ScalarFunction(f) if f.func.name() == "pondra_nulls_pushed" => true,
        Expr::ScalarFunction(f) if f.func.name() == "get_field" => f.args.first().is_some_and(pushed_already),
        Expr::Cast(c) => pushed_already(&c.expr),
        Expr::TryCast(c) => pushed_already(&c.expr),
        _ => false,
    }
}

/// `e`'s type and NULL-ability under `schema` (None where DataFusion can't say).
fn typed(e: &Expr, schema: &DFSchema) -> Option<(DataType, bool)> {
    e.to_field(schema).ok().map(|(_, f)| (f.data_type().clone(), f.is_nullable()))
}

/// Whether `e`, a struct's value under `schema`, is not pushed yet and its struct hides a field.
fn wanted(e: &Expr, schema: &DFSchema) -> bool {
    !pushed_already(e) && typed(e, schema).is_some_and(|(t, n)| hides(&t, n))
}

/// Whether `t` is a struct, or a dictionary of one: the types a cast reads a struct through.
fn struct_type(t: &DataType) -> bool {
    match t {
        DataType::Struct(_) => true,
        DataType::Dictionary(_, v) => matches!(v.as_ref(), DataType::Struct(_)),
        _ => false,
    }
}

/// `pondra_nulls_pushed(e)`.
fn call(e: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(NULLS_PUSHED.clone(), vec![e]))
}

/// `t` with a struct's fields nullable (an opened Unnest input: the NULLs of its struct fit them); any other type as it is.
fn opened(t: &DataType) -> DataType {
    match t {
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect()),
        t => t.clone(),
    }
}

/// `e` with the call over the value its arm reads, where its struct hides one (bottom-up, so a get_field's base is done).
fn fix(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    Ok(match e {
        Expr::ScalarFunction(mut f) if f.func.name() == "get_field" => {
            let hidden = f.args.split_first().is_some_and(|(base, path)| {
                !pushed_already(base) && typed(base, schema).is_some_and(|(t, n)| on_path(&t, n, path))
            });
            match hidden {
                true => {
                    f.args[0] = call(f.args[0].clone());
                    Transformed::yes(Expr::ScalarFunction(f))
                }
                false => Transformed::no(Expr::ScalarFunction(f)),
            }
        }
        Expr::Cast(c) if struct_type(c.field.data_type()) && wanted(&c.expr, schema) => {
            Transformed::yes(Expr::Cast(Cast::new_from_field(Box::new(call(*c.expr)), c.field)))
        }
        Expr::TryCast(c) if struct_type(c.field.data_type()) && wanted(&c.expr, schema) => {
            Transformed::yes(Expr::TryCast(TryCast::new_from_field(Box::new(call(*c.expr)), c.field)))
        }
        e => Transformed::no(e),
    })
}

/// `e`'s own expressions, each fixed (`fix`), its names kept.
fn exprs_fixed(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let schema = datafusion::logical_expr::utils::merge_schema(&p.inputs()); // (each column's type, from the inputs)
    let names = NamePreserver::new(&p); // (a column keeps the name its expression gave it)
    p.map_expressions(|e| {
        let name = names.save(&e);
        Ok(crate::optimize::expr_up(e, &mut |e| fix(e, &schema))?.update_data(|e| name.restore(e)))
    })
}

/// An Unnest whose input has a NULL-able struct column it reads, with a field that can't be NULL, over a Projection that
/// opens it: that column cast to its fields nullable, its NULLs pushed into them (`call`). The Unnest's own schema is
/// taken again by the walk, which the outputs' nullability comes from.
fn unnest_arm(u: Unnest) -> Result<Transformed<LogicalPlan>> {
    let schema = u.input.schema().clone();
    let mut changed = false;
    let exprs = schema.iter().enumerate().map(|(i, (q, f))| {
        let col = Expr::Column(Column::new(q.cloned(), f.name()));
        let hidden = u.struct_type_columns.contains(&i) && f.is_nullable() && matches!(f.data_type(), DataType::Struct(fs) if fs.iter().any(|x| !x.is_nullable()));
        if !hidden {
            return col;
        }
        changed = true;
        Expr::Cast(Cast::new(Box::new(call(col)), opened(f.data_type()))).alias_qualified(q.cloned(), f.name())
    }).collect::<Vec<_>>();
    if !changed {
        return Ok(Transformed::no(LogicalPlan::Unnest(u)));
    }
    let input = LogicalPlan::Projection(Projection::try_new(exprs, u.input)?);
    Ok(Transformed::yes(LogicalPlan::Unnest(Unnest::try_new(Arc::new(input), u.exec_columns, u.options)?)))
}

/// `plan` with the rule's arms run in each step, bottom-up: its inputs and subqueries first. Returns whether the step's
/// schema came out other than it went in, which the steps above take again (`reschema`).
fn walk(plan: LogicalPlan, config: &ConfigOptions) -> Result<(Transformed<LogicalPlan>, bool)> {
    let before = plan.schema().clone(); // (before its inputs change: a Filter, a Sort or a Limit says its input's schema)
    let mut below = false;
    let t = plan.map_children(|c| {
        let (t, retyped) = walk(c, config)?;
        below |= retyped;
        Ok(t)
    })?;
    let t = t.transform_data(|p| {
        p.map_subqueries(|q| match q {
            LogicalPlan::Subquery(mut s) => {
                let (r, retyped) = walk(s.subquery.as_ref().clone(), config)?;
                below |= retyped;
                Ok(r.update_data(|p| {
                    s.subquery = Arc::new(p);
                    LogicalPlan::Subquery(s)
                }))
            }
            q => Ok(Transformed::no(q)),
        })
    })?;
    let t = match wants(&StructNulls, &t.data, config) {
        true => t
            .transform_data(|p| match p {
                LogicalPlan::Unnest(u) => unnest_arm(u),
                p => Ok(Transformed::no(p)),
            })?
            .transform_data(exprs_fixed)?,
        false => t,
    };
    let t = match below {
        true => t.map_data(crate::optimize::reschema)?,
        false => t,
    };
    let retyped = t.transformed && t.data.schema() != &before; // (a step whose schema came out the same stops it)
    Ok((t, retyped))
}

impl Looks for StructNulls {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        matches!(step, LogicalPlan::Unnest(u) if !u.struct_type_columns.is_empty())
    }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        match e {
            Expr::ScalarFunction(f) => f.func.name() == "get_field",
            Expr::Cast(c) => struct_type(c.field.data_type()),
            Expr::TryCast(c) => struct_type(c.field.data_type()),
            _ => false,
        }
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        walk(plan, config).map(|(t, _)| t)
    }
}

impl AnalyzerRule for StructNulls {
    fn name(&self) -> &str {
        "pondra_struct_nulls"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(self.analyze_told(plan, config)?.data)
    }
}

/// `a` with each struct's NULLs pushed into its fields, at every depth: wherever a struct is NULL, each of its fields is
/// NULL too. Its type is exactly `a`'s: a required field may hold NULLs where its struct is NULL, so nothing above sees a
/// new type or nullability.
pub(crate) fn nulls_pushed(a: &ArrayRef) -> Result<ArrayRef> {
    match a.data_type() {
        DataType::Struct(_) => {
            let s = a.as_struct();
            let nulls = s.nulls().filter(|n| n.null_count() > 0);
            let columns = s.columns().iter().map(|c| {
                let c = match nulls { Some(n) => under(c, n)?, None => c.clone() };
                nulls_pushed(&c) // (a struct field passes its NULLs, now its struct's too, to its own fields)
            }).collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new(s.fields().clone(), columns, s.nulls().cloned())?))
        }
        DataType::Dictionary(_, v) if matches!(v.as_ref(), DataType::Struct(_)) => {
            let d = a.as_any_dictionary();
            Ok(d.with_values(nulls_pushed(d.values())?)) // (the keys' NULLs are get_field's own)
        }
        _ => Ok(a.clone()),
    }
}

/// `c` NULL wherever `n` (its struct's NULLs) is; as it is when it already is, or has no NULLs of its own to hold them.
fn under(c: &ArrayRef, n: &NullBuffer) -> Result<ArrayRef> {
    if matches!(c.data_type(), DataType::Null | DataType::RunEndEncoded(..) | DataType::Union(..)) || c.nulls().is_some_and(|m| m.contains(n)) {
        return Ok(c.clone());
    }
    Ok(datafusion::arrow::compute::nullif(c.as_ref(), &BooleanArray::new(!n.inner(), None))?)
}

static NULLS_PUSHED: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(NullsPushed(Signature::any(1, Volatility::Immutable)))));

/// `pondra_nulls_pushed(s)`: `nulls_pushed` of a struct, for `StructNulls`; no session knows it by name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NullsPushed(Signature);

impl ScalarUDFImpl for NullsPushed {
    fn name(&self) -> &str { "pondra_nulls_pushed" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { Ok(args.arg_fields[0].clone()) } // (its argument's field exactly)
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(nulls_pushed(a)?),
            ColumnarValue::Scalar(v) => {
                let a = nulls_pushed(&v.to_array_of_size(1)?)?;
                ColumnarValue::Scalar(ScalarValue::try_from_array(&a, 0)?)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{DictionaryArray, Float64Array, Int32Array, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{Field, Fields, Float64Type, Int32Type, Schema};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions::expr_fn::get_field;
    use datafusion::logical_expr::{cast, col};
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// `s`: a NULL-able struct of REQUIRED lat and lon, NULL in rows 2 and 4, their values there any (valid Arrow).
    fn structs() -> ArrayRef {
        let fields = Fields::from(vec![Field::new("lat", DataType::Float64, false), Field::new("lon", DataType::Float64, false)]);
        let children = vec![Arc::new(Float64Array::from(vec![40.7128, 99.0, 51.5074, 0.0])) as ArrayRef, Arc::new(Float64Array::from(vec![-74.006, 99.0, -0.1278, 0.0]))];
        Arc::new(StructArray::try_new(fields, children, Some(NullBuffer::from(vec![true, false, true, false]))).unwrap())
    }

    /// The tables `t` (`id`, `s`) and `t2` (`id`, `c`: a NULL-able struct of a NULL-able `a`), in a session of the rules
    /// (`plain` false) or DataFusion's own.
    fn ctx(plain: bool) -> SessionContext {
        let ctx = match plain {
            true => SessionContext::new(),
            false => {
                let state = SessionStateBuilder::new()
                    .with_config(crate::optimize::config(SessionConfig::new()))
                    .with_default_features()
                    .with_analyzer_rules(crate::optimize::analyzer_rules())
                    .with_optimizer_rules(crate::optimize::rules())
                    .with_physical_optimizer_rules(crate::optimize::physical_rules())
                    .build();
                SessionContext::new_with_state(state)
            }
        };
        let s = structs();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("s", s.data_type().clone(), true)]));
        ctx.register_batch("t", RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4])), s]).unwrap()).unwrap();
        let a = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let c = Arc::new(StructArray::try_new(Fields::from(vec![Field::new("a", DataType::Int64, true)]), vec![a], None).unwrap()) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("c", c.data_type().clone(), true)]));
        ctx.register_batch("t2", RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2])), c]).unwrap()).unwrap();
        ctx
    }

    /// The first column of `batches`, as text (NULL as "NULL"), and its name.
    fn texts(batches: &[RecordBatch]) -> (String, Vec<String>) {
        let name = batches[0].schema().field(0).name().clone();
        let rows = batches.iter().flat_map(|b| {
            let c = b.column(0);
            (0..b.num_rows()).map(move |r| if c.is_null(r) { "NULL".to_string() } else { datafusion::arrow::util::display::array_value_to_string(c, r).unwrap() })
        }).collect();
        (name, rows)
    }

    async fn cells(ctx: &SessionContext, sql: &str) -> (String, Vec<String>) {
        texts(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
    }

    /// `sql`'s plan as the analyzer leaves it, with this rule in it.
    async fn analyzed(ctx: &SessionContext, sql: &str) -> LogicalPlan {
        let df = ctx.sql(sql).await.unwrap();
        let state = ctx.state();
        state.analyzer().execute_and_check(df.logical_plan().clone(), state.config_options(), |_, _| {}).unwrap()
    }

    #[test]
    fn nulls_pushed_pushes_the_structs_nulls_into_its_fields() {
        let s = structs();
        let lat = |a: &ArrayRef| a.as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        let p = nulls_pushed(&s).unwrap();
        assert_eq!(p.data_type(), s.data_type(), "its type as it was: the fields stay required");
        assert_eq!(p.as_struct().nulls(), s.as_struct().nulls(), "its own NULLs as they were");
        assert_eq!(lat(&p), vec![Some(40.7128), None, Some(51.5074), None]);
        assert_eq!(lat(&nulls_pushed(&s.slice(1, 2)).unwrap()), vec![None, Some(51.5074)], "a slice");

        let flat = Arc::new(StructArray::try_new(s.as_struct().fields().clone(), s.as_struct().columns().to_vec(), None).unwrap()) as ArrayRef;
        assert_eq!(lat(&nulls_pushed(&flat).unwrap()), vec![Some(40.7128), Some(99.0), Some(51.5074), Some(0.0)], "no NULLs: as they were");

        let x = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef;
        let cf = Fields::from(vec![Field::new("x", DataType::Float64, false)]);
        let c = Arc::new(StructArray::try_new(cf.clone(), vec![x], None).unwrap()) as ArrayRef;
        let outer = Arc::new(StructArray::try_new(Fields::from(vec![Field::new("c", DataType::Struct(cf), false)]), vec![c], Some(NullBuffer::from(vec![true, false, true, false]))).unwrap()) as ArrayRef;
        let p = nulls_pushed(&outer).unwrap();
        let c = p.as_struct().column(0);
        assert_eq!((c.is_null(0), c.is_null(1), c.is_null(2), c.is_null(3)), (false, true, false, true), "c NULL where s is");
        let x = c.as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(x, vec![Some(1.0), None, Some(3.0), None], "x NULL where s is");

        let values = StructArray::try_new(Fields::from(vec![Field::new("lat", DataType::Float64, false)]), vec![Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef], Some(NullBuffer::from(vec![true, false]))).unwrap();
        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1, 1]), Arc::new(values)).unwrap()) as ArrayRef;
        let p = nulls_pushed(&dict).unwrap();
        assert_eq!(p.data_type(), dict.data_type());
        let lat = p.as_dictionary::<Int32Type>().values().as_struct().column(0).as_primitive::<Float64Type>().iter().collect::<Vec<_>>();
        assert_eq!(lat, vec![Some(1.0), None], "a dictionary's values pushed; its keys as they were");

        let v = ScalarValue::try_from_array(&s, 1).unwrap(); // (a NULL struct)
        let field = Arc::new(Field::new("s", s.data_type().clone(), true));
        let args = ScalarFunctionArgs { args: vec![ColumnarValue::Scalar(v)], arg_fields: vec![field.clone()], number_rows: 1, return_field: field, config_options: Arc::new(ConfigOptions::default()) };
        let ColumnarValue::Scalar(ScalarValue::Struct(out)) = NULLS_PUSHED.invoke_with_args(args).unwrap() else { panic!("a scalar struct") };
        assert!(out.column(0).is_null(0), "the scalar's field NULL where its struct is");
    }

    #[tokio::test]
    async fn a_field_of_a_null_struct_reads_null() {
        let (ctx, plain) = (ctx(false), ctx(true));
        assert_eq!(cells(&plain, "SELECT s['lat'] FROM t ORDER BY id").await.1[1], "99.0", "the premise: DataFusion reads the child");
        let (t, f, n) = ("true", "false", "NULL");
        for (sql, want) in [
            ("SELECT s['lat'] FROM t ORDER BY id", vec!["40.7128", n, "51.5074", n]),
            ("SELECT s.lat FROM t ORDER BY id", vec!["40.7128", n, "51.5074", n]),
            ("SELECT id FROM t WHERE s['lat'] > 40 ORDER BY id", vec!["1", "3"]),
            ("SELECT s['lat'] IS NULL FROM t ORDER BY id", vec![f, t, f, t]),
        ] {
            let got = cells(&ctx, sql).await;
            let want: Vec<String> = want.into_iter().map(String::from).collect();
            assert_eq!(got.1, want, "{sql}");
            assert_eq!(got.0, cells(&plain, sql).await.0, "{sql}: the column's name");
        }
    }

    #[tokio::test]
    async fn a_cast_and_an_unnest_of_a_null_struct_read_null() {
        let (ctx, plain) = (ctx(false), ctx(true));
        let unnest = "SELECT lat FROM (SELECT id, unnest(s) FROM t) AS q(id, lat, lon) ORDER BY id";
        let batches = ctx.sql(unnest).await.unwrap().collect().await.unwrap();
        assert_eq!(texts(&batches).1, ["40.7128", "NULL", "51.5074", "NULL"], "{unnest}");
        assert!(batches[0].schema().field(0).is_nullable(), "the output field nullable in the batch");
        assert_eq!(cells(&ctx, unnest).await.0, cells(&plain, unnest).await.0, "{unnest}: the column's name");

        let max = "SELECT max(x) FROM (SELECT unnest(CASE WHEN id > 0 THEN s END) FROM t) AS u(x, y)";
        assert_eq!(cells(&ctx, max).await.1, ["51.5074"], "{max}");
        // (a Filter, or a Sort and a Limit, above the Unnest: they say their input's schema, and the steps above them take it
        // again too, L2's probes on #1961)
        let filtered = "SELECT x IS NULL FROM (SELECT id, x FROM (SELECT id, unnest(CASE WHEN id > 0 THEN s END) FROM t) AS u(id, x, y) WHERE id > 0) AS q ORDER BY id";
        assert_eq!(cells(&ctx, filtered).await.1, ["false", "true", "false", "true"], "{filtered}");
        let limited = "SELECT x IS NULL FROM (SELECT x FROM (SELECT unnest(CASE WHEN id > 0 THEN s END) FROM t) AS u(x, y) ORDER BY x LIMIT 10) AS q";
        let mut got = cells(&ctx, limited).await.1;
        got.sort();
        assert_eq!(got, ["false", "false", "true", "true"], "{limited}");
        for sql in [max, filtered, limited] {
            analyzed(&ctx, sql).await.apply(|p| {
                assert_eq!(crate::optimize::reschema(p.clone())?.schema(), p.schema(), "{sql}: every step's schema is its own");
                Ok(TreeNodeRecursion::Continue)
            }).unwrap();
        }
        let plan = analyzed(&ctx, max).await;
        let mut x_nullable = None;
        plan.apply(|p| {
            if let LogicalPlan::SubqueryAlias(a) = p {
                x_nullable = Some(a.schema.field(0).is_nullable());
            }
            Ok(TreeNodeRecursion::Continue)
        }).unwrap();
        assert_eq!(x_nullable, Some(true), "u.x nullable");

        let fields = Fields::from(vec![Field::new("lat", DataType::Float64, true), Field::new("lon", DataType::Float64, true)]);
        let df = ctx.table("t").await.unwrap().select(vec![get_field(cast(col("s"), DataType::Struct(fields)), "lat")]).unwrap();
        assert_eq!(texts(&df.collect().await.unwrap()).1, ["40.7128", "NULL", "51.5074", "NULL"], "a cast to nullable fields");

        let f32s = Fields::from(vec![Field::new("lat", DataType::Float32, false), Field::new("lon", DataType::Float32, false)]);
        let df = ctx.table("t").await.unwrap().select(vec![get_field(cast(col("s"), DataType::Struct(f32s)), "lat").is_null()]).unwrap();
        assert_eq!(texts(&df.collect().await.unwrap()).1, ["false", "true", "false", "true"], "a cast to required Float32 fields still plans and runs");
    }

    #[tokio::test]
    async fn a_second_run_changes_nothing() {
        let ctx = ctx(false);
        for sql in ["SELECT s['lat'] FROM t", "SELECT unnest(s) FROM t", "SELECT max(x) FROM (SELECT unnest(CASE WHEN id > 0 THEN s END) FROM t) AS u(x, y)"] {
            let plan = analyzed(&ctx, sql).await;
            let state = ctx.state();
            assert!(!StructNulls.analyze_told(plan, state.config_options()).unwrap().transformed, "{sql}");
        }
    }

    #[tokio::test]
    async fn a_struct_of_nullable_fields_keeps_its_get_field() {
        let ctx = ctx(false);
        let plan = ctx.sql("SELECT c['a'] FROM t2").await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
        assert!(plan.contains("get_field") && !plan.contains("pondra_nulls_pushed"), "{plan}");
    }
}
