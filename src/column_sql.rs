//! How SQL reaches a column type whose storage isn't its text (INET, FILE): its name as a cast's type (`Named`, a type planner:
//! `'10.0.0.1'::inet`, `CAST(x AS INET)`, `INET '10.0.0.1'`), a string compared with a value of one (`Compared`, an expression
//! planner, for `ip = '10.0.0.1'` wherever it is written), and the casts and the lists and ranges of strings that DataFusion
//! can't plan for its storage (`Casts`, an analyzer rule before type coercion). A string literal is read once, as the
//! statement is planned, and refused there in the type's words (22P02); any other text is read as it runs, by
//! `pondra_<type>(x)` (TRY_CAST: `pondra_<type>(x, true)`, NULL for what isn't one), and `x::text` is
//! `pondra_<type>_text(x)`. Every session has both functions for each such type (`register`), so a plan spread over the
//! nodes names them.
use crate::column_types::{holds_own, mark, named, of, own, ColumnType};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{plan_err, DFSchema, DFSchemaRef, Result, ScalarValue, TableReference};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::planner::{ContextProvider, ExprPlanner, PlannerResult, RawBinaryExpr, TypePlanner};
use datafusion::logical_expr::{
    AggregateUDF, ColumnarValue, Expr, ExprSchemable, HigherOrderUDF, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TableSource, TypeSignature, Volatility, WindowUDF,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::{PlannerContext, SqlToRel};
use datafusion::sql::sqlparser::ast;
use std::sync::Arc;

/// Every column type whose storage isn't text.
fn typed() -> impl Iterator<Item = &'static ColumnType> {
    crate::column_types::all().filter(|t| t.parse.is_some())
}

/// The type a field is marked with, if its storage isn't text.
fn typed_field(f: &Field) -> Option<&'static ColumnType> { of(f).filter(|t| t.parse.is_some()) }

/// The type `e`'s values are over `schema`, if its storage isn't text.
fn typed_expr(e: &Expr, schema: &DFSchema) -> Option<&'static ColumnType> { e.to_field(schema).ok().and_then(|(_, f)| typed_field(&f)) }

fn is_text(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) }

/// Each type's two functions, in a session: `pondra_<type>(text[, trying])` and `pondra_<type>_text(value)`.
pub fn register(ctx: &SessionContext) {
    for t in typed() {
        ctx.register_udf(reader(t));
        ctx.register_udf(text(t));
    }
}

/// `pondra_<type>(text[, trying])`: text read as the type, its answer marked as one.
fn reader(t: &'static ColumnType) -> ScalarUDF {
    let signature = Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable);
    ScalarUDF::new_from_impl(Of { name: format!("pondra_{}", t.name), of: t.name, text: false, signature })
}

/// `pondra_<type>_text(value)`: the type's values as their text.
fn text(t: &'static ColumnType) -> ScalarUDF {
    ScalarUDF::new_from_impl(Of { name: format!("pondra_{}_text", t.name), of: t.name, text: true, signature: Signature::any(1, Volatility::Immutable) })
}

/// `e`, a value of type `t`, as its text where that is a type `own` names: beside a text under `||`, which DataFusion finds no
/// type for.
pub(crate) fn own_as_text(e: Expr, t: &DataType) -> Expr {
    match own(t) {
        Some(t) => text(t).call(vec![e]),
        None => e,
    }
}

/// One of a type's functions: into the type from text, or out of it (`text`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Of {
    name: String,
    of: &'static str,
    text: bool,
    signature: Signature,
}

impl Of {
    fn entry(&self) -> Result<&'static ColumnType> {
        named(self.of).ok_or_else(|| datafusion::error::DataFusionError::Internal(format!("{}: no column type {}", self.name, self.of)))
    }
}

impl ScalarUDFImpl for Of {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(if self.text { DataType::Utf8 } else { (self.entry()?.storage)(&[]) }) }
    // (the mark rides on the field: a projection of the answer keeps it, and every door shows it as the type)
    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
        let t = self.entry()?;
        Ok(Arc::new(match self.text {
            true => Field::new(&self.name, DataType::Utf8, true),
            false => mark(Field::new(&self.name, (t.storage)(&[]), true), t),
        }))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (t, n) = (self.entry()?, args.number_rows);
        let given = args.args[0].to_array(n)?;
        let out = match self.text {
            true => t.show.map(|show| show(&given)),
            false => t.parse.map(|_| into(t, &given, trying(&args.args))),
        };
        let out = out.ok_or_else(|| datafusion::error::DataFusionError::Internal(format!("{}: {} isn't read from text", self.name, t.name)))?;
        out.map(ColumnarValue::Array).map_err(crate::codes::for_datafusion)
    }
}

/// The second argument of `pondra_<type>(x, true)`: a TRY_CAST's, NULL for a value it refuses.
fn trying(args: &[ColumnarValue]) -> bool { matches!(args.get(1), Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))) }

/// `given` (text, or NULLs) read as `t`, or refused (42846 for a type that isn't text); trying, each value it refuses is NULL.
pub(crate) fn into(t: &ColumnType, given: &ArrayRef, trying: bool) -> anyhow::Result<ArrayRef> {
    let parse = t.parse.expect("a type read from text");
    if !is_text(given.data_type()) && !given.data_type().is_null() {
        return Err(crate::codes::coded("42846", format!("cannot cast type {} to {}", crate::type_names::name(given.data_type()), t.name)));
    }
    let text = datafusion::arrow::compute::cast(given, &DataType::Utf8)?;
    match parse(&text) {
        Err(_) if trying => {
            let each = (0..text.len()).map(|i| parse(&text.slice(i, 1)).or_else(|_| Ok(new_null_array(&(t.storage)(&[]), 1)))).collect::<anyhow::Result<Vec<_>>>()?;
            Ok(datafusion::arrow::compute::concat(&each.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?)
        }
        read => read,
    }
}

/// A string literal read as `t` now, as a literal marked as one; Postgres refuses a literal that isn't one where it is
/// written, and so does this (22P02).
fn literal(t: &'static ColumnType, s: &str) -> Result<Expr> {
    let parse = t.parse.expect("a type read from text");
    let read = parse(&(Arc::new(datafusion::arrow::array::StringArray::from(vec![s])) as ArrayRef)).map_err(crate::codes::for_datafusion)?;
    let value = ScalarValue::try_from_array(&read, 0)?;
    let field = mark(Field::new("", value.data_type(), true), t);
    Ok(Expr::Literal(value, Some(FieldMetadata::from(&field))))
}

/// A string literal (or NULL) meeting a value of `t`, read as one; any other expression is left as it is.
fn as_typed(t: &'static ColumnType, e: &mut Expr) -> Result<bool> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
            *e = literal(t, s)?;
            Ok(true)
        }
        Expr::Literal(v, _) if v.is_null() && v.data_type() != (t.storage)(&[]) => {
            *e = Expr::Literal(ScalarValue::try_from(&(t.storage)(&[]))?, None);
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Postgres's FLOAT: 8 bytes, or 4 for FLOAT(1) to FLOAT(24), where DataFusion reads each as a REAL. None: another type.
fn float(t: &ast::DataType) -> Option<FieldRef> {
    let ast::DataType::Float(bits) = t else { return None };
    let real = matches!(bits, ast::ExactNumberInfo::Precision(1..=24));
    Some(Arc::new(Field::new("", if real { DataType::Float32 } else { DataType::Float64 }, true)))
}

/// A type's name as a cast writes it, `INET`, `FILE`: its storage, marked as the type, which `Casts` makes a read of the text.
/// And DuckDB's `MAP(K, V)` (`map`), whose K and V are read with the session's options it holds.
#[derive(Debug)]
pub struct Named(pub Arc<ConfigOptions>);

impl TypePlanner for Named {
    fn plan_type_field(&self, t: &ast::DataType) -> Result<Option<FieldRef>> {
        use ast::ArrayElemTypeDef::{AngleBracket, Parenthesis, SquareBracket};
        // (FLOAT first: DataFusion would read it as a REAL, and this one is Postgres's, a DOUBLE)
        if let Some(f) = float(t) {
            return Ok(Some(f));
        }
        if let ast::DataType::Map(k, v) = t {
            return map(k, v, &self.0).map(Some);
        }
        // (`inet[]` is a list of addresses with no mark, as every other list of them is: `own`)
        if let ast::DataType::Array(AngleBracket(item) | SquareBracket(item, None) | Parenthesis(item)) = t {
            let item = self.plan_type_field(item)?.filter(|f| own(f.data_type()).is_some());
            return Ok(item.map(|f| Arc::new(Field::new("", DataType::new_list(f.data_type().clone(), true), true))));
        }
        let ast::DataType::Custom(name, args) = t else { return Ok(None) };
        if !args.is_empty() || name.0.len() != 1 {
            return Ok(None);
        }
        let Some(t) = named(&name.to_string().to_lowercase()).filter(|t| t.parse.is_some()) else { return Ok(None) };
        Ok(Some(Arc::new(mark(Field::new("", (t.storage)(&[]), true), t))))
    }
}

/// `float` alone, for what reads a type or a literal outside a node's session.
#[cfg(feature = "lake")]
#[derive(Debug)]
pub struct Floats;

#[cfg(feature = "lake")]
impl TypePlanner for Floats {
    fn plan_type_field(&self, t: &ast::DataType) -> Result<Option<FieldRef>> { Ok(float(t)) }
}

/// DataFusion's plain session of `config`, to read a type's name in, with FLOAT as a node's session reads it.
#[cfg(feature = "lake")]
pub fn reads_types(config: datafusion::prelude::SessionConfig) -> SessionContext {
    let state = datafusion::execution::SessionStateBuilder::new().with_config(config).with_default_features().with_type_planner(Arc::new(Floats));
    SessionContext::new_with_state(state.build())
}

/// DuckDB's `MAP(K, V)`, a column's or a cast's type: a map from K (a key is never NULL) to V, typed as `MAP {…}` and
/// `map(keys, values)` make one, so either is written to a column of it as it is.
fn map(k: &ast::DataType, v: &ast::DataType, options: &Arc<ConfigOptions>) -> Result<FieldRef> {
    let typed = |t: &ast::DataType, name: &str| -> Result<Field> { Ok(Field::new(name, utf8(sql_type(t, options)?.data_type()), true)) };
    let entries = Field::new("entries", DataType::Struct(vec![typed(k, "key")?.with_nullable(false), typed(v, "value")?].into()), false);
    Ok(Arc::new(Field::new("", DataType::Map(Arc::new(entries), false), true)))
}

/// A type with its strings Utf8, as a map literal's are (the session reads VARCHAR as Utf8View), so `m['a']` finds a key.
fn utf8(t: &DataType) -> DataType {
    let field = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(utf8(f.data_type())));
    match t {
        DataType::Utf8View => DataType::Utf8,
        DataType::List(f) => DataType::List(field(f)),
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(field).collect()),
        DataType::Map(e, sorted) => DataType::Map(field(e), *sorted),
        t => t.clone(),
    }
}

/// A type as DataFusion's SQL reads it, this planner's types too (a map's value can be a map): `CAST(NULL AS t)`'s, planned
/// where there are no tables.
fn sql_type(t: &ast::DataType, options: &Arc<ConfigOptions>) -> Result<FieldRef> {
    let cast = ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(ast::Expr::value(ast::Value::Null)), data_type: t.clone(), array: false, format: None };
    let none = DFSchema::empty();
    let e = SqlToRel::new(&Types(options.clone())).sql_to_expr(cast, &none, &mut PlannerContext::new())?;
    Ok(e.to_field(&none)?.1)
}

/// What planning a type asks of a session: its options and this planner; no table or function.
struct Types(Arc<ConfigOptions>);

impl ContextProvider for Types {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> { plan_err!("a type names no table, not {name}") }
    fn get_function_meta(&self, _: &str) -> Option<Arc<ScalarUDF>> { None }
    fn get_higher_order_meta(&self, _: &str) -> Option<Arc<HigherOrderUDF>> { None }
    fn get_aggregate_meta(&self, _: &str) -> Option<Arc<AggregateUDF>> { None }
    fn get_window_meta(&self, _: &str) -> Option<Arc<WindowUDF>> { None }
    fn get_variable_type(&self, _: &[String]) -> Option<DataType> { None }
    fn options(&self) -> &ConfigOptions { &self.0 }
    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> { Some(Arc::new(Named(self.0.clone()))) }
    fn udf_names(&self) -> Vec<String> { vec![] }
    fn higher_order_function_names(&self) -> Vec<String> { vec![] }
    fn udaf_names(&self) -> Vec<String> { vec![] }
    fn udwf_names(&self) -> Vec<String> { vec![] }
}

/// A string compared with a value of a type whose storage isn't text, read as one as the statement is planned: a projection's
/// comparison is typed as it is planned, so the analyzer would come too late for it.
#[derive(Debug)]
pub struct Compared;

impl ExprPlanner for Compared {
    fn plan_binary_op(&self, mut e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        use ast::BinaryOperator as B;
        let literal = |e: &Expr| matches!(e, Expr::Literal(..));
        if literal(&e.left) != literal(&e.right) && matches!(e.op, B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship) {
            alike(vec![&mut e.left, &mut e.right], schema, false)?;
        }
        Ok(PlannerResult::Original(e))
    }
}

/// Values that are of one type with each other (two sides compared, COALESCE's), where one's storage isn't text: a string literal
/// or a NULL among them read as one of that type, and where `columns` any other text too. Whether any was.
fn alike(es: Vec<&mut Expr>, schema: &DFSchema, columns: bool) -> Result<bool> {
    let Some(t) = es.iter().find_map(|e| typed_expr(e, schema)) else { return Ok(false) };
    es.into_iter().try_fold(false, |any, e| {
        if as_typed(t, e)? {
            return Ok(true);
        }
        let read = columns && is_text(&e.get_type(schema)?);
        if read {
            *e = reader(t).call(vec![std::mem::take(e)]);
        }
        Ok(read | any)
    })
}

/// What DataFusion can't plan for a type whose storage isn't text, made what it can, before type coercion: a cast to the type
/// (a read of its text: `pondra_<type>`), a cast of a value of one to text (`pondra_<type>_text`), and the strings an IN list,
/// a BETWEEN, a comparison, a CASE or COALESCE and its kind set beside a value of one (read as the type). A plan with no such
/// type in it is handed back as it came.
#[derive(Debug)]
pub struct Casts;

impl AnalyzerRule for Casts {
    fn name(&self) -> &str { "pondra_column_type_casts" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if !touches(&plan)? {
            return Ok(plan);
        }
        crate::optimize::plans_told(plan, &mut |plan| {
            let schema = input_schema(&plan);
            crate::optimize::named_exprs(plan, &mut |e| crate::optimize::expr_up(e, &mut |e| rewrite(e, &schema)))
        })
        .data()
    }
}

/// Whether a plan has a value of a type whose storage isn't text in it, at some node: `touches_step` asks each node.
fn touches(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|p| {
        found = touches_step(p);
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// Whether a plan node's schema has a column of a type whose storage isn't text, or one that holds addresses: the step part of
/// `Casts`' look.
pub fn typed_in_schema(p: &LogicalPlan) -> bool {
    p.schema().fields().iter().any(|f| typed_field(f).is_some() || f.data_type().is_nested() && holds_own(f.data_type()))
}

/// Whether an expression is a cast to a type whose storage isn't text: the expression part of `Casts`' look.
pub fn typed_cast(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if typed_field(field).is_some())
}

/// Whether a plan node has a value of a type whose storage isn't text in it: a column of one in its schema, or a cast to one
/// among its expressions (`typed_in_schema` and `typed_cast`, which are `Casts`' look). `Casts` changes a plan only when one
/// of its nodes has (`touches`).
pub(crate) fn touches_step(p: &LogicalPlan) -> bool {
    if typed_in_schema(p) {
        return true;
    }
    let mut found = false;
    let _ = p.apply_expressions(|e| {
        found = crate::optimize::any_in(e, &mut |x| typed_cast(x));
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// The schema a plan node's expressions are worked out over: its inputs' (a join's both sides), or its own.
fn input_schema(plan: &LogicalPlan) -> DFSchemaRef {
    match plan.inputs().as_slice() {
        [] => plan.schema().clone(),
        [one] => one.schema().clone(),
        [first, rest @ ..] => {
            let mut schema = first.schema().as_ref().clone();
            for other in rest {
                schema.merge(other.schema());
            }
            Arc::new(schema)
        }
    }
}

fn rewrite(mut e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let call = matches!(e, Expr::ScalarFunction(_));
    let met = match &mut e {
        Expr::Cast(_) | Expr::TryCast(_) => return read(e, schema),
        Expr::BinaryExpr(b) if !matches!(b.op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) => vec![],
        Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_any" | "pondra_all") => {
            let any = among(&mut f.args, schema)?;
            return Ok(Transformed::new_transformed(e, any));
        }
        Expr::ScalarFunction(f) if !crate::quoted::ALIKE.contains(&f.func.name()) => vec![],
        // (`lag(ip, 1, '10.0.0.1')`: the value and what stands in for it)
        Expr::WindowFunction(w) if matches!(w.fun.name(), "lag" | "lead") => match &mut w.params.args[..] {
            [value, _, missing] => vec![vec![value, missing]],
            _ => vec![],
        },
        e => crate::quoted::alike(e),
    };
    let mut any = false;
    for es in met {
        any |= alike(es, schema, call)?;
    }
    Ok(Transformed::new_transformed(e, any))
}

/// `x op ANY(list)` or ALL, a text on one side read as the other side's type where that is one `own` names: `'10.0.0.1' =
/// ANY(ips)`, `ip = ANY('{10.0.0.1,::1}')`. Whether one was.
fn among(args: &mut [Expr], schema: &DFSchema) -> Result<bool> {
    let [x, list, ..] = args else { return Ok(false) };
    let (one, many) = (x.get_type(schema)?, list.get_type(schema)?);
    let item = crate::united::items(&many).map_or(&many, |f| f.data_type());
    match (own(&one), own(item)) {
        (None, Some(t)) => as_typed(t, x),
        (Some(_), None) if is_text(item) => {
            *list = datafusion::logical_expr::cast(std::mem::take(list), DataType::new_list(one, true));
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// A cast that is one of a type whose storage isn't text's (`cast`), in a rule's walk; any other expression as it was.
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match e {
        Expr::Cast(Cast { expr, field }) => cast(*expr, field, false, schema),
        Expr::TryCast(TryCast { expr, field }) => cast(*expr, field, true, schema),
        e => Ok(Transformed::no(e)),
    }
}

/// A cast to a type whose storage isn't text, or of a value of one to text, as the functions that do it; any other cast as it was.
fn cast(expr: Expr, field: FieldRef, trying: bool, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let given = typed_expr(&expr, schema);
    let call = |f: ScalarUDF, args: Vec<Expr>| Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(f), args));
    if let Some(t) = typed_field(&field) {
        return Ok(Transformed::yes(match (given, expr) {
            (Some(g), expr) if g.name == t.name => expr,
            (_, Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _)) if !trying => literal(t, &s)?,
            (_, expr) if trying => call(reader(t), vec![expr, Expr::Literal(ScalarValue::Boolean(Some(true)), None)]),
            (_, expr) => call(reader(t), vec![expr]),
        }));
    }
    let undone = |expr: Expr| match trying {
        true => Expr::TryCast(TryCast::new_from_field(Box::new(expr), field.clone())),
        false => Expr::Cast(Cast::new_from_field(Box::new(expr), field.clone())),
    };
    Ok(match given {
        Some(t) if is_text(field.data_type()) && t.show.is_some() => {
            let shown = call(text(t), vec![expr]);
            Transformed::yes(if field.data_type() == &DataType::Utf8 { shown } else { undone(shown) })
        }
        _ => Transformed::no(undone(expr)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    /// The arrow type each expression has in a node's session: FLOAT is a DOUBLE (Postgres's), FLOAT(1) to FLOAT(24) and REAL
    /// a Float32; a list, a struct and a map keep the same with DOUBLE inside.
    #[tokio::test]
    async fn float_is_a_double_in_a_node_session() {
        let ctx = crate::engine::session(SessionConfig::new().set_str("datafusion.sql_parser.dialect", "duckdb"), Arc::new(RuntimeEnv::default()));
        // (each as its type's name, whatever the list or struct around it is called: the other width must not appear)
        let cases = [
            ("1::FLOAT", "Float64"),
            ("1::FLOAT(24)", "Float32"),
            ("1::FLOAT(25)", "Float64"),
            ("[1]::FLOAT[]", "Float64"),
            ("[1, 2]::FLOAT[2]", "Float64"),
            ("CAST({'a': 1} AS STRUCT(a FLOAT))", "Float64"),
            ("CAST(MAP {'a': 1} AS MAP(VARCHAR, FLOAT))", "Float64"),
            ("1::REAL", "Float32"),
        ];
        for (expr, want) in cases {
            let other = if want == "Float64" { "Float32" } else { "Float64" };
            let sql = format!("SELECT arrow_typeof({expr}) AS t");
            let got = array_value_to_string(ctx.sql(&sql).await.unwrap().collect().await.unwrap()[0].column(0), 0).unwrap();
            assert!(got.contains(want) && !got.contains(other), "{expr}: {got}, not {want}");
        }
    }
}
