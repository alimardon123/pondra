//! Spark's functions in every session (the `spark` extension's function set), beside the Spark SQL it reads
//! (`sparksql.rs`, a language of the registry's).
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::IntervalUnit;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Spark's functions whose names DataFusion doesn't have (`format_string`, `pmod`, `parse_url`,
/// `sha2`, `collect_list`, …: PySpark's vocabulary in SQL), in every session, as an extension. Where both have a name,
/// DataFusion's stays, so no answer changes, and Spark's is there under a name of its own (`spark_floor`):
/// `spark_sql('…')` calls it where Spark SQL names `floor`. First in the build's list (`crate::built_in`), so where a
/// function of Pondra's has a name only Spark's has too, Pondra's is added after it and stays.
pub static SPARK: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "spark",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::engine::Functions>().add("spark", add);
        r.section_mut::<crate::passes::Passes>().add(crate::sparksql::pass());
        r.section_mut::<crate::front::Trees>().add(crate::sparksql::tree_pass());
        r.section_mut::<crate::languages::Languages>().add(&crate::sparksql::LANGUAGE);
    },
};

fn add(ctx: SessionContext) -> SessionContext {
    let more = spark_functions();
    more.scalar.iter().chain(&more.shared).for_each(|f| { ctx.register_udf(f.clone()); });
    more.aggregate.iter().for_each(|f| { ctx.register_udaf(f.clone()); });
    ctx.register_udf(crate::divide::spark().as_ref().clone()); // (Spark SQL's `/`, as the turn writes it)
    ctx.register_udf(ScalarUDF::new_from_impl(TypeOf { signature: Signature::any(1, Volatility::Immutable) }));
    FIELDS.iter().for_each(|&(name, field)| ctx.register_udf(ScalarUDF::new_from_impl(DateField::new(name, field))));
    ctx
}

pub struct Spark {
    scalar: Vec<datafusion::logical_expr::ScalarUDF>,
    aggregate: Vec<datafusion::logical_expr::AggregateUDF>,
    shared: Vec<datafusion::logical_expr::ScalarUDF>, // (Spark's of the names both have, renamed)
    pub names: std::collections::HashMap<String, String>, // a name both have (or its alias) → Spark's here
}

static FUNCTIONS: std::sync::OnceLock<Spark> = std::sync::OnceLock::new();

/// Spark's functions as every session has them, worked out once against DataFusion's names alone (a session with
/// nothing added), wherever Spark's set is in the build's list.
pub fn spark_functions() -> &'static Spark {
    FUNCTIONS.get_or_init(|| spark_of(&SessionContext::new()))
}

fn spark_of(ctx: &SessionContext) -> Spark {
    use datafusion::execution::FunctionRegistry;
    let new = |name: &str, aliases: &[String]| std::iter::once(name).chain(aliases.iter().map(String::as_str)).all(|n| ctx.udf(n).is_err() && ctx.udaf(n).is_err() && ctx.udwf(n).is_err());
    let (scalar, shared): (Vec<_>, Vec<_>) = datafusion_spark::all_default_scalar_functions().into_iter().partition(|f| new(f.name(), f.aliases()));
    let aggregate = datafusion_spark::all_default_aggregate_functions().into_iter().filter(|f| new(f.name(), f.aliases()));
    let mut names: std::collections::HashMap<String, String> = shared.iter().flat_map(|f| std::iter::once(f.name().to_string()).chain(f.aliases().iter().cloned()).map(|n| (n, format!("spark_{}", f.name())))).collect();
    names.insert("typeof".into(), TYPEOF.into()); // (Spark SQL's typeof is Spark's own: `TypeOf`)
    names.extend(FIELDS.iter().map(|(name, _)| (name.to_string(), format!("spark_{name}")))); // (and its date fields: `DateField`)
    Spark {
        scalar: scalar.iter().map(|f| f.as_ref().clone()).collect(),
        aggregate: aggregate.map(|f| f.as_ref().clone()).collect(),
        shared: shared.iter().map(renamed).collect(),
        names,
    }
}

/// Spark's version of a function DataFusion has too, under a name of its own (`spark_floor`):
/// everything as Spark's, but the name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Renamed {
    name: String,
    inner: Arc<ScalarUDF>,
}

fn renamed(f: &Arc<ScalarUDF>) -> ScalarUDF {
    ScalarUDF::new_from_impl(Renamed { name: format!("spark_{}", f.name()), inner: f.clone() })
}

impl ScalarUDFImpl for Renamed {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        self.inner.return_type(types)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::common::Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        self.inner.coerce_types(types)
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }
    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }
    fn output_ordering(&self, inputs: &[ExprProperties]) -> datafusion::common::Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let f = Arc::new(self.inner.inner().with_updated_config(config)?);
        Some(ScalarUDF::new_from_impl(Renamed { name: self.name.clone(), inner: f }))
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Spark's `typeof`, as `spark_typeof` (Pondra's own SQL keeps the name `typeof` free): the name Spark gives the type of
/// what it is given (`int`, `string`, `array<bigint>`, `decimal(10,2)`), the type and not the value, so a NULL in an `int`
/// column is `int`. Spark SQL's `typeof` is this one (`Spark::names`), and so is `pondra.spark`'s `F.typeof`.
const TYPEOF: &str = "spark_typeof";

#[derive(Debug, PartialEq, Eq, Hash)]
struct TypeOf {
    signature: Signature,
}

impl ScalarUDFImpl for TypeOf {
    fn name(&self) -> &str {
        TYPEOF
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let name = spark_type(args.arg_fields[0].data_type());
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))),
            ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(StringArray::from(vec![name; args.number_rows]))),
        })
    }
}

/// Spark's functions of a date's fields, each by Spark's name (`year(d)`, `quarter(d)`), and the field of Spark's
/// `date_part` it is; `dayname` is the day's short name (`Wed`).
const FIELDS: &[(&str, &str)] = &[
    ("year", "year"), ("quarter", "quarter"), ("month", "month"), ("day", "day"), ("dayofmonth", "day"), ("dayofyear", "doy"),
    ("weekofyear", "week"), ("dayofweek", "dayofweek"), ("dayname", "dayname"),
];

/// Spark's function of a date's field (`FIELDS`), as `spark_<name>` (Pondra's own SQL keeps the names free): of a date,
/// a timestamp or text of one, as Spark reads text as a date, Spark's `date_part` of its field (an `int`; Sunday is
/// day 1 of a week, and a week is ISO's), and `dayname` the day's short name. Spark SQL's `year` is this
/// (`Spark::names`), and so is `pondra.spark`'s `F.year`: one definition, Spark's `date_part`'s.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateField {
    name: String,
    field: &'static str,
    signature: Signature,
}

impl DateField {
    fn new(name: &str, field: &'static str) -> DateField {
        DateField { name: format!("spark_{name}"), field, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for DateField {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        use DataType::*;
        let name = &self.name["spark_".len()..];
        match types {
            [Date32 | Date64 | Timestamp(..)] => Ok(types.to_vec()),
            [Utf8 | LargeUtf8 | Utf8View | Null] => Ok(vec![Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)]), // (text: Spark reads it as a date or a timestamp)
            [t] => datafusion::common::plan_err!("{name}({}): Spark's {name} takes a date, a timestamp or text of one", spark_type(t)),
            _ => datafusion::common::plan_err!("{name} takes one argument, a date: {name}(d)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(if self.field == "dayname" { DataType::Utf8 } else { DataType::Int32 })
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        datafusion::common::internal_err!("{} runs as Spark's date_part, which it is simplified to", self.name)
    }
    fn simplify(&self, args: Vec<Expr>, _: &SimplifyContext) -> datafusion::common::Result<ExprSimplifyResult> {
        use datafusion::logical_expr::{cast, expr::ScalarFunction, lit};
        let [d] = <[Expr; 1]>::try_from(args).map_err(|_| datafusion::common::DataFusionError::Plan(format!("{} takes one argument", self.name)))?;
        let call = |f: Arc<ScalarUDF>, args: Vec<Expr>| Expr::ScalarFunction(ScalarFunction::new_udf(f, args));
        Ok(ExprSimplifyResult::Simplified(match self.field {
            "dayname" => cast(call(datafusion::functions::datetime::to_char(), vec![d, lit("%a")]), DataType::Utf8),
            field => cast(call(datafusion_spark::function::datetime::date_part(), vec![lit(field), d]), DataType::Int32),
        }))
    }
}

/// A type's name as Spark writes it (`DataType.simpleString`), as `pondra.spark`'s `_spark_type` writes a column's: a
/// timestamp is Spark's `timestamp`, with a zone or without. A type Spark has no name for is Arrow's.
fn spark_type(t: &DataType) -> String {
    use DataType::*;
    match t {
        Null => "void".into(),
        Boolean => "boolean".into(),
        Int8 => "tinyint".into(),
        Int16 => "smallint".into(),
        Int32 => "int".into(),
        Int64 => "bigint".into(),
        Float32 => "float".into(),
        Float64 => "double".into(),
        Decimal128(p, s) | Decimal256(p, s) => format!("decimal({p},{s})"),
        Utf8 | LargeUtf8 | Utf8View => "string".into(),
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => "binary".into(),
        Date32 | Date64 => "date".into(),
        Timestamp(..) => "timestamp".into(), // (Pondra's one TIMESTAMP is Spark's, read in the session's zone: `pondra.spark`)
        Interval(IntervalUnit::YearMonth) => "interval year to month".into(),
        Interval(IntervalUnit::DayTime) | Duration(_) => "interval day to second".into(),
        Interval(IntervalUnit::MonthDayNano) => "interval".into(),
        List(f) | LargeList(f) | FixedSizeList(f, _) => format!("array<{}>", spark_type(f.data_type())),
        Map(f, _) => match f.data_type() {
            Struct(kv) if kv.len() == 2 => format!("map<{},{}>", spark_type(kv[0].data_type()), spark_type(kv[1].data_type())),
            other => spark_type(other),
        },
        Struct(fields) => format!("struct<{}>", fields.iter().map(|f| format!("{}:{}", f.name(), spark_type(f.data_type()))).collect::<Vec<_>>().join(",")),
        Dictionary(_, v) => spark_type(v),
        other => other.to_string().to_lowercase(),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
    use std::sync::Arc;

    #[test]
    fn a_type_is_named_as_spark_names_it() {
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let row = DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Utf8, true)]));
        let map = DataType::Map(Arc::new(Field::new("entries", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Float64, true)])), false)), false);
        let named = [DataType::Null, DataType::Int32, DataType::Utf8View, DataType::Decimal128(10, 2), DataType::Timestamp(TimeUnit::Microsecond, None),
                     DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), list, row, map].map(|t| super::spark_type(&t));
        assert_eq!(named, ["void", "int", "string", "decimal(10,2)", "timestamp", "timestamp", "array<bigint>", "struct<a:int,b:string>", "map<string,double>"]);
    }

    /// Spark's date fields, of a date, a timestamp or text of one, as Spark answers them: 2015-04-08 was a Wednesday, day 4
    /// of Spark's week (Sunday is 1), in ISO's week 15. Anything else is refused by name.
    #[tokio::test]
    async fn a_date_field_is_spark_s() {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::Int32Type;
        let ctx = super::add(datafusion::prelude::SessionContext::new());
        let got = ctx.sql("SELECT spark_year('2015-04-08'), spark_quarter(DATE '2015-04-08'), spark_month(TIMESTAMP '2015-04-08 13:08:15'), spark_day('2015-04-08'), \
                           spark_dayofmonth('2015-04-08 13:08:15'), spark_dayofyear('2015-04-08'), spark_weekofyear('2015-04-08'), spark_dayofweek('2015-04-08'), \
                           spark_dayname('2015-04-08'), spark_year(NULL)").await.unwrap().collect().await.unwrap();
        let b = &got[0];
        let ints: Vec<i32> = (0..8).map(|i| b.column(i).as_primitive::<Int32Type>().value(0)).collect();
        assert_eq!(ints, [2015, 2, 4, 8, 8, 98, 15, 4]);
        assert_eq!(datafusion::arrow::compute::cast(b.column(8), &DataType::Utf8).unwrap().as_string::<i32>().value(0), "Wed");
        assert!(b.column(9).is_null(0));
        let refused = ctx.sql("SELECT spark_year(1)").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused.contains("year(bigint): Spark's year takes a date, a timestamp or text of one"), "{refused}");
    }
}
