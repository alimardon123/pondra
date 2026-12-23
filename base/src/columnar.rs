//! How a function of Pondra's over whole columns meets DataFusion: a body that gets every argument as an array of the rows'
//! values and answers one (`function`: every Postgres function is made with it), and the one place that answers one value
//! where every argument is one (`answered`).
use datafusion::arrow::array::{new_empty_array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// A function's answer: `column` works it out as a column of the call's rows (`number_rows`). Where every argument is one
/// value (and there is one) it is worked out once, over one row, and answered as one value, however many rows the batch has. A batch can
/// have none, where the one row's error is nobody's: `CASE WHEN x > 9 THEN error('…') END` over rows that are all smaller.
pub fn answered(args: ScalarFunctionArgs, column: impl FnOnce(ScalarFunctionArgs) -> Result<ArrayRef>) -> Result<ColumnarValue> {
    if args.args.is_empty() || args.args.iter().any(|a| matches!(a, ColumnarValue::Array(_))) {
        return Ok(ColumnarValue::Array(column(args)?));
    }
    let (rows, field) = (args.number_rows, args.return_field.clone());
    match column(ScalarFunctionArgs { number_rows: 1, ..args }).and_then(|out| ScalarValue::try_from_array(&out, 0)) {
        Err(_) if rows == 0 => Ok(ColumnarValue::Array(new_empty_array(field.data_type()))),
        value => Ok(ColumnarValue::Scalar(value?)),
    }
}

/// Each argument as a column of the call's rows (`number_rows`).
pub fn arrays(args: &ScalarFunctionArgs) -> Result<Vec<ArrayRef>> { args.args.iter().map(|a| a.to_array(args.number_rows)).collect() }

type Body = dyn Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync;
type Marks = dyn Fn(Field, &[FieldRef]) -> Field + Send + Sync;

/// A function by its name, any arguments its signature takes; `returns` from the arguments' types.
struct Whole {
    name: &'static str,
    signature: Signature,
    returns: fn(&[DataType]) -> DataType,
    /// The answers' field as the function returns it, from the arguments' fields too (a JSON mark).
    field: Option<Arc<Marks>>,
    body: Arc<Body>,
}

impl std::fmt::Debug for Whole {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Whole({})", self.name) }
}
impl PartialEq for Whole {
    fn eq(&self, o: &Self) -> bool { self.name == o.name }
}
impl Eq for Whole {}
impl std::hash::Hash for Whole {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name.hash(h) }
}

impl ScalarUDFImpl for Whole {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { Ok((self.returns)(args)) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types: Vec<DataType> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        let field = Field::new(self.name, (self.returns)(&types), true);
        Ok(Arc::new(match &self.field {
            Some(f) => f(field, args.arg_fields),
            None => field,
        }))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let column = |args: ScalarFunctionArgs| (self.body)(&arrays(&args)?, args.number_rows);
        match self.signature.volatility {
            Volatility::Volatile => Ok(ColumnarValue::Array(column(args)?)), // (each row its own answer)
            _ => answered(args, column),
        }
    }
}

/// A function over whole columns: `body` gets every argument as an array of the rows' values, and how many rows there are.
pub fn function(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    ScalarUDF::new_from_impl(Whole { name, signature, returns, field: None, body: Arc::new(body) })
}

/// `function`, whose answers' field is `field` of the one it returns and the arguments' fields.
pub fn with_field(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, field: impl Fn(Field, &[FieldRef]) -> Field + Send + Sync + 'static, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    ScalarUDF::new_from_impl(Whole { name, signature, returns, field: Some(Arc::new(field)), body: Arc::new(body) })
}

/// An argument as text (NULL where it is), whatever string or number type it came as.
pub fn text_arg(a: &ArrayRef) -> Result<Vec<Option<String>>> {
    let c = cast(a, &DataType::Utf8)?;
    Ok(c.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect())
}

pub fn int_arg(a: &ArrayRef) -> Result<Vec<Option<i64>>> {
    let c = cast(a, &DataType::Int64)?;
    Ok(c.as_primitive::<Int64Type>().iter().collect())
}

pub fn texts_out(v: impl IntoIterator<Item = Option<String>>) -> ArrayRef { Arc::new(StringArray::from_iter(v)) }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::common::{config::ConfigOptions, exec_err};

    fn call(args: Vec<ColumnarValue>, number_rows: usize) -> ScalarFunctionArgs {
        let arg_fields = args.iter().map(|a| Arc::new(Field::new("x", a.data_type(), true))).collect();
        ScalarFunctionArgs { args, arg_fields, number_rows, return_field: Arc::new(Field::new("f", DataType::Int64, true)), config_options: Arc::new(ConfigOptions::default()) }
    }
    fn one(v: i64) -> ColumnarValue { ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) }

    /// The arguments added, a negative one refused; `ran` counts the rows it worked on.
    fn add(args: ScalarFunctionArgs, ran: &mut usize) -> Result<ArrayRef> {
        let n = args.number_rows;
        *ran += n;
        let columns = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let sums: Int64Array = (0..n).map(|i| Some(columns.iter().map(|c| c.as_primitive::<Int64Type>().value(i)).sum())).collect();
        if sums.values().iter().any(|v| *v < 0) {
            return exec_err!("negative");
        }
        Ok(Arc::new(sums))
    }

    #[test]
    fn one_value_is_worked_out_once_whatever_the_batch_has() {
        for rows in [0, 1, 8192] {
            let mut ran = 0;
            assert!(matches!(answered(call(vec![one(2), one(3)], rows), |a| add(a, &mut ran)).unwrap(), ColumnarValue::Scalar(ScalarValue::Int64(Some(5)))));
            assert_eq!(ran, 1);
        }
        assert!(answered(call(vec![one(-2)], 3), |a| add(a, &mut 0)).is_err());
        let none = answered(call(vec![one(-2)], 0), |a| add(a, &mut 0)).unwrap(); // (no row, so nobody's error)
        assert!(matches!(none, ColumnarValue::Array(a) if a.is_empty() && a.data_type() == &DataType::Int64));
        let column = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1, 2, 3])));
        let ColumnarValue::Array(sums) = answered(call(vec![column, one(1)], 3), |a| add(a, &mut 0)).unwrap() else { panic!("a column") };
        assert_eq!(sums.as_primitive::<Int64Type>().values(), &[2, 3, 4]);
    }
}
