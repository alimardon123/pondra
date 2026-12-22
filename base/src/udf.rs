//! How a function of Pondra's over whole columns meets DataFusion: a body that gets every argument as an array of the rows'
//! values, and answers one. Every Postgres function is made with these (`pg_functions.rs`, `pg_arrays.rs`, …).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::Result;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use std::sync::Arc;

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
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        Ok(ColumnarValue::Array((self.body)(&arrays, n)?))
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
