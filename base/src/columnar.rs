//! How a function of Pondra's over whole columns meets DataFusion: a body that gets every argument as an array of the rows'
//! values and answers one (`function`: every Postgres function is made with it), the same where an argument that is one
//! value stays one (`over_given`), and the one place that answers one value where every argument is one (`answered`).
use datafusion::arrow::array::{new_empty_array, new_null_array, Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, StringArray, UInt32Array};
use datafusion::arrow::compute::{cast, interleave, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::collections::BTreeMap;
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

/// An argument of a call: its rows' values, or the one value they all have (a literal), as a column of one row.
pub struct Given {
    pub column: ArrayRef,
    pub one: bool,
}

/// Each argument as it was given, a literal once.
fn given(args: &ScalarFunctionArgs) -> Result<Vec<Given>> {
    let each = |a: &ColumnarValue| {
        let one = matches!(a, ColumnarValue::Scalar(_));
        Ok(Given { column: a.to_array(if one { 1 } else { args.number_rows })?, one })
    };
    args.args.iter().map(each).collect()
}

type Body = dyn Fn(&ScalarFunctionArgs) -> Result<ArrayRef> + Send + Sync;
type Marks = dyn Fn(Field, &[FieldRef]) -> Field + Send + Sync;

/// `f` of each value of `a` that is there: `try_unary` for an `f` that keeps something from one row to the next.
pub fn each_of<T: ArrowPrimitiveType, E>(a: &PrimitiveArray<T>, mut f: impl FnMut(T::Native) -> Result<T::Native, E>) -> Result<PrimitiveArray<T>, E> {
    let mut out = Vec::with_capacity(a.len());
    for (i, v) in a.values().iter().enumerate() {
        out.push(if a.is_null(i) { T::Native::default() } else { f(*v)? });
    }
    Ok(PrimitiveArray::new(out.into(), a.nulls().cloned()))
}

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
        let column = |args: ScalarFunctionArgs| (self.body)(&args);
        match self.signature.volatility {
            Volatility::Volatile => Ok(ColumnarValue::Array(column(args)?)), // (each row its own answer)
            _ => answered(args, column),
        }
    }
}

/// The name of a function `function` made (`None` for any other), by its own type: a name another function gives is no match.
pub fn name_of(f: &ScalarUDF) -> Option<&'static str> { f.inner().downcast_ref::<Whole>().map(|w| w.name) }

/// A function over whole columns: `body` gets every argument as an array of the rows' values, and how many rows there are.
pub fn function(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    ScalarUDF::new_from_impl(Whole { name, signature, returns, field: None, body: Arc::new(move |args| body(&arrays(args)?, args.number_rows)) })
}

/// `function`, whose `body` gets each argument as it was given (`Given`): a pattern written once is read once.
pub fn over_given(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, body: impl Fn(&[Given], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    ScalarUDF::new_from_impl(Whole { name, signature, returns, field: None, body: Arc::new(move |args| body(&given(args)?, args.number_rows)) })
}

/// `function`, whose answers' field is `field` of the one it returns and the arguments' fields.
pub fn with_field(name: &'static str, signature: Signature, returns: fn(&[DataType]) -> DataType, field: impl Fn(Field, &[FieldRef]) -> Field + Send + Sync + 'static, body: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    ScalarUDF::new_from_impl(Whole { name, signature, returns, field: Some(Arc::new(field)), body: Arc::new(move |args| body(&arrays(args)?, args.number_rows)) })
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

/// A function of a text column (`units`) and a column of values (`moments`), answered row by row where the texts are few:
/// for each different text `each` gets that text and the moments of the rows that have it, and answers them, one answer
/// for each, of type `to` (any other type is cast to it). The answers go back in their rows' places. A row whose unit or
/// whose moment is NULL is NULL, and is never given to `each`; with no text at all the answer is a column of NULLs.
pub fn by_text(units: &ArrayRef, moments: &ArrayRef, to: &DataType, each: &mut dyn FnMut(&str, &ArrayRef) -> Result<ArrayRef>) -> Result<ArrayRef> {
    let texts = text_arg(units)?;
    let moment_nulls = moments.logical_nulls();
    let mut groups: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    for (row, text) in texts.iter().enumerate() {
        let moment_is_null = moment_nulls.as_ref().is_some_and(|n| n.is_null(row));
        if let (Some(text), false) = (text, moment_is_null) {
            groups.entry(text.as_str()).or_default().push(row as u32);
        }
    }
    if groups.is_empty() {
        return Ok(new_null_array(to, texts.len()));
    }
    // (where each row's answer is: array 0 is the one NULL, and each answer after it is one text's)
    let mut place: Vec<(usize, usize)> = vec![(0, 0); texts.len()];
    let mut answers: Vec<ArrayRef> = vec![new_null_array(to, 1)];
    for (&text, rows) in &groups {
        let of_text = take(moments.as_ref(), &UInt32Array::from(rows.clone()), None)?;
        let answer = each(text, &of_text)?;
        if answer.len() != rows.len() {
            return exec_err!("{} answers for the {} rows of unit '{text}'", answer.len(), rows.len());
        }
        let answer = if answer.data_type() == to { answer } else { cast(&answer, to)? };
        for (at, row) in rows.iter().enumerate() {
            place[*row as usize] = (answers.len(), at);
        }
        answers.push(answer);
    }
    let arrays: Vec<&dyn Array> = answers.iter().map(|a| a.as_ref()).collect();
    Ok(interleave(&arrays, &place)?)
}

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

    #[test]
    fn by_text_answers_each_text_for_its_rows() {
        let units: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some("b"), None, Some("a"), Some("b"), Some("c")]));
        let moments: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), Some(4), None, Some(6)]));
        let want = Int64Array::from(vec![Some(10), Some(200), None, Some(40), None, Some(6000)]);
        for text_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let units = cast(&units, &text_type).unwrap();
            let mut seen = Vec::new();
            let out = by_text(&units, &moments, &DataType::Int64, &mut |text: &str, m: &ArrayRef| {
                seen.push(text.to_string());
                let k = match text { "a" => 10, "b" => 100, _ => 1000 };
                Ok(Arc::new(m.as_primitive::<Int64Type>().unary::<_, Int64Type>(|v| v * k)) as ArrayRef)
            })
            .unwrap();
            assert_eq!(out.as_primitive::<Int64Type>(), &want, "{text_type}");
            assert_eq!(seen, ["a", "b", "c"], "each text once, in order, for {text_type}");
        }
    }

    #[test]
    fn by_text_casts_an_answer_to_its_type_and_fills_nulls_without_text() {
        let units: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None]));
        let moments: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), Some(8)]));
        let out = by_text(&units, &moments, &DataType::Float64, &mut |_: &str, m: &ArrayRef| Ok(cast(m, &DataType::Int32)?)).unwrap();
        assert_eq!(out.as_primitive::<datafusion::arrow::datatypes::Float64Type>().values()[0], 7.0);
        assert!(out.is_null(1));
        let none: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>, None]));
        let out = by_text(&none, &moments, &DataType::Int64, &mut |_: &str, _: &ArrayRef| panic!("no unit is given")).unwrap();
        assert!(matches!(out.data_type(), DataType::Int64) && out.len() == 2 && out.null_count() == 2);
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        let empty_moments: ArrayRef = Arc::new(Int64Array::from(Vec::<Option<i64>>::new()));
        let out = by_text(&empty, &empty_moments, &DataType::Int64, &mut |_: &str, _: &ArrayRef| panic!("no row is given")).unwrap();
        assert!(out.is_empty() && out.data_type() == &DataType::Int64);
    }
}
