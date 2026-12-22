//! How a function of Pondra's over whole columns answers DataFusion.
use datafusion::arrow::array::{new_empty_array, ArrayRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};

/// A function's answer: `column` works it out as a column of the call's rows (`number_rows`). Where every argument is one
/// value it is worked out once, over one row, and answered as one value, however many rows the batch has. A batch can
/// have none, where the one row's error is nobody's: `CASE WHEN x > 9 THEN error('…') END` over rows that are all smaller.
pub fn answered(args: ScalarFunctionArgs, column: impl FnOnce(ScalarFunctionArgs) -> Result<ArrayRef>) -> Result<ColumnarValue> {
    if !args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
    use datafusion::common::{config::ConfigOptions, exec_err};
    use std::sync::Arc;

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
