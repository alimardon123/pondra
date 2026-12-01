//! Spark's generators as one list of structs: `spark_generate(x, 'explode' | 'explode_outer' | 'posexplode' |
//! 'posexplode_outer' | 'inline' | 'inline_outer')` is, for each row, the rows the generator makes, each a struct whose
//! fields are its columns as Spark names them: `col` for an array's element, `key` and `value` for a map's entry, an
//! array of structs' own fields for inline, and `pos` (from 0) first for posexplode. A NULL or empty source makes no rows,
//! or one of NULLs for an `_outer` one. Spark SQL's LATERAL VIEW and PySpark's `F.explode` and its kin select each field
//! of its `unnest` (`get_field`), so a map's two columns and inline's are named by the source's type, through both doors.
use datafusion::arrow::array::{make_array, Array, ArrayRef, AsArray, Int32Array, ListArray, StructArray, UInt32Array};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

pub(crate) const NAME: &str = "spark_generate";
/// The column Spark names an array's element, a map entry's two, and posexplode's position.
pub(crate) const COL: &str = "col";
pub(crate) const KEY: &str = "key";
pub(crate) const VALUE: &str = "value";
pub(crate) const POS: &str = "pos";

/// Which generator: its position column, whether a NULL or empty source keeps its row, whether an element's fields are
/// the columns (inline).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Kind {
    pub pos: bool,
    pub outer: bool,
    pub inline: bool,
}

impl Kind {
    /// A generator's name as Spark spells it; None: not one of these.
    pub(crate) fn of(name: &str) -> Option<Kind> {
        let outer = name.ends_with("_outer");
        let k = |pos, inline| Some(Kind { pos, outer, inline });
        match name.trim_end_matches("_outer") {
            "explode" => k(false, false),
            "posexplode" => k(true, false),
            "inline" => k(false, true),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkGenerate {
    signature: Signature,
}

impl SparkGenerate {
    pub(super) fn new() -> Self {
        SparkGenerate { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// The generator `args` names (its second argument, a literal).
fn kind_of(v: Option<&ScalarValue>) -> Result<Kind> {
    match v {
        Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s))) => match Kind::of(&s.to_lowercase()) {
            Some(k) => Ok(k),
            None => plan_err!("{NAME}(x, '{s}'): the generator is explode, posexplode or inline (or one's _outer)"),
        },
        _ => plan_err!("{NAME}(x, kind): the kind is a literal text, 'explode'"),
    }
}

/// The columns a generator of `kind` makes of a source of type `t`, in order.
fn columns(t: &DataType, kind: Kind) -> Result<Fields> {
    let mut out: Vec<Field> = kind.pos.then(|| Field::new(POS, DataType::Int32, true)).into_iter().collect();
    match (t, kind.inline) {
        (DataType::Map(entries, _), false) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => {
                out.push(Field::new(KEY, kv[0].data_type().clone(), true));
                out.push(Field::new(VALUE, kv[1].data_type().clone(), true));
            }
            other => return plan_err!("{NAME}: a map's entries are a key and a value, not {other}"),
        },
        (DataType::List(f), false) => out.push(Field::new(COL, f.data_type().clone(), true)),
        (DataType::List(f), true) => match f.data_type() {
            DataType::Struct(fs) => out.extend(fs.iter().map(|f| f.as_ref().clone().with_nullable(true))),
            DataType::Null => {} // (an array of NULLs: no fields, as a NULL literal's)
            other => return plan_err!("inline takes an array of structs, not an array of {other}"),
        },
        (other, true) => return plan_err!("inline takes an array of structs, not {other}"),
        (other, false) => return plan_err!("explode takes an array or a map, not {other}"),
    }
    Ok(Fields::from(out))
}

impl ScalarUDFImpl for SparkGenerate {
    fn name(&self) -> &str {
        NAME
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [x, _] = types else { return plan_err!("{NAME} takes a source and a kind: {NAME}(x, 'explode')") };
        let x = match x {
            DataType::LargeList(f) | DataType::FixedSizeList(f, _) => DataType::List(f.clone()),
            DataType::Null => DataType::List(Arc::new(Field::new_list_field(DataType::Null, true))), // (a NULL: no rows)
            other => other.clone(),
        };
        Ok(vec![x, DataType::Utf8])
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("{NAME}'s type is its source's and kind's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let kind = kind_of(args.scalar_arguments.get(1).copied().flatten())?;
        let Some(x) = args.arg_fields.first() else { return plan_err!("{NAME}(x, kind): its source") };
        let row = DataType::Struct(columns(x.data_type(), kind)?);
        Ok(Arc::new(Field::new(NAME, DataType::List(Arc::new(Field::new_list_field(row, true))), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let kind = match args.args.get(1) {
            Some(ColumnarValue::Scalar(v)) => kind_of(Some(v))?,
            _ => return exec_err!("{NAME}(x, kind): the kind is a literal text"),
        };
        let DataType::List(item) = args.return_field.data_type() else { return exec_err!("{NAME}: a list of rows") };
        let DataType::Struct(fields) = item.data_type() else { return exec_err!("{NAME}: rows of structs") };
        let x = args.args[0].to_array(n)?;
        // (each row's elements as a range of `parts`: a map's entries, or a list's values; a NULL row has none)
        let (offsets, parts): (Vec<(usize, usize)>, Vec<ArrayRef>) = match x.data_type() {
            DataType::Map(..) => {
                let m = x.as_map();
                let o = m.value_offsets();
                let ranges = (0..n).map(|r| if m.is_null(r) { (0, 0) } else { (o[r] as usize, o[r + 1] as usize) }).collect();
                (ranges, vec![m.keys().clone(), m.values().clone()])
            }
            DataType::List(_) => {
                let l = x.as_list::<i32>();
                let o = l.value_offsets();
                let ranges = (0..n).map(|r| if l.is_null(r) { (0, 0) } else { (o[r] as usize, o[r + 1] as usize) }).collect();
                let values = l.values().clone();
                let parts = match (kind.inline, values.data_type()) {
                    (true, DataType::Struct(_)) => {
                        let s = values.as_struct();
                        // (a NULL struct's fields are NULL: its children may hold anything there)
                        s.columns().iter().map(|c| with_nulls(c, s.nulls())).collect::<Result<_>>()?
                    }
                    (true, _) => vec![],
                    (false, _) => vec![values],
                };
                (ranges, parts)
            }
            other => return exec_err!("{NAME}: an array or a map, not {other}"),
        };
        let mut lengths = Vec::with_capacity(n);
        let (mut at, mut pos): (Vec<Option<u32>>, Vec<Option<i32>>) = (vec![], vec![]);
        for &(start, end) in &offsets {
            if start == end && kind.outer {
                at.push(None); // (a NULL or empty source's one row, of NULLs)
                pos.push(None);
                lengths.push(1);
                continue;
            }
            at.extend((start..end).map(|i| Some(i as u32)));
            pos.extend((0..(end - start) as i32).map(Some));
            lengths.push(end - start);
        }
        let at = UInt32Array::from(at);
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(fields.len());
        if kind.pos {
            cols.push(Arc::new(Int32Array::from(pos)));
        }
        for p in &parts {
            cols.push(take(p.as_ref(), &at, None)?);
        }
        if cols.len() != fields.len() {
            return exec_err!("{NAME}: {} columns for {} fields", cols.len(), fields.len());
        }
        let rows = match fields.is_empty() {
            true => StructArray::new_empty_fields(at.len(), None),
            false => StructArray::try_new(fields.clone(), cols, None)?,
        };
        let list = ListArray::try_new(item.clone(), OffsetBuffer::from_lengths(lengths), Arc::new(rows), None)?;
        Ok(ColumnarValue::Array(Arc::new(list)))
    }
}

/// `c` with its parent's NULLs too.
fn with_nulls(c: &ArrayRef, parent: Option<&NullBuffer>) -> Result<ArrayRef> {
    if parent.is_none_or(|p| p.null_count() == 0) {
        return Ok(c.clone());
    }
    Ok(make_array(c.to_data().into_builder().nulls(NullBuffer::union(c.nulls(), parent)).build()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, MapArray};
    use datafusion::arrow::datatypes::Int32Type;

    fn generate(x: ArrayRef, kind: &str) -> ListArray {
        let f = SparkGenerate::new();
        let arg = Arc::new(Field::new("x", x.data_type().clone(), true));
        let k = ScalarValue::Utf8(Some(kind.into()));
        let ret = f.return_field_from_args(ReturnFieldArgs { arg_fields: &[arg.clone(), Arc::new(Field::new("k", DataType::Utf8, false))], scalar_arguments: &[None, Some(&k)] }).unwrap();
        let out = f
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(x.clone()), ColumnarValue::Scalar(k)],
                arg_fields: vec![arg, Arc::new(Field::new("k", DataType::Utf8, false))],
                number_rows: x.len(),
                return_field: ret,
                config_options: Arc::new(Default::default()),
            })
            .unwrap();
        let ColumnarValue::Array(a) = out else { panic!("an array") };
        a.as_list::<i32>().clone()
    }

    #[test]
    fn explode_posexplode_and_outer() {
        let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), Some(2)]), Some(vec![]), None]));
        let l = generate(a.clone(), "explode");
        assert_eq!(l.value_offsets(), &[0, 2, 2, 2]);
        let l = generate(a.clone(), "posexplode_outer");
        assert_eq!(l.value_offsets(), &[0, 2, 3, 4]);
        let rows = l.values().as_struct();
        assert_eq!(rows.column_names(), vec!["pos", "col"]);
        let pos = rows.column(0).as_primitive::<Int32Type>();
        assert_eq!(pos.iter().collect::<Vec<_>>(), vec![Some(0), Some(1), None, None]);
    }

    #[test]
    fn a_maps_key_and_value() {
        let values = Int64Array::from(vec![Some(1), None, Some(3)]);
        let m: ArrayRef = Arc::new(MapArray::new_from_strings(["a", "b", "c"].into_iter(), &values, &[0, 2, 3]).unwrap());
        let l = generate(m, "explode");
        let rows = l.values().as_struct();
        assert_eq!(rows.column_names(), vec!["key", "value"]);
        assert_eq!(rows.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect::<Vec<_>>(), vec![Some(1), None, Some(3)]);
        assert_eq!(l.value_offsets(), &[0, 2, 3]);
    }
}
