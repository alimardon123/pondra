//! DuckDB's answers where a list is given to a function Pondra's SQL had for text only, which read the list as its text:
//! `length(l)`, `char_length(l)` and `character_length(l)` count a list's items (`length([1, 2, 3])` was 9, the length
//! of `[1, 2, 3]`), and `concat(l, …)` joins lists as `||` joins them (it joined their texts). Text, bytea and anything
//! else stays the wrapped function's. And `list_distinct(l)` leaves NULL out, as DuckDB's does (`array_distinct` stays
//! DataFusion's, which keeps one NULL, as Spark's does).
//!
//! A session built from another (`SessionStateBuilder::new_from_existing`) registers each function again under all its
//! names, in no set order, so a function under a name another took from it would take it back in some sessions: here
//! `array_distinct` is made again without its alias `list_distinct`, and `character_length` is made under each of its
//! names, so none is left to DataFusion's (`pg_bytea` makes `length` again, Postgres's). A test checks that every name
//! is one function's; `alone` makes a function again under one of its names only.
use datafusion::arrow::array::{make_array, new_null_array, Array, ArrayRef, AsArray, Int64Array, ListArray, MutableArrayData};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{cast, filter, is_not_null};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use std::sync::Arc;

/// The functions of this module, in a session. `pg_bytea` makes `length` again (Postgres's, over bytea too) after this
/// one, through `or_items`.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let chars = datafusion::functions::unicode::character_length();
    ctx.register_udf(named(chars.clone(), Kind::Items, "character_length", vec!["char_length".into()]));
    ctx.register_udf(named(chars, Kind::Items, "length", vec![]));
    ctx.register_udf(wrapped(datafusion::functions::string::concat().as_ref().clone(), Kind::Joined));
    let distinct = datafusion::functions_nested::set_ops::array_distinct_udf();
    ctx.register_udf(named(distinct.clone(), Kind::Same, "array_distinct", vec![]));
    ctx.register_udf(named(distinct, Kind::NoNulls, "list_distinct", vec![]));
}

/// `inner` under `name` alone, answering as it does.
pub fn alone(inner: Arc<ScalarUDF>, name: &str) -> ScalarUDF { named(inner, Kind::Same, name, vec![]) }

/// `inner`, under its own names, counting a list's items where it is given one.
pub fn or_items(inner: ScalarUDF) -> ScalarUDF { wrapped(inner, Kind::Items) }

fn wrapped(inner: ScalarUDF, kind: Kind) -> ScalarUDF {
    let (name, aliases) = (inner.name().to_string(), inner.aliases().to_vec());
    named(Arc::new(inner), kind, &name, aliases)
}

fn named(inner: Arc<ScalarUDF>, kind: Kind, name: &str, aliases: Vec<String>) -> ScalarUDF {
    let signature = Signature::user_defined(inner.signature().volatility);
    ScalarUDF::new_from_impl(Lists { inner, kind, signature, name: name.to_string(), aliases })
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Kind {
    /// A list's number of items, a BIGINT.
    Items,
    /// The lists joined, a NULL one as an empty one (DuckDB's `concat` is never NULL over lists).
    Joined,
    /// `inner`'s answer without its NULL items.
    NoNulls,
    /// `inner`'s answer.
    Same,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Lists {
    inner: Arc<ScalarUDF>,
    kind: Kind,
    signature: Signature,
    name: String,
    aliases: Vec<String>,
}

fn listed(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) }

/// A list type's items' field, nullable.
fn item(t: &DataType) -> Option<FieldRef> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(Arc::new(Field::new_list_field(f.data_type().clone(), true))),
        _ => None,
    }
}

impl Lists {
    /// Whether this call is over lists, where this module answers rather than `inner`.
    fn ours(&self, types: &[DataType]) -> bool { matches!(self.kind, Kind::Items | Kind::Joined) && types.iter().any(listed) }
}

impl ScalarUDFImpl for Lists {
    fn name(&self) -> &str { &self.name }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if !self.ours(types) {
            let fields: Vec<_> = types.iter().map(|t| Arc::new(Field::new("a", t.clone(), true))).collect();
            return Ok(fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect());
        }
        if self.kind == Kind::Items {
            return Ok(types.to_vec());
        }
        // (every list as one List type, NULLs too; text beside a list is refused, as DuckDB refuses it)
        let given: Vec<DataType> = types.iter().filter(|t| !t.is_null()).cloned().collect();
        let one = match given.iter().all(listed) {
            true => type_union_resolution(&given).and_then(|t| item(&t)),
            false => None,
        };
        let Some(one) = one else {
            let written = given.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
            return Err(refused("42804", format!("{} joins lists of one type, not {written}", self.name)));
        };
        Ok(vec![DataType::List(one); types.len()])
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match self.kind {
            Kind::Items if self.ours(types) => Ok(DataType::Int64),
            Kind::Joined if self.ours(types) => Ok(types[0].clone()),
            _ => self.inner.return_type(types),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types: Vec<DataType> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        match self.ours(&types) {
            true => Ok(Arc::new(Field::new(self.name(), self.return_type(&types)?, true))),
            false => self.inner.return_field_from_args(args),
        }
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // (a type it can't tell here leaves the call as written)
        let Ok(types) = args.iter().map(|a| info.get_data_type(a)).collect::<Result<Vec<_>>>() else { return Ok(ExprSimplifyResult::Original(args)) };
        match self.ours(&types) || self.kind == Kind::NoNulls {
            true => Ok(ExprSimplifyResult::Original(args)),
            false => self.inner.simplify(args, info),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types: Vec<DataType> = args.args.iter().map(|a| a.data_type()).collect();
        let one_row = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let out: ArrayRef = match self.kind {
            Kind::NoNulls => without_nulls(&self.inner.invoke_with_args(args)?.into_array(1)?)?,
            Kind::Items if self.ours(&types) => {
                let [l] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
                let l = l.to_array(args.number_rows)?;
                let l = cast(&l, &DataType::List(item(l.data_type()).expect("a list")))?;
                let l = l.as_list::<i32>();
                Arc::new((0..l.len()).map(|i| l.is_valid(i).then(|| l.value_length(i) as i64)).collect::<Int64Array>())
            }
            Kind::Joined if self.ours(&types) => joined(&args.args, args.number_rows, &types[0])?,
            _ => return self.inner.invoke_with_args(args),
        };
        Ok(match one_row {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// Each row's lists joined, in order; a NULL list adds nothing.
fn joined(args: &[ColumnarValue], n: usize, to: &DataType) -> Result<ArrayRef> {
    let arrays = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let lists = arrays.iter().map(|a| if a.data_type().is_null() { Ok(new_null_array(to, n)) } else { cast(a, to) }).collect::<std::result::Result<Vec<_>, _>>()?;
    let lists: Vec<&ListArray> = lists.iter().map(|l| l.as_list::<i32>()).collect();
    let data: Vec<_> = lists.iter().map(|l| l.values().to_data()).collect();
    let mut out = MutableArrayData::new(data.iter().collect(), true, 0);
    let mut offsets = vec![0i32];
    for row in 0..n {
        for (k, l) in lists.iter().enumerate().filter(|(_, l)| l.is_valid(row)) {
            let o = l.value_offsets();
            out.extend(k, o[row] as usize, o[row + 1] as usize);
        }
        offsets.push(out.len() as i32);
    }
    let field = item(to).expect("a list");
    Ok(Arc::new(ListArray::try_new(field, OffsetBuffer::new(offsets.into()), make_array(out.freeze()), None)?))
}

/// A list array without its NULL items (a NULL list stays NULL).
fn without_nulls(a: &ArrayRef) -> Result<ArrayRef> {
    let l = cast(a, &DataType::List(item(a.data_type()).ok_or_else(|| DataFusionError::Execution(format!("list_distinct answered {}", a.data_type())))?))?;
    let l = l.as_list::<i32>();
    let keep = is_not_null(l.values())?;
    let mut offsets = vec![0i32];
    for i in 0..l.len() {
        let (s, e) = (l.value_offsets()[i] as usize, l.value_offsets()[i + 1] as usize);
        offsets.push(offsets[i] + keep.slice(s, e - s).true_count() as i32);
    }
    let values = filter(l.values(), &keep)?;
    Ok(Arc::new(ListArray::try_new(item(l.data_type()).expect("a list"), OffsetBuffer::new(offsets.into()), values, l.nulls().cloned())?))
}

fn refused(code: &'static str, why: String) -> DataFusionError { crate::codes::for_datafusion(crate::codes::coded(code, why)) }

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    fn ok(s: &[&str]) -> Vec<String> { s.iter().map(|x| x.to_string()).collect() }

    #[tokio::test]
    async fn a_lists_length_is_its_number_of_items() {
        // (DuckDB 2.0's: 3, 2 (a list of lists counts its lists), 0, NULL, BIGINT; text keeps its count of characters)
        let sql = "SELECT length(make_array(1, 2, 3)), char_length(make_array(make_array(1, 2), make_array(3))), character_length(CAST(make_array() AS INT[])), length(CAST(NULL AS INT[])), arrow_typeof(length(make_array(1))), length('héllo'), arrow_typeof(length('x'))";
        assert_eq!(row(sql).await.unwrap(), ok(&["3", "2", "0", "NULL", "Int64", "5", "Int32"]));
    }

    #[tokio::test]
    async fn concat_joins_lists_and_text_as_before() {
        // (DuckDB 2.0's: [1, 2, 3, 4, 5, 6], [] for two NULL lists, [1.0, 2.5]; text as it was)
        let sql = "SELECT concat(make_array(1, 2, 3), NULL, make_array(4, 5, 6)), concat(CAST(NULL AS INT[]), CAST(NULL AS INT[])), concat(make_array(1), make_array(2.5)), concat('a', NULL, 'b', 1)";
        assert_eq!(row(sql).await.unwrap(), ok(&["[1, 2, 3, 4, 5, 6]", "[]", "[1.0, 2.5]", "ab1"]));
        let mixed = row("SELECT concat(make_array(1), 'a')").await.unwrap_err();
        assert!(mixed.contains("concat joins lists of one type"), "{mixed}");
    }

    #[tokio::test]
    async fn list_distinct_leaves_null_out() {
        // (DuckDB 2.0's: [1, -3, 5] in some order, [] for [NULL], NULL for a NULL list; array_distinct keeps its NULL)
        let sql = "SELECT array_sort(list_distinct(make_array(1, 1, NULL, -3, 1, 5))), list_distinct(make_array(NULL, NULL)), list_distinct(CAST(NULL AS INT[])), cardinality(array_distinct(make_array(1, NULL)))";
        assert_eq!(row(sql).await.unwrap(), ok(&["[-3, 1, 5]", "[]", "NULL", "2"]));
    }

    #[test]
    fn every_name_is_one_functions() {
        // (each name a session's registry has, under one function that has it among its own names, so a session built
        // again from it, which registers each function under all its names in no set order, has the same functions)
        use std::collections::HashMap;
        fn taken<T>(m: &HashMap<String, Arc<T>>, names: fn(&T) -> (&str, &[String])) -> Vec<String> {
            let ours = |f: &Arc<T>, n: &str| m.get(n).is_some_and(|g| Arc::ptr_eq(f, g));
            let lost = m.iter().filter(|(k, f)| !ours(f, k) || { let (n, a) = names(f); n != k.as_str() && !a.contains(k) });
            let mut all: Vec<String> = lost.map(|(k, f)| format!("{k} ({}'s)", names(f).0)).collect();
            for f in m.values() {
                let (n, a) = names(f);
                all.extend(std::iter::once(n).chain(a.iter().map(String::as_str)).filter(|k| !ours(f, k)).map(|k| format!("{k} ({n}'s, taken)")));
            }
            all
        }
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let s = ctx.state();
        let mut all = taken(s.scalar_functions(), |f| (f.name(), f.aliases()));
        all.extend(taken(s.aggregate_functions(), |f| (f.name(), f.aliases())));
        all.extend(taken(s.window_functions(), |f| (f.name(), f.aliases())));
        all.sort();
        all.dedup();
        assert!(all.is_empty(), "names that are not one function's: {all:?}");
    }
}
