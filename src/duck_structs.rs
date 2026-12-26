//! DuckDB's struct, map and array names that DataFusion has under others, or not at all: `struct_extract` and `struct_extract_at`,
//! `struct_keys`, `struct_values`, `struct_concat`, `struct_update`, `struct_contains` (`struct_has`) and `struct_position`
//! (`struct_indexof`), `map_contains`, `map_extract_value` and `map_extract` (`element_at`),
//! `list_zip` and `array_zip` (a wrapper over DataFusion's `arrays_zip` with DuckDB's NULL lists and `truncate` flag) and
//! `array_cross_product`. A NULL in gives a NULL out, except that a NULL list zips as an empty one.
use datafusion::arrow::array::{make_array, make_comparator, new_null_array, Array, ArrayRef, AsArray, BooleanArray, Float64Builder, Int64Array, ListArray, ListBuilder, StringBuilder, StructArray, UInt32Array};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, take, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Float64Type};
use datafusion::common::{exec_err, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::planner::{PlannerResult, RawFieldAccessExpr};
use datafusion::logical_expr::{ColumnarValue, ExprSchemable, GetFieldAccess, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use pondra_base::columnar;
use std::sync::Arc;

/// The functions of this module, in a session.
pub fn register(ctx: &SessionContext) {
    let any = |n: usize| Signature::any(n, Volatility::Immutable);
    let variadic = || Signature::variadic_any(Volatility::Immutable);
    for by_name in [true, false] {
        ctx.register_udf(ScalarUDF::new_from_impl(Extract { by_name, signature: any(2) }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Keys(any(1))));
    ctx.register_udf(ScalarUDF::new_from_impl(Values(any(1))));
    ctx.register_udf(ScalarUDF::new_from_impl(Concat(variadic())));
    ctx.register_udf(ScalarUDF::new_from_impl(Update(variadic())));
    ctx.register_udf(ScalarUDF::new_from_impl(Find { position: false, signature: any(2) }).with_aliases(["struct_has"]));
    ctx.register_udf(ScalarUDF::new_from_impl(Find { position: true, signature: any(2) }).with_aliases(["struct_indexof"]));
    ctx.register_udf(map_get(Asked::Has));
    ctx.register_udf(map_value());
    ctx.register_udf(map_get(Asked::List).with_aliases(["element_at"])); // (in place of DataFusion's own)
    ctx.register_udf(ScalarUDF::new_from_impl(Cross(any(2))));
    // (DataFusion's own, under DuckDB's names: `with_aliases` keeps the function's own name too)
    ctx.register_udf(ScalarUDF::new_from_impl(ListZip(variadic())).with_aliases(["array_zip"]));
    // (DataFusion's arrays_zip, whose alias list_zip is ListZip's now, under its own name alone: a session rebuilt from this one
    // registers each function under its aliases again, in no set order, and would give list_zip back to it)
    let zip = ctx.udf("arrays_zip").expect("DataFusion's arrays_zip");
    ctx.register_udf(crate::duck_lists::alone(zip, "arrays_zip"));
}

fn refused(code: &'static str, why: String) -> DataFusionError { crate::codes::for_datafusion(crate::codes::coded(code, why)) }

/// The position of the field `name` names: the one of its exact name, else the one equal to it without its case (DuckDB's field
/// names are not case-sensitive, and a struct's `A` is its `a`).
fn named(fields: &[FieldRef], name: &str) -> Option<usize> {
    fields.iter().position(|f| f.name() == name).or_else(|| fields.iter().position(|f| f.name().eq_ignore_ascii_case(name)))
}

/// `v` cast to `to`, with each value that the cast changes (2.5 to an integer is 2) NULL: no value of `to` is what it was, so it
/// matches nothing. None where the types don't cast.
fn exact(v: &ArrayRef, to: &DataType) -> Option<ArrayRef> {
    if v.data_type() == to {
        return Some(v.clone());
    }
    let there = cast(v, to).ok()?;
    let back = cast(&there, v.data_type()).ok()?;
    let rows: Vec<u32> = (0..v.len() as u32).collect();
    let kept = pondra_base::pg_arrays::same(v, &back, &rows).ok()?;
    masked(&there, Some(&NullBuffer::new(kept.values().clone()))).ok()
}

/// A map's `m[k]` for a number that isn't of the keys' type, and of keys that are floats: `map_extract_value`, as DataFusion's
/// reads the 2 of a 2.5, and finds no -0 at 0.
pub fn subscript(e: RawFieldAccessExpr, entries: &FieldRef, schema: &DFSchema) -> PlannerResult<RawFieldAccessExpr> {
    let keys = match entries.data_type() {
        DataType::Struct(kv) => kv[0].data_type().clone(),
        _ => DataType::Null,
    };
    match e {
        RawFieldAccessExpr { expr, field_access: GetFieldAccess::ListIndex { key } } if keys.is_floating() || keys.is_integer() && key.get_type(schema).is_ok_and(|t| t.is_numeric() && !t.is_integer()) => {
            PlannerResult::Planned(map_value().call(vec![expr, *key]))
        }
        e => PlannerResult::Original(e),
    }
}

/// A STRUCT's field by a name in other letters than its own (`named`): `(addr).City` is its `city`, as in Postgres and DuckDB.
pub fn in_any_letters(e: RawFieldAccessExpr, fields: &Fields) -> RawFieldAccessExpr {
    let field = match &e.field_access {
        GetFieldAccess::NamedStructField { name } => name.try_as_str().flatten().and_then(|n| named(fields, n)),
        _ => None,
    };
    match field {
        Some(i) => RawFieldAccessExpr { expr: e.expr, field_access: GetFieldAccess::NamedStructField { name: ScalarValue::from(fields[i].name().as_str()) } },
        None => e,
    }
}

/// The names of a path of fields, `names`, in a STRUCT of type `t`, as its fields are spelled; None where they are spelled so.
pub fn spelled(t: &DataType, names: &[String]) -> Option<Vec<String>> {
    let mut t = t;
    let mut path = Vec::with_capacity(names.len());
    for name in names {
        let field = match t {
            DataType::Struct(fields) => named(fields, name).map(|i| &fields[i]),
            _ => None,
        };
        path.push(field.map_or_else(|| name.clone(), |f| f.name().clone()));
        t = field.map_or(&DataType::Null, |f| f.data_type());
    }
    (path != names).then_some(path)
}

/// `child` with the NULLs of its struct's `parent` too: a field of a NULL struct is NULL.
fn masked(child: &ArrayRef, parent: Option<&NullBuffer>) -> Result<ArrayRef> {
    let nulls = NullBuffer::union(child.nulls(), parent);
    Ok(make_array(child.to_data().into_builder().nulls(nulls).build()?))
}

/// The position of the field that `key` names (`by_name`) or numbers (1-based). A name the struct hasn't is refused (42703), a
/// number out of range too (22003).
fn field_at(fields: &Fields, key: Option<&ScalarValue>, by_name: bool) -> Result<usize> {
    match (by_name, key) {
        (true, Some(ScalarValue::Utf8(Some(n)) | ScalarValue::Utf8View(Some(n)) | ScalarValue::LargeUtf8(Some(n)))) => {
            named(fields, n).ok_or_else(|| refused("42703", format!("no field {n} in the struct")))
        }
        (false, Some(k)) => match k.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(i)) if (1..=fields.len() as i64).contains(&i) => Ok(i as usize - 1),
            _ => Err(refused("22003", format!("the struct has {} field{}", fields.len(), if fields.len() == 1 { "" } else { "s" }))),
        },
        _ => Err(refused("22023", "struct_extract(s, 'name') and struct_extract_at(s, i) take the field written in the call".into())),
    }
}

/// `struct_extract(s, 'name')` and `struct_extract_at(s, i)`: one field of `s`, by name or by its 1-based position.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Extract {
    by_name: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Extract {
    fn name(&self) -> &str { if self.by_name { "struct_extract" } else { "struct_extract_at" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("{}'s type is its field's", self.name()) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(DataType::Struct(fields)) = args.arg_fields.first().map(|f| f.data_type()) else {
            return Err(refused("42883", format!("{}(s, …) takes a STRUCT", self.name())));
        };
        let at = field_at(fields, args.scalar_arguments.get(1).copied().flatten(), self.by_name)?;
        Ok(Arc::new(Field::new(self.name(), fields[at].data_type().clone(), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let DataType::Struct(fields) = args.arg_fields[0].data_type() else { return Err(refused("42883", format!("{} takes a STRUCT", self.name()))) };
            let ColumnarValue::Scalar(key) = &args.args[1] else { return Err(refused("22023", format!("{}'s field is written in the call", self.name()))) };
            let at = field_at(fields, Some(key), self.by_name)?;
            let s = columnar::arrays(&args)?;
            let s = s[0].as_struct();
            Ok(masked(s.column(at), s.nulls())?)
        })
    }
}

/// `struct_keys(s)`: its field names, a list of VARCHAR.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Keys(Signature);

impl ScalarUDFImpl for Keys {
    fn name(&self) -> &str { "struct_keys" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Struct(_) | DataType::Null] => Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))),
            _ => Err(refused("42883", "struct_keys takes a STRUCT".into())),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let columns = columnar::arrays(&args)?;
            // (a NULL, typed as NULL, is a NULL list)
            let Some(s) = columns[0].as_struct_opt() else { return Ok(new_null_array(&self.return_type(&[DataType::Null])?, columns[0].len())) };
            let mut out = ListBuilder::new(StringBuilder::new());
            for row in 0..s.len() {
                if s.is_valid(row) {
                    s.fields().iter().for_each(|f| out.values().append_value(f.name()));
                }
                out.append(s.is_valid(row));
            }
            Ok(Arc::new(out.finish()))
        })
    }
}

/// `struct_values(s)`: its values, as a tuple: a struct whose fields are named '1', '2', … (DuckDB's is an unnamed TUPLE).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Values(Signature);

impl ScalarUDFImpl for Values {
    fn name(&self) -> &str { "struct_values" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Struct(f)] => Ok(DataType::Struct(f.iter().enumerate().map(|(i, x)| Arc::new(Field::new((i + 1).to_string(), x.data_type().clone(), true))).collect())),
            _ => Err(refused("42883", "struct_values takes a STRUCT".into())),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let columns = columnar::arrays(&args)?;
            let s = columns[0].as_struct();
            let DataType::Struct(fields) = args.return_field.data_type() else { return exec_err!("struct_values's answer is a STRUCT") };
            // (each NULL where the struct is: a reader of one of these may not look at the struct's own)
            let values = s.columns().iter().map(|c| masked(c, s.nulls())).collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new(fields.clone(), values, s.nulls().cloned())?))
        })
    }
}

/// `struct_concat(s1, s2, …)`: one struct with every field, in order. A name two of the structs have is refused (42701).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Concat(Signature);

impl ScalarUDFImpl for Concat {
    fn name(&self) -> &str { "struct_concat" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let structs = args
            .iter()
            .map(|t| match t {
                DataType::Struct(f) => Ok(f),
                t => Err(refused("42883", format!("struct_concat takes STRUCTs, not a {t}"))),
            })
            .collect::<Result<Vec<_>>>()?;
        // (a struct whose fields are numbered as DataFusion's row numbers them, c0, c1, … is unnamed; when every one is, the fields
        // are numbered anew, as DuckDB's tuples are, and none can be named alike)
        let unnamed = structs.iter().all(|f| f.iter().enumerate().all(|(i, x)| x.name() == &format!("c{i}")));
        let mut fields: Vec<FieldRef> = Vec::new();
        for f in structs {
            for x in f.iter() {
                if !unnamed && fields.iter().any(|y| y.name() == x.name()) {
                    return Err(refused("42701", format!("the field {} is in two of struct_concat's structs", x.name())));
                }
                let name = if unnamed { (fields.len() + 1).to_string() } else { x.name().clone() };
                fields.push(Arc::new(x.as_ref().clone().with_name(name).with_nullable(true))); // (a field of a NULL struct is NULL)
            }
        }
        Ok(DataType::Struct(fields.into()))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let DataType::Struct(fields) = args.return_field.data_type() else { return exec_err!("struct_concat's answer is a STRUCT") };
            let mut children = Vec::new();
            for a in columnar::arrays(&args)? {
                let s = a.as_struct();
                for c in s.columns() {
                    children.push(masked(c, s.nulls())?);
                }
            }
            Ok(Arc::new(StructArray::try_new(fields.clone(), children, None)?))
        })
    }
}

/// DuckDB's `struct_update(s, name := v, …)`, which `friendly` writes `struct_update(s, 'name', v, …)`: `s` with each named
/// field's value replaced, or the field added at the end when `s` has no field of that name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Update(Signature);

impl ScalarUDFImpl for Update {
    fn name(&self) -> &str { "struct_update" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("struct_update's type is its fields'") }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(DataType::Struct(old)) = args.arg_fields.first().map(|f| f.data_type()) else {
            return Err(refused("42883", "struct_update(s, name := value, …): s is a STRUCT".into()));
        };
        if args.arg_fields.len() < 3 || args.arg_fields.len() % 2 == 0 {
            return Err(refused("42883", "struct_update(s, name := value, …): each field a name and a value".into()));
        }
        let mut fields: Vec<FieldRef> = old.iter().cloned().collect();
        for i in (1..args.arg_fields.len()).step_by(2) {
            let Some(Some(ScalarValue::Utf8(Some(n)) | ScalarValue::Utf8View(Some(n)) | ScalarValue::LargeUtf8(Some(n)))) = args.scalar_arguments.get(i) else {
                return Err(refused("22023", "struct_update(s, name := value, …): a field's name is written in the call".into()));
            };
            let field = Arc::new(Field::new(n, args.arg_fields[i + 1].data_type().clone(), true));
            match named(&fields, n) {
                Some(at) => fields[at] = field,
                None => fields.push(field),
            }
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Struct(fields.into()), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let DataType::Struct(fields) = args.return_field.data_type() else { return exec_err!("struct_update's answer is a STRUCT") };
            let columns = columnar::arrays(&args)?;
            let s = columns[0].as_struct();
            let updates = (1..columns.len())
                .step_by(2)
                .map(|i| match &args.args[i] {
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some(n)) | ScalarValue::Utf8View(Some(n)) | ScalarValue::LargeUtf8(Some(n))) => Ok((n.as_str(), columns[i + 1].clone())),
                    _ => Err(refused("22023", "struct_update's names are written in the call".into())),
                })
                .collect::<Result<Vec<_>>>()?;
            let mut children = Vec::with_capacity(fields.len());
            for f in fields.iter() {
                children.push(match updates.iter().rev().find(|(n, _)| *n == f.name().as_str()) {
                    Some((_, a)) => a.clone(),
                    None => s.column_by_name(f.name()).expect("an answer's field is the struct's or an update's").clone(),
                });
            }
            Ok(Arc::new(StructArray::try_new(fields.clone(), children, s.nulls().cloned())?))
        })
    }
}

/// `struct_contains(s, v)` (`struct_has`) and `struct_position(s, v)` (`struct_indexof`): whether a field's value is `v`, and the
/// 1-based position of the first such field, NULL when there is none. `v` is cast to each field's type, and a field it doesn't
/// cast to, or casts to a value that is not `v`, is no match.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Find {
    position: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Find {
    fn name(&self) -> &str { if self.position { "struct_position" } else { "struct_contains" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let DataType::Struct(_) = &args[0] else { return Err(refused("42883", format!("{}(s, v) takes a STRUCT", self.name()))) };
        Ok(if self.position { DataType::Int64 } else { DataType::Boolean })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let columns = columnar::arrays(&args)?;
            let (s, v) = (columns[0].as_struct(), &columns[1]);
            let typed: Vec<Option<ArrayRef>> = s.columns().iter().map(|c| exact(v, c.data_type())).collect();
            let mut found: Vec<Option<Option<usize>>> = Vec::with_capacity(s.len());
            let nulls = v.logical_nulls();
            for row in 0..s.len() {
                if !s.is_valid(row) || nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                    found.push(None);
                    continue;
                }
                let at = (0..typed.len()).find(|&j| match &typed[j] {
                    Some(c) => !c.is_null(row) && ScalarValue::try_from_array(c, row).ok() == ScalarValue::try_from_array(s.column(j), row).ok(),
                    None => false,
                });
                found.push(Some(at));
            }
            let out: ArrayRef = match self.position {
                true => Arc::new(found.into_iter().map(|at| at.flatten().map(|j| j as i64 + 1)).collect::<Int64Array>()),
                false => Arc::new(found.into_iter().map(|at| at.map(|j| j.is_some())).collect::<BooleanArray>()),
            };
            Ok(out)
        })
    }
}

/// What a map lookup answers (`MapGet`): whether the map has the key, its value, or a list of it, which is empty where the map
/// has no such key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Asked {
    Has,
    Value,
    List,
}

/// `map_contains(m, k)`, whether `m` has the key `k`; `map_extract_value(m, k)`, the value under `k` (NULL when there is none);
/// and `map_extract(m, k)` (`element_at`), a list of that value, `[]` when there is none, as DuckDB has it (DataFusion's own
/// answers `[NULL]`, and compares keys by copying them). A NULL map gives a NULL, and so does a NULL key but to the list. Keys are
/// one where SQL's `=` says so: 0 and -0, a JSONB's 2 and 2.0.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapGet {
    asked: Asked,
    signature: Signature,
}

fn map_get(asked: Asked) -> ScalarUDF { ScalarUDF::new_from_impl(MapGet { asked, signature: Signature::any(2, Volatility::Immutable) }) }

/// `map_extract_value(m, k)`: a map's value under a key, NULL when there is none.
pub(crate) fn map_value() -> ScalarUDF { map_get(Asked::Value) }

impl ScalarUDFImpl for MapGet {
    fn name(&self) -> &str {
        match self.asked {
            Asked::Has => "map_contains",
            Asked::Value => "map_extract_value",
            Asked::List => "map_extract",
        }
    }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let value = match &args[0] {
            DataType::Null => DataType::Null,
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(kv) => kv[1].data_type().clone(),
                _ => return exec_err!("a map's entries are a struct of its key and its value"),
            },
            _ => return Err(refused("42883", format!("{}(m, k) takes a MAP", self.name()))),
        };
        Ok(match self.asked {
            Asked::Has => DataType::Boolean,
            Asked::Value => value,
            Asked::List => DataType::List(Arc::new(Field::new_list_field(value, true))),
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let columns = columnar::arrays(&args)?;
            let DataType::Map(entries, _) = columns[0].data_type() else { return Ok(new_null_array(args.return_field.data_type(), args.number_rows)) };
            let DataType::Struct(kv) = entries.data_type() else { return exec_err!("a map's entries are a struct of its key and its value") };
            let (m, given) = (columns[0].as_map(), columns[1].logical_nulls());
            let of = m.keys().data_type();
            // (a text is read as the keys' type; a number the cast changes is no key of the map, so it is found nowhere)
            let key = match columns[1].data_type().is_string() && !of.is_string() {
                true => cast(&columns[1], of).ok(),
                false => exact(&columns[1], of),
            };
            let one = |a: &ArrayRef| crate::sql_order::one_spelling(&kv[0], a);
            let (keys, key) = (one(m.keys())?, one(&key.unwrap_or_else(|| new_null_array(of, m.len())))?);
            let order = make_comparator(&keys, &key, SortOptions::default())?;
            let offsets = m.value_offsets();
            // (of each row: None for a NULL, else the entry it finds)
            let found = (0..m.len()).map(|row| {
                let null = m.is_null(row) || self.asked != Asked::List && given.as_ref().is_some_and(|n| n.is_null(row));
                let at = || (offsets[row]..offsets[row + 1]).find(|j| order(*j as usize, row).is_eq()).map(|j| j as u32);
                (!null).then(|| if key.is_null(row) { None } else { at() })
            });
            Ok(match self.asked {
                Asked::Has => Arc::new(found.map(|e| e.map(|at| at.is_some())).collect::<BooleanArray>()),
                Asked::Value => take(m.values(), &found.map(|e| e.flatten()).collect::<UInt32Array>(), None)?,
                Asked::List => {
                    let found: Vec<Option<Option<u32>>> = found.collect();
                    let DataType::List(item) = args.return_field.data_type() else { return exec_err!("map_extract's answer is a list") };
                    let values = take(m.values(), &found.iter().flatten().flatten().copied().collect::<UInt32Array>(), None)?;
                    let lengths = OffsetBuffer::from_lengths(found.iter().map(|e| e.flatten().iter().len()));
                    Arc::new(ListArray::try_new(item.clone(), lengths, values, Some(found.iter().map(|e| e.is_some()).collect()))?)
                }
            })
        })
    }
}

/// DuckDB's `array_cross_product(a, b)`: the cross product of two lists of 3 numbers, as a list of DOUBLE. A list not of 3 is
/// refused (22023).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Cross(Signature);

impl ScalarUDFImpl for Cross {
    fn name(&self) -> &str { "array_cross_product" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)))) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let floats = DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)));
            let columns = columnar::arrays(&args)?;
            let (a, b) = (cast(&columns[0], &floats)?, cast(&columns[1], &floats)?);
            let (a, b) = (a.as_list::<i32>(), b.as_list::<i32>());
            let mut out = ListBuilder::new(Float64Builder::new());
            for row in 0..a.len() {
                if a.is_null(row) || b.is_null(row) {
                    out.append(false);
                    continue;
                }
                let (x, y) = (a.value(row), b.value(row));
                let (x, y) = (x.as_primitive::<Float64Type>(), y.as_primitive::<Float64Type>());
                if x.len() != 3 || y.len() != 3 {
                    return Err(refused("22023", format!("array_cross_product takes lists of 3 numbers, not of {} and {}", x.len(), y.len())));
                }
                if x.null_count() > 0 || y.null_count() > 0 {
                    let side = if x.null_count() > 0 { "left" } else { "right" };
                    return Err(refused("22004", format!("array_cross_product: {side} argument can not contain NULL values")));
                }
                let (u, v) = ([x.value(0), x.value(1), x.value(2)], [y.value(0), y.value(1), y.value(2)]);
                out.values().append_slice(&[u[1] * v[2] - u[2] * v[1], u[2] * v[0] - u[0] * v[2], u[0] * v[1] - u[1] * v[0]]);
                out.append(true);
            }
            Ok(Arc::new(out.finish()))
        })
    }
}

/// `list_zip(l1, l2, …[, truncate])` and `array_zip`: DataFusion's `arrays_zip` with DuckDB's NULLs and flag. A NULL list zips as an
/// empty one (`list_zip([1, 2], NULL)` is `[(1, NULL), (2, NULL)]`, `list_zip(NULL::INT[], NULL::INT[])` is `[]`). A BOOLEAN last
/// argument is `truncate`, one value for the call: true cuts each row to its shortest list, false or NULL pads to the longest.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ListZip(Signature);

/// How many of a `list_zip` call's arguments are lists, and whether the last one is the BOOLEAN `truncate`.
fn zip_lists(types: &[DataType]) -> (usize, bool) {
    let truncate = types.len() >= 2 && types[types.len() - 1] == DataType::Boolean;
    (types.len() - usize::from(truncate), truncate)
}

/// The type DataFusion's `arrays_zip` reads a list argument as: a LargeList or FixedSizeList as a List, a NULL as a List of NULLs.
fn list_type(t: &DataType) -> Result<DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Ok(DataType::List(f.clone())),
        DataType::Null => Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Null, true)))),
        t => Err(refused("42883", format!("list_zip takes lists, not {t}"))),
    }
}

/// `a` (a list column) as a List whose NULL rows are empty lists: no NULL rows, and no items under a NULL row.
fn emptied(a: &ArrayRef) -> Result<ArrayRef> {
    let a = match a.data_type() {
        DataType::List(_) => Arc::clone(a),
        t => cast(a, &list_type(t)?)?,
    };
    let l = a.as_list::<i32>();
    if l.null_count() == 0 {
        return Ok(a);
    }
    let (mut items, mut lengths) = (Vec::new(), Vec::with_capacity(l.len()));
    let offsets = l.value_offsets();
    for row in 0..l.len() {
        let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
        let len = if l.is_valid(row) { end - start } else { 0 };
        items.extend((start..start + len).map(|i| i as u32));
        lengths.push(len);
    }
    let DataType::List(item) = a.data_type() else { return exec_err!("list_zip takes lists") };
    let values = take(l.values(), &UInt32Array::from(items), None)?;
    Ok(Arc::new(ListArray::try_new(item.clone(), OffsetBuffer::from_lengths(lengths), values, None)?))
}

/// `zipped` (the rows of the zip of `lists`, all non-NULL) with each row cut to the shortest of `lists`' lengths in that row.
fn cut_to_shortest(zipped: &ArrayRef, lists: &[ArrayRef]) -> Result<ArrayRef> {
    let n = zipped.len();
    let mut keep = vec![usize::MAX; n];
    for l in lists {
        let offsets = l.as_list::<i32>().value_offsets();
        for (row, k) in keep.iter_mut().enumerate() {
            *k = (*k).min((offsets[row + 1] - offsets[row]) as usize);
        }
    }
    let out = zipped.as_list::<i32>();
    let offsets = out.value_offsets();
    let (mut items, mut lengths) = (Vec::new(), Vec::with_capacity(n));
    for row in 0..n {
        let len = if out.is_valid(row) { keep[row].min((offsets[row + 1] - offsets[row]) as usize) } else { 0 };
        let start = offsets[row] as usize;
        items.extend((start..start + len).map(|i| i as u32));
        lengths.push(len);
    }
    let DataType::List(item) = zipped.data_type() else { return exec_err!("list_zip's answer is a list") };
    let values = take(out.values(), &UInt32Array::from(items), None)?;
    Ok(Arc::new(ListArray::try_new(item.clone(), OffsetBuffer::from_lengths(lengths), values, out.nulls().cloned())?))
}

impl ScalarUDFImpl for ListZip {
    fn name(&self) -> &str { "list_zip" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let (lists, _) = zip_lists(args);
        let inner = args[..lists].iter().map(list_type).collect::<Result<Vec<_>>>()?;
        datafusion::functions_nested::arrays_zip::arrays_zip_udf().return_type(&inner)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let types: Vec<DataType> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
            let (lists, flagged) = zip_lists(&types);
            let truncate = match (flagged, args.args.last()) {
                (false, _) => false,
                (true, Some(ColumnarValue::Scalar(ScalarValue::Boolean(b)))) => b.unwrap_or(false),
                _ => return Err(refused("22023", "list_zip's truncate is one value for the whole call".into())),
            };
            let n = args.number_rows;
            let mut arrays: Vec<ArrayRef> = Vec::with_capacity(lists);
            for (value, t) in args.args[..lists].iter().zip(&types) {
                let column = match t {
                    DataType::Null => new_null_array(&list_type(t)?, n),
                    _ => value.to_array(n)?,
                };
                arrays.push(emptied(&column)?);
            }
            let fields: Vec<FieldRef> = arrays.iter().map(|c| Arc::new(Field::new("", c.data_type().clone(), true))).collect();
            let inner = datafusion::functions_nested::arrays_zip::arrays_zip_udf();
            let none: Vec<Option<&ScalarValue>> = vec![None; fields.len()];
            let return_field = inner.return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &none })?;
            let zipped = inner
                .invoke_with_args(ScalarFunctionArgs {
                    args: arrays.iter().map(|c| ColumnarValue::Array(Arc::clone(c))).collect(),
                    arg_fields: fields,
                    number_rows: n,
                    return_field,
                    config_options: Arc::clone(&args.config_options),
                })?
                .to_array(n)?;
            let zipped = if truncate { cut_to_shortest(&zipped, &arrays)? } else { zipped };
            Ok(zipped)
        })
    }
}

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

    #[tokio::test]
    async fn struct_fields_by_name_and_by_position() {
        // (DuckDB 2.0: 2, 3; a name not in the struct, and a position past its end, are refused)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT struct_extract(named_struct('a', 1, 'b', 2), 'b'), struct_extract_at(named_struct('i', 3, 'v2', 3, 'v3', 0), 2)").await.unwrap(), ok(&["2", "3"]));
        assert_eq!(row("SELECT struct_extract(named_struct('a', NULL), 'a') IS NULL").await.unwrap(), ok(&["true"]));
        let no_name = row("SELECT struct_extract(named_struct('a', 1), 'z')").await.unwrap_err();
        assert!(no_name.contains("no field z in the struct"), "{no_name}");
        let no_place = row("SELECT struct_extract_at(named_struct('a', 1), 2)").await.unwrap_err();
        assert!(no_place.contains("the struct has 1 field"), "{no_place}");
    }

    #[tokio::test]
    async fn struct_keys_values_and_concat() {
        // (DuckDB 2.0: ['a', 'b']; (1, 'x'), a tuple named 1 and 2 here; {'i': 4, 's': 'string'}; a name in two structs is refused)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT struct_keys(named_struct('a', 1, 'b', 2)), struct_values(named_struct('a', 1, 'b', 'x'))").await.unwrap(), ok(&["[a, b]", "{1: 1, 2: x}"]));
        assert_eq!(row("SELECT struct_concat(named_struct('i', 4), named_struct('s', 'string'))").await.unwrap(), ok(&["{i: 4, s: string}"]));
        let twice = row("SELECT struct_concat(named_struct('i', 4), named_struct('i', 'string'))").await.unwrap_err();
        assert!(twice.contains("the field i is in two of struct_concat's structs"), "{twice}");
    }

    #[tokio::test]
    async fn struct_update_replaces_or_adds() {
        // (DuckDB 2.0: {'a': 2}; {'a': 1, 'b': 2}; {'a': 6, 'b': 5} for b := 5, a := 6 over {'a': 1, 'b': 2})
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT struct_update(named_struct('a', 1), 'a', 2), struct_update(named_struct('a', 1), 'b', 2)").await.unwrap(), ok(&["{a: 2}", "{a: 1, b: 2}"]));
        assert_eq!(row("SELECT struct_update(named_struct('a', 1, 'b', 2), 'b', 5, 'a', 6)").await.unwrap(), ok(&["{a: 6, b: 5}"]));
    }

    #[tokio::test]
    async fn struct_contains_and_position() {
        // (DuckDB 2.0 for ROW(3, 3, 0) and 3: true, 1; no match is NULL; a NULL value is NULL)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT struct_contains(struct(3, 3, 0), 3), struct_has(struct(3, 3, 0), 3), struct_position(struct(3, 3, 0), 3)").await.unwrap(), ok(&["true", "true", "1"]));
        assert_eq!(row("SELECT struct_indexof(struct(3, 3, 0), 9), struct_contains(struct(3, 3, 0), NULL)").await.unwrap(), ok(&["NULL", "NULL"]));
    }

    #[tokio::test]
    async fn maps_have_keys_and_values() {
        // (DuckDB 2.0 for MAP {'key1': 10, 'key2': 20}: true for 'key2', the value 20, NULL for a key it lacks)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let m = "map(make_array('key1', 'key2'), make_array(10, 20))";
        assert_eq!(row(&format!("SELECT map_contains({m}, 'key2'), map_contains({m}, 'key9'), map_extract_value({m}, 'key2'), map_extract_value({m}, 'nope')")).await.unwrap(), ok(&["true", "false", "20", "NULL"]));
    }

    #[tokio::test]
    async fn arrays_have_duckdb_names_and_products() {
        // (DuckDB 2.0: [1, 2, 3]; -14.0 for a dot product of [1, 2, 3] with itself; (-1, 2, -1) for (1, 2, 3) × (2, 3, 4))
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT array_value(1, 2, 3), list_negative_inner_product([1, 2, 3], [1, 2, 3]), array_negative_dot_product([1.0, 2.0, 3.0], [1.0, 2.0, 3.0])").await.unwrap(), ok(&["[1, 2, 3]", "-14.0", "-14.0"]));
        assert_eq!(row("SELECT array_cross_product([1, 2, 3], [2, 3, 4]), array_zip([1, 2], ['a', 'b'])").await.unwrap(), ok(&["[-1.0, 2.0, -1.0]", "[{1: 1, 2: a}, {1: 2, 2: b}]"]));
        assert_eq!(row("SELECT list_negative_dot_product(NULL, [1.0]), array_cross_product(NULL, [1, 2, 3])").await.unwrap(), ok(&["NULL", "NULL"]));
        assert_eq!(row("SELECT list_negative_inner_product([1, 2], [3, NULL]), list_negative_inner_product(make_array(), make_array()) = 0").await.unwrap(), ok(&["NULL", "true"]));
        let short = row("SELECT array_cross_product([1, 2], [2, 3])").await.unwrap_err();
        assert!(short.contains("array_cross_product takes lists of 3 numbers"), "{short}");
    }

    #[tokio::test]
    async fn list_zip_has_duckdb_nulls_and_truncate() {
        // (DuckDB 2.0: [(1, 3), (2, 4)] truncated; [(1, 3), (2, 4), (NULL, 5)] padded, with or without a false flag; [(1, NULL),
        // (2, NULL)] for a NULL list; [] for two NULL lists, and for a NULL list truncated)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT list_zip([1, 2], [3, 4, 5], true)").await.unwrap(), ok(&["[{1: 1, 2: 3}, {1: 2, 2: 4}]"]));
        assert_eq!(row("SELECT list_zip([1, 2], [3, 4, 5], false)").await.unwrap(), ok(&["[{1: 1, 2: 3}, {1: 2, 2: 4}, {1: , 2: 5}]"]));
        assert_eq!(row("SELECT list_zip([1, 2], [3, 4, 5])").await.unwrap(), ok(&["[{1: 1, 2: 3}, {1: 2, 2: 4}, {1: , 2: 5}]"]));
        assert_eq!(row("SELECT list_zip([1, 2], NULL)").await.unwrap(), ok(&["[{1: 1, 2: }, {1: 2, 2: }]"]));
        assert_eq!(row("SELECT array_zip(NULL::INT[], NULL::INT[])").await.unwrap(), ok(&["[]"]));
        assert_eq!(row("SELECT list_zip([1, 2], NULL, true)").await.unwrap(), ok(&["[]"]));
    }
}
