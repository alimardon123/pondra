//! A value cast to a type, each leaf of it read as a cast of that leaf alone reads it (`cast_as`): text given for a TIMESTAMP
//! is the wall-clock time it writes, an INTERVAL's, a DATE's and a TIME's too are read as Postgres reads them (`'5'` is 5
//! seconds), a number's with its digit groups and exponent (`radix`: `1_000`, `1e2`), a bytea's by its form (`\x00ff`), an INET's as its address and a list's by its own (`{a,b}`, `[a, 'b,c']`), and a fraction going into an
//! integer rounds, a float is the decimal its text shows (`narrowed::decimals`), a decimal the float nearest to it (`narrowed::nearest`), and a value going into text is the text a query's
//! cast writes (`casts::texts`: `1 day 02:00:00`, `1e+20`). Arrow's cast reads `'5'` as 5 months, a bytea's text as its own bytes, any text as a list of itself, and
//! drops a fraction.
//!
//! A STRUCT's fields go to the ones of their names (`places`), whatever their order, and a field that the value lacks is NULL.
//! Arrow's cast paired them by position wherever the value lacked one: `{'b': 2.5, 'c': 3}` was an `a` of 2 and a `b` of 3.
//!
//! A write's values go through it (`rules::fit::strict`), and a query's casts wherever a leaf is inside a list, a struct or a
//! map, or a text is to be a list (`read`, in `casts::Rounds`): `CAST(['5'] AS INTERVAL[])` holds what `CAST('5' AS INTERVAL)`
//! is. A query's cast of a value that has no parts keeps its own function (`spelled`).
use crate::casts::{external, fractional, into};
use crate::column_types::own;
use crate::stamp_text;
use pondra_base::columnar::function;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BinaryArray, ListBuilder, NullBufferBuilder, PrimitiveArray, StringArray, StringBuilder, StructArray};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, FieldRef, Fields, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{plan_err, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{Expr, ExprSchemable, ScalarUDF, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

pub(crate) fn is_text(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }

fn is_bytes(t: &DataType) -> bool { matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) }

fn is_list(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) }

/// Whether Arrow's cast of a `from` to a `to` reads another value than Postgres's and DuckDB's do.
fn misread(from: &DataType, to: &DataType) -> bool {
    match is_text(from) {
        true => spelling(to).is_some() || is_bytes(to) || is_list(to) || own(to).is_some() || to.is_integer() || to.is_decimal(),
        false => to.is_integer() && fractional(from) || crate::narrowed::misses(from, to) || is_text(to) && crate::casts::own_text(from),
    }
}

/// Whether a STRUCT is a ROW's, a tuple's: DataFusion numbers its fields c0, c1, …, and they have no names of their own.
pub fn is_row(fields: &Fields) -> bool { fields.iter().enumerate().all(|(i, f)| *f.name() == format!("c{i}")) }

/// Which of a STRUCT's fields `from` each of `to`'s is: the one of its name (of its letters, where none is written the same), or
/// none, which is NULL. By position where no name is in both, or `from` is a ROW's, and they are as many. None: there is no such
/// cast, as in DuckDB.
fn places(from: &Fields, to: &Fields) -> Option<Vec<Option<usize>>> {
    let mut taken = vec![false; from.len()]; // (two fields may have one name: the second goes to the second)
    let named = to.iter().map(|t| {
        let first = |is: &dyn Fn(&str) -> bool| from.iter().zip(&taken).position(|(f, taken)| !taken && is(f.name()));
        let at = first(&|f| f == t.name()).or_else(|| first(&|f| f.eq_ignore_ascii_case(t.name()) && !to.iter().any(|t| t.name() == f)))?;
        taken[at] = true;
        Some(at)
    });
    let named = named.collect::<Vec<_>>();
    let (found, as_many) = (named.iter().flatten().count(), from.len() == to.len());
    match found == to.len() || from.is_empty() || found > 0 && !(as_many && is_row(from)) {
        true => Some(named),
        false => as_many.then(|| (0..to.len()).map(Some).collect()),
    }
}

/// `from` with the fields of each STRUCT in it named and ordered as `to` has them (`places`), each of its own type still, and
/// one that it lacks as `to`'s. None where a STRUCT doesn't go to `to`'s.
fn placed(from: &DataType, to: &DataType) -> Option<DataType> {
    let part = |f: &FieldRef, to: &DataType| Some(Arc::new(f.as_ref().clone().with_data_type(placed(f.data_type(), to)?)));
    Some(match (from, to) {
        (DataType::Struct(fields), DataType::Struct(into)) => {
            let field = |(t, at): (&FieldRef, Option<usize>)| Some(Arc::new(match at {
                Some(at) => part(&fields[at], t.data_type())?.as_ref().clone().with_name(t.name()),
                None => t.as_ref().clone().with_nullable(true),
            }));
            DataType::Struct(into.iter().zip(places(fields, into)?).map(field).collect::<Option<Fields>>()?)
        }
        (DataType::Map(entries, sorted), DataType::Map(into, _)) => match (entries.data_type(), into.data_type()) {
            // (a map's key and value by their places, whatever they are called)
            (DataType::Struct(kv), DataType::Struct(to)) if kv.len() == to.len() => {
                let kv = kv.iter().zip(to).map(|(f, t)| part(f, t.data_type())).collect::<Option<Fields>>()?;
                DataType::Map(Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(kv))), *sorted)
            }
            _ => from.clone(),
        },
        (DataType::List(f), to) if is_list(to) => DataType::List(part(f, item(to)?)?),
        (DataType::LargeList(f), to) if is_list(to) => DataType::LargeList(part(f, item(to)?)?),
        (DataType::FixedSizeList(f, n), to) if is_list(to) => DataType::FixedSizeList(part(f, item(to)?)?, *n),
        _ => from.clone(),
    })
}

/// `c` as the type that `placed` gives of its own: the fields of its STRUCTs where they go, NULLs for one it lacks.
fn place(c: &ArrayRef, placed: &DataType) -> Result<ArrayRef> {
    let (DataType::Struct(from), DataType::Struct(into)) = (c.data_type(), placed) else {
        return if c.data_type() == placed { Ok(c.clone()) } else { pondra_base::nested::rebuilt(c, placed, &place) };
    };
    if from == into {
        return Ok(c.clone());
    }
    let (s, at) = (c.as_struct(), places(from, into).unwrap_or_default());
    let columns = into.iter().zip(at).map(|(t, at)| match at {
        Some(at) => place(s.column(at), t.data_type()),
        None => Ok(new_null_array(t.data_type(), s.len())),
    });
    Ok(Arc::new(StructArray::try_new_with_length(into.clone(), columns.collect::<Result<_>>()?, s.nulls().cloned(), s.len())?))
}

/// A list's items' type, or a map's entries'.
fn item(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => Some(f.data_type()),
        _ => None,
    }
}

/// That a `from` has a STRUCT whose fields don't go to `to`'s.
fn unplaced(from: &DataType, to: &DataType) -> DataFusionError {
    let said = |t| crate::type_names::name(t);
    external(format!("cannot cast type {} to {}: a STRUCT's fields go by their names, and none is in both", said(from), said(to)), "42846")
}

/// The first field of a STRUCT in `from`, however deep, that a cast to `to` finds no field for, and leaves out.
pub fn left_out<'a>(from: &'a DataType, to: &DataType) -> Option<&'a str> {
    match (from, to) {
        (DataType::Struct(fields), DataType::Struct(into)) => {
            let at = places(fields, into).unwrap_or_default();
            fields.iter().enumerate().find_map(|(i, f)| match at.iter().position(|at| *at == Some(i)) {
                Some(t) => left_out(f.data_type(), into[t].data_type()),
                None => Some(f.name().as_str()),
            })
        }
        (DataType::Map(from, _), DataType::Map(to, _)) => match (from.data_type(), to.data_type()) {
            (DataType::Struct(kv), DataType::Struct(to)) => kv.iter().zip(to).find_map(|(f, t)| left_out(f.data_type(), t.data_type())),
            _ => None,
        },
        (from, to) if is_list(to) => left_out(item(from)?, item(to)?),
        _ => None,
    }
}

/// `from` on its way to `to`: each leaf that is misread as `to` has it, the rest as it was. It is `from` where Arrow's cast
/// reads every leaf right. (A `from` whose STRUCTs' fields are where `to` has them: `placed`.)
fn towards(from: &DataType, to: &DataType) -> DataType {
    if misread(from, to) {
        return to.clone();
    }
    let part = |f: &FieldRef, to: &DataType| match towards(f.data_type(), to) {
        t if t == *f.data_type() => f.clone(),
        t => Arc::new(f.as_ref().clone().with_data_type(t)),
    };
    let parts = |fields: &Fields, to: &Fields| DataType::Struct(fields.iter().zip(to).map(|(f, t)| part(f, t.data_type())).collect());
    match (from, to) {
        (DataType::Struct(fields), DataType::Struct(into)) if fields.len() == into.len() => parts(fields, into),
        (DataType::Map(entries, sorted), DataType::Map(into, _)) => match (entries.data_type(), into.data_type()) {
            (DataType::Struct(kv), DataType::Struct(to)) if kv.len() == to.len() => DataType::Map(Arc::new(entries.as_ref().clone().with_data_type(parts(kv, to))), *sorted),
            _ => from.clone(),
        },
        (from, to) if is_list(to) => match (from, item(to)) {
            (DataType::List(f), Some(to)) => DataType::List(part(f, to)),
            (DataType::LargeList(f), Some(to)) => DataType::LargeList(part(f, to)),
            (DataType::FixedSizeList(f, n), Some(to)) => DataType::FixedSizeList(part(f, to), *n),
            _ => from.clone(),
        },
        _ => from.clone(),
    }
}

/// `c` as type `to`, each leaf read as the module says, or the refusal of the first value that won't go (`casts::into`):
/// NULL in its place when `lenient`, as a TRY_CAST gives.
pub fn cast_as(c: &ArrayRef, to: &DataType, lenient: bool) -> Result<ArrayRef> {
    let from = c.data_type();
    let ready = match to {
        t if is_text(from) && is_list(t) => return cast_as(&lists(c, lenient)?, to, lenient),
        t if is_text(from) && is_bytes(t) => bytes(c, lenient)?,
        t if is_text(from) && own(t).is_some() => return own(t).map_or_else(|| Ok(c.clone()), |t| crate::column_sql::into(t, c, lenient).map_err(crate::codes::for_datafusion)),
        t if is_text(from) && spelling(t).is_some() => spelling(t).map_or_else(|| Ok(c.clone()), |s| s.texts(c, lenient))?,
        t if is_text(from) && (t.is_integer() || t.is_decimal()) => crate::radix::texts(c, t.is_decimal()),
        t if pondra_base::date_trunc::is_day_of(from, t) => return into(c, t), // (each is one: a TRY_CAST's too)
        t if lenient && crate::narrowed::misses(from, t) => return crate::narrowed::told(c, t), // (else `into` below does it)
        t if is_text(t) && crate::casts::own_text(from) => crate::casts::texts(c)?,
        _ => parts(c, to, lenient)?,
    };
    match lenient {
        false => into(&ready, to),
        true => Ok(cast_with_options(&if to.is_integer() { crate::casts::whole(&ready)? } else { ready }, to, &CastOptions { safe: true, ..Default::default() })?),
    }
}

/// `c` with its STRUCTs' fields where `to` has them (`placed`), and each leaf inside it that Arrow's cast to `to` would misread
/// as `to` has it (`towards`): `c` itself where there is nothing to do.
fn parts(c: &ArrayRef, to: &DataType, lenient: bool) -> Result<ArrayRef> {
    if misread(c.data_type(), to) || !to.is_nested() || c.data_type() == to {
        return Ok(c.clone());
    }
    let placed = placed(c.data_type(), to).ok_or_else(|| unplaced(c.data_type(), to))?;
    let c = place(c, &placed)?;
    match towards(&placed, to) {
        t if t == placed => Ok(c),
        t => pondra_base::nested::rebuilt(&c, &t, &|c, t| cast_as(c, t, lenient)),
    }
}

/// Text meant as lists, each read as a list's text (`casts::list_literal`): Postgres's `{1,2}`, or pgvector's and
/// DuckDB's `[1,2,3]`, a VECTOR's text form. A list of text, which `cast_as` casts to the column's (refusing a list of
/// another length for a VECTOR's, in pgvector's words). Arrow's cast made a list of one value of the whole text.
fn lists(c: &ArrayRef, lenient: bool) -> Result<ArrayRef> {
    let mut out = ListBuilder::new(StringBuilder::new());
    for s in cast(c, &DataType::Utf8)?.as_string::<i32>() {
        match s.map(crate::casts::list_literal) {
            Some(Ok(items)) => {
                out.values().extend(items);
                out.append(true);
            }
            Some(Err(e)) if !lenient => return Err(external(crate::codes::words(&e), crate::codes::of(&e))),
            _ => out.append_null(),
        }
    }
    Ok(Arc::new(out.finish()))
}

/// Text meant as a bytea's, read as Postgres reads it (`pg_bytea::parse`: the hex form `\x00ff` is the two bytes 00 ff, as
/// `'\x00ff'::bytea` is, and the escape form's `\\` and `\ooo` one byte each), refused as Postgres refuses it (22P02, an odd
/// hex digit 22023). Arrow's cast took the text's own bytes: the six of `\x00ff`.
fn bytes(c: &ArrayRef, lenient: bool) -> Result<ArrayRef> {
    let texts = cast(c, &DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    let (first, last) = (texts.value_offsets()[0] as usize, texts.value_offsets()[texts.len()] as usize); // (a batch may be a part of a longer one)
    if !texts.values()[first..last].contains(&b'\\') {
        return Ok(Arc::new(BinaryArray::from(texts.clone()))); // (with no escape a text is its own bytes)
    }
    let read = |s: Option<&str>| match s.map(crate::pg_bytea::parse) {
        Some(Err(e)) if !lenient => Err(external(e.message, e.code)),
        s => Ok(s.and_then(Result::ok)),
    };
    let read = texts.iter().map(read).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(BinaryArray::from_iter(read)))
}

/// How texts are read as a type whose texts Arrow's cast reads otherwise: Arrow read `'5'` as an INTERVAL of 5 months and
/// refused `'1 day 02:00:00'`, the text Pondra writes, and read `'040506'` as a TIME of 40,506 nanoseconds. A date's and a
/// timestamp's: `stamp_text`.
struct Spelling {
    of: fn(&DataType) -> bool,
    /// Its function in a cast, and in a TRY_CAST.
    names: [&'static str; 2],
    /// A text as the one Arrow's cast reads as the value Postgres reads there, or Postgres's refusal.
    canonical: fn(&str) -> Result<Cow<'_, str>, String>,
    /// Its texts as its values, which its function then gives in place of a text that Arrow's cast would read once more.
    values: Option<Values>,
    /// A refusal's SQLSTATE.
    code: fn(&str) -> &'static str,
}

/// How each text of a type is read as its value.
enum Values {
    Days(fn(&str) -> Result<i32, String>),
    /// Microseconds of a day.
    Clocks(fn(&str) -> Result<i64, String>),
    /// Microseconds since 1970, in no zone.
    Moments(fn(&str) -> Result<i64, String>),
    Spans(fn(&str) -> Result<IntervalMonthDayNano, String>),
}

// (the first that takes a type is its: the types Pondra's own columns have come with their values, before Arrow's others)
const SPELLINGS: &[Spelling] = &[
    Spelling { of: |t| matches!(t, DataType::Interval(IntervalUnit::MonthDayNano)), names: ["pondra_interval_text", "pondra_try_interval_text"], canonical: |s| crate::interval_text::canonical(s).map(Cow::Owned), values: Some(Values::Spans(crate::interval_text::parse)), code: crate::interval_text::code },
    Spelling { of: |t| matches!(t, DataType::Time64(TimeUnit::Microsecond)), names: ["pondra_time_text", "pondra_try_time_text"], canonical: |s| crate::time_text::canonical(s).map(Cow::Owned), values: Some(Values::Clocks(crate::time_text::micros)), code: stamp_text::code },
    Spelling { of: |t| matches!(t, DataType::Date32 | DataType::Date64), names: ["pondra_date_text", "pondra_try_date_text"], canonical: stamp_text::date, values: Some(Values::Days(stamp_text::days)), code: stamp_text::code },
    Spelling { of: |t| matches!(t, DataType::Timestamp(TimeUnit::Microsecond, None)), names: ["pondra_local_text", "pondra_try_local_text"], canonical: stamp_text::local, values: Some(Values::Moments(stamp_text::micros)), code: stamp_text::code },
    Spelling { of: |t| matches!(t, DataType::Timestamp(_, Some(_))), names: ["pondra_zoned_text", "pondra_try_zoned_text"], canonical: stamp_text::zoned, values: None, code: stamp_text::code },
    Spelling { of: |t| matches!(t, DataType::Interval(_)), names: ["pondra_interval_words", "pondra_try_interval_words"], canonical: |s| crate::interval_text::canonical(s).map(Cow::Owned), values: None, code: crate::interval_text::code },
    Spelling { of: |t| matches!(t, DataType::Time32(_) | DataType::Time64(_)), names: ["pondra_time_words", "pondra_try_time_words"], canonical: |s| crate::time_text::canonical(s).map(Cow::Owned), values: None, code: stamp_text::code },
    Spelling { of: |t| matches!(t, DataType::Timestamp(_, None)), names: ["pondra_local_words", "pondra_try_local_words"], canonical: stamp_text::local, values: None, code: stamp_text::code },
];

fn spelling(t: &DataType) -> Option<&'static Spelling> { SPELLINGS.iter().find(|s| (s.of)(t)) }

impl Spelling {
    /// Each text of `c` as `canonical` writes it (`c` itself where every one is written so), or as its value (`values`); a text it
    /// refuses is an error, or NULL when `lenient`.
    fn texts(&self, c: &ArrayRef, lenient: bool) -> Result<ArrayRef> {
        match c.data_type() {
            DataType::Utf8 => self.read(c, c.as_string::<i32>().iter(), lenient),
            DataType::LargeUtf8 => self.read(c, c.as_string::<i64>().iter(), lenient),
            DataType::Utf8View => self.read(c, c.as_string_view().iter(), lenient),
            t => plan_err!("{} reads a text, and is given a {t}", self.names[usize::from(lenient)]),
        }
    }

    fn read<'a>(&self, c: &ArrayRef, texts: impl Iterator<Item = Option<&'a str>> + Clone, lenient: bool) -> Result<ArrayRef> {
        match self.values {
            Some(Values::Days(read)) => return self.valued::<Date32Type>(c.len(), texts, read, lenient),
            Some(Values::Clocks(read)) => return self.valued::<Time64MicrosecondType>(c.len(), texts, read, lenient),
            Some(Values::Moments(read)) => return self.valued::<TimestampMicrosecondType>(c.len(), texts, read, lenient),
            Some(Values::Spans(read)) => return self.valued::<IntervalMonthDayNanoType>(c.len(), texts, read, lenient),
            None => {}
        }
        if texts.clone().flatten().all(|s| self.is_canonical(s)) {
            return Ok(c.clone());
        }
        Ok(cast(&texts.map(|s| self.one(s.map(self.canonical), lenient)).collect::<Result<StringArray>>()?, c.data_type())?)
    }

    fn valued<'a, T: ArrowPrimitiveType>(&self, rows: usize, texts: impl Iterator<Item = Option<&'a str>>, read: fn(&str) -> Result<T::Native, String>, lenient: bool) -> Result<ArrayRef> {
        let (mut values, mut nulls) = (Vec::with_capacity(rows), NullBufferBuilder::new(rows));
        for text in texts {
            let value = self.one(text.map(read), lenient)?;
            values.push(value.unwrap_or_default());
            nulls.append(value.is_some());
        }
        Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls.finish())))
    }

    /// One text as it was read: its refusal an error, or NULL when `lenient`.
    #[inline]
    fn one<T>(&self, read: Option<Result<T, String>>, lenient: bool) -> Result<Option<T>> {
        match read {
            Some(Err(why)) if !lenient => Err(external(why.clone(), (self.code)(&why))),
            read => Ok(read.and_then(std::result::Result::ok)),
        }
    }

    fn is_canonical(&self, s: &str) -> bool { (self.canonical)(s).is_ok_and(|t| t == s) }
}

/// The spelling of the type `e` casts to, and whether it is a TRY_CAST.
fn spelled_as(e: &Expr) -> Option<(usize, bool)> {
    let (field, lenient) = match e {
        Expr::Cast(c) => (&c.field, false),
        Expr::TryCast(c) => (&c.field, true),
        _ => return None,
    };
    SPELLINGS.iter().position(|s| (s.of)(field.data_type())).map(|at| (at, lenient))
}

/// Whether `e` casts to one of `SPELLINGS`' types: what `spelled` may change.
pub(crate) fn to_spelled(e: &Expr) -> bool { spelled_as(e).is_some() }

/// A cast of a text to one of `SPELLINGS`' types as a cast of the text (or of the value) its function gives, read as Postgres reads it (`'5'`
/// is 5 seconds, `'040506'` is 04:05:06, `'5 Jan 2024'` a day). A cast coercion adds (`ts + '1 day'`) is one too. A literal
/// is read here, and stays one that the optimizer folds and prunes by; one that is no such value is its function's to refuse.
pub(crate) fn spelled(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Some((at, lenient)) = spelled_as(&e) else { return Ok(Transformed::no(e)) };
    let (Expr::Cast(Cast { expr: value, .. }) | Expr::TryCast(TryCast { expr: value, .. })) = &e else { return Ok(Transformed::no(e)) };
    let how = &SPELLINGS[at];
    let read = matches!(value.as_ref(), Expr::ScalarFunction(f) if how.names.contains(&f.func.name()));
    if read || !value.get_type(schema).is_ok_and(|t| is_text(&t)) {
        return Ok(Transformed::no(e));
    }
    let own = if let Expr::Literal(v, _) = value.as_ref() { v.try_as_str().flatten() } else { None };
    let ready = match own.and_then(|s| (how.canonical)(s).ok()).filter(|t| how.is_canonical(t)) { // (a year past 9999 is written as only Arrow reads it)
        Some(t) if own == Some(&*t) => None,
        Some(t) => Some(Expr::Literal(ScalarValue::Utf8(Some(t.into_owned())), None)),
        None => Some(LEAVES[1 + at][usize::from(lenient)].call(vec![value.as_ref().clone()])),
    };
    let Some(ready) = ready else { return Ok(Transformed::no(e)) };
    Ok(Transformed::yes(match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(Box::new(ready), c.field)),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(Box::new(ready), c.field)),
        e => e,
    }))
}

/// `pondra_leaves(x, NULL::t)`, and `pondra_try_leaves(x, NULL::t)` under a TRY_CAST: `parts` of x on its way to t, or the
/// list that a text is (`read` puts it under the cast to t); then each of `SPELLINGS`' two, as `pondra_interval_text(x)`:
/// x's texts as Arrow's cast is to read them, or as their values (`spelled` puts it under the cast).
static LEAVES: LazyLock<Vec<[Arc<ScalarUDF>; 2]>> = LazyLock::new(|| {
    let made = |name, lenient| {
        let body = move |a: &[ArrayRef], _| {
            let to = a[1].data_type();
            if misread(a[0].data_type(), to) { cast_as(&a[0], to, lenient) } else { parts(&a[0], to, lenient) }
        };
        Arc::new(function(name, Signature::any(2, Volatility::Immutable), |t| towards(&placed(&t[0], &t[1]).unwrap_or_else(|| t[0].clone()), &t[1]), body))
    };
    let texts = |s: &'static Spelling| {
        let gives: fn(&[DataType]) -> DataType = match s.values {
            Some(Values::Days(_)) => |_| DataType::Date32,
            Some(Values::Clocks(_)) => |_| DataType::Time64(TimeUnit::Microsecond),
            Some(Values::Moments(_)) => |_| DataType::Timestamp(TimeUnit::Microsecond, None),
            Some(Values::Spans(_)) => |_| DataType::Interval(IntervalUnit::MonthDayNano),
            None => |t| t[0].clone(),
        };
        [false, true].map(|lenient| Arc::new(function(s.names[usize::from(lenient)], Signature::any(1, Volatility::Immutable), gives, move |a: &[ArrayRef], _| s.texts(&a[0], lenient))))
    };
    std::iter::once([made("pondra_leaves", false), made("pondra_try_leaves", true)]).chain(SPELLINGS.iter().map(texts)).collect()
});

pub fn register(ctx: &SessionContext) {
    for f in LEAVES.iter().flatten() {
        ctx.register_udf(f.as_ref().clone());
    }
}

/// Whether `e` casts to a list, a struct or a map: what `read` may change.
pub(crate) fn to_nested(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if field.data_type().is_nested())
}

/// A cast to a list, a struct or a map that Arrow would misread a leaf of, or pair a STRUCT's fields wrongly in, as a cast of its
/// `pondra_leaves`.
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, to, lenient) = match &e {
        Expr::Cast(c) if to_nested(&e) => (c.expr.as_ref(), c.field.data_type(), false),
        Expr::TryCast(c) if to_nested(&e) => (c.expr.as_ref(), c.field.data_type(), true),
        _ => return Ok(Transformed::no(e)),
    };
    let Ok(from) = value.get_type(schema) else { return Ok(Transformed::no(e)) };
    if towards(&placed(&from, to).ok_or_else(|| unplaced(&from, to))?, to) == from {
        return Ok(Transformed::no(e));
    }
    let to = Expr::Literal(ScalarValue::try_from(to)?, None);
    let ready = |v: Expr| Box::new(LEAVES[0][usize::from(lenient)].call(vec![v, to]));
    Ok(Transformed::yes(match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(ready(*c.expr), c.field)),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(ready(*c.expr), c.field)),
        e => e,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Float64Array, Int32Array, Int64Array, ListArray};
    use datafusion::arrow::datatypes::{Field, IntervalMonthDayNanoType, IntervalUnit, TimeUnit};

    const INTERVAL: DataType = DataType::Interval(IntervalUnit::MonthDayNano);

    fn texts(xs: &[Option<&str>]) -> ArrayRef { Arc::new(StringArray::from(xs.to_vec())) }

    fn list(t: DataType) -> DataType { DataType::new_list(t, true) }

    fn code(e: datafusion::common::DataFusionError) -> &'static str { crate::codes::of(&anyhow::Error::from(e)) }

    #[test]
    fn a_text_is_the_list_it_writes_and_each_item_is_read_as_a_value_alone_is() {
        let of = |xs: &[Option<&str>], t: DataType, lenient| cast_as(&texts(xs), &list(t), lenient);
        let read = of(&[Some("[a, 'b,c', '']"), Some("{a,\"b,c\",NULL}"), Some("[]"), None], DataType::Utf8, false).unwrap();
        let read = read.as_list::<i32>();
        assert_eq!(read.value(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("a"), Some("b,c"), Some("")]);
        assert_eq!(read.value(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("a"), Some("b,c"), None]);
        assert_eq!((read.value(2).len(), read.is_null(3)), (0, true));
        let spans = of(&[Some("[5, 1 day 02:00:00]")], INTERVAL, false).unwrap();
        let spans = spans.as_list::<i32>().value(0);
        let spans = spans.as_primitive::<IntervalMonthDayNanoType>();
        assert_eq!((spans.value(0).months, spans.value(0).nanoseconds, spans.value(1).days), (0, 5_000_000_000, 1));
        assert_eq!(code(of(&[Some("no list")], DataType::Int32, false).unwrap_err()), "22P02");
        let tried = of(&[Some("no list"), Some("[1, x]")], DataType::Int32, true).unwrap();
        let tried = tried.as_list::<i32>();
        assert!(tried.is_null(0));
        assert_eq!(tried.value(1).as_primitive::<datafusion::arrow::datatypes::Int32Type>().iter().collect::<Vec<_>>(), [Some(1), None], "an item that is none is NULL, as DuckDB's TRY_CAST gives");
    }

    /// A date's function gives the days themselves, from each type of text, and a DATE64's cast takes them on.
    #[test]
    fn a_dates_texts_are_its_days() {
        let of = |c: ArrayRef, lenient| LEAVES[3][usize::from(lenient)].inner().return_type(&[c.data_type().clone()]).and_then(|t| SPELLINGS[2].texts(&c, lenient).map(|a| (t, a)));
        for t in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let (says, read) = of(cast(&texts(&[Some("1/5/2024"), None, Some("2024-01-05 23:00:00-08")]), &t).unwrap(), false).unwrap();
            assert_eq!((says, read.as_ref()), (DataType::Date32, &Date32Array::from(vec![Some(19_727), None, Some(19_727)]) as &dyn Array), "{t}");
        }
        assert_eq!(code(of(texts(&[Some("soon")]), false).unwrap_err()), "22007");
        assert_eq!(of(texts(&[Some("soon"), Some("2024-01-05")]), true).unwrap().1.as_ref(), &Date32Array::from(vec![None, Some(19_727)]) as &dyn Array, "a TRY_CAST's");
        let wide = cast_as(&texts(&[Some("Jan 5 2024")]), &DataType::Date64, false).unwrap();
        assert_eq!(wide.as_primitive::<datafusion::arrow::datatypes::Date64Type>().value(0), 19_727 * 86_400_000);
    }

    /// The values that a type's function reads from its texts are those Arrow's cast reads from the texts that are canonical.
    #[test]
    fn a_texts_value_is_its_canonical_texts() {
        let given = [
            "2024-01-05", "2024-01-05 10:30:15", "2024-01-05T10:30:15.5", "2024-01-05 10:30:15.123456789", "1969-12-31 23:59:59.999999999", "2024-01-05 10:30:15Z",
            "2024-01-05 10:30:15.25+02", "2024-01-05 10:30:15-08:30", "Jan 5 2024 4:05 pm", "0044-03-15 BC", "2024-02-30", "2024-1-5", "2024-01-05 24:00:00", "2024-01-05 10:60:00",
            "2024-01-05  10:30:15", "2024-01-05 10:30", "2024-01-05 10:30:15.", "2024-01-05 10:30:15.1234567890", "0000-01-01", "9999-12-31 23:59:59.999999", "epoch", "soon", "",
            "04:05:06", "04:05:06.789", "23:59:59.9999999", "24:00:00", "4:5:6", "040506", "04:05 PM", "04:05:06+02", "5", "1 day 02:00:00", "P1Y2M", "-1.5 hours", "1 mon ago", "é",
        ];
        let c = texts(&given.map(Some));
        for how in SPELLINGS.iter().filter(|s| s.values.is_some()) {
            let read = how.texts(&c, true).unwrap();
            let words = given.map(|t| (how.canonical)(t).ok().map(|t| t.into_owned()));
            assert_eq!(&read, &cast(&(Arc::new(StringArray::from(words.to_vec())) as ArrayRef), read.data_type()).unwrap(), "{}", how.names[0]);
            assert!(read.null_count() > 5 && read.null_count() < given.len() - 5, "{}", how.names[0]);
            for (i, t) in given.iter().enumerate().filter(|(i, _)| read.is_null(*i)) {
                let why = (how.canonical)(t).unwrap_err();
                assert_eq!(how.texts(&c.slice(i, 1), false).unwrap_err().to_string(), external(why.clone(), (how.code)(&why)).to_string(), "{t}");
            }
        }
    }

    /// The field `left_out` names is one the cast leaves out: by name, by position where no name is in both, and inside a list or a map.
    #[test]
    fn a_field_a_cast_would_leave_out_is_named() {
        let of = |names: &[&str]| DataType::Struct(names.iter().map(|n| Field::new(*n, DataType::Int32, true)).collect::<Vec<_>>().into());
        let list = |t: DataType| DataType::List(Arc::new(Field::new("item", t, true)));
        assert_eq!(left_out(&of(&["a", "b"]), &of(&["b", "a"])), None);
        assert_eq!(left_out(&of(&["x", "a"]), &of(&["a"])), Some("x"));
        assert_eq!(left_out(&of(&["x", "y"]), &of(&["a", "b"])), None, "by position: both have a place");
        assert_eq!(left_out(&of(&["x", "y"]), &of(&["a"])), Some("x"), "no name in both, nor as many: none has a place");
        assert_eq!(left_out(&of(&["b", "c"]), &of(&["a", "b"])), Some("c"), "b is b, and c isn't a");
        assert_eq!(left_out(&of(&["b"]), &of(&["a", "b"])), None);
        assert_eq!(left_out(&of(&["B", "A"]), &of(&["a", "b"])), None, "the letters tell");
        assert_eq!(left_out(&list(of(&["a", "b"])), &list(of(&["a"]))), Some("b"));
        assert_eq!(left_out(&DataType::Utf8, &of(&["a"])), None, "a text is read as the struct it writes");
    }

    /// A struct's fields go where the cast takes them, and a field the target doesn't have, or that reads right, is left.
    #[test]
    fn a_leaf_is_read_at_any_depth() {
        let from = Fields::from(vec![Field::new("n", DataType::Float64, true), Field::new("i", DataType::Utf8, true), Field::new("s", DataType::Utf8, true)]);
        let row: ArrayRef = Arc::new(StructArray::new(from, vec![Arc::new(Float64Array::from(vec![2.5, 3.5])), texts(&[Some("5"), None]), texts(&[Some("x"), Some("y")])], None));
        let to = |names: [&str; 3]| DataType::Struct(Fields::from(vec![Field::new(names[0], INTERVAL, true), Field::new(names[1], DataType::Int32, true), Field::new(names[2], DataType::Utf8, true)]));
        let read = cast_as(&row, &to(["i", "n", "s"]), false).unwrap();
        let read = read.as_struct();
        assert_eq!(read.column(0).as_primitive::<IntervalMonthDayNanoType>().value(0).nanoseconds, 5_000_000_000, "by name");
        assert_eq!(read.column(1).as_ref(), &Int32Array::from(vec![2, 4]) as &dyn Array, "a float rounds half to even, as a cast of it alone does");
        assert_eq!(towards(&list(DataType::Float64), &list(DataType::Int64)), list(DataType::Int64));
        assert_eq!(towards(&list(DataType::Int32), &list(DataType::Int64)), list(DataType::Int32), "Arrow reads it right");
        let deep: ArrayRef = Arc::new(ListArray::from_iter_primitive::<datafusion::arrow::datatypes::Float64Type, _, _>([Some([Some(0.5), Some(1.5), None]), None]));
        let whole = cast_as(&deep, &list(DataType::Int64), false).unwrap();
        assert_eq!(whole.as_list::<i32>().value(0).as_ref(), &Int64Array::from(vec![Some(0), Some(2), None]) as &dyn Array);
        assert!(whole.is_null(1));
    }

    /// A STRUCT's fields go by their names, whatever their order and at any depth; one it lacks is NULL; by position only where no
    /// name is in both and they are as many; else there is no cast.
    #[test]
    fn a_structs_fields_go_where_their_names_are() {
        let of = |names: &[&str], nulls: Option<Vec<bool>>| -> ArrayRef {
            let fields = names.iter().map(|n| Field::new(*n, DataType::Float64, true)).collect::<Fields>();
            let columns = (0..names.len()).map(|i| Arc::new(Float64Array::from(vec![i as f64 + 0.5, i as f64 + 10.0])) as ArrayRef).collect();
            Arc::new(StructArray::try_new_with_length(fields, columns, nulls.map(Into::into), 2).unwrap())
        };
        let to = |names: &[&str]| DataType::Struct(names.iter().map(|n| Field::new(*n, DataType::Int64, true)).collect::<Fields>());
        let read = |c: &ArrayRef, names: &[&str]| -> Vec<Vec<Option<i64>>> {
            let cast = cast_as(c, &to(names), false).unwrap();
            assert_eq!(cast.data_type(), &to(names));
            cast.as_struct().columns().iter().map(|c| c.as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect()).collect()
        };
        assert_eq!(read(&of(&["b"], None), &["a", "b"]), [vec![None, None], vec![Some(0), Some(10)]], "one it lacks");
        assert_eq!(read(&of(&["b", "c"], None), &["a", "b"]), [vec![None, None], vec![Some(0), Some(10)]], "b is b, whatever is beside it");
        assert_eq!(read(&of(&["b", "a"], None), &["a", "b"]), [vec![Some(2), Some(11)], vec![Some(0), Some(10)]]);
        assert_eq!(read(&of(&["B", "a"], None), &["a", "b"]), [vec![Some(2), Some(11)], vec![Some(0), Some(10)]], "the letters tell");
        assert_eq!(read(&of(&["a", "A"], None), &["A", "a"]), [vec![Some(2), Some(11)], vec![Some(0), Some(10)]], "unless both are there");
        assert_eq!(read(&of(&["a"], None), &["A", "a"]), [vec![None, None], vec![Some(0), Some(10)]], "a value goes to one field");
        assert_eq!(read(&of(&["c0", "c1"], None), &["a", "b"]), [vec![Some(0), Some(10)], vec![Some(2), Some(11)]], "a ROW's");
        assert_eq!(read(&of(&["c0", "c1"], None), &["c1", "c2"]), [vec![Some(0), Some(10)], vec![Some(2), Some(11)]], "a ROW's into fields of such names");
        assert_eq!(read(&of(&["c0", "c1"], None), &["c1", "c0"]), [vec![Some(2), Some(11)], vec![Some(0), Some(10)]], "each of them named");
        assert_eq!(read(&of(&["c0"], None), &["c0", "c1"]), [vec![Some(0), Some(10)], vec![None, None]]);
        assert_eq!(read(&of(&["a", "a"], None), &["a", "a"]), [vec![Some(0), Some(10)], vec![Some(2), Some(11)]], "two of one name");
        assert_eq!(read(&of(&[], None), &["a", "b"]), [vec![None, None], vec![None, None]]);
        let whole = cast_as(&of(&["b"], Some(vec![true, false])), &to(&["a", "b"]), false).unwrap();
        assert_eq!((whole.is_null(0), whole.is_null(1)), (false, true), "its own NULLs stay");
        for names in [&["x"][..], &["x", "y", "z"]] {
            assert_eq!(code(cast_as(&of(names, None), &to(&["a", "b"]), false).unwrap_err()), "42846");
        }

        let lists = |c: ArrayRef| -> ArrayRef { Arc::new(ListArray::new(Arc::new(Field::new("item", c.data_type().clone(), true)), datafusion::arrow::buffer::OffsetBuffer::from_lengths([2]), c, None)) };
        let deep = cast_as(&lists(of(&["b"], None)), &list(to(&["a", "b"])), false).unwrap();
        assert_eq!(deep.data_type(), &list(to(&["a", "b"])));
        let items = deep.as_list::<i32>().value(0);
        assert_eq!((items.as_struct().column(0).null_count(), items.as_struct().column(1).as_ref()), (2, &Int64Array::from(vec![0, 10]) as &dyn Array), "in a list");
    }

    #[test]
    fn a_bytea_a_timestamp_and_a_wrong_text_in_a_list() {
        let items: ArrayRef = cast_as(&texts(&[Some(r#"{"\\x00ff",abc}"#)]), &list(DataType::Utf8), false).unwrap();
        let bytes = cast_as(&items, &list(DataType::Binary), false).unwrap();
        let bytes = bytes.as_list::<i32>().value(0);
        assert_eq!((bytes.as_binary::<i32>().value(0), bytes.as_binary::<i32>().value(1)), (&[0u8, 255][..], &b"abc"[..]));
        let at = cast_as(&texts(&[Some("[2024-01-02 03:04+02]")]), &list(DataType::Timestamp(TimeUnit::Microsecond, None)), false).unwrap();
        assert_eq!(at.as_list::<i32>().value(0).as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().value(0), 1_704_164_640_000_000, "the clock it writes");
        assert_eq!(code(cast_as(&texts(&[Some("[soon]")]), &list(INTERVAL), false).unwrap_err()), "22007");
    }
}
