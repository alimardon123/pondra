//! How a column of a held type keeps its values and refuses the ones it can't, at every door that writes rows: a uuid one
//! way, lower case with hyphens; a json value as written, once it parses; a jsonb value as jsonb writes it (keys sorted and
//! once), so `=`, `GROUP BY` and `DISTINCT` compare as Postgres does; a `varchar(n)` value at most `n` characters, one longer
//! only by trailing spaces cut to `n`, as Postgres stores it (so the length the Postgres port sends, `pg::field_type`, holds
//! for every value). A TIMESTAMP(p), TIMESTAMPTZ(p) or TIME(p) value is rounded to its p digits as it is written, as Postgres
//! rounds it (`rounded`). An enum column takes only its labels, and each refusal carries Postgres's SQLSTATE (22P02, 22001, 54001).
use crate::pg_casts::{quoted, uuid_of, uuid_spelled};
use crate::pg_json::json_refusal;
use crate::rules::{Column, Table};
use crate::text::is_uuid;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use std::borrow::Cow;

/// The most characters a `varchar(n)` column's values have (`type_names::length`, which the catalog reads too).
pub use pondra_base::type_names::length;

/// A type a column keeps as text and checks (`Column::held`): a column type's (`column_types`: `uuid`, `json`, `jsonb`),
/// `varchar(n)`, or a moment's places (`timestamp(3)`, `timestamptz(2)`, `time(2)`: `type_names::places`, whose values are
/// rounded, not checked).
pub fn held(t: &str) -> bool { crate::column_types::named(t).is_some() || length(t).is_some() || crate::type_names::places(t).is_some() }

/// `v` is longer than `n` characters, but for trailing spaces (Postgres takes those, and cuts them: `cut`).
fn too_long(v: &str, n: usize) -> bool {
    v.len() > n && v.trim_end_matches(' ').chars().count() > n
}

/// `v` as a `varchar(n)` column keeps it: its first `n` characters, where it is longer only by trailing spaces, as
/// Postgres cuts them; None where it is kept as it is (it fits, or `check` refuses it).
pub fn cut(v: &str, n: usize) -> Option<&str> {
    if v.len() <= n {
        return None; // (no more bytes than `n`: no more characters)
    }
    let end = v.char_indices().nth(n).map(|(at, _)| at)?;
    v[end..].bytes().all(|b| b == b' ').then(|| &v[..end])
}

/// A text column's values, each `cut` to `n` characters; None when none is longer (nearly always: a pass over their lengths).
pub fn cut_all(c: &ArrayRef, n: usize) -> Result<Option<ArrayRef>> {
    let longer = |values: &mut dyn Iterator<Item = Option<&str>>| values.flatten().any(|v| cut(v, n).is_some());
    let some = match c.data_type() {
        // (read in place: no copy of a column whose values all fit)
        DataType::Utf8 => longer(&mut c.as_string::<i32>().iter()),
        DataType::LargeUtf8 => longer(&mut c.as_string::<i64>().iter()),
        DataType::Utf8View => longer(&mut c.as_string_view().iter()),
        _ => c.null_count() < c.len(),
    };
    if !some {
        return Ok(None);
    }
    let text = datafusion::arrow::compute::cast(c, &DataType::Utf8)?;
    let text = text.as_string::<i32>();
    if !text.iter().flatten().any(|v| cut(v, n).is_some()) {
        return Ok(None);
    }
    let kept: datafusion::arrow::array::StringArray = text.iter().map(|v| v.map(|v| cut(v, n).unwrap_or(v))).collect();
    Ok(Some(datafusion::arrow::compute::cast(&kept, c.data_type())?))
}

/// The name a column's values are under in `rows`: SQL's, or the stored one.
fn in_rows(c: &Column, sql_names: bool) -> &str {
    if sql_names { &c.name } else { &c.stored }
}

/// `rows`' uuid columns (`Column::held`), under SQL's names when `sql_names` (else the stored ones), written the one way
/// from any spelling Postgres takes, as Postgres's `COPY` reads them; what isn't a uuid is refused (22P02). A column
/// already written so is left as it is (nearly always: a pass over its values). `as_held` writes them so at every door:
/// this is for the one that says which line was wrong.
pub fn spelled(t: &Table, rows: RecordBatch, sql_names: bool) -> Result<RecordBatch> {
    let mut cols = rows.columns().to_vec();
    for column in uuids(t) {
        let Some(i) = rows.schema().index_of(in_rows(column, sql_names)).ok() else { continue };
        if let Some(one_way) = uuids_as(&cols[i], &|v| uuid_of(v).map(Cow::Owned))? {
            cols[i] = one_way;
        }
    }
    Ok(RecordBatch::try_new(rows.schema(), cols)?)
}

/// `t`'s uuid columns.
fn uuids(t: &Table) -> impl Iterator<Item = &Column> { t.columns.iter().filter(|c| c.held.as_deref() == Some("uuid")) }

/// A column of uuids' texts, each not written the one way as `one_way` has it; None when all are (`is_uuid`).
fn uuids_as(c: &ArrayRef, one_way: &dyn Fn(&str) -> Result<Cow<'_, str>>) -> Result<Option<ArrayRef>> {
    let same = |values: &mut dyn Iterator<Item = Option<&str>>| values.flatten().all(is_uuid);
    let same = match c.data_type() {
        DataType::Utf8 => same(&mut c.as_string::<i32>().iter()),
        DataType::LargeUtf8 => same(&mut c.as_string::<i64>().iter()),
        DataType::Utf8View => same(&mut c.as_string_view().iter()),
        _ => true, // (`check` reads any other as text)
    };
    if same {
        return Ok(None);
    }
    let text = datafusion::arrow::compute::cast(c, &DataType::Utf8)?;
    let read = text.as_string::<i32>().iter().map(|v| v.map(|v| if is_uuid(v) { Ok(Cow::Borrowed(v)) } else { one_way(v) }).transpose());
    let read = read.collect::<Result<datafusion::arrow::array::StringArray>>()?;
    Ok(Some(datafusion::arrow::compute::cast(&read, c.data_type())?))
}

/// `rows` with each uuid column's values written the one way, from any spelling Postgres takes (what is none is left for
/// `check` to refuse), and each jsonb column's (`Column::held`) as jsonb writes them (`jsonb_text`: keys
/// sorted and once, Postgres's spacing), so `=`, `GROUP BY` and `DISTINCT` compare values as Postgres's do; a json column
/// keeps its text as written; a `varchar(n)` value longer only by trailing spaces cut to `n` characters (`cut`). What isn't
/// JSON is refused as `check` refuses it (22P02). A column already written so is left as it is. `sql_names`: whether
/// `rows` are under SQL's names or stored ones, as for `check`. A key's jsonb (the primary key, a UNIQUE, a FOREIGN KEY's
/// columns) is kept in one spelling too, its numbers' last zeros cut (`jsonb_order::same`), so the texts keys are matched
/// by (the log's, files' and locks') agree with `=`: `{"a": 1.0}` is kept as `{"a": 1}`.
pub fn as_held(t: &Table, rows: RecordBatch, sql_names: bool) -> Result<RecordBatch> {
    if !t.columns.iter().any(|c| c.held.as_deref().is_some_and(|h| matches!(h, "uuid" | "jsonb") || length(h).is_some() || crate::type_names::rounded_to(h).is_some())) {
        return Ok(rows);
    }
    let rows = rounded(t, rows, sql_names)?;
    let mut cols = rows.columns().to_vec();
    let mut changed = false;
    for (column, n) in t.columns.iter().filter_map(|c| Some((c, c.held.as_deref().and_then(length)?))) {
        let Some(i) = rows.schema().index_of(in_rows(column, sql_names)).ok() else { continue };
        if let Some(kept) = cut_all(&cols[i], n)? {
            cols[i] = kept;
            changed = true;
        }
    }
    for column in uuids(t) {
        let Some(i) = rows.schema().index_of(in_rows(column, sql_names)).ok() else { continue };
        if let Some(kept) = uuids_as(&cols[i], &|v| Ok(uuid_spelled(v).map_or(Cow::Borrowed(v), Cow::Owned)))? {
            cols[i] = kept;
            changed = true;
        }
    }
    for column in t.columns.iter().filter(|c| c.held.as_deref() == Some("jsonb")) {
        let name = in_rows(column, sql_names);
        let Some(i) = rows.schema().index_of(name).ok() else { continue };
        let c = cols[i].clone();
        if c.null_count() == c.len() {
            continue;
        }
        let keyed = t.key.contains(&column.name) || t.unique.iter().any(|(_, columns)| columns.contains(&column.name)) || t.links.iter().any(|l| l.columns.contains(&column.name));
        let text = datafusion::arrow::compute::cast(&c, &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let (mut same, mut refused) = (true, None);
        let written = crate::pg_json_make::per_row(text.len(), |r, out| {
            if text.is_null(r) {
                return Ok(false);
            }
            let v = text.value(r);
            if let Err(e) = crate::pg_json_make::jsonb_into(out, v) {
                refused = Some(jsonb_refused(name, v, e));
                return Err(datafusion::error::DataFusionError::Internal("a refused jsonb value".into())); // (stops the batch: `refused` says why)
            }
            if keyed && out.contains('.') {
                let one = crate::jsonb_order::same(out.as_str())?.into_owned();
                *out = one;
            }
            same &= out.as_str() == v;
            Ok(true)
        });
        if let Some(e) = refused {
            return Err(e);
        }
        if same {
            continue;
        }
        cols[i] = datafusion::arrow::compute::cast(&written?, c.data_type())?;
        changed = true;
    }
    match changed {
        true => Ok(RecordBatch::try_new(rows.schema(), cols)?),
        false => Ok(rows),
    }
}

/// `rows` with each moment column's values (`Column::held`: `timestamp(p)`, `timestamptz(p)`, `time(p)`) rounded to its p digits
/// as Postgres rounds a value written into one (`interval_math::in_places`: half up for a TIME, never to 24:00:00). A column
/// with a value off its places is rounded, and nothing else is copied: `rows` comes back as it went in when no value is off.
/// Two values that round to one are one key, so keys are rounded before they are looked up or locked (`change`, `txn`).
pub fn rounded(t: &Table, rows: RecordBatch, sql_names: bool) -> Result<RecordBatch> {
    let mut cols = rows.columns().to_vec();
    let mut changed = false;
    for (column, places) in t.columns.iter().filter_map(|c| Some((c, crate::type_names::rounded_to(c.held.as_deref()?)?))) {
        let Some(i) = rows.schema().index_of(in_rows(column, sql_names)).ok() else { continue };
        if let Some(kept) = crate::interval_math::in_places_if_off(&cols[i], places)? {
            cols[i] = kept;
            changed = true;
        }
    }
    match changed {
        true => Ok(RecordBatch::try_new(rows.schema(), cols)?),
        false => Ok(rows),
    }
}

/// The refusal of a jsonb value `jsonb_into` couldn't write: `refusal`'s message and SQLSTATE, as `check` words them. Where
/// `refusal` takes no value (it is JSON, but a number past what `numeric` holds is only jsonb's), the words are JSON's and
/// the error's own SQLSTATE stays (a lone surrogate's escape is JSON, but not jsonb's).
fn jsonb_refused(column: &str, v: &str, e: datafusion::error::DataFusionError) -> anyhow::Error {
    let code = crate::codes::of(&anyhow::Error::from(e));
    let (message, code) = refusal("jsonb", column, v).unwrap_or_else(|| (json_refusal(v), code));
    anyhow::Error::new(crate::codes::Violation(message, code))
}

/// Why a value of a column held as `t` is refused, with its message and SQLSTATE; None when it is taken: its column type's
/// refusal (`column_types`), or a `varchar(n)`'s. The column's name is the one the message gives.
fn refusal(t: &str, column: &str, v: &str) -> Option<(String, &'static str)> { refusing(t)(column, v) }

/// `refusal` for values of a column held as `t`, its type looked up once for them all (looked up for each value, a
/// 1M-row uuid column took 140M instructions to find its type, 12-01).
fn refusing(t: &str) -> impl Fn(&str, &str) -> Option<(String, &'static str)> {
    let (typed, n) = (crate::column_types::named(t).and_then(|ty| ty.refusal), length(t));
    move |column, v| match typed {
        Some(refused) => refused(column, v),
        None => match n {
            Some(n) if too_long(v, n) => Some((format!("value too long for type character varying({n}) (column {column}: a value of {} characters)", v.chars().count()), "22001")),
            _ => None,
        },
    }
}

/// Every door's rows (`rules::checks`): a value its column's enum doesn't list, or that isn't a
/// uuid written the one way, or JSON, is refused (Postgres's 22P02), and one longer than its VARCHAR(n)
/// (22001), the writer's alone. `marker`: a keyed table's delete markers carry no values.
pub fn check(t: &Table, rows: &RecordBatch, sql_names: bool, marker: &dyn Fn(usize) -> bool) -> Result<()> {
    for column in &t.columns {
        let Some((of, labels)) = &column.labels else { continue };
        let Some(c) = rows.column_by_name(in_rows(column, sql_names)) else { continue };
        if c.null_count() == c.len() {
            continue;
        }
        let text = datafusion::arrow::compute::cast(c, &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let set: std::collections::HashSet<&str> = labels.iter().map(String::as_str).collect();
        if let Some(i) = (0..text.len()).find(|&i| text.is_valid(i) && !set.contains(text.value(i)) && !marker(i)) {
            let what = of.clone().unwrap_or_else(|| format!("column {}", column.name));
            let message = format!("invalid input value for enum {what}: \"{}\" (its labels: {})", text.value(i), quoted(labels));
            return Err(anyhow::Error::new(crate::codes::Violation(message, "22P02")));
        }
    }
    for column in &t.columns {
        let Some(h) = column.held.as_deref() else { continue };
        let Some(c) = rows.column_by_name(in_rows(column, sql_names)) else { continue };
        if !held(h) || c.null_count() == c.len() || crate::column_types::stored(h).is_some() || crate::type_names::places(h).is_some() {
            continue; // (a type a newer release keeps: its own nodes check it; INET's values were read from text, `fit`; a moment's are rounded)
        }
        let text = datafusion::arrow::compute::cast(c, &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let refused = refusing(h);
        let first = (0..text.len()).filter(|&i| text.is_valid(i) && !marker(i)).find_map(|i| refused(&column.name, text.value(i)));
        if let Some((message, code)) = first {
            return Err(anyhow::Error::new(crate::codes::Violation(message, code)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    /// A column of `name`, held as `held` (None: as plain text), with no rules else.
    fn column(name: &str, held: Option<&str>) -> Column {
        Column { name: name.into(), stored: name.into(), not_null: false, default: None, always: false, held: held.map(String::from), labels: None }
    }

    /// A table of these columns, with no key and no constraint.
    fn table(columns: Vec<Column>) -> Table {
        let schema = Arc::new(Schema::empty());
        Table { schema: schema.clone(), typed: schema, order: columns.iter().map(|c| c.name.clone()).collect(), columns, key: vec![], key_name: String::new(), key_checked: false, unique: vec![], checks: vec![], expect: vec![], mapped: false, planned: Default::default(), planned_expect: Default::default(), links: vec![], filled: None, kept_for: None }
    }

    /// A table with a jsonb column `j` and a json column `k`.
    fn held_table() -> Table { table(vec![column("j", Some("jsonb")), column("k", Some("json"))]) }

    /// Two text columns, `j` and `k` (None: NULL).
    fn held_batch(j: Vec<Option<&str>>, k: Vec<Option<&str>>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("j", DataType::Utf8, true), Field::new("k", DataType::Utf8, true)]);
        let cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from(j)) as ArrayRef, Arc::new(StringArray::from(k)) as ArrayRef];
        RecordBatch::try_new(Arc::new(schema), cols).unwrap()
    }

    /// A moment column rounds to its places as Postgres rounds it (a timestamp, a timestamptz and a TIME), a value on its
    /// places and a column without places are left as they are, the arrays themselves.
    #[test]
    fn as_held_rounds_a_moment_to_its_places_and_keeps_one_on_its_places() {
        use datafusion::arrow::array::{Time64NanosecondArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::{Int64Type, TimeUnit};
        let t = table(vec![column("a", Some("timestamp(3)")), column("b", Some("timestamptz(2)")), column("c", Some("time(2)")), column("d", None)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("b", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
            Field::new("c", DataType::Time64(TimeUnit::Nanosecond), true),
            Field::new("d", DataType::Utf8, true),
        ]));
        let base = 946_684_800_000_000i64; // (2000-01-01 in microseconds)
        let hms = |s: i64, ns: i64| (s * 1_000_000_000) + ns; // (a time of day, from its seconds past midnight)
        let at = |v: Vec<Option<i64>>| Arc::new(TimestampMicrosecondArray::from(v)) as ArrayRef;
        let zoned = |v: Vec<Option<i64>>| Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC")) as ArrayRef;
        let time = |v: Vec<Option<i64>>| Arc::new(Time64NanosecondArray::from(v)) as ArrayRef;
        let rows = RecordBatch::try_new(schema.clone(), vec![
            at(vec![Some(base + 12_123_500), None]),
            zoned(vec![Some(base + 12_125_000), None]),
            time(vec![Some(hms(36_672, 125_000_000)), None]),
            Arc::new(StringArray::from(vec![Some("x"), None])) as ArrayRef,
        ])
        .unwrap();
        let ints = |a: &ArrayRef| datafusion::arrow::compute::cast(a, &DataType::Int64).unwrap().as_primitive::<Int64Type>().iter().collect::<Vec<_>>();
        let out = as_held(&t, rows.clone(), true).unwrap();
        assert_eq!(ints(out.column(0)), vec![Some(base + 12_124_000), None], "12.1235 is 12.124 in 3 digits");
        assert_eq!(ints(out.column(1)), vec![Some(base + 12_130_000), None], "12.125 is 12.13 in 2 digits, half up");
        assert_eq!(ints(out.column(2)), vec![Some(hms(36_672, 130_000_000)), None], "a TIME rounds half up");
        assert!(Arc::ptr_eq(out.column(3), rows.column(3)), "a column without places is left as it is");
        check(&t, &out, true, &|_| false).unwrap();
        let on = RecordBatch::try_new(schema, vec![at(vec![Some(base + 12_124_000)]), zoned(vec![Some(base + 12_130_000)]), time(vec![Some(hms(36_672, 130_000_000))]), Arc::new(StringArray::from(vec![Some("y")])) as ArrayRef]).unwrap();
        let kept = as_held(&t, on.clone(), true).unwrap();
        assert!((0..3).all(|i| Arc::ptr_eq(kept.column(i), on.column(i))), "values on their places: the same arrays");
    }

    #[test]
    fn as_held_writes_jsonb_as_postgres_does_and_leaves_json_as_written() {
        let rows = held_batch(vec![Some(r#"{"b":2,"a":1}"#), Some("[1,  2]"), None, Some(r#"{"a": 1}"#)], vec![Some(r#"{"b":2}"#); 4]);
        let k_before = rows.column_by_name("k").unwrap().clone();
        let out = as_held(&held_table(), rows, true).unwrap();
        let j = out.column_by_name("j").unwrap().as_string::<i32>();
        assert_eq!(j.iter().collect::<Vec<_>>(), vec![Some(r#"{"a": 1, "b": 2}"#), Some("[1, 2]"), None, Some(r#"{"a": 1}"#)]);
        assert!(Arc::ptr_eq(&k_before, out.column_by_name("k").unwrap()), "a json column is not touched");
    }

    #[test]
    fn as_held_returns_a_batch_already_in_jsonb_form_with_the_same_array() {
        let rows = held_batch(vec![Some(r#"{"a": 1, "b": 2}"#), Some("[1, 2]"), None], vec![Some(r#"{"b":2}"#); 3]);
        let before = rows.column_by_name("j").unwrap().clone();
        let out = as_held(&held_table(), rows, true).unwrap();
        assert!(Arc::ptr_eq(&before, out.column_by_name("j").unwrap()));
    }

    #[test]
    fn as_held_writes_a_key_jsonb_in_one_spelling() {
        let key_table = Table { key: vec!["j".into()], ..held_table() };
        let rows = held_batch(vec![Some(r#"{"a": 1.0, "b": [2.50]}"#), Some("[1.0]"), None], vec![Some(r#"{"b":2}"#); 3]);
        let out = as_held(&key_table, rows, true).unwrap();
        let j = out.column_by_name("j").unwrap().as_string::<i32>();
        assert_eq!(j.iter().collect::<Vec<_>>(), vec![Some(r#"{"a": 1, "b": [2.5]}"#), Some("[1]"), None]);
    }

    #[test]
    fn as_held_keeps_the_zeros_of_a_jsonb_that_is_no_key() {
        let rows = held_batch(vec![Some(r#"{"a": 1.0, "b": [2.50]}"#)], vec![Some(r#"{"b":2}"#)]);
        let out = as_held(&held_table(), rows, true).unwrap();
        assert_eq!(out.column_by_name("j").unwrap().as_string::<i32>().value(0), r#"{"a": 1.0, "b": [2.50]}"#);
    }

    #[test]
    fn as_held_leaves_a_key_jsonb_already_in_one_spelling_as_it_is() {
        let key_table = Table { key: vec!["j".into()], ..held_table() };
        let rows = held_batch(vec![Some(r#"{"a": 1, "b": [2.5]}"#), None], vec![Some(r#"{"b":2}"#); 2]);
        let before = rows.column_by_name("j").unwrap().clone();
        let out = as_held(&key_table, rows, true).unwrap();
        assert!(Arc::ptr_eq(&before, out.column_by_name("j").unwrap()));
    }

    #[test]
    fn as_held_refuses_what_is_not_json_with_checks_words() {
        let (table, rows) = (held_table(), held_batch(vec![Some(r#"{"a":"#)], vec![Some(r#"{"b":2}"#)]));
        let e = as_held(&table, rows.clone(), true).unwrap_err();
        assert_eq!(crate::codes::of(&e), "22P02");
        assert!(e.to_string().contains("(column j holds jsonb)"), "{e}");
        let checked = check(&table, &rows, true, &|_: usize| false).unwrap_err();
        assert_eq!(e.to_string(), checked.to_string());
    }

    #[test]
    fn as_held_keeps_a_utf8view_column_a_view() {
        let schema = Schema::new(vec![Field::new("j", DataType::Utf8View, true)]);
        let col = StringViewArray::from(vec![Some(r#"{"b":2,"a":1}"#)]);
        let rows = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(col) as ArrayRef]).unwrap(); // (no `k`: a column the batch lacks is skipped)
        let out = as_held(&held_table(), rows, true).unwrap();
        let j = out.column_by_name("j").unwrap();
        assert_eq!(j.data_type(), &DataType::Utf8View);
        assert_eq!(j.as_string_view().value(0), r#"{"a": 1, "b": 2}"#);
    }

    #[test]
    fn a_json_column_takes_the_levels_the_functions_read() {
        let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        assert_eq!(refusal("jsonb", "c", &nested(200)), None);
        assert_eq!(refusal("jsonb", "c", "[1,").map(|(_, code)| code), Some("22P02"));
        let (message, code) = refusal("json", "c", &nested(crate::pg_json_make::MAX_DEPTH + 1)).unwrap();
        assert_eq!(code, "54001");
        assert!(message.contains(&crate::pg_json_make::MAX_DEPTH.to_string()), "{message}");
    }

    #[test]
    fn check_reads_stored_names_and_names_the_column_by_its_sql_name() {
        let renamed = Column { name: "pretty".into(), stored: "c1".into(), ..column("pretty", Some("varchar(3)")) };
        let rows = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Utf8, true)])),
            vec![Arc::new(StringArray::from(vec![Some("abc"), Some("abcd")])) as ArrayRef],
        )
        .unwrap();
        let e = check(&table(vec![renamed]), &rows, false, &|_: usize| false).unwrap_err();
        assert_eq!(crate::codes::of(&e), "22001");
        assert!(e.to_string().contains("pretty"), "{e}");
    }

    #[test]
    fn spelled_writes_a_uuid_the_one_way_and_refuses_what_is_not_one() {
        let uuid_table = table(vec![column("u", Some("uuid"))]);
        let batch = |v: &str| {
            RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("u", DataType::Utf8, true)])), vec![Arc::new(StringArray::from(vec![Some(v)])) as ArrayRef]).unwrap()
        };
        let out = spelled(&uuid_table, batch("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), true).unwrap();
        assert_eq!(out.column_by_name("u").unwrap().as_string::<i32>().value(0), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        let e = spelled(&uuid_table, batch("nope"), true).unwrap_err();
        assert_eq!(crate::codes::of(&e), "22P02");
        // `as_held`, every door's, writes them so too, and leaves what is none for `check`, whose words name the column.
        let mixed = StringViewArray::from(vec![Some("{A0EEBC999C0B4EF8BB6D6BB9BD380A11}"), None, Some("nope"), Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12")]);
        let schema = Arc::new(Schema::new(vec![Field::new("u", DataType::Utf8View, true)]));
        let out = as_held(&uuid_table, RecordBatch::try_new(schema, vec![Arc::new(mixed)]).unwrap(), true).unwrap();
        let kept: Vec<_> = out.column(0).as_string_view().iter().collect();
        assert_eq!(kept, [Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), None, Some("nope"), Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12")]);
        assert_eq!(crate::codes::of(&check(&uuid_table, &out, true, &|_| false).unwrap_err()), "22P02");
        let right = batch("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12");
        assert!(Arc::ptr_eq(as_held(&uuid_table, right.clone(), true).unwrap().column(0), right.column(0)), "written so already: the same array");
    }

    /// A `varchar(n)` value longer only by trailing spaces is kept as Postgres stores it, cut to `n` characters (by
    /// characters, not bytes); one that fits, or one `check` refuses, is left as it is.
    #[test]
    fn a_varchar_value_longer_by_trailing_spaces_is_cut_to_its_length() {
        assert_eq!(cut("ab     ", 5), Some("ab   "));
        assert_eq!(cut("héé  ", 3), Some("héé"));
        assert_eq!(cut("héé", 3), None, "three characters in five bytes fit");
        assert_eq!(cut("abcd ", 3), None, "past the length: check refuses it");
        assert_eq!(cut("ab", 3), None);
        let t = table(vec![column("s", Some("varchar(3)")), column("p", None)]);
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true), Field::new("p", DataType::Utf8, true)])),
            vec![Arc::new(StringViewArray::from(vec![Some("ab    "), None, Some("x")])) as ArrayRef, Arc::new(StringArray::from(vec![Some("ab    "), None, Some("x")]))]).unwrap();
        let out = as_held(&t, rows.clone(), true).unwrap();
        let s = datafusion::arrow::compute::cast(out.column(0), &DataType::Utf8).unwrap();
        assert_eq!(s.as_string::<i32>().iter().collect::<Vec<_>>(), [Some("ab "), None, Some("x")]);
        assert_eq!(out.column(0).data_type(), &DataType::Utf8View, "its column's type kept");
        assert!(Arc::ptr_eq(out.column(1), rows.column(1)), "a plain text column is left as it is");
        check(&t, &out, true, &|_| false).unwrap();
        let fits = RecordBatch::try_new(rows.schema(), vec![Arc::new(StringViewArray::from(vec![Some("ab")])) as ArrayRef, Arc::new(StringArray::from(vec![Some("q")]))]).unwrap();
        assert!(Arc::ptr_eq(as_held(&t, fits.clone(), true).unwrap().column(0), fits.column(0)), "values that fit: the same array");
    }
}
