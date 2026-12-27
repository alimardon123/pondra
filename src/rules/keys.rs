//! A write's rows may not give one key twice, and may not give an ALWAYS identity a value. The checks against rows a table
//! already keeps stay with the host, which holds those rows.
use super::Table;
use datafusion::sql::sqlparser::ast;
use anyhow::{bail, ensure, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;

pub use crate::table_record::pkey;

/// No two of `new`'s rows share a key (`key`, its columns in SQL's names): refused as a plain INSERT's are (23505 with the key's
/// name, `named` where its statement gave one, and Postgres's words).
pub fn once(table: &str, named: &str, key: &[String], new: &RecordBatch) -> Result<()> {
    match twice(new, key, &[])? {
        Some(found) => Err(violated(table, &pkey(named, table), key, found)),
        None => Ok(()),
    }
}

/// The 23505 a duplicate gives, with Postgres's words: `name` the key's, or the UNIQUE's, of `table`; `key` its values (`shown`).
pub fn violated(table: &str, name: &str, columns: &[String], key: String) -> anyhow::Error {
    refused(table, name, format!("duplicate key value violates unique constraint \"{name}\": {} already exists", said(columns, &key)))
}

/// The 23505 of a key or a UNIQUE given to a table whose rows hold one twice already (ALTER TABLE … ADD), as `violated`'s.
pub fn duplicated(table: &str, name: &str, columns: &[String], key: String) -> anyhow::Error {
    refused(table, name, format!("could not create unique index \"{name}\": {} is duplicated", said(columns, &key)))
}

fn refused(table: &str, name: &str, why: String) -> anyhow::Error { crate::codes::About::constraint(table, name).on(crate::codes::coded("23505", why)) }

/// A key's columns and its values as Postgres's DETAIL names them: `Key (id, "Bin")=(1, \xfe)`, each column quoted where SQL
/// would need it. (A FOREIGN KEY's DETAIL quotes none, in Postgres too: `links::not_present`.)
fn said(columns: &[String], key: &str) -> String { format!("Key ({})=({key})", columns.iter().map(|c| crate::pg_text::quote_ident(c)).collect::<Vec<_>>().join(", ")) }

/// A value of `columns` two new rows give (of two keys, in a keyed table: one key's rows are its
/// versions), as Postgres's DETAIL writes it; None if there's none. The rows are hashed a column at a
/// time, as a hash join hashes its keys, and only rows of one hash are compared (`hashed`); a type
/// that can't be hashed or compared so, or two values sharing a 64-bit hash, goes the exact way.
pub fn twice(new: &RecordBatch, columns: &[String], key: &[String]) -> Result<Option<String>> {
    // (each value as `=` has it, -0.0 as 0.0 and 24 hours as a day, a jsonb's zeros cut: `spelled`; the message shows it as given)
    let (values, keys) = (spelled(new, columns)?, spelled(new, key)?);
    let found = hashed(&values, &keys).or_else(|_| exactly(&values, &keys))?;
    found.map(|i| Ok(shown(&columns_of(new, columns)?, i))).transpose()
}

/// The columns `names` of `b`, as they are.
pub fn columns_of(b: &RecordBatch, names: &[String]) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
    names.iter().map(|c| b.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))).collect()
}

/// The columns `names` of `b` (by SQL's names), each with the one spelling its values' `=` shares, by the column's own field
/// (`sql_order::one_spelling`): a marked jsonb compares by value; an unmarked batch's columns as they are.
pub(crate) fn spelled(b: &RecordBatch, names: &[String]) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
    names.iter().map(|c| {
        let i = b.schema().index_of(c).map_err(|_| anyhow::anyhow!("no column {c}"))?;
        Ok(crate::sql_order::one_spelling(b.schema().field(i), b.column(i))?)
    }).collect()
}

/// Each row's hash of these columns (`spelled`): the same for the same values, whenever they are asked.
pub fn hashes(values: &[datafusion::arrow::array::ArrayRef]) -> Result<Vec<u64>> {
    let mut hashes = vec![0u64; values.first().map_or(0, |v| v.len())];
    datafusion::common::hash_utils::create_hashes(values, &datafusion::common::hash_utils::RandomState::with_seed(0), &mut hashes)?;
    Ok(hashes)
}

/// Do row `i` of `a` and row `j` of `b`, two batches of one table, hold one value of `columns`, each as `=` has it (`spelled`)?
pub fn same(a: &RecordBatch, i: usize, b: &RecordBatch, j: usize, columns: &[String]) -> Result<bool> {
    let value = |b: &RecordBatch, i: usize| spelled(&b.slice(i, 1), columns)?.iter().map(|c| Ok(datafusion::arrow::util::display::array_value_to_string(c, 0)?)).collect::<Result<Vec<_>>>();
    Ok(value(a, i)? == value(b, j)?)
}

/// `twice`'s row by each row's hash: a million new keys take tens of milliseconds, where hashing each
/// row's bytes in turn (`exactly`) took a fifth of a second. Errs when it can't decide.
fn hashed(values: &[datafusion::arrow::array::ArrayRef], keys: &[datafusion::arrow::array::ArrayRef]) -> Result<Option<usize>> {
    use datafusion::arrow::array::{make_comparator, DynComparator};
    use datafusion::common::hash_utils::RandomState;
    let hashes = hashes(values)?;
    let n = hashes.len();
    let comparators = |columns: &[datafusion::arrow::array::ArrayRef]| {
        columns.iter().map(|c| make_comparator(c.as_ref(), c.as_ref(), Default::default())).collect::<std::result::Result<Vec<DynComparator>, _>>()
    };
    let (value, key) = (comparators(values)?, comparators(keys)?);
    let equal = |columns: &[DynComparator], i: usize, j: usize| columns.iter().all(|c| c(i, j).is_eq());
    let mut first = std::collections::HashMap::with_capacity_and_hasher(n, RandomState::with_seed(0)); // (each hash's first row)
    for i in 0..n {
        if values.iter().any(|v| v.is_null(i)) {
            continue;
        }
        let j = *first.entry(hashes[i]).or_insert(i);
        if j == i {
            continue;
        }
        ensure!(equal(&value, i, j), "two values share a hash"); // (rare enough to go over every row again)
        if keys.is_empty() || !equal(&key, i, j) {
            return Ok(Some(i));
        }
    }
    Ok(None)
}

/// `twice`'s row by each row's bytes (`RowConverter`), for what `hashed` can't decide.
fn exactly(values: &[datafusion::arrow::array::ArrayRef], keys: &[datafusion::arrow::array::ArrayRef]) -> Result<Option<usize>> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let converter = |a: &[datafusion::arrow::array::ArrayRef]| RowConverter::new(a.iter().map(|a| SortField::new(a.data_type().clone())).collect());
    let rows = converter(values)?.convert_columns(values)?;
    let key_rows = match keys.is_empty() {
        true => None,
        false => Some(converter(keys)?.convert_columns(keys)?),
    };
    // (rows held as references into the converted buffers: a Vec made for each row took a million-row INSERT's check 0.5–0.9 s)
    let mut seen = std::collections::HashMap::with_capacity(rows.num_rows());
    for i in 0..rows.num_rows() {
        if values.iter().any(|v| v.is_null(i)) {
            continue;
        }
        let k = key_rows.as_ref().map(|k| k.row(i));
        if let Some(before) = seen.insert(rows.row(i), k) {
            if key_rows.is_none() || before != k {
                return Ok(Some(i));
            }
        }
    }
    Ok(None)
}

/// For each row of `of`: is its key (the columns `key`) absent from `among`'s rows? A change uses it to tell which old rows a
/// new version replaces: by key, so an UPDATE that moves a key frees the old one, and a DELETE and INSERT of one key in one
/// change keep the key's new row. `among`'s key columns and `of`'s are compared by the wider of their types, as `=` compares
/// them: a child's INT naming a DOUBLE key holds 5, and 5.7 is not 5.
pub fn absent(of: &RecordBatch, among: &RecordBatch, key: &[String]) -> Result<datafusion::arrow::array::BooleanArray> {
    // (by the wider of the two types: cast to the narrower one, 5.7 would be 5)
    let wider = |(m, t): (DataType, DataType)| if crate::casts::widens(&m, &t) { t } else { m };
    let types = types_of(of, key)?.into_iter().zip(types_of(among, key)?).map(wider).collect();
    Held::typed(std::slice::from_ref(among), key, types)?.absent(of)
}

/// The types `b`'s columns `key` are compared in (`spelled`), of none of its rows.
fn types_of(b: &RecordBatch, key: &[String]) -> Result<Vec<DataType>> { Ok(spelled(&b.slice(0, 0), key)?.iter().map(|c| c.data_type().clone()).collect()) }

/// The keys (the columns `key`) some rows hold, each value as `=` has it (`spelled`, as in `twice`), to ask of other rows whether
/// theirs is among them. Made once, however many batches ask: a million rows ask in tens of milliseconds.
pub struct Held<'a> {
    key: &'a [String],
    types: Vec<DataType>,
    converter: datafusion::arrow::row::RowConverter,
    keys: std::collections::HashSet<Box<[u8]>, datafusion::common::hash_utils::RandomState>,
}

impl<'a> Held<'a> {
    /// The keys `among`'s rows hold, cast to the types `like`'s rows give theirs in.
    pub fn of(among: &[RecordBatch], key: &'a [String], like: &RecordBatch) -> Result<Held<'a>> { Held::typed(among, key, types_of(like, key)?) }

    /// The keys `among`'s rows hold, cast to `types`, as those they are asked of are (`rows`).
    fn typed(among: &[RecordBatch], key: &'a [String], types: Vec<DataType>) -> Result<Held<'a>> {
        use datafusion::arrow::row::{RowConverter, SortField};
        let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
        // (a seed of its own: keys chosen to meet in one slot can't make a lookup under the table's hold slow)
        let seed = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0);
        let keys = std::collections::HashSet::with_hasher(datafusion::common::hash_utils::RandomState::with_seed(seed));
        let mut held = Held { key, types, converter, keys };
        for b in among {
            let rows = held.rows(b)?;
            held.keys.extend(rows.iter().map(|r| r.as_ref().into()));
        }
        Ok(held)
    }

    /// Each row's key as its bytes.
    fn rows(&self, b: &RecordBatch) -> Result<datafusion::arrow::row::Rows> {
        let columns = spelled(b, self.key)?.iter().zip(&self.types).map(|(a, t)| datafusion::arrow::compute::cast(a, t)).collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(self.converter.convert_columns(&columns)?)
    }

    /// For each row of `of`: do these keys lack its key?
    pub fn absent(&self, of: &RecordBatch) -> Result<datafusion::arrow::array::BooleanArray> {
        Ok(self.rows(of)?.iter().map(|r| Some(!self.keys.contains(r.as_ref()))).collect())
    }
}

/// Row `i` of these columns, as Postgres's DETAIL writes a key's values, each by its type's output function: `a@b.c, 2, \xfe, {1,2}`.
/// (An instant is written in UTC, `2024-01-02 03:04:05+00`: a write is checked on the leader, which knows no session's zone.)
pub fn shown(columns: &[datafusion::arrow::array::ArrayRef], i: usize) -> String {
    columns.iter().map(|c| crate::casts::postgres_text(c, i).unwrap_or_default()).collect::<Vec<_>>().join(", ")
}

/// Which way an INSERT gives its columns: by name, or by position (`INSERT INTO t query`).
pub enum Said {
    /// An INSERT that names its columns.
    Named,
    /// A positional `INSERT INTO t query`, whose rows give the columns they have.
    Positional,
}

/// `INSERT` giving `columns` (as SQL names them): refused if one is an ALWAYS identity (428C9).
pub fn given(t: &Table, table: &str, columns: &[String], said: Said) -> Result<()> {
    let ending = match said {
        Said::Named => "leave it out, or say DEFAULT",
        Said::Positional => "name the columns you give, or say DEFAULT",
    };
    match t.columns.iter().find(|c| c.always && columns.contains(&c.name)) {
        Some(c) => bail!("cannot insert a non-DEFAULT value into column \"{}\" of {table}: it is an identity column defined as GENERATED ALWAYS ({ending})", c.name),
        None => Ok(()),
    }
}

/// The hint a statement carries for `INSERT … OVERRIDING SYSTEM VALUE` (`friendly::overriding`): its rows give a GENERATED
/// ALWAYS identity their own values.
pub const OVERRIDING: &str = " overriding system value ";

/// The query of an INSERT with these `hints`, as its rules read it: the rows', and behind them the hint, where it has it.
pub fn rows_said(query: &ast::Query, hints: &[ast::OptimizerHint]) -> String {
    let mut text = crate::text::print(query);
    if hints.iter().any(|h| h.text == OVERRIDING) {
        text.push_str(&format!(" /*+{OVERRIDING}*/"));
    }
    text
}

/// Whether the rows of `query`, an INSERT's text (`rows_said`), give a GENERATED ALWAYS identity their own values.
pub fn overrides(query: &str) -> bool { query.strip_suffix("*/").and_then(|q| q.strip_suffix(OVERRIDING)).is_some_and(|q| q.ends_with("/*+")) }

/// An INSERT into `table` of `query`'s rows, as the rules of its ALWAYS identity give it (428C9). `names` are the columns the
/// statement names (empty when it names none). With no names and no DEFAULT in its VALUES, the rows give the table's first
/// columns, in order (`Said::Positional`). Otherwise the columns named (or, naming none, the first the rows give) are given
/// unless the rows say DEFAULT for them, and that is `Said::Named`: a node's `INSERT INTO t query` reads it so, too.
pub fn inserted(t: &Table, table: &str, names: &[String], query: &str) -> Result<()> {
    use super::fit::implicit;
    use super::rows::{defaulted, query_width, says_default};
    if overrides(query) {
        return Ok(());
    }
    let columns: Vec<String> = t.order.iter().filter(|c| *c != "_deleted").cloned().collect(); // (SQL's order)
    let parsed = super::rows::query(query).ok(); // (the rows, parsed once for each look below; one that doesn't parse says no DEFAULT)
    let width = parsed.as_deref().and_then(query_width);
    if names.is_empty() {
        // (a query that says DEFAULT somewhere is read as the named one is, below; one that doesn't, as a positional one)
        let Some(parsed) = &parsed else { return Ok(()) };
        if !says_default(parsed) {
            return given(t, table, implicit(&columns, width), Said::Positional);
        }
    }
    let names: Vec<String> = if names.is_empty() { implicit(&columns, width).to_vec() } else { names.to_vec() };
    let given_names: Vec<String> = names.iter().enumerate().filter(|(i, _)| !parsed.as_ref().is_some_and(|p| defaulted(p, *i))).map(|(_, n)| n.clone()).collect();
    given(t, table, &given_names, Said::Named)
}

/// `UPDATE` setting `columns` (as SQL names them): refused if one is an ALWAYS identity (428C9).
pub fn set(t: &Table, columns: &[String]) -> Result<()> {
    match t.columns.iter().find(|c| c.always && columns.contains(&c.name)) {
        Some(c) => bail!("column \"{}\" can only be updated to DEFAULT: it is an identity column defined as GENERATED ALWAYS", c.name),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::Column;
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    /// A table of plain columns, the ones in `always` ALWAYS identities (the schema is not what these check).
    fn table(names: &[&str], always: &[&str]) -> Table {
        let column = |n: &&str| Column { name: n.to_string(), stored: n.to_string(), not_null: false, default: None, always: always.contains(n), held: None, labels: None };
        let schema = Arc::new(Schema::empty());
        Table { schema: schema.clone(), typed: schema, columns: names.iter().map(column).collect(), key: vec![], key_name: String::new(), key_checked: false, unique: vec![], checks: vec![], expect: vec![], mapped: false, order: names.iter().map(|n| n.to_string()).collect(), planned: Default::default(), planned_expect: Default::default(), links: vec![], filled: None, kept_for: None }
    }

    fn ints(v: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(v.to_vec()))
    }

    #[test]
    fn two_rows_of_one_value_are_found_by_their_hash_as_by_their_bytes() {
        let names: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some("b"), None, Some("a")]));
        let cases: Vec<(Vec<ArrayRef>, Vec<ArrayRef>, Option<usize>)> = vec![
            (vec![ints(&[Some(1), Some(2), Some(3)])], vec![], None),
            (vec![ints(&[Some(1), Some(2), Some(1)])], vec![], Some(2)),
            (vec![ints(&[None, Some(2), None])], vec![], None), // (NULLs never meet)
            (vec![names.clone()], vec![], Some(3)),
            (vec![ints(&[Some(1), Some(1), Some(2), Some(2)]), names.clone()], vec![], None), // (two columns: each pair differs)
            (vec![ints(&[Some(7), Some(7)])], vec![ints(&[Some(1), Some(1)])], None), // (UNIQUE: one key's versions)
            (vec![ints(&[Some(7), Some(7)])], vec![ints(&[Some(1), Some(2)])], Some(1)), // (UNIQUE: two keys)
        ];
        for (values, keys, want) in cases {
            let by_hash = hashed(&values, &keys).expect("decided");
            assert_eq!(by_hash, exactly(&values, &keys).expect("decided"), "{values:?} {keys:?}");
            assert_eq!(by_hash, want, "{values:?} {keys:?}");
        }
    }

    /// Each type's value as Postgres 16's DETAIL has it (its answers, from two rows of one value under a UNIQUE).
    #[test]
    fn a_keys_values_are_written_as_postgres_writes_them() {
        use datafusion::arrow::array::{Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, ListArray, Time64MicrosecondArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::{Float64Type, Int32Type};
        let stamp = 1_704_164_645_500_000; // (2024-01-02 03:04:05.5)
        let cases: Vec<(ArrayRef, &str)> = vec![
            (Arc::new(BinaryArray::from(vec![&[0xfe_u8, 0][..]])), "\\xfe00"),
            (Arc::new(BooleanArray::from(vec![true])), "t"),
            (Arc::new(Float64Array::from(vec![1.0])), "1"),
            (Arc::new(Float64Array::from(vec![1e20])), "1e+20"),
            (Arc::new(Float64Array::from(vec![f64::INFINITY])), "Infinity"),
            (Arc::new(Float64Array::from(vec![f64::NAN])), "NaN"),
            (Arc::new(Float32Array::from(vec![0.1])), "0.1"),
            (Arc::new(Float32Array::from(vec![1e6])), "1e+06"),
            (Arc::new(Decimal128Array::from(vec![150]).with_precision_and_scale(10, 2).unwrap()), "1.50"),
            (Arc::new(Date32Array::from(vec![19724])), "2024-01-02"),
            (Arc::new(Time64MicrosecondArray::from(vec![11_045_120_000])), "03:04:05.12"),
            (Arc::new(TimestampMicrosecondArray::from(vec![stamp])), "2024-01-02 03:04:05.5"),
            (Arc::new(TimestampMicrosecondArray::from(vec![stamp]).with_timezone("UTC")), "2024-01-02 03:04:05.5+00"),
            (Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), None])])), "{1,NULL}"),
            (Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(vec![Some(1.0), Some(1e20)])])), "{1,1e+20}"),
            (Arc::new(StringArray::from(vec!["a, \"b\""])), "a, \"b\""),
            (Arc::new(StringArray::from(vec![None::<&str>])), "null"),
        ];
        for (column, want) in cases {
            assert_eq!(shown(&[column.clone()], 0), want, "{:?}", column.data_type());
        }
        assert_eq!(shown(&[ints(&[Some(1)]), Arc::new(BinaryArray::from(vec![&[0xfe_u8][..]]))], 0), "1, \\xfe");
    }

    #[test]
    fn a_keys_columns_are_quoted_where_postgres_quotes_them() {
        let columns: Vec<String> = ["id", "Bin", "my col", "order", "a\"b"].map(String::from).to_vec();
        let e = violated("s.t", "t_pkey", &columns, "1".into());
        assert_eq!(e.to_string(), r#"duplicate key value violates unique constraint "t_pkey": Key (id, "Bin", "my col", "order", "a""b")=(1) already exists"#);
        let e = duplicated("s.t", "t_pkey", &columns[1..2], "1".into());
        assert_eq!((crate::codes::of(&e), e.to_string()), ("23505", r#"could not create unique index "t_pkey": Key ("Bin")=(1) is duplicated"#.to_string()));
    }

    #[test]
    fn a_marked_jsonb_key_is_one_key_in_its_equal_spellings() {
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("[1]"), Some("[1.0]")]));
        let marked = crate::column_types::mark(Field::new("doc", DataType::Utf8, true), crate::column_types::named("jsonb").unwrap());
        let b = RecordBatch::try_new(Arc::new(Schema::new(vec![marked])), vec![texts.clone()]).unwrap();
        assert_eq!(twice(&b, &["doc".to_string()], &[]).unwrap(), Some("[1.0]".to_string()));
        let plain = RecordBatch::try_from_iter([("doc", texts)]).unwrap();
        assert_eq!(twice(&plain, &["doc".to_string()], &[]).unwrap(), None, "unmarked, the two spellings are two keys");
    }

    #[test]
    fn absent_takes_a_marked_jsonb_key_by_its_value() {
        let jsonb = |v: &str| {
            let field = crate::column_types::mark(Field::new("doc", DataType::Utf8, true), crate::column_types::named("jsonb").unwrap());
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(StringArray::from(vec![v])) as ArrayRef]).unwrap()
        };
        let key = ["doc".to_string()];
        assert!(!absent(&jsonb("[1]"), &jsonb("[1.0]"), &key).unwrap().value(0), "marked: one key");
        let plain = |v: &str| RecordBatch::try_from_iter([("doc", Arc::new(StringArray::from(vec![v])) as ArrayRef)]).unwrap();
        assert!(absent(&plain("[1]"), &plain("[1.0]"), &key).unwrap().value(0), "unmarked: two keys");
    }

    /// A key is compared by the wider of its two types, as `=` does: an INT 5 is a DOUBLE 5.0, never a 5.7 (not 5 cast down).
    #[test]
    fn absent_compares_by_the_wider_type() {
        use datafusion::arrow::array::Float64Array;
        let key = ["id".to_string()];
        let one = |a: ArrayRef| RecordBatch::try_from_iter([("id", a)]).unwrap();
        let int = |v: i32| one(Arc::new(Int32Array::from(vec![v])));
        let dbl = |v: f64| one(Arc::new(Float64Array::from(vec![v])));
        let big = one(Arc::new(Int64Array::from(vec![5, 5_000_000_000])));
        assert!(absent(&int(5), &dbl(5.7), &key).unwrap().value(0), "5 is not 5.7");
        assert!(!absent(&int(5), &dbl(5.0), &key).unwrap().value(0), "5 is 5.0");
        assert!(absent(&dbl(5.7), &int(5), &key).unwrap().value(0), "5.7 is not 5");
        assert!(!absent(&int(5), &big, &key).unwrap().value(0), "INT 5 is BIGINT 5");
    }

    #[test]
    fn held_keys_are_found_whichever_batch_gave_them_and_whatever_their_type() {
        let key = ["id".to_string()];
        let long = |v: &[i64]| RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(v.to_vec())) as ArrayRef)]).unwrap();
        let int = |v: &[i32]| RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(v.to_vec())) as ArrayRef)]).unwrap();
        let held = Held::of(&[int(&[1, 2]), long(&[]), long(&[5_000_000_000])], &key, &long(&[])).unwrap();
        let absent = held.absent(&long(&[2, 3, 5_000_000_000])).unwrap();
        assert_eq!(absent.iter().flatten().collect::<Vec<_>>(), [false, true, false]);
        assert!(held.absent(&long(&[])).unwrap().is_empty());
    }

    #[test]
    fn a_primary_key_is_named_as_postgres_names_it() {
        assert_eq!(pkey("", "s.t"), "t_pkey");
        assert_eq!(pkey("", "t"), "t_pkey");
        assert_eq!(pkey("My PK", "s.t"), "My PK"); // (the name its statement gave it)
    }

    #[test]
    fn once_refuses_two_rows_of_one_key_as_a_plain_insert_does() {
        let key = vec!["id".to_string()];
        let two = RecordBatch::try_from_iter([("id", ints(&[Some(1), Some(1)]))]).unwrap();
        let err = once("s.t", "", &key, &two).unwrap_err();
        assert_eq!(crate::codes::of(&err), "23505");
        assert_eq!(err.to_string(), "duplicate key value violates unique constraint \"t_pkey\": Key (id)=(1) already exists");
        let err = once("s.t", "my_pk", &key, &two).unwrap_err();
        assert_eq!(err.to_string(), "duplicate key value violates unique constraint \"my_pk\": Key (id)=(1) already exists");
        let apart = RecordBatch::try_from_iter([("id", ints(&[Some(1), Some(2)]))]).unwrap();
        once("s.t", "", &key, &apart).unwrap();
    }

    #[test]
    fn given_refuses_an_always_identity_with_the_ending_of_each_form() {
        let t = table(&["id", "v"], &["id"]);
        let named = given(&t, "s.t", &["id".to_string()], Said::Named).unwrap_err();
        assert_eq!(named.to_string(), "cannot insert a non-DEFAULT value into column \"id\" of s.t: it is an identity column defined as GENERATED ALWAYS (leave it out, or say DEFAULT)");
        assert_eq!(crate::codes::of(&named), "428C9");
        let positional = given(&t, "s.t", &["v".to_string(), "id".to_string()], Said::Positional).unwrap_err();
        assert_eq!(positional.to_string(), "cannot insert a non-DEFAULT value into column \"id\" of s.t: it is an identity column defined as GENERATED ALWAYS (name the columns you give, or say DEFAULT)");
        given(&t, "s.t", &["v".to_string()], Said::Named).unwrap();
        given(&t, "s.t", &["v".to_string()], Said::Positional).unwrap();
    }

    #[test]
    fn set_refuses_an_always_identity_with_check_sets_words() {
        let t = table(&["id", "v"], &["id"]);
        assert_eq!(set(&t, &["id".to_string()]).unwrap_err().to_string(), "column \"id\" can only be updated to DEFAULT: it is an identity column defined as GENERATED ALWAYS");
        set(&t, &["v".to_string()]).unwrap();
    }

    #[test]
    fn inserted_gives_an_always_identity_only_what_the_rows_say() {
        let t = table(&["id", "v"], &["id"]);
        let named = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<String>>();
        // positional: the rows give the first columns, and a value for the identity is refused in the positional words
        let positional = inserted(&t, "s.t", &[], "VALUES (5, 'x')").unwrap_err();
        assert_eq!(crate::codes::of(&positional), "428C9");
        assert!(positional.to_string().ends_with("(name the columns you give, or say DEFAULT)"), "{positional}");
        let wide = inserted(&t, "s.t", &[], "SELECT 'c', 2").unwrap_err();
        assert_eq!(crate::codes::of(&wide), "428C9", "a SELECT of two columns gives both, the identity first");
        // a positional row that says DEFAULT is read as a named one: the identity is left out, and its words are the named ones
        inserted(&t, "s.t", &[], "VALUES (DEFAULT, 'x')").unwrap();
        let mixed = inserted(&t, "s.t", &[], "VALUES (DEFAULT, 'x'), (5, 'y')").unwrap_err();
        assert_eq!(crate::codes::of(&mixed), "428C9");
        assert!(mixed.to_string().ends_with("(leave it out, or say DEFAULT)"), "{mixed}");
        // named: a value for the identity is refused; DEFAULT, or leaving it out, takes its number
        let given = inserted(&t, "s.t", &named(&["id", "v"]), "VALUES (10, 'c')").unwrap_err();
        assert_eq!(crate::codes::of(&given), "428C9");
        assert!(given.to_string().ends_with("(leave it out, or say DEFAULT)"), "{given}");
        inserted(&t, "s.t", &named(&["id", "v"]), "VALUES (DEFAULT, 'c')").unwrap();
        inserted(&t, "s.t", &named(&["v"]), "VALUES ('c')").unwrap();
        inserted(&t, "s.t", &named(&["v"]), "SELECT 'c'").unwrap();
        // a query that doesn't parse is the planner's to answer, not this rule's
        inserted(&t, "s.t", &[], "VALUES (").unwrap();
        // INSERT … OVERRIDING SYSTEM VALUE: the rows give the identity its values
        let rows = crate::rules::rows::query("VALUES (5, 'x')").unwrap();
        let hint = |text: &str| vec![ast::OptimizerHint { prefix: String::new(), text: text.into(), style: ast::OptimizerHintStyle::MultiLine }];
        assert!(!overrides(&rows_said(&rows, &hint(" parallel "))) && !overrides("VALUES ('/*+ overriding system value */')"));
        let said = rows_said(&rows, &hint(OVERRIDING));
        assert_eq!(said, "VALUES (5, 'x') /*+ overriding system value */");
        inserted(&t, "s.t", &[], &said).unwrap();
        inserted(&t, "s.t", &named(&["id", "v"]), &said).unwrap();
    }
}
