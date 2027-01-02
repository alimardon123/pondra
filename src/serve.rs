//! Serving reads without SQL. The current row of one key in an upsert table is found the way an
//! LSM finds it: the log tail newest-first, then the files newest-first. Each file is narrowed to
//! the blocks whose key range can hold the key (its format's index: Parquet's row groups and their
//! statistics), and a block is decoded once and then kept in memory. A lookup costs a scan of one
//! cached block — tens of microseconds — instead of planning and running a query.
use crate::store::*;
use crate::forms::form;
use crate::ledger::{ByteLru, Charged};
use anyhow::{Context, Result};
use datafusion::arrow::array::{make_comparator, Array, ArrayRef, BooleanArray, DynComparator, Int64Array, RecordBatch, TimestampMicrosecondArray, UInt32Array};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::cmp::{eq, lt_eq};
use datafusion::arrow::compute::{cast, interleave_record_batch, lexsort_to_indices, nullif, take_record_batch, SortColumn, SortOptions};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::logical_expr::Operator;
use crate::file_formats::{BlockIndex, Stored};
use datafusion::scalar::ScalarValue;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

pub(crate) mod by_column;
pub(crate) mod joined;
mod steps;
pub(crate) mod worked;
pub(crate) use by_column::Rest;

/// Decoded blocks and the rows lookups found in blocks too big to keep whole, in one budget (least recently used out past
/// `new`'s bytes), and files' indexes, per node. The indexes are charged their bytes too, and given back once the rest is
/// gone (each is read again from its file's footer when next needed).
pub struct Groups {
    kept: Mutex<ByteLru<Held, Kept>>, // (each charged its rows' memory)
    indexes: Mutex<HashMap<String, Arc<dyn BlockIndex>>>,
}

/// What a lookup keeps of a file: a block decoded (`block`), the pages of a big block's key columns that its keys are in
/// (`Keys`: by block and the page's first row, `paged_hits`), or the rows read around a key in a block too big to keep
/// whole (`rows_at`, `SLAB`), by block and first place.
#[derive(Hash, PartialEq, Eq)]
enum Held {
    Block(String, usize),
    Keys(String, usize, usize),
    Rows(String, usize, usize),
}

/// A block's rows, by how many of the key's columns they are sorted (`sorted_by`), and whether they are whole or its key alone; a page
/// of a big block's key columns, and by how many they are sorted; or the rows read around a key.
#[derive(Clone)]
enum Kept {
    Block(RecordBatch, usize, bool),
    Keys(RecordBatch, usize),
    Rows(RecordBatch),
}

/// The blocks, pages and rows held for lookups (at most `max` bytes), the least recently used given back first, then the
/// indexes.
impl Charged for Groups {
    fn held(&self) -> usize { self.kept.held() + self.indexes.lock().unwrap().values().map(|i| i.bytes()).sum::<usize>() }

    fn give_back(&self, bytes: usize) -> usize {
        let freed = self.kept.give_back(bytes);
        if freed >= bytes {
            return freed;
        }
        let indexes = std::mem::take(&mut *self.indexes.lock().unwrap());
        freed + indexes.values().map(|i| i.bytes()).sum::<usize>()
    }

    fn gives_back(&self) -> bool { true }

    fn inside(&self) -> bool { !crate::store::own_cache_budget() }
}

impl Groups {
    /// At most `max` bytes in all, blocks, pages and rows found alike: one LRU. (A quarter of it for rows found held out a
    /// 2M-row table's, 88 MB of 67 at a 512 MB cache, while its blocks' keys held 16 MB of the rest: a quarter of its lookups
    /// read their pages again, 0.44 ms a lookup against 0.10 ms, 12-12.)
    pub fn new(max: usize) -> Self { Groups { kept: Mutex::new(ByteLru::new(max)), indexes: Default::default() } }
}

/// A lake's row groups for lookups, made as it opens (`lake_state::Registered::add_at_open`): its caches give memory back
/// in the order it lists them (`Lake::caches`), and every lookup reads them.
impl crate::lake_state::LakeState for Groups {
    const NAME: &'static str = "lookups";
    const ABOUT: &'static str = "decoded blocks and indexes of the files key lookups read";

    fn make() -> Self { Groups::new(crate::store::cache_mb() << 19) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self) }
}


/// The newest row of `parts` (the key's values in key order, each as it is written: `typed`) in upsert table `meta`, if
/// it exists, isn't deleted and isn't past the table's TTL. Table metadata first, then the log: one consistent snapshot.
pub async fn lookup(lake: &Lake, table: &str, meta: &TableMeta, parts: &[String]) -> Result<Option<RecordBatch>> {
    Ok(found_one(lake, table, meta, &typed(meta, parts)?).await?.map(|h| h.rows().slice(h.at(), 1)))
}

/// Each part of a key (in key order, each as its value is written) as its column's type. A part its type can't read is
/// the asker's mistake: 22P02 (invalid_text_representation, a 400), never a server's fault.
pub(crate) fn typed(meta: &TableMeta, parts: &[String]) -> Result<Vec<ScalarValue>> {
    meta.key.iter().zip(parts).map(|(c, v)| {
        let (_, type_name) = meta.columns().find(|(n, _)| *n == c.as_str()).with_context(|| format!("key column {c} isn't in its table"))?;
        typed_as(type_name, v).map_err(|e| e.context(format!("key column {c}")))
    }).collect()
}

/// A value, as it is written, as the column type named (`typed`).
fn typed_as(type_name: &str, v: &str) -> Result<ScalarValue> {
    if let Some(value) = fast_typed(type_name, v) {
        return Ok(value);
    }
    let t: DataType = type_name.parse()?;
    ScalarValue::try_from_string(in_session(type_name, v).into_owned(), &t).map_err(|e| crate::codes::coded("22P02", format!("{v:?} isn't a {t}: {e}")))
}

/// A key part's text for a column of the type named: a TIMESTAMPTZ's that names no zone is read in the session's, as the
/// same comparison planned reads it (`zones`), so a lookup and SQL find one row. Any other's, and a session's in UTC, as it is.
pub(crate) fn in_session<'a>(type_name: &str, v: &'a str) -> std::borrow::Cow<'a, str> {
    let zoned = type_name.starts_with("Timestamp(") && type_name.contains('"');
    match zoned.then(crate::set::clock).flatten() {
        Some(zone) => crate::zones::text_in(v, &zone),
        None => v.into(),
    }
}

/// Does a key's value, `v` as a statement writes it, name one stored value of a column of the type named, so that a lookup of it
/// finds the rows `k = v` does? Every short way to a key's row asks (`Asked::sought`, `txn::key_text`); where it doesn't, SQL
/// compares: an interval ('24 hours' equals a stored '1 day') and a bytea (its text is a spelling of its bytes); a decimal or a
/// time with more digits than its column holds, and a number no REAL is (each rounds to a value it doesn't equal); a float's zero
/// (`0` equals `-0`), `NaN`, and one too large or small; and a timestamp whose text names a zone its column has none of.
pub(crate) fn exact(type_name: &str, v: &str) -> bool {
    let (kind, of) = type_name.split_once('(').unwrap_or((type_name, ""));
    let fraction = v.split_once('.').map_or("", |(_, f)| f);
    let digits = |f: &str| f.bytes().take_while(u8::is_ascii_digit).count();
    match kind {
        "Interval" | "Binary" | "LargeBinary" | "BinaryView" | "FixedSizeBinary" => false,
        "Float64" => v.parse().is_ok_and(f64::is_normal),
        "Float32" => v.parse().is_ok_and(|x: f64| x.is_normal() && f64::from(x as f32) == x),
        "Decimal128" | "Decimal256" => {
            let scale = of.trim_end_matches(')').split_once(", ").and_then(|(_, s)| s.parse::<usize>().ok());
            scale.is_some_and(|s| digits(fraction.trim_end_matches('0')) <= s) && !v.contains(['e', 'E'])
        }
        "Timestamp" => digits(fraction) <= 6 && (of.contains('"') || v.bytes().skip(10).all(|b| b.is_ascii_digit() || matches!(b, b':' | b'.' | b' ' | b'T'))),
        "Time64" => digits(fraction) <= 6,
        _ => true,
    }
}

/// Has a key, its parts as `txn::keys_of` writes them, a float that is stored under more than one spelling: a zero (`0` and `-0`)
/// or a NaN? SQL has each as one key, and a lookup finds the one it is given alone.
pub(crate) fn spelled_twice(meta: &TableMeta, key: &[String]) -> bool {
    let float = |c: &str| meta.columns().any(|(n, t)| n == c && t.starts_with("Float"));
    meta.key.iter().zip(key).any(|(c, v)| v.parse::<f64>().is_ok_and(|x| x == 0.0 || x.is_nan()) && float(c))
}

/// May a key, its parts as they are written, equal a stored one that a lookup of it doesn't find: a float's zero or NaN
/// (`spelled_twice`), or an interval ('24 hours' equals a stored '1 day')? SQL compares then.
pub(crate) fn spelled_otherwise(meta: &TableMeta, key: &[String]) -> bool {
    spelled_twice(meta, key) || meta.columns().any(|(n, t)| t.starts_with("Interval") && meta.key.iter().any(|k| k == n))
}

/// A key part typed by its column's type name, with no type parse and no cast: a whole number as digits, or a text, which
/// is most keys. None for anything else, and for any step that fails (a sign alone, a number out of its type's range): the
/// parse and the cast then decide, and say what they always said. Every value it types, they type the same.
pub(crate) fn fast_typed(type_name: &str, v: &str) -> Option<ScalarValue> {
    let digits = |s: &str, most: usize| (1..=most).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    match type_name {
        "Int8" | "Int16" | "Int32" | "Int64" if digits(v.strip_prefix('-').unwrap_or(v), 19) => {
            let x: i64 = v.parse().ok()?;
            Some(match type_name {
                "Int8" => ScalarValue::Int8(Some(i8::try_from(x).ok()?)),
                "Int16" => ScalarValue::Int16(Some(i16::try_from(x).ok()?)),
                "Int32" => ScalarValue::Int32(Some(i32::try_from(x).ok()?)),
                _ => ScalarValue::Int64(Some(x)),
            })
        }
        "UInt8" | "UInt16" | "UInt32" | "UInt64" if digits(v, 20) => {
            let x: u64 = v.parse().ok()?;
            Some(match type_name {
                "UInt8" => ScalarValue::UInt8(Some(u8::try_from(x).ok()?)),
                "UInt16" => ScalarValue::UInt16(Some(u16::try_from(x).ok()?)),
                "UInt32" => ScalarValue::UInt32(Some(u32::try_from(x).ok()?)),
                _ => ScalarValue::UInt64(Some(x)),
            })
        }
        "Utf8" => Some(ScalarValue::Utf8(Some(v.to_string()))),
        "LargeUtf8" => Some(ScalarValue::LargeUtf8(Some(v.to_string()))),
        "Utf8View" => Some(ScalarValue::Utf8View(Some(v.to_string()))),
        _ => None,
    }
}

/// The newest row of a key already typed (`typed`), as a hit: the log tail's, else the files'. None if it is gone (deleted, or
/// past the TTL: a deleted newest row doesn't let an older one show).
async fn found_one(lake: &Lake, table: &str, meta: &TableMeta, key: &[ScalarValue]) -> Result<Option<Hit>> {
    let arrays = key.iter().map(|v| v.to_array()).collect::<Result<Vec<ArrayRef>, _>>()?;
    let mut out = [None];
    tail_hits(lake, table, meta, &arrays, &mut out).await?;
    if out[0].is_none() {
        file_hits(lake, meta, &arrays, &mut out).await?;
    }
    let [hit] = out;
    let Some(hit) = hit else { return Ok(None) };
    let now = crate::log::now_us() as i64;
    Ok((!gone(meta, &hit, now)?).then_some(hit))
}

/// What a statement writes for a value: a column's (`conditions`), or a LIMIT's or an OFFSET's number (`page`).
#[derive(Clone, Debug, PartialEq)]
pub enum Said {
    /// The value itself, as text, a key's as its column holds it (`spelled`).
    Is(String),
    /// A parameter, by its name (`$1`: "1", `$id`: "id"), with the cast on it. `each`: a list, for any of its values (`= ANY($1)`).
    Sent { name: String, cast: Option<Cast>, each: bool },
}

impl Said {
    /// Its values for column `c`, added to `out`, a parameter's taken from `params` (a request's, by name). None when SQL answers
    /// it: a parameter with no value there (a session's variable, say), one SQL reads otherwise than the same text written in its
    /// place (NULL, an expression but a whole-number constant, a number for a text column, a text for a boolean one: `conditions`), or one its cast changes or refuses.
    fn values(&self, meta: &TableMeta, c: &str, params: &HashMap<String, serde_json::Value>, out: &mut Vec<String>) -> Option<()> {
        use serde_json::Value;
        let (sent, cast) = match self {
            Said::Is(v) => return Some(out.push(v.clone())),
            Said::Sent { name, cast, each: false } => (std::slice::from_ref(params.get(name)?), cast),
            Said::Sent { name, cast, each: true } => (params.get(name)?.as_array()?.as_slice(), cast),
        };
        for v in sent {
            let v = match v {
                Value::String(s) if !boolean(meta, c) => s.clone(),
                Value::Number(n) if number(meta, c) => n.to_string(),
                Value::Bool(b) if boolean(meta, c) => b.to_string(),
                _ => return None,
            };
            if cast.is_some_and(|cast| !cast.keeps(&v)) {
                return None;
            }
            out.push(spelled(meta, c, v)?);
        }
        Some(())
    }

    /// The whole number it is, as `params` say (a LIMIT's, an OFFSET's).
    fn count(&self, params: &HashMap<String, serde_json::Value>) -> Option<i64> {
        match self {
            Said::Is(n) => n.parse().ok(),
            Said::Sent { name, .. } => match params.get(name)? {
                serde_json::Value::Number(n) => n.as_i64(),
                serde_json::Value::String(s) => s.parse().ok(),
                _ => None,
            },
        }
    }
}

/// A key a statement asks for: each column's value in key order, as text and as its column's type.
pub struct Key {
    pub text: Vec<String>,
    pub value: Vec<ScalarValue>,
}

/// What a condition asks of a table's rows (`point_asked`): their key, each of its columns' values in key order (a row's is any of
/// them), and what it asks of other columns (`deleted_at IS NULL`, `version = 3`), which the rows of the key then meet or don't.
#[derive(Clone, Debug, PartialEq)]
pub struct Asked {
    pub key: Vec<Vec<Said>>,
    rest: Vec<(String, Asks)>,
    made: bool, // (it casts a value or works one out, `CAST('5' AS INT)`, `-5`: each text's own to look at, `slots`)
    steps: bool, // (its statement was written in steps, which may name columns it doesn't return: `readable`)
}

/// What a condition asks of a column: to hold no value (`false`: to hold one), any of these, or one that compares so with this.
#[derive(Clone, Debug, PartialEq)]
enum Asks { Null(bool), Any(Vec<Said>), Than(Operator, Said) }

impl Asks {
    /// The values it is written with.
    fn said(&self) -> &[Said] {
        match self {
            Asks::Null(_) => &[],
            Asks::Any(said) => said,
            Asks::Than(_, v) => std::slice::from_ref(v),
        }
    }
}

/// The keys a statement asks for, each once and in their order, and what else their rows are to meet: an `Asked` with its
/// parameters' values in place.
pub struct Sought {
    pub keys: Vec<Key>,
    pub checks: Vec<Check>,
}

/// What a row of the key found is to meet (`meeting`): column by column, as `Asks`.
#[derive(Clone)]
pub enum Check { Null(String, bool), Any(String, ArrayRef), Than(String, Operator, ArrayRef) }

impl Check {
    /// The column it is of.
    fn column(&self) -> &str { match self { Check::Null(c, _) | Check::Any(c, _) | Check::Than(c, ..) => c } }
}

impl Asked {
    /// Each value it is written with, and the column it is of: the key's in key order, then the rest's.
    fn said<'a>(&'a self, meta: &'a TableMeta) -> impl Iterator<Item = (&'a str, &'a Said)> {
        let key = meta.key.iter().zip(&self.key).flat_map(|(c, said)| said.iter().map(move |v| (c.as_str(), v)));
        key.chain(self.rest.iter().flat_map(|(c, a)| a.said().iter().map(move |v| (c.as_str(), v))))
    }

    /// What its values hold, as the node's line counts it.
    pub(crate) fn bytes(&self, meta: &TableMeta) -> usize {
        self.said(meta).map(|(c, v)| c.len() + std::mem::size_of::<Said>() + match v { Said::Is(s) | Said::Sent { name: s, .. } => s.len() }).sum()
    }

    /// It, with each of its values (`said`, in that order) as `f` gives it.
    fn with(&self, meta: &TableMeta, mut f: impl FnMut(&str, &Said) -> Option<Said>) -> Option<Asked> {
        let mut each = |c: &str, said: &[Said]| said.iter().map(|v| f(c, v)).collect::<Option<Vec<_>>>();
        let key = meta.key.iter().zip(&self.key).map(|(c, said)| each(c, said)).collect::<Option<_>>()?;
        let rest = self.rest.iter().map(|(c, a)| Some((c.clone(), match a {
            Asks::Null(none) => Asks::Null(*none),
            Asks::Any(said) => Asks::Any(each(c, said)?),
            Asks::Than(op, _) => Asks::Than(*op, each(c, a.said())?.pop()?),
        }))).collect::<Option<_>>()?;
        Some(Asked { key, rest, made: self.made, steps: self.steps })
    }

    /// Which literal of `lits` holds each of its values (`said`; a boolean is a word of the text, no literal), when each is
    /// exactly one literal's and no literal serves two. None otherwise, so the text is parsed each time: `id = -0` is its literal's 0, and
    /// the next text's `-5` isn't its 5; `k1 = 5 AND k2 = 5` could be either; a cast may refuse the next text's value. The count must match too: then
    /// the literals are its values and nothing else.
    pub(crate) fn slots(&self, meta: &TableMeta, lits: &[&str]) -> Option<Vec<usize>> {
        let said: Vec<(&str, &Said)> = self.said(meta).filter(|(c, _)| !boolean(meta, c)).collect();
        if self.made || lits.len() != said.len() {
            return None;
        }
        let (mut slots, mut used) = (Vec::with_capacity(lits.len()), vec![false; lits.len()]);
        let mut at: HashMap<&str, HashMap<String, Option<usize>>> = HashMap::new(); // (each column's: None, two literals of one value)
        for (c, v) in said {
            let at = at.entry(c).or_insert_with(|| {
                let mut at: HashMap<String, Option<usize>> = HashMap::new();
                for (j, l) in lits.iter().enumerate() {
                    if let Some(l) = spelled(meta, c, l.to_string()) {
                        at.entry(l).and_modify(|j| *j = None).or_insert(Some(j));
                    }
                }
                at
            });
            let Said::Is(v) = v else { return None };
            let j = at.get(v).copied()??;
            if std::mem::replace(&mut used[j], true) {
                return None;
            }
            slots.push(j);
        }
        Some(slots)
    }

    /// It for another text of its form: each of its values the literal of `lits` that its place in `slots` says.
    pub(crate) fn refilled(&self, meta: &TableMeta, slots: &[usize], lits: &[&str]) -> Option<Asked> {
        let mut slots = slots.iter();
        self.with(meta, |c, v| match boolean(meta, c) {
            true => Some(v.clone()), // (a word of the text's, `true`, and so of its form)
            false => Some(Said::Is(spelled(meta, c, lits.get(*slots.next()?)?.to_string())?)),
        })
    }

    /// May it name more than one key?
    fn several(&self) -> bool { self.key.iter().any(|said| !matches!(said.as_slice(), [Said::Is(_) | Said::Sent { each: false, .. }])) }

    /// The keys it asks for and what their rows are to meet, its parameters' values taken from `params` (a request's, by name: a
    /// statement's `$1` is "1", its `$id` "id"). None when SQL answers it: a value no column's text says (`Said::values`) or its column
    /// doesn't hold as written (`exact`), or more keys than are looked up at once (`BATCH`).
    fn sought(&self, meta: &TableMeta, params: &HashMap<String, serde_json::Value>) -> Option<Sought> {
        // (no key named: a by-column point's, which no key lookup answers; its keys would be one of no parts)
        if self.key.is_empty() {
            return None;
        }
        let mut texts: Vec<Vec<String>> = vec![vec![]];
        for (c, said) in meta.key.iter().zip(&self.key) {
            let values = values_of(meta, c, said, params)?;
            if texts.len() * values.len() > BATCH {
                return None;
            }
            // (`a IN (1, 2) AND b IN (3, 4)`: each of one's values with each of the other's)
            texts = texts.iter().flat_map(|t| values.iter().map(|v| [t.as_slice(), std::slice::from_ref(v)].concat())).collect();
        }
        let type_of = |c: &str| meta.columns().find(|(n, _)| *n == c).map(|(_, t)| t);
        let types = meta.key.iter().map(|k| type_of(k)).collect::<Option<Vec<_>>>()?;
        let key = |text: Vec<String>| types.iter().zip(&text).all(|(t, v)| exact(t, v)).then(|| Some(Key { value: typed(meta, &text).ok()?, text })).flatten();
        let mut keys = texts.into_iter().map(key).collect::<Option<Vec<Key>>>()?;
        if keys.len() > 1 {
            keys.sort_by(|a, b| a.value.partial_cmp(&b.value).unwrap_or(std::cmp::Ordering::Equal));
            keys.dedup_by(|a, b| a.value == b.value);
        }
        Some(Sought { keys, checks: self.checks(meta, params)? })
    }

    /// What the rows of the keys are to meet (`Sought::checks`), its parameters' values taken from `params`. None when SQL
    /// answers one of them (`check`).
    fn checks(&self, meta: &TableMeta, params: &HashMap<String, serde_json::Value>) -> Option<Vec<Check>> {
        let values = |c: &String, a: &Asks| {
            let t = meta.columns().find(|(n, _)| n == c).map(|(_, t)| t)?;
            let values = values_of(meta, c, a.said(), params)?;
            if values.is_empty() || values.len() > BATCH || !values.iter().all(|v| exact(t, v)) {
                return None;
            }
            let values = values.iter().map(|v| typed_as(t, v)).collect::<Result<Vec<_>>>().ok()?;
            ScalarValue::iter_to_array(values).ok()
        };
        let check = |(c, a): &(String, Asks)| Some(match a {
            Asks::Null(none) => Check::Null(c.clone(), *none),
            Asks::Any(_) => Check::Any(c.clone(), values(c, a)?),
            Asks::Than(op, _) => Check::Than(c.clone(), *op, values(c, a)?),
        });
        self.rest.iter().map(check).collect()
    }
}

/// The values a column `c` is asked for with `said` (`Said::values`, each of them), or None when SQL answers one.
fn values_of(meta: &TableMeta, c: &str, said: &[Said], params: &HashMap<String, serde_json::Value>) -> Option<Vec<String>> {
    let mut values = Vec::with_capacity(said.len());
    said.iter().try_for_each(|v| v.values(meta, c, params, &mut values))?;
    Some(values)
}

/// The rows of `rows` (their columns by the table's names) that meet every one of `checks`.
pub(crate) fn meeting(rows: RecordBatch, checks: &[Check]) -> Result<RecordBatch> {
    if checks.is_empty() || rows.num_rows() == 0 {
        return Ok(rows);
    }
    let met = met(&mut rows.clone().into(), rows.schema_ref(), checks)?;
    Ok(datafusion::arrow::compute::filter_record_batch(&rows, &BooleanArray::new(met, None))?)
}

/// Which of `rows` (their columns named by `schema`) meet every one of `checks`, each column compared as it is held
/// (`Cell::compares`).
fn met(rows: &mut crate::unread::Unread, schema: &datafusion::arrow::datatypes::Schema, checks: &[Check]) -> Result<BooleanBuffer> {
    let mut met = BooleanBuffer::new_set(rows.rows);
    for check in checks {
        let cell = &mut rows.cells[schema.index_of(check.column())?];
        let is = match check {
            Check::Null(_, none) => {
                let held = cell.array.logical_nulls().map_or_else(|| BooleanBuffer::new_set(rows.rows), |n| n.inner().clone());
                if *none { !&held } else { held }
            }
            Check::Any(_, values) => {
                let values = in_type_of(&cell.of, values)?;
                let mut any = BooleanBuffer::new_unset(rows.rows);
                for v in (0..values.len()).filter(|v| values.is_valid(*v)) {
                    any = &any | &cell.compares(Operator::Eq, &values.slice(v, 1))?;
                }
                any
            }
            // (a file of before the column's type was changed holds it as it was: a value that type can't hold is compared all the same)
            Check::Than(_, op, value) if cell.of == *value.data_type() => cell.compares(*op, value)?,
            Check::Than(_, op, value) => crate::unread::Cell::from(cast(&cell.read(None)?, value.data_type())?).compares(*op, value)?,
        };
        met = &met & &is;
    }
    Ok(met)
}

/// `rows` (their columns by the table's names) sorted by `order`'s columns, each in its direction, NULLs where it says
/// (`Order::by`); which of two rows of the same values comes first isn't said, as SQL doesn't.
fn ordered(rows: RecordBatch, order: &[Order]) -> Result<RecordBatch> {
    if order.is_empty() || rows.num_rows() < 2 {
        return Ok(rows);
    }
    let column = |o: &Order| Ok(SortColumn { values: rows.column_by_name(&o.col).with_context(|| format!("no column {}", o.col))?.clone(), options: Some(o.by) });
    let by = order.iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok(take_record_batch(&rows, &lexsort_to_indices(&by, None)?)?)
}

/// The most keys one batched lookup takes (`found_many`, `held_many`): more are one query, where the keys as a table of their own
/// let the files' key ranges prune.
pub(crate) const BATCH: usize = 1_000;

/// Can `keys` keys of `meta`'s table be looked up at once (`found_many`, `held_many`), each a point read of the log tail and the
/// files whose key ranges hold it: a table with ids and no `order`, a key of types it reads back from text (whole numbers and text),
/// and at most `BATCH` keys (more are one query).
pub(crate) fn batched(meta: &TableMeta, keys: usize) -> bool {
    let read_back = |t: &str| matches!(t, "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64" | "Utf8");
    meta.ids && meta.order.is_none() && keys <= BATCH && !meta.key.is_empty() && meta.key.iter().all(|k| meta.columns().any(|(c, t)| c == k && read_back(t)))
}

/// Typed keys (`typed`) as the key's columns, one row per key, as `found_many` takes them.
pub(crate) fn columns<'a>(keys: impl Iterator<Item = &'a Vec<ScalarValue>> + Clone) -> Result<Vec<ArrayRef>> {
    (0..keys.clone().next().map_or(0, Vec::len)).map(|c| Ok(ScalarValue::iter_to_array(keys.clone().map(|k| k[c].clone()))?)).collect()
}

/// A SQL point query: exactly `SELECT <columns or *> FROM <upsert table> [alias] WHERE <key> = <value>
/// [AND …] [LIMIT n]` naming every key column, and nothing else, a column by its name alone or after its table's. The value may be
/// a literal or a parameter (`$1`: a prepared statement's, whose columns and parameter types are known without planning), or any of
/// a list (`id IN (1, 2)`, `id = ANY($1)`: `batched`). It may ask more of the row (`AND deleted_at IS NULL`, `Asked`), and in place of
/// columns for a number, `SELECT 1`: is there such a row.
#[derive(Clone)]
pub struct Point {
    pub table: String,
    pub meta: Arc<TableMeta>,
    pub names: Vec<String>,      // the columns it returns
    pub shown: Vec<String>,      // what its answer calls them (`SELECT name AS n`: n)
    gives: Gives,                // what its answer is in place of columns (`names` is empty), or none of that
    pub asked: Asked,            // the key, and what else its row is to meet
    order: Vec<Order>,           // how its rows are sorted (`ORDER BY`), in the order they are sorted by
    limit: Option<Said>,         // (a page that leaves a row out is SQL's: `sought`)
    offset: Option<Said>,
    schema: datafusion::arrow::datatypes::SchemaRef, // its answer's columns (`shown`), made once here, not per lookup
    read: datafusion::arrow::datatypes::SchemaRef,   // the columns it reads, by their table's names, as the same types: `names`, then those it asks more of, then the order's
    rest: Arc<Rest>,             // (a by-column point's: whether to look at all)
    places: crate::pg_types::Places, // which of its table's columns each is, as Postgres's catalog numbers them
    pub uses: crate::history::Columns, // (`named`, as the history keeps them)
}

/// What a point's answer is in place of its columns: nothing (the columns of `names`), a number in every row (`SELECT 1`, the
/// bool: does the statement name it), or the count of its rows (`SELECT count(*)`, the bool: does it name it). A count is for
/// a by-column point only (`by_column`): a count by key is SQL's, whose checks may warn or refuse it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Gives { Columns, Number(i64, bool), Count(bool) }

/// One column the rows are sorted by (`ORDER BY`): `by` is its direction and NULLs' place, `said` whether the statement says
/// where the NULLs go (`unsure`).
#[derive(Clone, Debug)]
struct Order { col: String, by: SortOptions, said: bool }

impl Point {
    /// A point query's plan, with its answer's and read columns made now, so a lookup builds its answer with no schema to
    /// make. An error means SQL answers the statement (`point_of`).
    fn new(table: String, meta: Arc<TableMeta>, names: Vec<String>, shown: Vec<String>, asked: Asked, order: Vec<Order>) -> Result<Point> {
        let types: HashMap<&str, &str> = meta.columns().collect();
        let reads: Vec<String> = names.iter().chain(asked.rest.iter().map(|(c, _)| c)).chain(order.iter().map(|o| &o.col)).cloned().collect();
        let schema_of = |labels: &[String]| -> Result<datafusion::arrow::datatypes::SchemaRef> {
            let columns = reads.iter().zip(labels).map(|(c, n)| Ok((n.clone(), types.get(c.as_str()).with_context(|| format!("column {c} isn't in its table"))?.to_string())))
                .collect::<Result<Vec<_>>>()?;
            crate::answer::schema(&columns)
        };
        let (schema, read) = (schema_of(&shown)?, schema_of(&reads)?);
        // (a column of a column type's is marked as one, as a plan's is: an INET shows as its text, Arrow says a uuid's type; `read` stays as
        // the row is read)
        let schema = crate::column_types::typed(schema, |n| shown.iter().position(|s| s == n).and_then(|i| meta.held_of(&names[i])));
        let place = place_in(&table, &meta);
        let places = names.iter().map(|n| place(n)).collect();
        let p = Point { table, meta, names, shown, gives: Gives::Columns, asked, order, limit: None, offset: None, schema, read, rest: Default::default(), places, uses: Default::default() };
        let uses = p.named().map(|c| (p.table.clone(), c.to_string())).collect();
        Ok(Point { uses: Arc::new(uses), ..p })
    }

    /// It, asking for the number `n`, called `name` (`alone`), in place of columns.
    fn asking(self, n: i64, (named, name): (bool, String)) -> Point {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![datafusion::arrow::datatypes::Field::new(&name, DataType::Int64, false)]));
        Point { gives: Gives::Number(n, named), schema, shown: vec![name], places: Arc::new([None]), ..self }
    }

    /// It, counting its rows, called `name` (`alone`), in place of columns.
    fn counting(self, (named, name): (bool, String)) -> Point {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![datafusion::arrow::datatypes::Field::new(&name, DataType::Int64, false)]));
        Point { gives: Gives::Count(named), schema, shown: vec![name], places: Arc::new([None]), ..self }
    }

    /// Its answer's columns.
    pub fn schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { Ok(self.schema.clone()) }

    /// What it holds of its own, as the node's line counts it (its table's meta is the catalog's, shared).
    fn bytes(&self) -> usize {
        let text = |s: &String| 24 + s.len();
        std::mem::size_of::<Point>() + self.table.len() + self.names.iter().chain(&self.shown).map(text).sum::<usize>()
            + self.asked.bytes(&self.meta) + schema_bytes(&self.schema) + schema_bytes(&self.read)
            + std::mem::size_of_val(&*self.places) + self.uses.iter().map(|(t, c)| 48 + t.len() + c.len()).sum::<usize>() + self.order.iter().map(|o| 24 + o.col.len()).sum::<usize>()
    }

    /// Which types its columns are (`pg_types`: a uuid, json, jsonb, varchar(n) or named enum): its table's own, by name.
    pub fn types(&self) -> Vec<Option<crate::pg_types::Ty>> {
        match self.gives {
            Gives::Columns => self.names.iter().map(|n| self.meta.col(n).and_then(crate::host::held)).collect(),
            _ => vec![None],
        }
    }

    /// What its columns are to the Postgres door, as `scope` reads its table: one granted some of its columns alone is told no
    /// places, since its catalog numbers those (`pg_catalog::relation_oid`). A number or a count is named as Postgres names
    /// it: `?column?` for `SELECT 1`, `count` for `count(*)`, else the alias it has.
    pub fn shape(&self, scope: &crate::rights::Scope) -> crate::pg_types::Shape {
        let places = if scope.columns(&self.table) == Some(None) { self.places.clone() } else { Default::default() };
        match self.gives {
            Gives::Number(_, false) => crate::pg_types::Shape::nameless(),
            Gives::Number(_, true) => crate::pg_types::Shape::named(&self.shown[0]),
            Gives::Count(false) => crate::pg_types::Shape::named("count"),
            Gives::Count(true) => crate::pg_types::Shape::named(&self.shown[0]),
            Gives::Columns => crate::pg_types::Shape::unnamed(self.types(), places),
        }
    }

    /// The columns its statement names: those it returns, those its rows are found by, and those they are sorted by.
    pub fn named(&self) -> impl Iterator<Item = &str> {
        let key = if self.by_column() { &[][..] } else { &self.meta.key[..] };
        self.names.iter().chain(key).chain(self.asked.rest.iter().map(|(c, _)| c)).chain(self.order.iter().map(|o| &o.col)).map(String::as_str)
    }

    /// Whether `scope` may read its key and every column it names, or, where steps were put together into it, all of its table: a plan
    /// of the steps says which of the columns that they name need them.
    fn readable(&self, scope: &crate::rights::Scope) -> bool { if self.asked.steps { scope.reads_all(&self.table) } else { scope.reads(&self.table, self.meta.key.iter().map(String::as_str).chain(self.named())) } }

    /// Is it a point by another column than a key (`point_of`): a condition that names no key, or not all of them, which
    /// `serve::by_column` answers and no key lookup does.
    pub fn by_column(&self) -> bool { self.asked.key.is_empty() }

    /// Is its answer the count of its rows?
    fn counts(&self) -> bool { matches!(self.gives, Gives::Count(_)) }

    /// Its answer where that is a count (`counts`), of `n` rows.
    fn counted(&self, n: usize) -> Result<RecordBatch> { Ok(RecordBatch::try_new(self.schema.clone(), vec![Arc::new(Int64Array::from(vec![n as i64]))])?) }

    /// Does it sort its rows by a column whose NULLs' place the statement doesn't say? A session's own setting of that
    /// place is SQL's to say then (`set::any`).
    pub fn unsure(&self) -> bool { self.order.iter().any(|o| !o.said) }

    /// Does it pay to look for the rows that meet `checks` before a plan reads them (`by_column::pays`)?
    pub(crate) fn pays(&self, checks: &[Check]) -> bool { by_column::pays(&self.rest, &self.meta, checks) }

    /// Its LIMIT and OFFSET as `params` give them: how many rows it skips, and at most how many it returns (None: all). None
    /// for a number that is negative or not a number.
    pub fn cut(&self, params: &HashMap<String, serde_json::Value>) -> Option<(usize, Option<usize>)> {
        let count = |v: &Said| usize::try_from(v.count(params)?).ok();
        let skip = match &self.offset { Some(o) => count(o)?, None => 0 };
        let at = match &self.limit { Some(l) => Some(count(l)?), None => None };
        Some((skip, at))
    }

    /// The values of its key and of what its rows are to meet, as `checks` (`Asked::checks`), its parameters from `params`.
    pub fn checks(&self, params: &HashMap<String, serde_json::Value>) -> Option<Vec<Check>> { self.asked.checks(&self.meta, params) }

    /// What it asks for (`Asked::sought`), its parameters' values taken from `params`. None when SQL answers it: that, or a LIMIT or an
    /// OFFSET that may leave a row out.
    pub fn sought(&self, params: &HashMap<String, serde_json::Value>) -> Option<Sought> {
        let sought = self.asked.sought(&self.meta, params)?;
        let whole = self.limit.as_ref().map_or(true, |n| n.count(params).is_some_and(|n| n >= sought.keys.len() as i64)) && self.offset.as_ref().map_or(true, |n| n.count(params) == Some(0));
        whole.then_some(sought)
    }

    /// Rows of its table (their columns by the table's names, as `lookup_versioned` or a transaction gives them) as its answer: those
    /// that meet `checks`, its columns by name (a row from before an ADD COLUMN lacks one), under the names its answer gives them.
    pub fn shaped(&self, rows: &RecordBatch, checks: &[Check]) -> Result<RecordBatch> {
        // (a number reads no column, unless its rows are sorted by one)
        let reads_none = matches!(self.gives, Gives::Number(..)) && self.order.is_empty();
        let read = match (reads_none, checks) {
            (true, []) => rows.clone(),
            _ => ordered(meeting(crate::query::conform(rows, &self.read)?, checks)?, &self.order)?,
        };
        let columns = match self.gives {
            Gives::Number(n, _) => vec![Arc::new(Int64Array::from(vec![n; read.num_rows()])) as ArrayRef],
            Gives::Count(_) => return self.counted(read.num_rows()),
            Gives::Columns => read.columns()[..self.names.len()].to_vec(),
        };
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    /// The rows a by-column look found (`by_column::rows`; their columns by the table's names, as its queries read them) as its
    /// answer: sorted, its columns under the names it gives them, typed and marked as a plan's.
    fn looked_up(&self, rows: RecordBatch) -> Result<RecordBatch> {
        if self.gives != Gives::Columns {
            return self.shaped(&rows, &[]);
        }
        let rows = ordered(rows, &self.order)?;
        let of = |(c, n): (&String, &String)| {
            let i = rows.schema_ref().index_of(c)?;
            Ok((rows.schema_ref().field(i).clone().with_name(n), rows.column(i).clone()))
        };
        let (fields, columns): (Vec<_>, Vec<_>) = self.names.iter().zip(&self.shown).map(of).collect::<Result<Vec<_>>>()?.into_iter().unzip();
        Ok(RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(fields)), columns)?)
    }

    /// Does its statement sort its rows?
    pub fn sorts(&self) -> bool { !self.order.is_empty() }

    /// The rows there are of `keys` that meet `checks` (`sought`), in the keys' order: as its columns.
    pub async fn rows(&self, lake: &Lake, sought: &Sought) -> Result<RecordBatch> {
        match sought.keys.as_slice() {
            [] => Ok(RecordBatch::new_empty(self.schema()?)),
            [key] => match found_one(lake, &self.table, &self.meta, &key.value).await? {
                Some(h) => self.shaped(&h.rows().slice(h.at(), 1), &sought.checks),
                None => Ok(RecordBatch::new_empty(self.schema()?)),
            },
            keys => self.shaped(&found_many(lake, &self.table, &self.meta, &columns(keys.iter().map(|k| &k.value))?, &self.read).await?.0, &sought.checks),
        }
    }
}

/// What `worked_out` keeps of a statement answered without a plan of its own: a point's, a join by key's (`joined`), or one worked out
/// over the rows of either (`worked`), whose columns are known as it runs (`plan` gives none).
#[derive(Clone)]
pub enum Plan {
    Point(Arc<Point>),
    Joined(Arc<joined::Joined>),
    Worked(Arc<worked::Worked>),
}

impl Plan {
    /// The point, a join's first table's, or that of the rows a statement is worked out over.
    pub fn first(&self) -> &Point {
        match self {
            Plan::Point(p) => p,
            Plan::Joined(j) => &j.first,
            Plan::Worked(w) => w.rows.first(),
        }
    }

    /// The tables it reads.
    pub fn tables(&self) -> Vec<String> {
        match self {
            Plan::Joined(j) => j.tables().cloned().collect(),
            Plan::Point(p) => vec![p.table.clone()],
            Plan::Worked(w) => w.rows.tables(),
        }
    }

    /// It, with its first table's condition `asked` in place of the one it has (`by_form`).
    fn with(&self, asked: Asked) -> Plan {
        match self {
            Plan::Point(p) => Plan::Point(Arc::new(Point { asked, ..p.as_ref().clone() })),
            Plan::Joined(j) => Plan::Joined(Arc::new(j.with_asked(asked))),
            Plan::Worked(w) => Plan::Worked(Arc::new(w.with(asked))),
        }
    }

    /// What it holds of its own, as the node's line counts it.
    fn bytes(&self) -> usize {
        match self {
            Plan::Point(p) => p.bytes(),
            Plan::Joined(j) => j.bytes(),
            Plan::Worked(w) => w.bytes(),
        }
    }

    /// Its answer's columns.
    pub fn schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> {
        match self {
            Plan::Joined(j) => Ok(j.schema()),
            _ => self.first().schema(),
        }
    }

    /// What its columns are to the Postgres door, as `scope` reads its tables (`Point::shape`).
    pub fn shape(&self, scope: &crate::rights::Scope) -> crate::pg_types::Shape {
        match self {
            Plan::Joined(j) => j.shape(scope),
            _ => self.first().shape(scope),
        }
    }

    /// Its parameters' types (`$1`…, in order), as the columns they stand for (or a list of them), a LIMIT's and an OFFSET's as a whole number's.
    pub fn parameters(&self, sql: &str) -> Vec<DataType> {
        let first = self.first();
        let asked: Vec<(&TableMeta, &Asked)> = match self {
            Plan::Joined(j) => j.asked().collect(),
            _ => vec![(&first.meta, &first.asked)],
        };
        let n = (1..).take_while(|i| sql.contains(&format!("${i}"))).count();
        let mut out = vec![DataType::Utf8; n];
        let mut sent = |v: &Said, t: DataType| {
            let Said::Sent { name: p, each, .. } = v else { return };
            if let Some(slot) = p.parse::<usize>().ok().and_then(|i| out.get_mut(i.checked_sub(1)?)) {
                *slot = if *each { DataType::new_list(t, true) } else { t };
            }
        };
        [&first.limit, &first.offset].into_iter().flatten().for_each(|v| sent(v, DataType::Int64));
        for (meta, asked) in asked {
            let types: HashMap<&str, &str> = meta.columns().collect();
            asked.said(meta).for_each(|(c, v)| sent(v, types.get(c).and_then(|t| crate::answer::dtype(t).ok()).unwrap_or(DataType::Utf8)));
        }
        out
    }

    /// Whether `scope` may read all of it: each table's key and the columns it names (`point`).
    pub fn readable(&self, scope: &crate::rights::Scope) -> bool {
        match self {
            Plan::Joined(j) => j.readable(scope),
            Plan::Point(p) => p.readable(scope),
            Plan::Worked(w) => w.rows.readable(scope),
        }
    }
}

/// `sql` as a point query, if it is one (`Point`) the request being served may read (`rights::Scope::reads`: a user
/// granted some tables, every column it returns and its key's; SQL refuses the rest, naming the column). Worked out once
/// per version of what it reads (its table's entry, `Catalog::seen`; the catalog's version where that isn't known), for
/// everyone. Not per `visible()`, which only the log's segments move: an `ALTER TABLE` or a tiering round changes the
/// table's entry, and leaves no kept `Point` with the table's old columns and files. A node whose catalog has no version
/// (a follower between seeds) works it out each time.
pub async fn point(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<Arc<Point>>> {
    Ok(match plan(lake, sql, scope).await? {
        Some(Plan::Point(p)) => Some(p),
        _ => None,
    })
}

/// `sql` as a statement answered without a plan whose columns are known before it runs (`Plan`: a point, or a join by key), if the
/// request being served may read all of it (`Plan::readable`). Worked out as `point` says.
pub async fn plan(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<Plan>> {
    Ok(found(lake, sql, scope).await?.filter(|p| !matches!(p, Plan::Worked(_))))
}

/// `plan`, or a statement worked out over the rows found (`worked`).
pub(crate) async fn found(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<Plan>> {
    Ok(worked_out(lake, sql).await?.filter(|p| p.readable(scope)))
}

/// Whether `sql` may be one of these, by its first word: a SELECT, or one written in steps (`steps`).
fn reads(sql: &str) -> bool {
    let head = sql.trim_start();
    ["select", "with"].iter().any(|w| head.get(..w.len()).is_some_and(|h| h.eq_ignore_ascii_case(w)))
}

async fn worked_out(lake: &Lake, sql: &str) -> Result<Option<Plan>> {
    if !reads(sql) {
        return Ok(None); // (most statements: no parse)
    }
    let Some(now) = lake.cat.version() else { return Box::pin(plan_of(lake, sql)).await };
    let plans = lake.state::<PointPlans>()?;
    if let Some((kept, p)) = plans.0.lock().unwrap().get(sql) {
        if kept.holds(&lake.cat, now) {
            return Ok(p.clone());
        }
    }
    // (a text that differs from one worked out only in its literals: the same plan, with its key's values from these)
    let shape = form(sql).filter(|(_, lits)| !lits.is_empty()); // (none: the exact text's plan covers it)
    let forms = lake.state::<PointForms>()?;
    if let Some((f, lits)) = &shape {
        if let Some(p) = by_form(lake, &forms, f, lits, now) {
            return Ok(Some(p));
        }
    }
    // (boxed: its trees and its reads of the catalog would be in the future of every lookup, which finds its plan kept)
    let p = Box::pin(plan_of(lake, sql)).await?;
    // (a plan holds its table's columns and files, which its entry says: the rows are read live, so only the entry keeps it)
    let kept = match &p {
        Some(p) => lake.cat.seen(p.tables(), crate::store::Part::Entries, now).map(crate::store::KeptBy::Seen).unwrap_or(crate::store::KeptBy::At(now)),
        None => crate::store::KeptBy::At(now),
    };
    let bytes = 64 + sql.len() + p.as_ref().map_or(0, |p| p.bytes());
    let left = plans.0.lock().unwrap().put(sql.to_string(), (kept.clone(), p.clone()), bytes);
    drop(left); // (after the lock)
    if let (Some((f, lits)), Some(p)) = (&shape, &p) {
        if let Some(slots) = p.first().asked.slots(&p.first().meta, lits) {
            let bytes = 64 + f.len() + p.bytes() + 8 * slots.len();
            let left = forms.0.lock().unwrap().put(f.clone(), (kept, p.clone(), slots), bytes);
            drop(left); // (after the lock)
        }
    }
    Ok(p)
}

/// The plan kept under a text's `form` (`PointForms`), with its values from the text's literals `lits`, if the plan
/// still holds. A copy with its values replaced: the kept plan itself is not touched.
fn by_form(lake: &Lake, forms: &PointForms, form: &str, lits: &[&str], now: u64) -> Option<Plan> {
    let mut map = forms.0.lock().unwrap();
    let (kept, p, slots) = map.get(form)?;
    if !kept.holds(&lake.cat, now) {
        return None;
    }
    let asked = p.first().asked.refilled(&p.first().meta, slots, lits)?;
    Some(p.with(asked))
}

/// The statements `point` worked out on a lake, by statement, with what each was worked out from (`KeptBy`: the versions
/// of its table's entry, or the catalog's version): the newest 4096, each charged its statement and plan to the lake's
/// line, which takes them back when it needs the memory (`cache_bytes{cache="point_plans"}`).
pub struct PointPlans(Arc<Mutex<ByteLru<String, (crate::store::KeptBy, Option<Plan>)>>>);

#[cfg(test)]
impl PointPlans {
    /// Was `sql` worked out as a point query (`point`), exactly as written?
    pub fn holds(&self, sql: &str) -> bool { self.0.lock().unwrap().get(sql).is_some_and(|(_, p)| matches!(p, Some(Plan::Point(_)))) }
}

impl crate::lake_state::LakeState for PointPlans {
    const NAME: &'static str = "point_plans";
    const ABOUT: &'static str = "the statements worked out as point queries, with the versions of their tables' entries each was worked out at";

    fn make() -> Self { PointPlans(Arc::new(Mutex::new(ByteLru::new(usize::MAX).with_count(4096)))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self.0.clone()) }
}

/// The point queries worked out, by their text's form (`form`: its literals taken out), with the plan, and the slot of each
/// value's literal (`slots`): a text that differs only in its values needs no parse. The newest 1024, charged
/// to the lake's line like `PointPlans`.
pub struct PointForms(Arc<Mutex<ByteLru<String, (crate::store::KeptBy, Plan, Vec<usize>)>>>);

impl crate::lake_state::LakeState for PointForms {
    const NAME: &'static str = "point_forms";
    const ABOUT: &'static str = "the point queries worked out, by their text's form (its literals taken out), so a text that differs only in its values needs no parse";

    fn make() -> Self { PointForms(Arc::new(Mutex::new(ByteLru::new(usize::MAX).with_count(1024)))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self.0.clone()) }
}

/// Each of a lake's tables' `Tail`, by table: the newest 16 tables', each charged its index to the lake's line, which
/// takes them back when it needs the memory (`cache_bytes{cache="tail_keys"}`).
pub struct TailKeys(Arc<Mutex<ByteLru<String, Arc<Mutex<Tail>>>>>);

impl crate::lake_state::LakeState for TailKeys {
    const NAME: &'static str = "tail_keys";
    const ABOUT: &'static str = "each table's rows in the log since its files, indexed by key for lookups";

    fn make() -> Self { TailKeys(Arc::new(Mutex::new(ByteLru::new(usize::MAX).with_count(16)))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self.0.clone()) }
}

/// `sql` as a statement answered without a plan, if it is one: a point (`point_read`), a join by key (`joined`), or one worked out over the
/// rows of either (`worked`). Nothing but these parts: the statement must print back as exactly them.
pub(crate) async fn plan_of(lake: &Lake, sql: &str) -> Result<Option<Plan>> {
    if !reads(sql) || !sql.to_lowercase().contains(" where ") {
        return Ok(None); // (most statements: no parse)
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Ok(None) }; // (the statement's looks parsed it already: `parsed.rs`)
    let (Some(stmt), true) = (stmts.pop(), stmts.is_empty()) else { return Ok(None) };
    match steps::merged(&stmt) {
        Some(one) => Ok(plan_of_one(lake, &one).await?.map(|p| p.with(Asked { steps: true, ..p.first().asked.clone() }))),
        None => plan_of_one(lake, &stmt).await,
    }
}

/// `plan_of` of a statement with no steps.
async fn plan_of_one(lake: &Lake, stmt: &datafusion::sql::sqlparser::ast::Statement) -> Result<Option<Plan>> {
    use datafusion::sql::sqlparser::ast::*;
    let Statement::Query(q) = stmt else { return Ok(None) };
    let SetExpr::Select(s) = q.body.as_ref() else { return Ok(None) };
    let ([from, more @ ..], Some(filter)) = (s.from.as_slice(), &s.selection) else { return Ok(None) };
    if !from.joins.iter().all(|j| joined::taken(j).is_some()) || more.iter().any(|t| !t.joins.is_empty()) {
        return Ok(None);
    }
    let items = s.projection.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let paged = q.limit_clause.as_ref().map(|l| l.to_string()).unwrap_or_default();
    let sorted = q.order_by.as_ref().map(|o| format!(" {o}")).unwrap_or_default();
    let tables = s.from.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
    let printed = stmt.to_string();
    let bare = printed == format!("SELECT {items} FROM {tables} WHERE {filter}{sorted}{paged}");
    let alone = from.joins.is_empty() && more.is_empty();
    let distinct = s.distinct.as_ref().map(|d| format!("{d} ")).unwrap_or_default();
    let grouped = match &s.group_by { GroupByExpr::Expressions(by, _) if by.is_empty() => String::new(), by => format!(" {by}") };
    let having = s.having.as_ref().map(|h| format!(" HAVING {h}")).unwrap_or_default();
    if !bare && printed != format!("SELECT {distinct}{items} FROM {tables} WHERE {filter}{grouped}{having}{sorted}{paged}") {
        return Ok(None);
    }
    let Some(read) = read_of(lake, &from.relation).await? else { return Ok(None) };
    if alone && bare {
        if let Some(p) = point_read(read.clone(), q, s, filter) {
            return Ok(Some(Plan::Point(Arc::new(p))));
        }
    }
    // (a join reads its tables one after another: the catalog's version tells whether any changed meanwhile, `unplanned`)
    if !alone && lake.cat.version().is_none() {
        return Ok(None);
    }
    let Some(named) = joined::Named::of(lake, read, &from.joins, more).await? else { return Ok(None) };
    let ways = named.ways(filter);
    if !alone && bare {
        for way in &ways {
            if let Some(j) = way.joined(q, s)? {
                return Ok(Some(Plan::Joined(Arc::new(j))));
            }
        }
    }
    for way in &ways {
        if let Some(w) = worked::Worked::of(way, stmt)? {
            return Ok(Some(Plan::Worked(Arc::new(w))));
        }
    }
    Ok(None)
}

#[cfg(test)]
pub(crate) async fn point_of(lake: &Lake, sql: &str) -> Result<Option<Point>> {
    Ok(match plan_of(lake, sql).await? {
        Some(Plan::Point(p)) => Some(p.as_ref().clone()),
        _ => None,
    })
}

/// A table a statement reads: its name, what its columns may be named after (`known_as`), and its entry.
#[derive(Clone)]
pub(super) struct Read {
    pub table: String,
    pub from: Vec<String>,
    pub meta: Arc<TableMeta>,
}

/// The table `factor` names, one a lookup answers (`pointable`). None: anything else, or one written with more than a name and an
/// alias (a sample, a version, a hint, arguments).
pub(super) async fn read_of(lake: &Lake, factor: &datafusion::sql::sqlparser::ast::TableFactor) -> Result<Option<Read>> {
    use datafusion::sql::sqlparser::ast::TableFactor;
    let TableFactor::Table { name, alias, .. } = factor else { return Ok(None) };
    let called = alias.as_ref().map(|a| format!(" {a}")).unwrap_or_default();
    if factor.to_string() != format!("{name}{called}") {
        return Ok(None);
    }
    // (a table's name, its schema's before it or not, `public.t` being t as everywhere: `ddl::resolve`)
    let table = match parts(name).as_deref() {
        Some(by) if by.iter().any(|p| p.contains('.')) => return Ok(None), // (`"s.t"` is one name, and no table's)
        Some([t]) => t.clone(),
        Some([s, t]) => crate::text::join(s, t),
        _ => return Ok(None),
    };
    let Some(from) = known_as(&table, alias.as_ref()) else { return Ok(None) };
    let Some(meta) = lake.cat.meta(&table_key(&table)).await? else { return Ok(None) };
    if !pointable(&meta) {
        return Ok(None);
    }
    Ok(Some(Read { table, from, meta }))
}

/// The point a statement reads `read`'s table by, if it is one (`plan_of`): its condition, its page, its answer and its sort.
fn point_read(read: Read, q: &datafusion::sql::sqlparser::ast::Query, s: &datafusion::sql::sqlparser::ast::Select, filter: &datafusion::sql::sqlparser::ast::Expr) -> Option<Point> {
    let Read { table, from, meta } = read;
    let (asked, limit, offset) = asks(&meta, &from, filter, q.limit_clause.as_ref())?;
    let (one, counted) = (numeral(&s.projection), counting(&s.projection));
    if asked.several() && (one.is_some() || counted.is_some() || !batched(&meta, 1)) {
        return None;
    }
    let by_column = asked.key.is_empty(); // (a point by another column names no key)
    // (a count is SQL's by key: its checks may warn of or refuse it; and a page or a sort of one counts what SQL has to cut)
    if counted.is_some() && (!by_column || q.order_by.is_some() || limit.is_some() || offset.is_some()) {
        return None;
    }
    let answer = match (&one, &counted) {
        (None, None) => answered(&meta, &from, &s.projection),
        _ => Some((vec![], vec![])), // (a number or a count reads no column of the answer)
    };
    let (names, shown) = answer?;
    let order = order_of(&meta, q.order_by.as_ref(), |e| sort_column(&names, &shown, &from, e))?;
    // (a key lookup's rows are one key's, or a few keys': a sort by a key column is the keys' own order; by another column
    // it is SQL's, as it was)
    if !by_column && order.iter().any(|o| !meta.key.contains(&o.col)) {
        return None;
    }
    let point = Point::new(table, meta, names, shown, asked, order).ok().map(|p| Point { limit, offset, ..p })?;
    Some(match (one, counted) {
        (Some((n, name)), _) => point.asking(n, name),
        (None, Some(name)) => point.counting(name),
        (None, None) => point,
    })
}

/// What a statement's condition and page ask of `meta`'s rows (`point_asked`, `page`): the key's values or what else they must
/// meet, and the LIMIT and OFFSET. A parameter that is both a key's value and a page's is SQL's to type, so None.
pub(super) fn asks(meta: &TableMeta, from: &[String], filter: &datafusion::sql::sqlparser::ast::Expr, limit: Option<&datafusion::sql::sqlparser::ast::LimitClause>) -> Option<(Asked, Option<Said>, Option<Said>)> {
    let asked = point_asked(meta, from, filter)?;
    let (lim, off) = page(limit, asked.key.is_empty())?;
    // (one parameter in two places, a key's and a page's, has the type of one of them: SQL says which)
    let mut sent = std::collections::HashSet::new();
    if !asked.said(meta).map(|(_, v)| v).chain([&lim, &off].into_iter().flatten()).all(|v| match v {
        Said::Sent { name, .. } => sent.insert(name.clone()),
        Said::Is(_) => true,
    }) {
        return None;
    }
    Some((asked, lim, off))
}

/// The column a sort item names, for a statement that reads one table (`order_of`): an answer's column of that name, if it has
/// one alone, else the table's own; or the column after the table's name.
fn sort_column(names: &[String], shown: &[String], from: &[String], e: &datafusion::sql::sqlparser::ast::Expr) -> Option<String> {
    use datafusion::sql::sqlparser::ast::Expr;
    match e {
        Expr::Identifier(n) => {
            let n = crate::text::ident(n);
            let mut of = shown.iter().zip(names).filter(|(s, _)| **s == n).map(|(_, c)| c);
            match (of.next(), of.next()) {
                (Some(c), None) => Some(c.clone()),
                (None, _) => Some(n),
                _ => None, // (two of the answer's columns have the name: SQL says which, or refuses it)
            }
        }
        Expr::CompoundIdentifier(_) => column(from, e),
        _ => None,
    }
}

/// The places of `table`'s columns, as Postgres numbers them (`Point::new`): the table's catalog number, and each column's position
/// among those listed.
pub(super) fn place_in(table: &str, meta: &TableMeta) -> impl Fn(&str) -> Option<crate::pg_trace::Place> {
    let oid = crate::pg_catalog::table_oid(table);
    let listed: Vec<String> = meta.sql_order().into_iter().filter(|c| !meta.marker(c)).collect();
    move |n| Some((oid, listed.iter().position(|c| c == n)? as i16 + 1))
}

/// The name of the count a SELECT list is, `count(*)` or `count(*) AS n` (`alone`). None for any other list.
fn counting(items: &[datafusion::sql::sqlparser::ast::SelectItem]) -> Option<(bool, String)> {
    let (e, name) = alone(items)?;
    let is_count = matches!(e, datafusion::sql::sqlparser::ast::Expr::Function(_)) && e.to_string().eq_ignore_ascii_case("count(*)");
    is_count.then_some(name)
}

/// The one item of a list: what it is, and its name in the answer, after whether an AS gives it. With none it is headed by its own text, as
/// a plan's answer is (`headings`): `COUNT(*)`, `1`.
fn alone(items: &[datafusion::sql::sqlparser::ast::SelectItem]) -> Option<(&datafusion::sql::sqlparser::ast::Expr, (bool, String))> {
    use datafusion::sql::sqlparser::ast::SelectItem;
    match items {
        [SelectItem::UnnamedExpr(e)] => Some((e, (false, crate::text::print(e)))),
        [SelectItem::ExprWithAlias { expr, alias }] => Some((expr, (true, crate::text::ident(alias)))),
        _ => None,
    }
}

/// What a point's `ORDER BY` sorts its rows by (`Point::order`): each item a column, bare (an answer's column of that name
/// first, as SQL reads it, else the table's) or after the table's name; `ASC` or `DESC`, and `NULLS FIRST` or `LAST` where
/// the statement says it. Unsaid, NULLs are last ascending and first descending, as SQL sorts them. None for anything else
/// (a number, an expression, `ORDER BY ALL`, `WITH FILL`, `INTERPOLATE`), and for a column whose stored order isn't its
/// value's (`ordered_by_value`).
fn order_of(meta: &TableMeta, by: Option<&datafusion::sql::sqlparser::ast::OrderBy>, find: impl Fn(&datafusion::sql::sqlparser::ast::Expr) -> Option<String>) -> Option<Vec<Order>> {
    use datafusion::sql::sqlparser::ast::OrderByKind;
    let Some(by) = by else { return Some(vec![]) };
    let OrderByKind::Expressions(items) = &by.kind else { return None };
    if by.interpolate.is_some() {
        return None;
    }
    items.iter().map(|i| {
        if i.with_fill.is_some() {
            return None;
        }
        let col = find(&i.expr)?;
        let stored = meta.columns().any(|(c, _)| c == col) && !crate::text::NAMES.contains(&col.as_str()) && !meta.marker(&col);
        if !stored || !ordered_by_value(meta, &col) {
            return None;
        }
        let descending = i.options.asc == Some(false);
        let nulls_first = i.options.nulls_first.unwrap_or(descending);
        Some(Order { col, by: SortOptions { descending, nulls_first }, said: i.options.nulls_first.is_some() })
    }).collect()
}

/// Is a column's stored order its value's order, so a sort of its rows (`ordered`) is SQL's: a whole number, a decimal, a
/// boolean, a date, a timestamp, or a text that is plain or a varchar. Not a uuid, a jsonb, an enum or a float: their stored
/// order is not the order SQL sorts them by (a float's NaN and -0 sort another way).
fn ordered_by_value(meta: &TableMeta, c: &str) -> bool {
    let Some(t) = meta.columns().find(|(n, _)| *n == c).map(|(_, t)| t) else { return false };
    let typed = whole(meta, c) || t == "Boolean" || t.starts_with("Decimal") || t.starts_with("Date") || t.starts_with("Timestamp") || text(meta, c);
    typed && meta.held_of(c).map_or(true, |h| h.starts_with("varchar"))
}

/// A lookup's LIMIT and OFFSET (None: it has none). A sent one is any whole number, and a negative one is SQL's to refuse (`cut`).
/// A literal one a key lookup leaves to SQL unless it keeps every row (`Point::sought`: a LIMIT past none, an OFFSET of none);
/// a by-column point, `by_column`, answers any (`cut`).
fn page(clause: Option<&datafusion::sql::sqlparser::ast::LimitClause>, by_column: bool) -> Option<(Option<Said>, Option<Said>)> {
    use datafusion::sql::sqlparser::ast::{Expr, LimitClause, Value};
    let part = |e: Option<&Expr>, whole: fn(i64) -> bool| match e {
        None => Some(None),
        Some(Expr::Value(v)) => match &v.value {
            Value::Placeholder(p) => Some(Some(Said::Sent { name: p.trim_start_matches('$').to_string(), cast: None, each: false })),
            Value::Number(n, false) if by_column || n.parse().is_ok_and(whole) => Some(Some(Said::Is(n.clone()))),
            _ => None,
        },
        Some(_) => None,
    };
    match clause {
        None => Some((None, None)),
        Some(LimitClause::LimitOffset { limit, offset, limit_by }) if limit_by.is_empty() => Some((part(limit.as_ref(), |n| n > 0)?, part(offset.as_ref().map(|o| &o.value), |n| n == 0)?)),
        Some(_) => None,
    }
}

/// A name's parts as SQL resolves them. None: one with a part that is no name.
fn parts(name: &datafusion::sql::sqlparser::ast::ObjectName) -> Option<Vec<String>> { name.0.iter().map(|p| p.as_ident().map(crate::text::ident)).collect() }

/// What the columns of a statement that reads `table` alone may be named after (`column`): its alias where it has one, and only
/// that, as SQL reads them; else its schema and its name. None: an alias that names its columns anew.
fn known_as(table: &str, alias: Option<&datafusion::sql::sqlparser::ast::TableAlias>) -> Option<Vec<String>> {
    match alias {
        Some(a) => (a.columns.is_empty() && a.at.is_none()).then(|| vec![crate::text::ident(&a.name)]),
        None => Some(<[&str; 2]>::from(crate::text::split(table)).map(str::to_string).to_vec()),
    }
}

/// The column `e` names of the one relation a statement reads, bare or after that relation's name (`from`: `known_as`, whose
/// last part may stand alone: `kv.name`, `sales.kv.name`). None: another expression, or another relation's.
fn column(from: &[String], e: &datafusion::sql::sqlparser::ast::Expr) -> Option<String> {
    use datafusion::sql::sqlparser::ast::Expr;
    match e {
        Expr::Identifier(c) => Some(crate::text::ident(c)),
        Expr::CompoundIdentifier(parts) => {
            let (c, by) = parts.split_last()?;
            let by: Vec<String> = by.iter().map(crate::text::ident).collect();
            (!by.is_empty() && from.ends_with(&by)).then(|| crate::text::ident(c))
        }
        _ => None,
    }
}

/// The columns a lookup's `SELECT` list reads, and what its answer calls each: `*` or `kv.*`, or columns of `from` by name, bare
/// or qualified by it (`column`), each with an alias or none (`name AS n`), as SQL would answer them. None for
/// anything else (`* EXCLUDE (…)`), or two answer columns with one name: SQL answers those.
fn answered(meta: &TableMeta, from: &[String], items: &[datafusion::sql::sqlparser::ast::SelectItem]) -> Option<(Vec<String>, Vec<String>)> {
    use datafusion::sql::sqlparser::ast::*;
    let whole = match items {
        [SelectItem::Wildcard(o)] => o.to_string().is_empty(),
        [SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o)] => {
            o.to_string().is_empty() && parts(n).is_some_and(|by| from.ends_with(&by))
        }
        _ => false,
    };
    if whole {
        let all: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted").collect(); // (as `SELECT *` shows it)
        return Some((all.clone(), all));
    }
    let column = |e: &Expr| column(from, e).filter(|c| c != "_deleted" && meta.columns().any(|(n, _)| n == c));
    let (mut names, mut shown) = (vec![], vec![]);
    for i in items {
        let (c, n) = match i {
            SelectItem::UnnamedExpr(e) => (column(e)?, None),
            SelectItem::ExprWithAlias { expr, alias } => (column(expr)?, Some(crate::text::ident(alias))),
            _ => return None,
        };
        shown.push(n.unwrap_or_else(|| c.clone()));
        names.push(c);
    }
    let unique = shown.iter().collect::<std::collections::HashSet<_>>().len() == shown.len();
    (!names.is_empty() && unique).then_some((names, shown))
}

/// The one number a SELECT list is, and its name (`alone`): `SELECT 1 AS one`, which an ORM's `exists` sends.
fn numeral(items: &[datafusion::sql::sqlparser::ast::SelectItem]) -> Option<(i64, (bool, String))> {
    use datafusion::sql::sqlparser::ast::{Expr, SelectItem, Value};
    let (Expr::Value(v), name) = alone(items)? else { return None };
    // (a name that begins where the number ends is the rest of it: `1_000`, `0b11`)
    let whole = !matches!(items, [SelectItem::ExprWithAlias { alias, .. }] if alias.span.start == v.span.end);
    match &v.value {
        Value::Number(n, false) if whole => Some((n.parse().ok()?, name)),
        _ => None,
    }
}

/// A table a key lookup answers without SQL: keyed, with no merge, no renamed or moved columns, no event-time order and no
/// TTL (SQL answers those), and not tagged deprecated (a plan tells or refuses who reads one: `set::tell_checks`).
pub(crate) fn pointable(meta: &TableMeta) -> bool {
    crate::about::deprecated("", &meta.about).is_none() && !meta.key.is_empty() && meta.merge.is_empty() && !meta.mapped() && !meta.moved() && meta.order.is_none() && meta.ttl.is_none()
}

/// What a cast on a key's value leaves as it is (`$1::INTEGER`, which SQLAlchemy sends its drivers; `'…'::uuid`, psycopg's): a whole
/// number of so many bits, a text, or a uuid. Any other value is SQL's to change or refuse.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Cast { Whole(u32), Text, Uuid }

impl Cast {
    /// The cast to `t` of a value compared with column `c`, where the two are of one kind. None: SQL compares them.
    fn of(meta: &TableMeta, c: &str, t: &datafusion::sql::sqlparser::ast::DataType) -> Option<Cast> {
        use datafusion::sql::sqlparser::ast::DataType as D;
        let held = meta.held_of(c);
        match t {
            D::SmallInt(None) | D::Int2(None) if whole(meta, c) => Some(Cast::Whole(16)),
            D::Int(None) | D::Integer(None) | D::Int4(None) if whole(meta, c) => Some(Cast::Whole(32)),
            D::BigInt(None) | D::Int8(None) if whole(meta, c) => Some(Cast::Whole(64)),
            D::Text | D::Varchar(None) | D::CharacterVarying(None) if text(meta, c) && held.map_or(true, |h| h.starts_with("varchar")) => Some(Cast::Text),
            D::Uuid if held == Some("uuid") => Some(Cast::Uuid),
            _ => None,
        }
    }

    /// Is `v`, as it is written, what the cast makes of it?
    fn keeps(self, v: &str) -> bool {
        match self {
            Cast::Whole(bits) => v.parse::<i64>().is_ok_and(|n| n << (64 - bits) >> (64 - bits) == n),
            Cast::Text => true,
            Cast::Uuid => crate::pg_casts::uuid_spelled(v).is_some(),
        }
    }
}

/// Is column `c` one of text, as it is stored? And of booleans, of whole numbers, of any numbers?
fn text(meta: &TableMeta, c: &str) -> bool { meta.columns().any(|(n, t)| n == c && matches!(t, "Utf8" | "LargeUtf8" | "Utf8View")) }

fn boolean(meta: &TableMeta, c: &str) -> bool { meta.columns().any(|(n, t)| n == c && t == "Boolean") }

fn number(meta: &TableMeta, c: &str) -> bool { whole(meta, c) || meta.columns().any(|(n, t)| n == c && (t.starts_with("Float") || t.starts_with("Decimal"))) }

fn whole(meta: &TableMeta, c: &str) -> bool {
    meta.columns().any(|(n, t)| n == c && matches!(t, "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64"))
}

/// Is a value compared with column `c`, no key's, as one with a key's is: a whole number, a boolean, a text or a uuid, which a row
/// holds as a statement writes it (`spelled`)? A key's is by its own rules (`exact`); any other's is SQL's.
pub(crate) fn compared(meta: &TableMeta, c: &str) -> bool {
    whole(meta, c) || boolean(meta, c) || text(meta, c) && meta.held_of(c).map_or(true, |h| h == "uuid" || h.starts_with("varchar"))
}

/// What a point's condition asks (`plan_of`), and a write's (`sought_where`): the key's values, when it names every key column; else
/// what it asks by another column. Then the key columns it names are compared as the rest are (`compared`), and at least one of the rest must hold
/// a value (`Asks::Any`): a condition that is only NULL tests or comparisons is SQL's. None when SQL answers it.
fn point_asked(meta: &TableMeta, from: &[String], filter: &datafusion::sql::sqlparser::ast::Expr) -> Option<Asked> {
    let (mut key, mut rest, made) = conditions(meta, from, filter)?;
    if meta.key.iter().all(|k| key.contains_key(k)) {
        let key = meta.key.iter().map(|k| key.remove(k)).collect::<Option<_>>()?;
        return Some(Asked { key, rest, made, steps: false });
    }
    for k in &meta.key {
        if let Some(values) = key.remove(k) {
            if !compared(meta, k) {
                return None;
            }
            rest.push((k.clone(), Asks::Any(values)));
        }
    }
    rest.iter().any(|(_, a)| matches!(a, Asks::Any(_))).then(|| Asked { key: vec![], rest, made, steps: false })
}

/// What `filter` asks of the relation called `from` (`column`): `<key> = <value> [AND …]`, a key column once, in the spellings
/// applications' libraries give it (`"t"."id" = 5`, `(id = 5 AND 1=1)`, `id IN (5)`), or any of a list of values (`id IN (5, 6)`,
/// `id = ANY($1)`); and of any column that it holds no value, or any, or one it names (`deleted_at IS NULL`, `version = 3`,
/// `NOT archived`), another than it names (`state <> 'closed'`), or a whole number less or greater (`stock >= 1`, `id BETWEEN 5 AND 9`).
/// The key's values by column, the rest's asks, and whether a value is cast or worked out. None: any other condition.
fn conditions(meta: &TableMeta, from: &[String], filter: &datafusion::sql::sqlparser::ast::Expr) -> Option<(HashMap<String, Vec<Said>>, Vec<(String, Asks)>, bool)> {
    use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr, UnaryOperator, Value};
    let (mut key, mut rest, mut made): (HashMap<String, Vec<Said>>, Vec<(String, Asks)>, bool) = Default::default();
    let held = |e: &Expr| column(from, e).filter(|c| c != "_deleted" && meta.columns().any(|(n, _)| n == c));
    let mut stack = vec![filter];
    while let Some(e) = stack.pop() {
        let (c, values, each) = match e {
            Expr::Nested(e) => {
                stack.push(e);
                continue;
            }
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                stack.extend([left.as_ref(), right.as_ref()]);
                continue;
            }
            Expr::IsNull(c) | Expr::IsNotNull(c) => {
                rest.push((held(c)?, Asks::Null(matches!(e, Expr::IsNull(_)))));
                continue;
            }
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::IsTrue(_) | Expr::IsFalse(_) | Expr::UnaryOp { op: UnaryOperator::Not, .. } => {
                let (c, is) = match e {
                    Expr::IsTrue(c) => (c.as_ref(), true),
                    Expr::IsFalse(c) | Expr::UnaryOp { expr: c, .. } => (c.as_ref(), false),
                    c => (c, true),
                };
                rest.push((held(c).filter(|c| boolean(meta, c))?, Asks::Any(vec![Said::Is(is.to_string())])));
                continue;
            }
            Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => match (left.as_ref(), right.as_ref()) {
                (Expr::Value(l), Expr::Value(r)) if l.value == r.value && matches!(l.value, Value::Number(..)) => continue, // (`1=1`)
                (c, v) => (c, std::slice::from_ref(v), false),
            },
            Expr::BinaryOp { left, op, right } => {
                rest.push(than(meta, held(left)?, op, right)?);
                made |= !matches!(right.as_ref(), Expr::Value(_));
                continue;
            }
            Expr::Between { expr, negated: false, low, high } => {
                for (op, v) in [(BinaryOperator::GtEq, low), (BinaryOperator::LtEq, high)] {
                    rest.push(than(meta, held(expr)?, &op, v)?);
                    made |= !matches!(v.as_ref(), Expr::Value(_));
                }
                continue;
            }
            Expr::InList { expr, list, negated: false } => (expr.as_ref(), list.as_slice(), false),
            Expr::AnyOp { left, compare_op: BinaryOperator::Eq, right, .. } => (left.as_ref(), std::slice::from_ref(right.as_ref()), true),
            _ => return None,
        };
        let c = held(c)?;
        made |= values.iter().any(|v| !matches!(v, Expr::Value(_)));
        let values = values.iter().map(|v| value(meta, &c, v, each)).collect::<Option<Vec<Said>>>()?;
        if meta.key.contains(&c) {
            if key.insert(c, values).is_some() {
                return None;
            }
        } else if compared(meta, &c) {
            rest.push((c, Asks::Any(values)));
        } else {
            return None;
        }
    }
    Some((key, rest, made))
}

/// What `c <op> v` asks of column `c`: that it is another than `v`, where the two are compared as `=` compares them (`compared`), or a
/// whole number less or greater. None: any other comparison, and a column whose order is SQL's to tell (a text's, a time's).
fn than(meta: &TableMeta, c: String, op: &datafusion::sql::sqlparser::ast::BinaryOperator, v: &datafusion::sql::sqlparser::ast::Expr) -> Option<(String, Asks)> {
    use datafusion::sql::sqlparser::ast::BinaryOperator as B;
    let (op, told) = match op {
        B::NotEq => (Operator::NotEq, compared(meta, &c)),
        B::Lt => (Operator::Lt, whole(meta, &c)),
        B::LtEq => (Operator::LtEq, whole(meta, &c)),
        B::Gt => (Operator::Gt, whole(meta, &c)),
        B::GtEq => (Operator::GtEq, whole(meta, &c)),
        _ => return None,
    };
    let said = told.then(|| value(meta, &c, v, false))??;
    Some((c, Asks::Than(op, said)))
}

/// What a schema kept with a plan holds, as the node's line counts it.
pub(crate) fn schema_bytes(s: &datafusion::arrow::datatypes::Schema) -> usize { s.fields().iter().map(|f| 64 + f.name().len()).sum() }

/// What `e` says of column `c` compared with it: a literal or a parameter, cast or not. `each`: with any of the list `e` is, a
/// parameter's alone. None: SQL compares them.
fn value(meta: &TableMeta, c: &str, e: &datafusion::sql::sqlparser::ast::Expr, each: bool) -> Option<Said> {
    use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, CastKind, DataType as D, DollarQuotedString, Expr, Value};
    let (e, cast) = match e {
        Expr::Cast { kind: CastKind::Cast | CastKind::DoubleColon, expr, data_type, array: false, format: None } => {
            let t = match data_type {
                D::Array(ArrayElemTypeDef::SquareBracket(t, None)) if each => t.as_ref(),
                t if !each => t,
                _ => return None,
            };
            (expr.as_ref(), Some(Cast::of(meta, c, t)?))
        }
        e => (e, None),
    };
    let v = match e {
        Expr::Value(v) => match &v.value {
            Value::Placeholder(p) => return Some(Said::Sent { name: p.trim_start_matches('$').to_string(), cast, each }),
            _ if each => return None,
            // (a string's value, not the text it was typed as: `'O''Brien'`, `E'O\'Brien'`, `$$O'Brien$$` and
            // `N'O''Brien'` are all `O'Brien`)
            Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) | Value::NationalStringLiteral(s) | Value::DollarQuotedString(DollarQuotedString { value: s, .. }) => s.clone(),
            // (a number for a text key is compared as SQL converts the two: SQL answers it)
            Value::Number(n, false) if number(meta, c) => n.clone(),
            Value::Boolean(b) if boolean(meta, c) => b.to_string(),
            _ => return None, // (NULL, X'…', b'…', U&'…' and the like: SQL answers them)
        },
        // (a whole-number constant for an integer key, `id = 7 * 12345` or `id = -5`: its value; a value its column's
        // type can't hold is SQL's, `Asked::sought`)
        e if whole(meta, c) && !each => folded(e)?.to_string(),
        _ => return None,
    };
    // (a uuid key written another way Postgres takes, `'A0EE…'`, is looked up as the column holds it)
    cast.map_or(true, |cast| cast.keeps(&v)).then(|| spelled(meta, c, v).map(Said::Is)).flatten()
}

/// The whole number a constant `e` comes to: whole-number literals with unary `-` and `+`, `+`, `-` and `*`, in parentheses or
/// not, as SQL works them out. None for anything else (a division, a column, a parameter) or past an i64: SQL answers those.
fn folded(e: &datafusion::sql::sqlparser::ast::Expr) -> Option<i64> {
    use datafusion::sql::sqlparser::ast::{BinaryOperator as B, Expr, UnaryOperator as U, Value};
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, false) => n.parse().ok(),
            _ => None,
        },
        Expr::Nested(e) | Expr::UnaryOp { op: U::Plus, expr: e } => folded(e),
        Expr::UnaryOp { op: U::Minus, expr } => folded(expr)?.checked_neg(),
        Expr::BinaryOp { left, op, right } => {
            let (l, r) = (folded(left)?, folded(right)?);
            match op {
                B::Plus => l.checked_add(r),
                B::Minus => l.checked_sub(r),
                B::Multiply => l.checked_mul(r),
                _ => None,
            }
        }
        _ => None,
    }
}

/// A column's value as the column holds it: a uuid written another way Postgres takes (`'A0EE…'`), as its own; a jsonb
/// key as `jsonb_order::key_text` spells it, so its text matches the one the column stores. None: a jsonb
/// key that is no JSON, which SQL refuses.
pub(crate) fn spelled(meta: &TableMeta, column: &str, v: String) -> Option<String> {
    Some(match meta.col(column).and_then(|c| c.held.as_deref()) {
        Some("uuid") => crate::pg_casts::uuid_spelled(&v).unwrap_or(v),
        Some("jsonb") => crate::jsonb_order::key_text(&v)?,
        _ => v,
    })
}

/// The rows a write's `WHERE` names: by their keys; or by another column or a part of the key, which are looked for as the write is
/// worked out (`by_column::keys`), unless its form's looks gave up (`Rest`).
pub(crate) enum Named { Keys(Sought), Meeting(Vec<Check>, Arc<Rest>) }

/// What a write's `WHERE` asks for on `meta`'s table, `name` in the lake, as a point (`plan_of`) would: from the condition alone, with
/// no statement around it to parse (an UPDATE's or a DELETE's, `txn::point_change`), and parsed once for its form (`forms::asks`). None:
/// SQL's to find, or a parameter in it.
pub(crate) fn sought_where(lake: &Lake, meta: &Arc<TableMeta>, name: &str, cond: &str) -> Option<Named> {
    if !pointable(meta) {
        return None;
    }
    let (asked, rest) = crate::forms::asks(lake, meta, name, cond, || asked_where(meta, name, cond)).ok()??;
    match asked.key.is_empty() {
        true => Some(Named::Meeting(asked.checks(meta, &HashMap::new())?, rest)),
        false => sought_by(meta, || Some(asked)).map(Named::Keys),
    }
}

/// The keys named by what `asked` says a condition asks.
fn sought_by(meta: &TableMeta, asked: impl FnOnce() -> Option<Asked>) -> Option<Sought> {
    let asked = pointable(meta).then(asked)??;
    (!asked.several() || batched(meta, 1)).then(|| asked.sought(meta, &HashMap::new())).flatten()
}

/// What the condition `cond` asks of `meta`'s table, parsed.
fn asked_where(meta: &TableMeta, name: &str, cond: &str) -> Option<Asked> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(cond).ok()?;
    let filter = crate::parsed::next_expression(&mut p).ok()?;
    (p.peek_token().token == Token::EOF).then(|| point_asked(meta, &known_as(name, None)?, &filter)).flatten()
}

/// The log tail's rows of one table by the hash of their key, each hash to its newest row
/// (segment, batch, row; invariant 213). Kept per node while the table's `tiered` mark stays, and brought up to
/// date with only the segments committed since, so a lookup is one probe, not a scan of every
/// segment since the last tiering round: a table taking a few hundred small commits a second had
/// thousands to scan (1,700 lookups a second instead of 38,000). The row a hash names is checked;
/// another key of the same hash falls back to the scan.
struct Tail {
    tiered: u64,
    types: Vec<datafusion::arrow::datatypes::DataType>, // (the key's, which the hashes are of)
    upto: u64,                                           // every segment to here is in `rows`
    rows: HashMap<u64, (u64, u32, u32)>,
    segs: HashMap<u64, Arc<Segment>>,
}

impl Tail {
    /// What its index holds, as the node's line counts it: each slot of its maps (an entry and its control byte, at a
    /// table of 8 slots for each 7 entries) and the key's types; the segments are the log's, shared.
    fn bytes(&self) -> usize {
        fn slots<K, V>(m: &HashMap<K, V>) -> usize { m.capacity() * (std::mem::size_of::<(K, V)>() + 1) * 8 / 7 }
        std::mem::size_of::<Tail>() + self.types.len() * std::mem::size_of::<datafusion::arrow::datatypes::DataType>() + slots(&self.rows) + slots(&self.segs)
    }
}

const KEYS: datafusion::common::hash_utils::RandomState = datafusion::common::hash_utils::RandomState::with_seed(0);

/// Each row's hash of its key columns, as `types` (the keys' types: a log row's columns are cast to them, as the keys are).
fn hashes(batch: &RecordBatch, names: &[&str], types: &[DataType]) -> Result<Vec<u64>> {
    let cols = names.iter().zip(types).map(|(c, t)| -> Result<ArrayRef> {
        let col = batch.column_by_name(c).context("key column missing")?;
        Ok(if col.data_type() == t { col.clone() } else { cast(col, t)? })
    }).collect::<Result<Vec<_>>>()?;
    hash_columns(&cols)
}

/// Each row's hash over the key columns `cols` (`KEYS`): equal keys of one type hash alike.
fn hash_columns(cols: &[ArrayRef]) -> Result<Vec<u64>> {
    let mut out = vec![0; cols.first().map_or(0, |c| c.len())];
    datafusion::common::hash_utils::create_hashes(cols, &KEYS, &mut out)?;
    Ok(out)
}

/// Where a key's row is: a log segment's batch (a `Hit::Log`'s), a file's block (`Block`: its file in the order files are
/// read, and the block), or a row read by its place (`Row`: its key's own batch). `found_many` groups hits by it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Source {
    Log(u64, usize),
    Block(usize, usize),
    Row(usize),
}

/// A key's newest row: the whole batch it is in (a clone, sharing its columns), its place in that batch, and what it is.
enum Hit {
    Log { rows: RecordBatch, i: usize, n: u64, b: usize, ms: u64 }, // (a segment's batch, the row, the segment, its batch, its commit's ms)
    File { rows: RecordBatch, i: usize, from: Source },             // (a cached block, or `rows_at`'s one-row batch with i = 0)
}

impl Hit {
    fn rows(&self) -> &RecordBatch {
        match self {
            Hit::Log { rows, .. } | Hit::File { rows, .. } => rows,
        }
    }

    fn at(&self) -> usize {
        match self {
            Hit::Log { i, .. } | Hit::File { i, .. } => *i,
        }
    }

    fn source(&self) -> Source {
        match self {
            Hit::Log { n, b, .. } => Source::Log(*n, *b),
            Hit::File { from, .. } => *from,
        }
    }
}

/// The newest row of each key in the log tail, into `out` (`None`: not found yet). Each key's hash probes the tail's index
/// (`Tail`), and a hit is confirmed by comparing the row with the key. A hash that another key shares is a collision: that
/// key is searched for in the segments since the files, newest first.
async fn tail_hits(lake: &Lake, table: &str, meta: &TableMeta, keys: &[ArrayRef], out: &mut [Option<Hit>]) -> Result<()> {
    let names: Vec<&str> = meta.key.iter().map(String::as_str).collect();
    let types: Vec<DataType> = keys.iter().map(|k| k.data_type().clone()).collect();
    let id = table.to_string();
    let tails = lake.state::<TailKeys>()?;
    let tail = {
        let mut all = tails.0.lock().unwrap();
        match all.get(&id).filter(|t| matches!(&*t.lock().unwrap(), t if t.tiered == meta.tiered && t.types == types)) {
            Some(t) => t.clone(),
            None => {
                let made = Tail { tiered: meta.tiered, types: types.clone(), upto: meta.tiered, rows: HashMap::new(), segs: HashMap::new() };
                let bytes = made.bytes();
                let t = Arc::new(Mutex::new(made));
                let left = all.put(id.clone(), t.clone(), bytes);
                drop(all);
                drop(left); // (after the lock)
                t
            }
        }
    };
    // The keys' hashes, and which keys may match (no NULL in any column), before the tail's lock.
    let want = hash_columns(keys)?;
    let no_nulls = |j: usize| keys.iter().all(|k| k.is_valid(j));
    // The segments committed since, hashed outside the lock (their rows may have to be read).
    let from = tail.lock().unwrap().upto;
    let mut fresh = vec![];
    for (n, seg) in lake.segments_after(from).await? {
        let hashed = match seg.parts.contains_key(table) {
            true => lake.segment_rows(n, &seg, table).await?.iter().map(|b| hashes(b, &names, &types)).collect::<Result<Vec<_>>>()?,
            false => vec![],
        };
        fresh.push((n, seg, hashed));
    }
    let (hits, grown) = {
        let mut t = tail.lock().unwrap();
        let before = t.bytes();
        for (n, seg, hashed) in fresh {
            if n <= t.upto {
                continue; // (another lookup brought it this far)
            }
            t.upto = n;
            for (b, hs) in hashed.iter().enumerate() {
                for (i, h) in hs.iter().enumerate() {
                    t.rows.insert(*h, (n, b as u32, i as u32)); // (a later row wins)
                }
            }
            if !hashed.is_empty() {
                t.segs.insert(n, seg);
            }
        }
        let grown = Some(t.bytes()).filter(|b| *b != before);
        let mut hits = vec![];
        // (no rows of the table since its files: no hits)
        if !t.rows.is_empty() {
            for j in (0..want.len()).filter(|&j| no_nulls(j)) {
                if let Some(&(n, b, i)) = t.rows.get(&want[j]) {
                    hits.push((j, n, t.segs[&n].clone(), b as usize, i as usize));
                }
            }
        }
        (hits, grown)
    };
    // (its new size charged, after its own lock: the cache's is taken before a tail's. Unless the line took it back
    // meanwhile, or another lookup put a newer one: then it isn't kept)
    if let Some(bytes) = grown {
        let mut all = tails.0.lock().unwrap();
        let left = match all.peek(&id).is_some_and(|t| Arc::ptr_eq(t, &tail)) {
            true => all.put(id, tail.clone(), bytes),
            false => vec![],
        };
        drop(all);
        drop(left);
    }
    // Each segment's rows are read once, and each hit compared with its key (`equal`): a row that isn't the key is a collision.
    let mut by_seg: BTreeMap<u64, (Arc<Segment>, BTreeMap<usize, Vec<(usize, usize)>>)> = BTreeMap::new();
    for (j, n, seg, b, i) in hits {
        by_seg.entry(n).or_insert_with(|| (seg, BTreeMap::new())).1.entry(b).or_default().push((j, i));
    }
    let mut collided = vec![];
    for (n, (seg, by_batch)) in by_seg {
        let rows = lake.segment_rows(n, &seg, table).await?;
        for (b, found) in by_batch {
            let batch = with_ids(&rows, b, n)?;
            let against = Against::new(&batch, &names, keys)?;
            for (j, i) in found {
                match against.equal(i, j) {
                    true => out[j] = Some(Hit::Log { rows: batch.clone(), i, n, b, ms: seg.ts_ms }),
                    false => collided.push(j),
                }
            }
        }
    }
    // The collisions: the segments since the files, newest first, each key's last match in each batch.
    if !collided.is_empty() {
        for (n, seg) in lake.segments_after(meta.tiered).await?.into_iter().rev() {
            if !seg.parts.contains_key(table) {
                continue;
            }
            let rows = lake.segment_rows(n, &seg, table).await?;
            for (b, batch) in rows.iter().enumerate().rev() {
                let js: Vec<usize> = collided.iter().copied().filter(|&j| out[j].is_none()).collect();
                if js.is_empty() {
                    return Ok(());
                }
                for (&j, found) in js.iter().zip(last_matches(batch, 0, &names, keys, &js)?) {
                    if let Some(i) = found {
                        out[j] = Some(Hit::Log { rows: with_ids(&rows, b, n)?, i, n, b, ms: seg.ts_ms });
                    }
                }
            }
        }
    }
    Ok(())
}

/// Batch `b` of segment `n`'s `rows`, its rows' ids as a read of the table gives them (`row_stamps::identified`): what another
/// database's INSERT sent carries none, and an UPDATE by key then took its row for a new one, and counted it twice.
fn with_ids(rows: &[RecordBatch], b: usize, n: u64) -> Result<RecordBatch> {
    let batch = rows.get(b).context("a segment's batch is missing")?;
    match batch.column_by_name(crate::text::ROW_ID) {
        Some(ids) if ids.null_count() == 0 => Ok(batch.clone()),
        _ => crate::row_stamps::identified(batch, n, rows[..b].iter().map(|b| b.num_rows() as u64).sum()),
    }
}

/// `lookup`, with the row's `_version` (the commit that wrote it) and `_created_at` (µs): what a
/// transaction's change of one key needs (`txn::point_change`), and the 23505 check of a key (`constraints::held`). None: no
/// such row, a deleted one, one past the TTL (gone, as a statement sees it), or one from before rows had their system columns
/// in files.
pub async fn lookup_versioned(lake: &Lake, table: &str, meta: &TableMeta, key: &[String]) -> Result<Option<(RecordBatch, u64, Option<i64>)>> {
    anyhow::ensure!(key.len() == meta.key.len(), "the key of {table} has {} parts", meta.key.len());
    let Some(hit) = found_one(lake, table, meta, &typed(meta, key)?).await? else { return Ok(None) };
    let (version, created) = stamps(&hit)?;
    Ok(version.map(|v| (hit.rows().slice(hit.at(), 1), v, created)))
}

/// The arrays of a batch of keys as the key's types (`key_types`), each cast unless it is that type already. So a load's
/// Utf8View keys and a point SELECT's Utf8 keys share one tail (`Tail::types`).
fn as_keys(meta: &TableMeta, keys: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
    anyhow::ensure!(keys.len() == meta.key.len(), "a key of {} parts", meta.key.len());
    let n = keys.first().map_or(0, |k| k.len());
    anyhow::ensure!(keys.iter().all(|k| k.len() == n), "the key's columns differ in length");
    keys.iter().zip(key_types(meta)?).map(|(k, t)| -> Result<ArrayRef> { Ok(if k.data_type() == &t { k.clone() } else { cast(k, &t)? }) }).collect()
}

/// Each key column's type, as `typed` parses it.
pub(crate) fn key_types(meta: &TableMeta) -> Result<Vec<DataType>> {
    let types: HashMap<&str, &str> = meta.columns().collect();
    meta.key.iter().map(|c| -> Result<DataType> { Ok(types[c.as_str()].parse()?) }).collect()
}

/// The newest row of each key (`keys`: the key's columns, one row per key), as `lookup_versioned` finds it, read as the table is
/// now (the log's latest, the files' newest). One batch of `target`'s columns, holding the rows of the keys found, in key order
/// (`_version` and `_created_at` are the stamps, where `target` has them), and for each key its row's place in it (None: no
/// such row, a deleted one, or one past the TTL). Duplicate keys each get their own row. No key found: the empty batch.
pub(crate) async fn found_many(lake: &Lake, table: &str, meta: &TableMeta, keys: &[ArrayRef], target: &datafusion::arrow::datatypes::SchemaRef) -> Result<(RecordBatch, Vec<Option<usize>>)> {
    let (n, live) = live_hits(lake, table, meta, keys).await?;
    let mut place = vec![None; n];
    if live.is_empty() {
        return Ok((RecordBatch::new_empty(target.clone()), place));
    }
    // Each source batch once, with the rows wanted from it (in the order a key asks for them); each key's row is its
    // source's row, interleaved in key order below.
    let mut srcs: Vec<(RecordBatch, Vec<u32>)> = vec![];
    let mut slot: HashMap<Source, usize> = HashMap::new();
    let mut at = Vec::with_capacity(live.len());
    for (_, hit, _, _) in &live {
        let s = *slot.entry(hit.source()).or_insert_with(|| {
            srcs.push((hit.rows().clone(), vec![]));
            srcs.len() - 1
        });
        at.push((s, srcs[s].1.len()));
        srcs[s].1.push(hit.at() as u32);
    }
    // (each source's rows are cut out and conformed on their own: never a whole block or segment)
    let mut parts = vec![];
    for (src, wanted) in srcs {
        let small = take_record_batch(&src, &UInt32Array::from(wanted))?;
        parts.push(crate::query::conform(&small, target)?);
    }
    let refs: Vec<&RecordBatch> = parts.iter().collect();
    let found = interleave_record_batch(&refs, &at)?;
    let mut columns = found.columns().to_vec();
    for (c, f) in target.fields().iter().enumerate() {
        match f.data_type() {
            DataType::Int64 if f.name() == crate::text::VERSION => columns[c] = Arc::new(live.iter().map(|l| Some(l.2 as i64)).collect::<Int64Array>()),
            DataType::Timestamp(TimeUnit::Microsecond, _) if f.name() == crate::text::CREATED => {
                columns[c] = Arc::new(live.iter().map(|l| l.3).collect::<TimestampMicrosecondArray>().with_data_type(f.data_type().clone()))
            }
            _ => {}
        }
    }
    for (r, l) in live.iter().enumerate() {
        place[l.0] = Some(r);
    }
    Ok((RecordBatch::try_new(target.clone(), columns)?, place))
}

/// Which of `keys` (the key's columns, one row per key) a live row holds now, as `found_many` finds them, without reading the
/// rows: a key's or a FOREIGN KEY's check (`constraints::held`, `held_now`).
pub(crate) async fn held_many(lake: &Lake, table: &str, meta: &TableMeta, keys: &[ArrayRef]) -> Result<Vec<bool>> {
    let (n, live) = live_hits(lake, table, meta, keys).await?;
    let mut held = vec![false; n];
    for (j, ..) in live {
        held[j] = true;
    }
    Ok(held)
}

/// How many keys `keys` holds, and the live hits of them (as `lookup_versioned` finds each), in key order: each with its key,
/// its version and its created time (`stamps`). The one pass `found_many` and `held_many` share.
async fn live_hits(lake: &Lake, table: &str, meta: &TableMeta, keys: &[ArrayRef]) -> Result<(usize, Vec<(usize, Hit, u64, Option<i64>)>)> {
    let keys = as_keys(meta, keys)?;
    let n = keys.first().map_or(0, |k| k.len());
    let mut hits: Vec<Option<Hit>> = (0..n).map(|_| None).collect();
    tail_hits(lake, table, meta, &keys, &mut hits).await?;
    file_hits(lake, meta, &keys, &mut hits).await?;
    let now = crate::log::now_us() as i64;
    let mut live = vec![];
    for (j, hit) in hits.into_iter().enumerate() {
        let Some(hit) = hit else { continue };
        let (version, created) = stamps(&hit)?;
        let Some(version) = version else { continue };
        if !gone(meta, &hit, now)? {
            live.push((j, hit, version, created));
        }
    }
    Ok((n, live))
}

/// Whether a hit's row is gone: deleted (its `_deleted` valid and true), or past the table's TTL.
fn gone(meta: &TableMeta, hit: &Hit, now_us: i64) -> Result<bool> {
    let (rows, i) = (hit.rows(), hit.at());
    // (a live row's `_deleted` is NULL, whose value bit is whatever the decoder left: check it's valid)
    let deleted = rows.column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<BooleanArray>().map(|b| b.is_valid(i) && b.value(i)));
    Ok(deleted == Some(true) || (meta.ttl.is_some() && meta.past_ttl(&rows.slice(i, 1), now_us)?))
}

/// A hit's `_version` and `_created_at` (µs), as `lookup_versioned` gives them, and as a read derives them. A log row's version
/// is its commit (unless its batch carries versions whole), and its time is its own `_created_at`, else its commit's. A file's
/// are its own columns (None where NULL or absent).
fn stamps(hit: &Hit) -> Result<(Option<u64>, Option<i64>)> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{Int64Type, TimestampMicrosecondType};
    let (rows, i) = (hit.rows(), hit.at());
    // (sliced before it is cast: a block's whole column is never cast)
    let own = |name: &str| rows.column_by_name(name).filter(|c| c.is_valid(i)).map(|c| c.slice(i, 1));
    let created = own(crate::text::CREATED).map(|c| -> Result<i64> { Ok(cast(&c, &DataType::Timestamp(TimeUnit::Microsecond, None))?.as_primitive::<TimestampMicrosecondType>().value(0)) }).transpose()?;
    let version = own(crate::text::VERSION).map(|c| -> Result<u64> { Ok(cast(&c, &DataType::Int64)?.as_primitive::<Int64Type>().value(0) as u64) }).transpose()?;
    match hit {
        // (a version the log's rows carry whole is theirs, as a read derives it, `row_stamps::derive`: a view's filling keeps
        // its source rows'; every other row's is its commit)
        Hit::Log { n, ms, .. } => {
            let whole = rows.column_by_name(crate::text::VERSION).is_some_and(|c| c.null_count() == 0);
            Ok((Some(version.filter(|_| whole).unwrap_or(*n)), Some(created.unwrap_or(*ms as i64 * 1000))))
        }
        Hit::File { .. } => Ok((version, created)),
    }
}

/// The keys still not found in `out` (those with no NULL), looked for in the files, newest first. A file's blocks that may hold a
/// key (`Values::blocks`) are read in their order, each once, and its keys matched in it (`last_matches`). A key found is not
/// looked for again: not in the file's later blocks, nor in older files.
async fn file_hits(lake: &Lake, meta: &TableMeta, keys: &[ArrayRef], out: &mut [Option<Hit>]) -> Result<()> {
    let names: Vec<&str> = meta.key.iter().map(String::as_str).collect();
    let mut files: Vec<&DataFile> = meta.files.iter().collect();
    files.sort_by_key(|f| std::cmp::Reverse(f.ord));
    let mut pending: Vec<usize> = (0..out.len()).filter(|&j| out[j].is_none() && keys.iter().all(|k| k.is_valid(j))).collect();
    if pending.is_empty() || files.is_empty() {
        return Ok(());
    }
    let values = Values::of(&names, keys)?;
    for (fi, f) in files.into_iter().enumerate() {
        if pending.is_empty() {
            break;
        }
        let index = index(lake, f).await?;
        let mut by_block: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for &j in &pending {
            for g in values.blocks(index.as_ref(), j)? {
                by_block.entry(g).or_default().push(j);
            }
        }
        if by_block.is_empty() {
            continue;
        }
        let s = Place::of(lake, f); // (where it is, made once for the file, and only when one of its reads needs it)
        for (g, mut js) in by_block {
            js.retain(|&j| out[j].is_none());
            if js.is_empty() {
                continue;
            }
            let id = Held::Block(f.path.clone(), g);
            let big_paged = !kept_whole(index.as_ref(), g) && !groups(lake).kept.lock().unwrap().contains(&id);
            if big_paged && paged_hits(lake, f, index.as_ref(), g, &names, keys, &values, &s, &js, out).await? {
                continue;
            }
            let (batch, sorted, whole) = block(lake, f, index.as_ref(), g, &names, &s).await?;
            let found: Vec<(usize, usize)> = js.iter().zip(last_matches(&batch, sorted, &names, keys, &js)?).filter_map(|(&j, i)| Some((j, i?))).collect();
            match whole {
                true => found.into_iter().for_each(|(j, i)| out[j] = Some(Hit::File { rows: batch.clone(), i, from: Source::Block(fi, g) })),
                false => rows_at(lake, f, index.as_ref(), g, &found, &s, out).await?, // (a big block's key alone is kept: its rows are read by their places)
            }
        }
        pending.retain(|&j| out[j].is_none());
    }
    Ok(())
}

/// The keys looked for as an index compares them: each key column's name, and its value in every key.
struct Values<'a>(Vec<(&'a str, Vec<ScalarValue>)>);

impl Values<'_> {
    fn of<'a>(names: &[&'a str], keys: &[ArrayRef]) -> Result<Values<'a>> {
        let column = |(name, key): (&&'a str, &ArrayRef)| Ok((*name, (0..key.len()).map(|j| ScalarValue::try_from_array(key, j)).collect::<Result<Vec<_>, _>>()?));
        Ok(Values(names.iter().zip(keys).map(column).collect::<Result<_>>()?))
    }

    /// The blocks of a file that may hold key `j`, in the file's order: those where it is within every key column's range. (Order lines
    /// keyed by warehouse, district, order and line may all be of one warehouse: the first column alone tells nothing.)
    fn blocks(&self, index: &dyn BlockIndex, j: usize) -> Result<Vec<usize>> {
        let mut columns = self.0.iter();
        let Some((name, values)) = columns.next() else { return Ok(vec![]) };
        let mut blocks = index.holding(name, &values[j])?;
        for (name, values) in columns {
            if blocks.is_empty() {
                break;
            }
            let these = index.holding(name, &values[j])?;
            blocks.retain(|g| these.binary_search(g).is_ok());
        }
        Ok(blocks)
    }

    /// The pages of block `g`'s first key column that may hold key `j`: those with a row in a page of every other key column that may hold
    /// it. None where the index can't say of the first (`pages_holding`); another column it can't say of leaves none out.
    fn pages(&self, index: &dyn BlockIndex, g: usize, j: usize) -> Option<Vec<(usize, usize)>> {
        let mut columns = self.0.iter();
        let (name, values) = columns.next()?;
        let mut pages = index.pages_holding(g, name, &values[j])?;
        for (name, values) in columns {
            if let Some(these) = index.pages_holding(g, name, &values[j]) {
                pages.retain(|&(from, n)| these.iter().any(|&(first, rows)| first < from + n && from < first + rows));
            }
        }
        Some(pages)
    }
}

/// The keys `js` of a big block (`g`, past `WHOLE`, not kept whole) found through its pages, as the index says which hold
/// them (`Values::pages`): the pages none of them has kept are read together, each key searches its own pages newest
/// first, and their rows are read by their places (`rows_at`). False, with nothing found, when the index can't say which pages hold
/// a key or the pages are over a quarter of the block (an unsorted file): the caller reads the block's keys whole instead,
/// which is cheaper then.
#[allow(clippy::too_many_arguments)]
async fn paged_hits(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, names: &[&str], keys: &[ArrayRef], values: &Values<'_>, s: &Place<'_>, js: &[usize], out: &mut [Option<Hit>]) -> Result<bool> {
    if !index.pages_loaded() {
        index.load_pages(s.get()?).await?;
    }
    let Some(rows) = index.rows(g) else { return Ok(false) };
    let mut holding = vec![];
    for &j in js {
        match values.pages(index, g, j) {
            Some(pages) => holding.push(pages),
            None => return Ok(false),
        }
    }
    let union: BTreeSet<(usize, usize)> = holding.iter().flatten().copied().collect();
    if 4 * union.iter().map(|p| p.1).sum::<usize>() > rows {
        return Ok(false);
    }
    let mut missing = vec![];
    for &(first, n) in &union {
        if !groups(lake).kept.lock().unwrap().contains(&Held::Keys(f.path.clone(), g, first)) {
            missing.push((first, n));
        }
    }
    if !missing.is_empty() {
        // (one read for them all, cut into the pages in order)
        let read = index.read_column_rows(s.get()?, g, names, &missing).await?;
        let mut at = 0;
        for &(first, n) in &missing {
            anyhow::ensure!(at + n <= read.num_rows(), "{}: block {g}'s pages read short", f.path);
            keep_page(lake, Held::Keys(f.path.clone(), g, first), &read.slice(at, n), names)?;
            at += n;
        }
    }
    let mut found = vec![];
    for (&j, pages) in js.iter().zip(&holding) {
        // (a later page holds later rows, so the first match from the last page is the newest)
        for &(first, n) in pages.iter().rev() {
            let (page, sorted) = key_page(lake, f, index, g, (first, n), names, s).await?;
            if let Some(r) = last_matches(&page, sorted, names, keys, &[j])?.pop().flatten() {
                found.push((j, first + r));
                break;
            }
        }
    }
    rows_at(lake, f, index, g, &found, s, out).await?;
    Ok(true)
}

/// Page `page` (`(first_row, rows)`) of big block `g`'s key columns, as kept (`Held::Keys`), or read by itself and kept again
/// (given back since it was kept): its rows, and by how many of the key's columns they are sorted.
async fn key_page(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, page: (usize, usize), names: &[&str], s: &Place<'_>) -> Result<(RecordBatch, usize)> {
    let id = Held::Keys(f.path.clone(), g, page.0);
    if let Some(Kept::Keys(rows, sorted)) = groups(lake).kept.lock().unwrap().get(&id) {
        return Ok((rows.clone(), *sorted));
    }
    let read = index.read_column_rows(s.get()?, g, names, &[page]).await?;
    keep_page(lake, id, &read, names)
}

/// Keeps a page of a big block's key columns `names`, its rows copied out (`owned`) and by how many of them they are sorted: returns
/// them as kept.
fn keep_page(lake: &Lake, id: Held, page: &RecordBatch, names: &[&str]) -> Result<(RecordBatch, usize)> {
    let rows = owned(page)?;
    let sorted = sorted_by(&rows, names)?;
    let bytes = rows.get_array_memory_size();
    let left = groups(lake).kept.lock().unwrap().put(id, Kept::Keys(rows.clone(), sorted), bytes);
    drop(left); // (let go of outside the lock)
    Ok((rows, sorted))
}

/// The newest row of one key in the files (`file_hits`), as a batch of its own (the tests' lookup of files alone).
#[cfg(test)]
async fn newest_in_files(lake: &Lake, meta: &TableMeta, key: &[ScalarValue]) -> Result<Option<RecordBatch>> {
    let arrays = key.iter().map(|v| v.to_array()).collect::<Result<Vec<ArrayRef>, _>>()?;
    let mut out = [None];
    file_hits(lake, meta, &arrays, &mut out).await?;
    Ok(out[0].take().map(|h| h.rows().slice(h.at(), 1)))
}

/// A block a lookup keeps whole, decoded, at most (about): one bigger is kept as its key alone, and the row a lookup finds
/// in it is read by its place with the rows around it (`rows_at`, `BlockIndex::read_rows`: Parquet reads the pages that hold
/// them), so a lookup of a wide table doesn't decode a row group's every column (P1's spans: 135 MB row groups, 170 ms a
/// lookup that missed) nor fill the cache with them. A big block whose index has pages finds its keys through them instead
/// (`paged_hits`: a key's page of its key columns, 64 KB, not the block's whole key column).
const WHOLE: u64 = 8 << 20;

/// Whether block `g` is small enough to keep whole (`WHOLE`), or its index doesn't say how big it is (then whole too).
fn kept_whole(index: &dyn BlockIndex, g: usize) -> bool { index.decoded(g).is_none_or(|b| b <= WHOLE) }

/// Does a plan read `keys` rows of `meta`'s table sooner than a lookup of them? More than a block's worth of slabs (`rows_at` then
/// reads the rows alone and keeps none), in files of big blocks of a table that queries may hold in memory (`hot`): 200 of 200,000 rows
/// of 400 bytes take 4.9 ms planned there and 19 looked up; and 46 planned where it is too big to hold, so those are looked up.
pub(crate) fn planned_sooner(lake: &Lake, meta: &TableMeta, keys: usize) -> bool {
    let big = |f: &DataFile| f.rows > 0 && groups(lake).indexes.lock().unwrap().get(&f.path).is_some_and(|index| !kept_whole(index.as_ref(), 0));
    keys as u64 * SLAB > WHOLE && crate::hot::of(lake).may_hold(meta.files.iter().map(|f| f.bytes).sum()) && meta.files.iter().any(big)
}

/// By how many of a key's columns `names`, from the first on, a batch is sorted (0: by none): a block's or a page's check. Files are
/// written sorted by key, but older ones may not be. A column is asked only of the neighbours that the ones before it hold alike, and a
/// NULL among those ends the order.
fn sorted_by(batch: &RecordBatch, names: &[&str]) -> Result<usize> {
    let pairs = batch.num_rows().saturating_sub(1);
    let mut alike = BooleanBuffer::new_set(pairs); // (the rows whose next one has the same values so far)
    for (i, name) in names.iter().enumerate() {
        let left = alike.count_set_bits();
        if left == 0 {
            break;
        }
        let col = batch.column_by_name(name).context("key column missing")?;
        let holds = |b: BooleanArray| b.nulls().map_or_else(|| b.values() & &alike, |valid| &(b.values() & valid.inner()) & &alike);
        let (these, next) = (col.slice(0, pairs), col.slice(1, pairs));
        if holds(lt_eq(&these, &next)?).count_set_bits() < left {
            return Ok(i);
        }
        if i + 1 < names.len() {
            alike = holds(eq(&these, &next)?);
        }
    }
    Ok(names.len())
}

/// A batch's rows in buffers of its own (every row taken out into a new batch): a slice shares its read's buffers, which
/// would be charged to every slice kept.
fn owned(batch: &RecordBatch) -> Result<RecordBatch> { Ok(take_record_batch(batch, &UInt32Array::from_iter_values(0..batch.num_rows() as u32))?) }

/// How many unsorted keys a batch is walked for, from its end each, before its rows are hashed instead.
const UNSORTED_WALK: usize = 2;

/// A key column as type `t`, a batch's, to compare with its column. The key is cast to the batch's type (the type `block` checked
/// the order in), and cast back: a key the batch's type can't hold exactly (an overflow, a float rounded by Float64 → Float32) is NULL,
/// so it matches nothing, as comparing in the key's own type did.
fn in_type_of(t: &DataType, key: &ArrayRef) -> Result<ArrayRef> {
    if t == key.data_type() {
        return Ok(key.clone());
    }
    let there = cast(key, t)?;
    let back = cast(&there, key.data_type())?;
    let same = eq(&back.as_ref(), &key.as_ref())?;
    let changed = BooleanArray::from_iter(same.iter().map(|m| Some(!m.unwrap_or(false))));
    Ok(nullif(there.as_ref(), &changed)?)
}

/// A batch's key columns, the keys as their types (`in_type_of`), and one comparator a column: `cmps[c](r, j)` compares row `r`
/// with key `j`. Made once a batch, for every key asked of it.
struct Against {
    cols: Vec<ArrayRef>,
    keys: Vec<ArrayRef>,
    cmps: Vec<DynComparator>,
}

impl Against {
    fn new(batch: &RecordBatch, names: &[&str], keys: &[ArrayRef]) -> Result<Against> {
        let cols = names.iter().map(|c| batch.column_by_name(c).cloned().context("key column missing")).collect::<Result<Vec<ArrayRef>>>()?;
        let keys = cols.iter().zip(keys).map(|(col, key)| in_type_of(col.data_type(), key)).collect::<Result<Vec<_>>>()?;
        let cmps = cols.iter().zip(&keys).map(|(col, key)| Ok(make_comparator(col.as_ref(), key.as_ref(), SortOptions::default())?)).collect::<Result<Vec<_>>>()?;
        Ok(Against { cols, keys, cmps })
    }

    /// Whether row `r` is key `j`: every key column valid on both sides, and every column's comparison Equal. (A comparator
    /// calls NULL equal to NULL, which `eq` never did: so validity is checked.)
    fn equal(&self, r: usize, j: usize) -> bool {
        self.keys.iter().all(|k| k.is_valid(j)) && self.cols.iter().all(|c| c.is_valid(r)) && self.cmps.iter().all(|cmp| cmp(r, j).is_eq())
    }
}

/// For each key `j` in `js`, in that order: the last row of `batch` equal to it (`equal`), or None. `sorted` says by how many of the
/// key's columns the batch is sorted (`sorted_by`), so the rows with a key's values of those are one range, found by two binary
/// searches. Unsorted, a key or two are walked from the end; for more, each row's hash is looked for among the keys'.
fn last_matches(batch: &RecordBatch, sorted: usize, names: &[&str], keys: &[ArrayRef], js: &[usize]) -> Result<Vec<Option<usize>>> {
    let a = Against::new(batch, names, keys)?;
    let n = batch.num_rows();
    let walk = |j: usize, lo: usize, hi: usize| (lo..hi).rev().find(|&r| a.equal(r, j));
    if sorted > 0 {
        let place = |r: usize, j: usize| a.cmps[..sorted].iter().map(|cmp| cmp(r, j)).find(|o| o.is_ne()).unwrap_or(std::cmp::Ordering::Equal);
        return Ok(js.iter().map(|&j| {
            if a.keys.iter().any(|k| k.is_null(j)) {
                return None; // (a NULL key, or one the batch's type can't hold, matches nothing)
            }
            walk(j, first(n, |r| place(r, j).is_lt()), first(n, |r| place(r, j).is_le()))
        }).collect());
    }
    if js.len() <= UNSORTED_WALK {
        return Ok(js.iter().map(|&j| walk(j, 0, n)).collect());
    }
    let (row_hashes, key_hashes) = (hash_columns(&a.cols)?, hash_columns(&a.keys)?);
    // (the keys by their hash, those of one hash after each other; and a bit of each hash in a small table, which most rows of
    // other keys are passed over by)
    let bits = (js.len() * 8).next_power_of_two() - 1;
    let (mut some, mut by_hash, mut after) = (vec![false; bits + 1], HashMap::with_capacity(js.len()), vec![None; js.len()]);
    let mut left = 0;
    for (at, &j) in js.iter().enumerate().filter(|(_, &j)| a.keys.iter().all(|k| k.is_valid(j))) {
        some[key_hashes[j] as usize & bits] = true;
        after[at] = by_hash.insert(key_hashes[j], at);
        left += 1;
    }
    let mut out = vec![None; js.len()];
    for r in (0..n).rev() {
        if left == 0 {
            break;
        }
        if !some[row_hashes[r] as usize & bits] {
            continue;
        }
        let mut next = by_hash.get(&row_hashes[r]).copied();
        while let Some(at) = next {
            if out[at].is_none() && a.equal(r, js[at]) {
                (out[at], left) = (Some(r), left - 1);
            }
            next = after[at];
        }
    }
    Ok(out)
}

/// The first index in 0..n where `before` is false (it is true on a prefix): a binary search.
fn first(n: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if before(mid) { lo = mid + 1 } else { hi = mid }
    }
    lo
}

/// A file's index, read once per node (files never change), by its format's own index.
async fn index(lake: &Lake, f: &DataFile) -> Result<Arc<dyn BlockIndex>> {
    if let Some(m) = groups(lake).indexes.lock().unwrap().get(&f.path) {
        return Ok(m.clone());
    }
    let format = crate::file_formats::of(f)?;
    let blocks = format.blocks().with_context(|| format!("{}: a key lookup reads a file by its blocks, which the {} format's can't be", f.path, format.name()))?;
    let m = blocks.index(&stored(lake, f)?).await?;
    groups(lake).indexes.lock().unwrap().insert(f.path.clone(), m.clone());
    Ok(m)
}

/// `BlockIndex::share_of` of a file (where its pages are is read once per node). None: its format has no such index.
pub(crate) async fn share_of(lake: &Lake, f: &DataFile, by: &[&str], rows: usize) -> Result<Option<f64>> {
    if crate::file_formats::of(f)?.blocks().is_none() {
        return Ok(None);
    }
    let index = index(lake, f).await?;
    if !index.pages_loaded() {
        index.load_pages(&stored(lake, f)?).await?;
    }
    Ok(index.share_of(by, rows))
}

/// Block `g` of a file, decoded (through the SSD tier and read cache, like any query's reads, from `s`): whole when it is
/// small (`WHOLE`), else its key columns `key` alone; by how many of those it is sorted (files are written sorted by key;
/// older ones may not be); and whether it is whole.
async fn block(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, key: &[&str], s: &Place<'_>) -> Result<(RecordBatch, usize, bool)> {
    let id = Held::Block(f.path.clone(), g);
    if let Some(Kept::Block(b, sorted, whole)) = groups(lake).kept.lock().unwrap().get(&id) {
        return Ok((b.clone(), *sorted, *whole));
    }
    let whole = kept_whole(index, g);
    let batch = match whole {
        true => index.read(s.get()?, g).await?,
        false => index.read_columns(s.get()?, g, key).await?,
    };
    let sorted = sorted_by(&batch, key)?;
    let bytes = batch.get_array_memory_size();
    let left = groups(lake).kept.lock().unwrap().put(id, Kept::Block(batch.clone(), sorted, whole), bytes);
    drop(left); // (let go of outside the lock)
    Ok((batch, sorted, whole))
}

/// About the bytes of a big block's rows `rows_at` reads around the one it looks for, decoded: read at once and kept, so a
/// lookup of a key near another is a probe of what is kept. A row read alone kept only a key asked for again, and a
/// compacted table's lookups of other keys read pages every time: 4x a lookup of it before its compaction, which kept its
/// small blocks whole (G1, step 11's gate). Small beside `WHOLE`, so a lookup that misses decodes little.
const SLAB: u64 = 256 << 10;

/// The rows of block `g` of a file, too big to keep whole (`block`), that are at the places `found` gives (`(key, place)`), each its
/// key's in `out`: read by their places (from `s`) with the rows around each (`SLAB`'s bytes, a whole number of them a block, so a
/// place has one slab), which are kept. One read for all that aren't kept, however many keys ask. Of so many that their slabs would
/// pass `WHOLE`, the rows alone are read, and none kept.
async fn rows_at(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, found: &[(usize, usize)], s: &Place<'_>, out: &mut [Option<Hit>]) -> Result<()> {
    let rows = index.rows(g).unwrap_or(usize::MAX);
    let slab = index.rows(g).zip(index.decoded(g)).map_or(1, |(rows, bytes)| (SLAB * rows as u64 / bytes.max(1)).clamp(1, rows.max(1) as u64) as usize);
    let id = |from: usize| Held::Rows(f.path.clone(), g, from);
    let mut slabs: BTreeMap<usize, Option<RecordBatch>> = found.iter().map(|(_, i)| (i - i % slab, None)).collect(); // (each by its first row)
    {
        let all = groups(lake);
        let mut kept = all.kept.lock().unwrap();
        for (&from, rows) in &mut slabs {
            if let Some(Kept::Rows(b)) = kept.get(&id(from)) {
                *rows = Some(b.clone());
            }
        }
    }
    let mut missing: Vec<(usize, usize)> = slabs.iter().filter(|(_, rows)| rows.is_none()).map(|(&from, _)| (from, slab.min(rows - from))).collect();
    let alone = missing.len() as u64 * SLAB > WHOLE;
    let mut single: BTreeMap<usize, RecordBatch> = BTreeMap::new();
    if alone {
        let places: BTreeSet<usize> = found.iter().map(|&(_, i)| i).filter(|i| slabs[&(i - i % slab)].is_none()).collect();
        missing = places.into_iter().map(|i| (i, 1)).collect();
    }
    if !missing.is_empty() {
        let (read, mut at) = (index.read_rows(s.get()?, g, &missing).await?, 0);
        for (from, n) in missing {
            anyhow::ensure!(at + n <= read.num_rows(), "{}: block {g} has no rows {from} to {}", f.path, from + n);
            let part = read.slice(at, n);
            at += n;
            if alone {
                single.insert(from, part);
                continue;
            }
            // (in buffers of its own: rows decoded from their pages hold theirs, a MB a column of P1's spans)
            let part = owned(&part)?;
            let left = groups(lake).kept.lock().unwrap().put(id(from), Kept::Rows(part.clone()), part.get_array_memory_size());
            drop(left); // (let go of outside the lock)
            slabs.insert(from, Some(part));
        }
    }
    for &(j, i) in found {
        let from = i - i % slab;
        let row = match &slabs[&from] {
            Some(rows) => rows.slice(i - from, 1),
            None => single[&i].clone(),
        };
        out[j] = Some(Hit::File { rows: row, i: 0, from: Source::Row(j) });
    }
    Ok(())
}

/// A file where it is, read through the store DataFusion uses for it.
fn stored(lake: &Lake, f: &DataFile) -> Result<Stored> {
    let url = crate::scan::listed(&lake.full(&f.path))?;
    Ok(Stored { store: lake.object_store(&url)?, path: url.prefix().clone(), bytes: f.bytes })
}

/// A file's `stored` place, made on a lookup's first read of it: one that finds what it needs kept reads nothing and makes
/// none (a URL parsed and its store found, a tenth of a cached lookup's instructions).
struct Place<'a> {
    lake: &'a Lake,
    f: &'a DataFile,
    at: std::sync::OnceLock<Stored>,
}

impl<'a> Place<'a> {
    fn of(lake: &'a Lake, f: &'a DataFile) -> Self { Place { lake, f, at: std::sync::OnceLock::new() } }

    fn get(&self) -> Result<&Stored> {
        if let Some(s) = self.at.get() {
            return Ok(s);
        }
        let s = stored(self.lake, self.f)?;
        Ok(self.at.get_or_init(|| s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Blocks and rows found share one budget, the least recently used out first: rows found may take more than a quarter.
    #[test]
    fn rows_found_and_blocks_share_one_budget() {
        let g = Groups::new(1_000);
        let none = RecordBatch::new_empty(Arc::new(datafusion::arrow::datatypes::Schema::empty()));
        let put = |id: Held, kept: Kept| drop(g.kept.lock().unwrap().put(id, kept, 300));
        (0..3).for_each(|from| put(Held::Rows("f".into(), 0, from), Kept::Rows(none.clone())));
        assert_eq!(g.held(), 900, "rows found past a quarter of the budget");
        put(Held::Block("f".into(), 1), Kept::Block(none.clone(), 1, false));
        assert_eq!(g.held(), 900, "the least recently used left for the block");
        assert!(!g.kept.lock().unwrap().contains(&Held::Rows("f".into(), 0, 0)));
        assert_eq!(g.give_back(600), 600);
        assert!(g.kept.lock().unwrap().contains(&Held::Block("f".into(), 1)), "the newest stays");
    }

    /// A tail's index is charged what its maps hold, which grows as lookups bring it up to date; a point plan what its
    /// own parts hold, not its table's meta, which the catalog keeps.
    #[test]
    fn a_tails_index_and_a_point_plan_say_what_they_hold() {
        let mut t = Tail { tiered: 0, types: vec![datafusion::arrow::datatypes::DataType::Int64], upto: 0, rows: HashMap::new(), segs: HashMap::new() };
        let empty = t.bytes();
        assert!(empty >= std::mem::size_of::<Tail>());
        t.rows.extend((0..100_000u64).map(|h| (h, (1, 0, h as u32))));
        let full = t.bytes();
        assert!(full - empty >= 100_000 * 24, "its keys' slots: {full}");
        assert!(full - empty <= 100_000 * 24 * 3, "not wildly more: {full}");

        let meta = { let mut entry = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into())]); entry.key = vec!["b".into()]; Arc::new(entry) };
        let p = |b: &str| Point::new("t".into(), meta.clone(), vec!["a".into(), "b".into()], vec!["a".into(), "b".into()], Asked { key: vec![vec![Said::Is(b.into())]], rest: vec![], made: false, steps: false }, vec![]).unwrap();
        assert_eq!(p(&"x".repeat(1000)).bytes() - p("").bytes(), 1000, "its key's text");
        assert!(p("").bytes() < 1024, "its table's columns aren't its own");
    }

    /// A key part typed by its column's type name is typed as the parse and cast type it: the same values, and the same
    /// error for a value out of its type's range or not a number.
    #[test]
    fn a_key_typed_by_its_type_name_types_as_the_cast_does() {
        let cases: [(&str, &[&str]); 4] = [("Int32", &["7", "-7", "007", "0", "2147483647", "+1"]), ("Int64", &["-9223372036854775808", "123"]), ("UInt8", &["0", "255", "007"]), ("Utf8", &["", "007", "x y"])];
        for (t, values) in cases {
            let mut meta = TableMeta::with_columns(vec![("k".into(), t.into())]);
            meta.key = vec!["k".into()];
            let dt: DataType = t.parse().unwrap();
            for v in values {
                let got = typed(&meta, &[v.to_string()]).unwrap();
                assert_eq!(got[0], ScalarValue::try_from_string(v.to_string(), &dt).unwrap(), "{t} {v:?}");
            }
        }
        let mut meta = TableMeta::with_columns(vec![("k".into(), "Int32".into())]);
        meta.key = vec!["k".into()];
        for bad in ["99999999999", "-", "1.5"] {
            assert!(typed(&meta, &[bad.to_string()]).is_err(), "{bad:?} isn't an Int32");
        }
        let mut narrow = TableMeta::with_columns(vec![("k".into(), "UInt8".into())]);
        narrow.key = vec!["k".into()];
        assert!(typed(&narrow, &["300".to_string()]).is_err(), "300 isn't a UInt8");
        let mut wrong = TableMeta::with_columns(vec![("k".into(), "Int64".into())]);
        wrong.key = vec!["k".into()];
        assert!(typed(&wrong, &["abc".to_string()]).is_err(), "abc isn't an Int64");
    }

    /// A key's value is looked up only where one stored value equals it as it is written: any other goes to SQL's comparison.
    #[test]
    fn a_keys_value_is_exact_where_one_stored_value_equals_it() {
        let types = [
            ("Int32", &["7", "-7", "x"][..], &[][..]),
            ("Utf8", &["", "1.005", "a "], &[]),
            ("Decimal128(10, 2)", &["1", "1.0", "-1.01", "1.0100", "7."], &["1.001", "-1.005", "1e0", "1E-3"]),
            ("Decimal128(38, 0)", &["12345678901234567890", "5.0"], &["5.4"]),
            ("Float64", &["0.1", "-7", "1e10"], &["0", "-0", "0.0", "NaN", "Infinity", "1e-400", "1e400", "x"]),
            ("Float32", &["0.5", "7"], &["0.1", "0", "16777217"]),
            ("Timestamp(µs)", &["2026-01-02", "2026-01-02 03:04:05", "2026-01-02T03:04:05.123456"], &["2026-01-02 03:04:05+02", "2026-01-02 03:04:05-02", "2026-01-02 03:04:05Z", "2026-01-02 03:04:05.1234567"]),
            ("Timestamp(µs, \"+00:00\")", &["2026-01-02 03:04:05.123456+02", "2026-01-02 03:04:05"], &["2026-01-02 03:04:05.1234567+02"]),
            ("Time64(µs)", &["03:04:05", "03:04:05.123456"], &["03:04:05.1234567"]),
            ("Interval(MonthDayNano)", &[], &["1 day"]),
            ("Binary", &[], &["\\x01"]),
        ];
        for (t, exactly, not) in types {
            let _: DataType = t.parse().expect(t);
            exactly.iter().for_each(|v| assert!(exact(t, v), "{t} {v:?}"));
            not.iter().for_each(|v| assert!(!exact(t, v), "{t} {v:?}"));
        }
    }

    /// A lookup's columns may be named as ORMs write them: with an alias, or by the table (`kv.name`). What SQL would answer
    /// differently is SQL's (L6's step 8 numbers, 11-07: `SELECT name AS n FROM kv WHERE id = k` took 3.4 ms, not 0.17).
    #[test]
    fn a_lookups_columns_are_read_bare_qualified_or_renamed() {
        use datafusion::sql::sqlparser::ast::{SetExpr, Statement};
        let meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("name".into(), "Utf8".into()), ("_deleted".into(), "Boolean".into())]);
        let read = |sql: &str| {
            let Statement::Query(q) = crate::parsed::generic(sql).unwrap().pop().unwrap() else { panic!("a query") };
            let SetExpr::Select(s) = *q.body else { panic!("a select") };
            let datafusion::sql::sqlparser::ast::TableFactor::Table { name, alias, .. } = &s.from[0].relation else { panic!("a table") };
            answered(&meta, &known_as(&crate::text::object(name), alias.as_ref())?, &s.projection)
        };
        let both = |n: &[&str], s: &[&str]| Some((n.iter().map(|x| x.to_string()).collect(), s.iter().map(|x| x.to_string()).collect()));
        assert_eq!(read("SELECT * FROM kv WHERE id = 1"), both(&["id", "name"], &["id", "name"]));
        assert_eq!(read("SELECT name, id FROM kv WHERE id = 1"), both(&["name", "id"], &["name", "id"]));
        assert_eq!(read("SELECT name AS n, kv.id FROM kv WHERE id = 1"), both(&["name", "id"], &["n", "id"]));
        assert_eq!(read("SELECT public.kv.name AS \"N\", Name FROM public.kv WHERE id = 1"), both(&["name", "name"], &["N", "name"]));
        for whole in ["SELECT kv.* FROM kv WHERE id = 1", "SELECT kv.* FROM public.kv WHERE id = 1", "SELECT k.* FROM kv AS k WHERE k.id = 1"] {
            assert_eq!(read(whole), both(&["id", "name"], &["id", "name"]), "{whole}");
        }
        assert_eq!(read("SELECT k.name, id FROM kv k WHERE k.id = 1"), both(&["name", "id"], &["name", "id"]));
        for other in ["SELECT * EXCLUDE (name) FROM kv WHERE id = 1", "SELECT kv.* EXCLUDE (name) FROM kv WHERE id = 1", "SELECT * REPLACE (id + 1 AS id) FROM kv WHERE id = 1",
                      "SELECT kv.name FROM kv k WHERE k.id = 1", "SELECT other.* FROM kv WHERE id = 1", "SELECT k.name FROM kv AS k (name, id) WHERE k.id = 1", "SELECT other.name FROM kv WHERE id = 1", "SELECT name AS n, id AS n FROM kv WHERE id = 1", "SELECT name, name FROM kv WHERE id = 1",
                      "SELECT \"Name\" FROM kv WHERE id = 1", "SELECT _deleted FROM kv WHERE id = 1", "SELECT name || 'x' AS n FROM kv WHERE id = 1"] {
            assert_eq!(read(other), None, "{other}");
        }
    }

    /// A lookup keeps a small block whole, and of a big one (past `WHOLE`) only its key, reading the row it finds by its
    /// place (P1's wide spans: a miss decoded a 135 MB row group). The same rows either way.
    #[tokio::test]
    async fn a_big_blocks_key_is_kept_and_its_row_read_by_its_place() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let dir = std::env::temp_dir().join(format!("pondra-lookup-rows-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("body", DataType::Utf8, true)]));
        let body = |i: i64, width: usize| format!("{i:0width$}");
        let write = |name: &str, n: i64, width: usize| -> anyhow::Result<DataFile> {
            let path = format!("data/t/{name}.parquet");
            let full = dir.join(&path);
            std::fs::create_dir_all(full.parent().unwrap())?;
            let props = WriterProperties::builder().set_max_row_group_row_count(Some(n as usize)).set_data_page_row_count_limit(64).set_write_batch_size(64).build();
            let mut w = ArrowWriter::try_new(std::fs::File::create(&full)?, schema.clone(), Some(props))?;
            let bodies = StringArray::from_iter_values((0..n).map(|i| body(i, width)));
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..n)), Arc::new(bodies)])?)?;
            w.close()?;
            Ok(DataFile { path, bytes: std::fs::metadata(&full)?.len(), rows: n as u64, ..Default::default() })
        };
        // (one row group each: 2,000 bodies of 5,000 characters, 10 MB, past WHOLE; and 100 of 10)
        for (f, width, whole) in [(write("big", 2_000, 5_000)?, 5_000, false), (write("small", 100, 10)?, 10, true)] {
            let meta = { let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("body".into(), "Utf8".into())]); m.key = vec!["id".into()]; m.files = vec![f.clone()]; m };
            let last = f.rows as i64 - 1;
            for k in [0, 37, last / 2 + 1, last] {
                let row = newest_in_files(&lake, &meta, &[ScalarValue::Int64(Some(k))]).await?.unwrap_or_else(|| panic!("{}: {k} not found", f.path));
                assert_eq!(row.num_rows(), 1);
                assert_eq!(row.column_by_name("id").unwrap().as_primitive::<Int64Type>().value(0), k, "{}", f.path);
                assert_eq!(row.column_by_name("body").unwrap().as_string::<i32>().value(0), body(k, width), "{}: {k}'s body", f.path);
            }
            assert!(newest_in_files(&lake, &meta, &[ScalarValue::Int64(Some(last + 1))]).await?.is_none(), "a key not there");
            if whole {
                let Some(Kept::Block(kept, sorted, kept_whole)) = groups(&lake).kept.lock().unwrap().get(&Held::Block(f.path.clone(), 0)).cloned() else { panic!("its block kept") };
                assert!(sorted == 1 && kept_whole, "{}: whole", f.path);
                assert_eq!(kept.num_columns(), 2, "{}: a small block kept whole", f.path);
            } else {
                // (a big block with a column index finds its keys through their pages: no block kept, key 37's page of the key alone)
                assert!(!groups(&lake).kept.lock().unwrap().contains(&Held::Block(f.path.clone(), 0)), "{}: no block kept", f.path);
                let Some(Kept::Keys(page, sorted)) = groups(&lake).kept.lock().unwrap().get(&Held::Keys(f.path.clone(), 0, 0)).cloned() else { panic!("{}: key 37's page kept", f.path) };
                assert!(sorted == 1 && page.num_rows() == 64 && page.num_columns() == 1, "{}: {} rows, sorted {sorted}", f.path, page.num_rows());
            }
            // (a big block's rows around one read by its place are kept: about SLAB's bytes, 52 of these 5 KB rows)
            let found = match groups(&lake).kept.lock().unwrap().get(&Held::Rows(f.path.clone(), 0, 0)).cloned() { Some(Kept::Rows(slab)) => Some(slab), _ => None };
            assert_eq!(found.is_some(), !whole, "{}: rows read by their place are kept, a whole block's aren't", f.path);
            if let Some(slab) = found {
                assert_eq!(slab.num_rows(), 52, "the rows around 37, from the first: about SLAB's bytes");
                assert!(slab.get_array_memory_size() < (SLAB as usize) + (64 << 10), "kept rows hold their own values, not their pages': {}", slab.get_array_memory_size());
            }
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A key of several columns is found by all of them, whatever the batch's order: in rows of few values, some NULL, sorted by none,
    /// one, two or all of the key's columns, `sorted_by` says by how many, and `last_matches` finds the last row a walk of them all finds.
    #[test]
    fn a_key_of_several_columns_is_found_by_all_of_them() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Int32Array, StringArray};
        let names = ["w", "s", "n"];
        let mut seed = 7u64;
        let mut below = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        let mut told = [0; 4];
        for case in 0..400 {
            let (rows, nulls) = (below(12) as usize, below(4) == 0);
            let mut columns = |rows: usize, null: bool| -> Vec<ArrayRef> {
                let w: Vec<i64> = (0..rows).map(|_| below(2) as i64).collect();
                let s: Vec<Option<&str>> = (0..rows).map(|_| if null && below(5) == 0 { None } else { Some(["a", "b"][below(2) as usize]) }).collect();
                let n: Vec<i32> = (0..rows).map(|_| below(4) as i32).collect();
                vec![Arc::new(Int64Array::from(w)), Arc::new(StringArray::from(s)), Arc::new(Int32Array::from(n))]
            };
            let batch = RecordBatch::try_from_iter(names.into_iter().zip(columns(rows, nulls)))?;
            let batch = match case % 4 {
                0 => batch,
                by => {
                    let sort: Vec<SortColumn> = batch.columns()[..by].iter().map(|c| SortColumn { values: c.clone(), options: None }).collect();
                    take_record_batch(&batch, &lexsort_to_indices(&sort, None)?)?
                }
            };
            let keys = columns(5, true);
            let a = Against::new(&batch, &names, &batch.columns().to_vec())?;
            // (sorted by a column: no row's next one goes back in it among those the columns before it hold alike, nor is NULL there)
            let goes_back = |c: usize| (1..rows).any(|r| (0..c).all(|b| a.cmps[b](r - 1, r).is_eq()) && (a.cmps[c](r - 1, r).is_gt() || batch.column(c).is_null(r - 1) || batch.column(c).is_null(r)));
            let sorted = (0..names.len()).find(|&c| goes_back(c)).unwrap_or(names.len());
            assert_eq!(sorted_by(&batch, &names)?, sorted, "case {case}: {batch:?}");
            told[sorted] += 1;
            let at = Against::new(&batch, &names, &keys)?;
            let walked: Vec<Option<usize>> = (0..5).map(|j| (0..rows).rev().find(|&r| at.equal(r, j))).collect();
            for by in 0..=sorted {
                assert_eq!(last_matches(&batch, by, &names, &keys, &[0, 1, 2, 3, 4])?, walked, "case {case}, sorted by {by}: {batch:?} {keys:?}");
            }
        }
        assert!(told.iter().all(|n| *n > 20), "batches of each order: {told:?}");
        Ok(())
    }

    /// A big block whose key's first column is one value all through (a shop's order lines: the one warehouse) finds a key through the pages
    /// its other columns leave, not every page; and a key past its last order is read of nothing.
    #[tokio::test]
    async fn a_long_keys_page_is_told_by_its_later_columns() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, StringArray};
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let dir = std::env::temp_dir().join(format!("pondra-long-keys-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (400 orders of five lines, 10 MB of rows in one row group, pages of 64 rows)
        let (path, column) = ("data/t/lines.parquet".to_string(), |f: fn(i64) -> i64| Arc::new(Int64Array::from_iter_values((0..2_000).map(f))) as ArrayRef);
        let body = |order: i64, line: i64| format!("{:05000}", order * 10 + line);
        let rows = RecordBatch::try_from_iter([
            ("w", column(|_| 1)),
            ("o", column(|i| i / 5)),
            ("n", column(|i| i % 5)),
            ("body", Arc::new(StringArray::from_iter_values((0..2_000).map(|i| body(i / 5, i % 5)))) as ArrayRef),
            ("_version", column(|_| 1)),
        ])?;
        std::fs::create_dir_all(dir.join("data/t"))?;
        let props = WriterProperties::builder().set_data_page_row_count_limit(64).set_write_batch_size(64).build();
        let mut w = ArrowWriter::try_new(std::fs::File::create(dir.join(&path))?, rows.schema(), Some(props))?;
        w.write(&rows)?;
        w.close()?;
        let mut meta = TableMeta::with_columns(vec![("w".into(), "Int64".into()), ("o".into(), "Int64".into()), ("n".into(), "Int64".into()), ("body".into(), "Utf8".into()), ("_version".into(), "Int64".into())]);
        meta.key = vec!["w".into(), "o".into(), "n".into()];
        meta.files = vec![DataFile { bytes: std::fs::metadata(dir.join(&path))?.len(), path: path.clone(), rows: 2_000, ord: 1, ..Default::default() }];
        let found = async |key: [i64; 3]| -> anyhow::Result<Option<String>> {
            let row = newest_in_files(&lake, &meta, &key.map(|k| ScalarValue::Int64(Some(k)))).await?;
            Ok(row.map(|r| r.column_by_name("body").unwrap().as_string::<i32>().value(0).to_string()))
        };
        let kept = || groups(&lake).kept.lock().unwrap().len();
        assert_eq!(found([1, 5_000, 1]).await?, None, "no such order");
        assert_eq!(found([2, 200, 1]).await?, None, "no such warehouse");
        assert_eq!(kept(), 0, "a key out of a column's range is read of nothing");
        assert_eq!(found([1, 200, 3]).await?, Some(body(200, 3)));
        assert_eq!(kept(), 2, "the page of keys that holds it, and the rows around it");
        assert_eq!(found([1, 200, 9]).await?, None, "no such line");
        for order in [0, 12, 13, 399] {
            for line in 0..5 {
                assert_eq!(found([1, order, line]).await?, Some(body(order, line)), "{order}, {line}");
            }
        }
        assert!(!groups(&lake).kept.lock().unwrap().contains(&Held::Block(path.clone(), 0)), "never the whole block");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A big block with a column index finds its keys through their pages (`paged_hits`): a key in two pages is the later row's,
    /// a key no page's bounds hold is none, and a file without a column index gives the same answers through its block, which
    /// is kept whole as before. Keys asked at once are found as one at a time finds them.
    #[tokio::test]
    async fn a_big_blocks_key_is_found_through_its_pages() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::{EnabledStatistics, WriterProperties}};
        let dir = std::env::temp_dir().join(format!("pondra-lookup-pages-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let width = 5_000;
        let body = |i: usize| format!("{i:0width$}");
        // (each key in two rows, 0 to 64 in the first 128 rows, then 164 on: pages of 64 rows end at 64 and start at 164)
        let key = |i: usize| (i as i64 + 1) / 2 + if i >= 128 { 100 } else { 0 };
        // (one row group of 2,000 rows, 10 MB, past WHOLE)
        let write = |name: &str, stats: EnabledStatistics| -> anyhow::Result<DataFile> {
            let path = format!("data/t/{name}.parquet");
            let full = dir.join(&path);
            std::fs::create_dir_all(full.parent().unwrap())?;
            let props = WriterProperties::builder().set_max_row_group_row_count(Some(2_000)).set_data_page_row_count_limit(64).set_write_batch_size(64).set_statistics_enabled(stats).build();
            let mut w = ArrowWriter::try_new(std::fs::File::create(&full)?, schema.clone(), Some(props))?;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values((0..2_000).map(|i| key(i)))),
                Arc::new(StringArray::from_iter_values((0..2_000).map(|i| body(i)))),
                Arc::new(Int64Array::from_iter_values((0..2_000).map(|_| 1))),
            ];
            w.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
            w.close()?;
            Ok(DataFile { path, bytes: std::fs::metadata(&full)?.len(), rows: 2_000, ord: 1, ..Default::default() })
        };
        let (paged, plain) = (write("paged", EnabledStatistics::Page)?, write("plain", EnabledStatistics::Chunk)?);
        let meta_of = |f: &DataFile| {
            let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("body".into(), "Utf8".into()), ("_version".into(), "Int64".into())]);
            m.key = vec!["id".into()];
            m.files = vec![f.clone()];
            m
        };
        let (mp, mc) = (meta_of(&paged), meta_of(&plain));
        let at = |b: Option<RecordBatch>| b.map(|r| r.column_by_name("body").unwrap().as_string::<i32>().value(0).to_string());
        let kept = |id: Held| groups(&lake).kept.lock().unwrap().contains(&id);

        // (10 first, so its page is kept; then 32, whose two pages are 0 and 1: row 64, the later, is the hit)
        assert_eq!(at(newest_in_files(&lake, &mp, &[ScalarValue::Int64(Some(10))]).await?), Some(body(20)), "10: rows 19 and 20");
        assert_eq!(at(newest_in_files(&lake, &mp, &[ScalarValue::Int64(Some(32))]).await?), Some(body(64)), "32: rows 63 and 64");
        assert_eq!(at(newest_in_files(&lake, &mp, &[ScalarValue::Int64(Some(100))]).await?), None, "no page holds 100");
        assert!(!kept(Held::Block(paged.path.clone(), 0)), "a big block with its pages: no block kept");

        let idx = index(&lake, &paged).await?;
        idx.load_pages(&stored(&lake, &paged)?).await?;
        assert_eq!(idx.pages_holding(0, "id", &ScalarValue::Int64(Some(32))), Some(vec![(0, 64), (64, 64)]));
        assert_eq!(idx.pages_holding(0, "id", &ScalarValue::Int64(Some(100))), Some(vec![]), "no page can hold it");
        assert_eq!(idx.pages_holding(0, "id", &ScalarValue::Utf8(Some("10".into()))), None, "a key the index can't compare");

        // (no column index: the same answers through the block, kept whole as before)
        assert_eq!(at(newest_in_files(&lake, &mc, &[ScalarValue::Int64(Some(10))]).await?), Some(body(20)));
        assert_eq!(at(newest_in_files(&lake, &mc, &[ScalarValue::Int64(Some(32))]).await?), Some(body(64)));
        assert_eq!(at(newest_in_files(&lake, &mc, &[ScalarValue::Int64(Some(100))]).await?), None);
        assert!(kept(Held::Block(plain.path.clone(), 0)), "no column index: the block is kept");

        // (four keys at once, one read of their pages; 500 is in page 12)
        let target: SchemaRef = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let keys = [10i64, 32, 100, 500];
        let (rows, places) = found_many(&lake, "t", &mp, &[Arc::new(Int64Array::from_iter_values(keys)) as ArrayRef], &target).await?;
        assert_eq!(places.iter().flatten().count(), 3, "10, 32 and 500 are there; 100 isn't");
        let body_of = |r: &RecordBatch, p: usize| r.column_by_name("body").unwrap().as_string::<i32>().value(p).to_string();
        let version_of = |r: &RecordBatch, p: usize| r.column_by_name("_version").unwrap().as_primitive::<Int64Type>().value(p);
        for (k, place) in keys.iter().zip(&places) {
            let one = lookup_versioned(&lake, "t", &mp, &[k.to_string()]).await?;
            assert_eq!(one.map(|(r, v, _)| (body_of(&r, 0), v as i64)), place.map(|p| (body_of(&rows, p), version_of(&rows, p))), "key {k}");
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Each lake keeps its own point plans (step 2): a statement worked out on one lake of a process is not another's,
    /// and it is charged to its own lake's line.
    #[tokio::test]
    async fn each_lake_keeps_its_own_point_plans() -> anyhow::Result<()> {
        let dirs = [0, 1].map(|_| std::env::temp_dir().join(format!("pondra-two-points-{}", uuid::Uuid::new_v4())));
        let a = Lake::open(dirs[0].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let b = Lake::open(dirs[1].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let (plans_a, plans_b) = (a.state::<PointPlans>()?, b.state::<PointPlans>()?);
        assert!(Arc::ptr_eq(&plans_a, &a.state::<PointPlans>()?) && !Arc::ptr_eq(&plans_a, &plans_b), "one a lake, its own");
        let sql = "SELECT v FROM kv WHERE k = 1";
        let _ = plans_a.0.lock().unwrap().put(sql.to_string(), (crate::store::KeptBy::At(1), None), 100);
        assert!(plans_b.0.lock().unwrap().get(sql).is_none(), "lake b has lake a's plan");
        assert!(a.cached_bytes().contains(&("point_plans", 100)), "on lake a's line: {:?}", a.cached_bytes());
        assert!(!Arc::ptr_eq(&a.state::<TailKeys>()?.0, &b.state::<TailKeys>()?.0), "each lake its own tails' keys");
        for (lake, dir) in [a, b].into_iter().zip(&dirs) {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(dir);
        }
        Ok(())
    }

    /// Keys asked of the files at once (`found_many`) are found as one key at a time finds them (`lookup_versioned`): the newest of
    /// several files, a deleted newest row that keeps an older file's from showing, an unsorted file searched by walking (few
    /// keys) and by hashing (many), keys with no row, and a key asked twice.
    #[tokio::test]
    async fn many_keys_find_what_one_key_finds() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, StringArray};
        use datafusion::arrow::datatypes::{Field, Int64Type, Schema, SchemaRef};
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let dir = std::env::temp_dir().join(format!("pondra-found-many-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("_version", DataType::Int64, true),
            Field::new("_created_at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
            Field::new("_deleted", DataType::Boolean, true),
        ]));
        // (a file of (id, body, version, deleted) rows, in row groups of 64: a key's block is one of several)
        let write = |name: &str, ord: u64, rows: &[(i64, String, i64, bool)]| -> anyhow::Result<DataFile> {
            let path = format!("data/t/{name}.parquet");
            let full = dir.join(&path);
            std::fs::create_dir_all(full.parent().unwrap())?;
            let props = WriterProperties::builder().set_max_row_group_row_count(Some(64)).build();
            let mut w = ArrowWriter::try_new(std::fs::File::create(&full)?, schema.clone(), Some(props))?;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1.as_str()))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.2 * 1_000_000)).with_timezone("UTC")),
                Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.3)))),
            ];
            w.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
            w.close()?;
            Ok(DataFile { path, bytes: std::fs::metadata(&full)?.len(), rows: rows.len() as u64, ord, ..Default::default() })
        };
        let old: Vec<(i64, String, i64, bool)> = (0..300).map(|i| (i, format!("old{i}"), 1, false)).collect();
        let new: Vec<(i64, String, i64, bool)> = (100..150).map(|i| (i, format!("new{i}"), 2, i == 120)).collect();
        // (ids 200..260 in another order: a file that isn't sorted by its key)
        let shuffled: Vec<(i64, String, i64, bool)> = (0..60i64).map(|k| 200 + (k * 37) % 60).map(|i| (i, format!("third{i}"), 3, false)).collect();
        let mut meta = TableMeta::with_columns(vec![
            ("id".into(), "Int64".into()),
            ("body".into(), "Utf8".into()),
            ("_version".into(), "Int64".into()),
            ("_created_at".into(), "Timestamp(Microsecond, Some(\"UTC\"))".into()),
            ("_deleted".into(), "Boolean".into()),
        ]);
        meta.key = vec!["id".into()];
        meta.files = vec![write("old", 1, &old)?, write("new", 2, &new)?, write("shuffled", 3, &shuffled)?];
        let target: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("body", DataType::Utf8, true),
            Field::new("id", DataType::Int64, true),
            Field::new("_version", DataType::Int64, true),
            Field::new("_created_at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
            Field::new("missing", DataType::Utf8, true),
        ]));
        let ask = |ids: &[i64]| Arc::new(Int64Array::from_iter_values(ids.iter().copied())) as ArrayRef;
        let body_of = |r: &RecordBatch, p: usize| r.column_by_name("body").unwrap().as_string::<i32>().value(p).to_string();
        let version_of = |r: &RecordBatch, p: usize| r.column_by_name("_version").unwrap().as_primitive::<Int64Type>().value(p);

        // (5 is the old file's, 120's newest row is deleted and hides the old file's, 130 and 149 are the new file's, 999 is absent)
        let (rows, places) = found_many(&lake, "t", &meta, &[ask(&[5, 120, 130, 999, 5, 149, 299])], &target).await?;
        assert_eq!(places, vec![Some(0), None, Some(1), None, Some(2), Some(3), Some(4)]);
        assert_eq!((0..5).map(|p| body_of(&rows, p)).collect::<Vec<_>>(), ["old5", "new130", "old5", "new149", "old299"]);
        assert_eq!((0..5).map(|p| version_of(&rows, p)).collect::<Vec<i64>>(), [1, 2, 1, 2, 1]);
        assert_eq!(rows.column_by_name("missing").unwrap().null_count(), 5, "a column the files lack is NULL");

        // (five keys of the unsorted file: walked from its end)
        let (rows, places) = found_many(&lake, "t", &meta, &[ask(&[200, 201, 202, 203, 204])], &target).await?;
        assert!(places.iter().all(Option::is_some), "{places:?}");
        assert!((0..5).all(|p| body_of(&rows, p).starts_with("third") && version_of(&rows, p) == 3));

        // (the whole unsorted file and ten absent keys: hashed)
        let mut probe: Vec<i64> = vec![5, 120, 130, 999, 5, 149, 299];
        probe.extend(200..260);
        probe.extend(1000..1010);
        let (rows, places) = found_many(&lake, "t", &meta, &[ask(&probe)], &target).await?;
        assert_eq!(places.iter().flatten().count(), 65, "5 of the first seven, and all of 200..260");
        for (k, place) in probe.iter().zip(&places) {
            let one = lookup_versioned(&lake, "t", &meta, &[k.to_string()]).await?;
            assert_eq!(one.map(|(r, v, _)| (body_of(&r, 0), v as i64)), place.map(|p| (body_of(&rows, p), version_of(&rows, p))), "key {k}");
        }

        let (rows, places) = found_many(&lake, "t", &meta, &[ask(&[1000, 1001])], &target).await?;
        assert_eq!(rows.num_rows(), 0);
        assert_eq!(rows.schema(), target);
        assert_eq!(places, vec![None, None]);
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Keys of other types than the files' columns are compared as the key's type says (`as_keys`, `in_type_of`): a composite key
    /// whose file writes its id as Int32, and a text key whose file writes it as LargeUtf8 and is asked with Utf8View keys. Each
    /// key's answer is what one key at a time finds.
    #[tokio::test]
    async fn keys_of_other_types_find_what_one_key_finds() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, Int32Array, LargeStringArray, StringArray, StringViewArray};
        use datafusion::arrow::datatypes::{Field, Int64Type, Schema, SchemaRef};
        use datafusion::parquet::arrow::ArrowWriter;
        let dir = std::env::temp_dir().join(format!("pondra-found-many-types-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let write = |name: &str, batch: RecordBatch, ord: u64| -> anyhow::Result<DataFile> {
            let path = format!("data/{name}/0.parquet");
            let full = dir.join(&path);
            std::fs::create_dir_all(full.parent().unwrap())?;
            let mut w = ArrowWriter::try_new(std::fs::File::create(&full)?, batch.schema(), None)?;
            w.write(&batch)?;
            w.close()?;
            Ok(DataFile { path, bytes: std::fs::metadata(&full)?.len(), rows: batch.num_rows() as u64, ord, ..Default::default() })
        };
        let body_of = |r: &RecordBatch, p: usize| r.column_by_name("body").unwrap().as_string::<i32>().value(p).to_string();
        let version_of = |r: &RecordBatch, p: usize| r.column_by_name("_version").unwrap().as_primitive::<Int64Type>().value(p);

        // Composite (id, name): the file's id is Int32, sorted by (id, name), three names for each of 20 ids.
        let rows: Vec<(i32, &str)> = (0..20).flat_map(|id| ["a", "b", "c"].map(|n| (id, n))).collect();
        let c_batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef),
            ("name", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef),
            ("body", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| format!("{}-{}", r.0, r.1)))) as ArrayRef),
            ("_version", Arc::new(Int64Array::from_iter_values(rows.iter().map(|_| 1i64))) as ArrayRef),
        ])?;
        let mut c_meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("name".into(), "Utf8".into()), ("body".into(), "Utf8".into()), ("_version".into(), "Int64".into())]);
        c_meta.key = vec!["id".into(), "name".into()];
        c_meta.files = vec![write("c", c_batch, 1)?];
        let c_target: SchemaRef = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        // (5 with b; 5 with a name the file lacks; 7 with a; an id the file lacks; an id Int32 can't hold)
        let c_keys: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values([5, 5, 7, 99, 3_000_000_000])),
            Arc::new(StringViewArray::from_iter_values(["b", "zz", "a", "a", "a"])),
        ];
        let (rows_c, places) = found_many(&lake, "c", &c_meta, &c_keys, &c_target).await?;
        assert_eq!(places, vec![Some(0), None, Some(1), None, None]);
        assert_eq!((body_of(&rows_c, 0), body_of(&rows_c, 1)), ("5-b".to_string(), "7-a".to_string()));
        for ((id, name), place) in [("5", "b"), ("5", "zz"), ("7", "a"), ("99", "a"), ("3000000000", "a")].iter().zip(&places) {
            let one = lookup_versioned(&lake, "c", &c_meta, &[id.to_string(), name.to_string()]).await?;
            assert_eq!(one.map(|(r, v, _)| (body_of(&r, 0), v as i64)), place.map(|p| (body_of(&rows_c, p), version_of(&rows_c, p))), "{id}, {name}");
        }

        // Text key: the file's name is LargeUtf8 (its footer keeps the type), asked with Utf8View keys.
        let names: Vec<String> = (0..100).map(|i| format!("k{i:03}")).collect();
        let n_batch = RecordBatch::try_from_iter([
            ("name", Arc::new(LargeStringArray::from_iter_values(names.iter())) as ArrayRef),
            ("body", Arc::new(StringArray::from_iter_values(names.iter().map(|n| format!("v{n}")))) as ArrayRef),
            ("_version", Arc::new(Int64Array::from_iter_values(names.iter().map(|_| 1i64))) as ArrayRef),
        ])?;
        let mut n_meta = TableMeta::with_columns(vec![("name".into(), "Utf8".into()), ("body".into(), "Utf8".into()), ("_version".into(), "Int64".into())]);
        n_meta.key = vec!["name".into()];
        n_meta.files = vec![write("n", n_batch, 1)?];
        let n_target: SchemaRef = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let n_keys: Vec<ArrayRef> = vec![Arc::new(StringViewArray::from_iter_values(["k007", "zz", "k099", "k000", "k1000"]))];
        let (rows_n, places) = found_many(&lake, "n", &n_meta, &n_keys, &n_target).await?;
        assert_eq!(places, vec![Some(0), None, Some(1), Some(2), None]);
        assert_eq!((body_of(&rows_n, 0), body_of(&rows_n, 1), body_of(&rows_n, 2)), ("vk007".to_string(), "vk099".to_string(), "vk000".to_string()));
        for (name, place) in ["k007", "zz", "k099", "k000", "k1000"].iter().zip(&places) {
            let one = lookup_versioned(&lake, "n", &n_meta, &[name.to_string()]).await?;
            assert_eq!(one.map(|(r, v, _)| (body_of(&r, 0), v as i64)), place.map(|p| (body_of(&rows_n, p), version_of(&rows_n, p))), "{name}");
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Keys in a file's big block (past `WHOLE`, kept as its key alone) are read by their places (`rows_at`), several at once, as
    /// one key at a time reads them.
    #[tokio::test]
    async fn many_keys_of_a_big_block_read_their_rows_by_place() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, StringArray};
        use datafusion::arrow::datatypes::{Field, Int64Type, Schema, SchemaRef};
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let dir = std::env::temp_dir().join(format!("pondra-found-many-big-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let width = 5_000;
        let body = |i: i64| format!("{i:0width$}");
        // (one row group of 2,000 bodies of 5,000 characters: 10 MB, past WHOLE)
        let path = "data/t/big.parquet".to_string();
        let full = dir.join(&path);
        std::fs::create_dir_all(full.parent().unwrap())?;
        let props = WriterProperties::builder().set_max_row_group_row_count(Some(2_000)).set_data_page_row_count_limit(64).set_write_batch_size(64).build();
        let mut w = ArrowWriter::try_new(std::fs::File::create(&full)?, schema.clone(), Some(props))?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(0..2_000)),
            Arc::new(StringArray::from_iter_values((0..2_000).map(body))),
            Arc::new(Int64Array::from_iter_values((0..2_000).map(|_| 1))),
        ];
        w.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
        w.close()?;
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("body".into(), "Utf8".into()), ("_version".into(), "Int64".into())]);
        meta.key = vec!["id".into()];
        meta.files = vec![DataFile { path, bytes: std::fs::metadata(&full)?.len(), rows: 2_000, ord: 1, ..Default::default() }];
        let target: SchemaRef = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let keys = [0i64, 37, 1000, 1999, 1000];
        let (rows, places) = found_many(&lake, "t", &meta, &[Arc::new(Int64Array::from_iter_values(keys)) as ArrayRef], &target).await?;
        assert_eq!(places, (0..5).map(Some).collect::<Vec<_>>());
        for (p, k) in keys.iter().enumerate() {
            assert_eq!(rows.column_by_name("body").unwrap().as_string::<i32>().value(p), body(*k), "key {k}");
            let one = lookup_versioned(&lake, "t", &meta, &[k.to_string()]).await?.expect("found");
            assert_eq!(one.0.column_by_name("body").unwrap().as_string::<i32>().value(0), body(*k));
            assert_eq!(rows.column_by_name("_version").unwrap().as_primitive::<Int64Type>().value(p), one.1 as i64);
        }
        // (a longer list than its slabs are kept for is a plan's, of a table queries may hold in memory: `hot`)
        let huge = { let mut huge = meta.clone(); huge.files[0].bytes = u64::MAX; huge };
        assert_eq!([(&meta, 32), (&meta, 33), (&huge, 33)].map(|(meta, keys)| planned_sooner(&lake, meta, keys)), [false, true, false]);
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// The log tail's keys asked at once (`found_many`) are found as one key at a time finds them (`lookup_versioned`): a key
    /// written in two commits (its newest row), a key deleted in the log, and keys never written.
    #[tokio::test]
    async fn a_tails_keys_find_what_one_key_finds() -> anyhow::Result<()> {
        use crate::log::{Append, Outcome, Sequencer, Src};
        use datafusion::arrow::array::{AsArray, StringArray};
        use datafusion::arrow::datatypes::{Field, Int64Type, Schema, SchemaRef};
        let lake = Lake::open(&format!("memory://tail-keys-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["body", "Utf8"]], "key": ["id"]}"#).await.expect("a table");
        let seq = Sequencer::start(lake.clone(), None).await.expect("a sequencer");
        // Three commits: 50 keys, then 10 of them again, then id 15 deleted (a row with `_deleted` true).
        let commits: Vec<Vec<(i64, &str, bool)>> = vec![
            (0..50).map(|i| (i, "first", false)).collect(),
            (10..20).map(|i| (i, "second", false)).collect(),
            vec![(15, "", true)],
        ];
        for (k, rows) in commits.iter().enumerate() {
            let batch = RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef),
                ("body", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef),
                ("_deleted", Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.2)))) as ArrayRef),
            ])?;
            let src = Src { producer: format!("tail-keys-{k}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
            let (ack, _) = tokio::sync::oneshot::channel();
            let flush = crate::log::pack(&lake, &[Append { table: "t".into(), src, batch, ack, placed: None, rules: None, also: vec![], followed: None }]).await.expect("packed");
            assert!(matches!(seq.submit(flush).await.expect("committed"), Outcome::Acks(_)), "commit {k}");
        }
        let meta = lake.cat.meta(&crate::store::table_key("t")).await?.expect("the table's meta");
        let target: SchemaRef = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("_version", DataType::Int64, true)]));
        let keys = [3i64, 12, 15, 77, 12];
        let (rows, places) = found_many(&lake, "t", &meta, &[Arc::new(Int64Array::from_iter_values(keys)) as ArrayRef], &target).await?;
        assert_eq!(places, vec![Some(0), Some(1), None, None, Some(2)]);
        let body_of = |r: &RecordBatch, p: usize| r.column_by_name("body").unwrap().as_string::<i32>().value(p).to_string();
        let version_of = |r: &RecordBatch, p: usize| r.column_by_name("_version").unwrap().as_primitive::<Int64Type>().value(p);
        assert_eq!((body_of(&rows, 0), body_of(&rows, 1), body_of(&rows, 2)), ("first".to_string(), "second".to_string(), "second".to_string()));
        assert!(version_of(&rows, 1) > version_of(&rows, 0), "the second commit's version is newer");
        for (k, place) in keys.iter().zip(&places) {
            let one = lookup_versioned(&lake, "t", &meta, &[k.to_string()]).await?;
            assert_eq!(one.map(|(r, v, _)| (body_of(&r, 0), v as i64)), place.map(|p| (body_of(&rows, p), version_of(&rows, p))), "key {k}");
        }
        lake.cat.close().await?;
        Ok(())
    }

    #[test]
    fn a_writes_where_names_its_key_as_a_lookup_does() {
        let meta = { let mut entry = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into()), ("v".into(), "Int64".into()), ("u".into(), "Utf8".into())]); entry.key = vec!["a".into(), "b".into()]; entry.ids = true; entry };
        let key_where = |meta: &TableMeta, name: &str, cond: &str| sought_by(meta, || asked_where(meta, name, cond)).filter(|s| s.keys.len() == 1 && s.checks.is_empty()).map(|s| s.keys[0].text.clone());
        let key = |cond: &str| key_where(&meta, "s.t", cond);
        let k = |a: &str, b: &str| Some(vec![a.to_string(), b.to_string()]);
        assert_eq!(key("a = 1 AND b = 'x'"), k("1", "x"));
        assert_eq!(key("b = 'O''Brien' AND a = 2"), k("2", "O'Brien"), "in key order, a string as its value");
        // (as an application's library spells it: each column after its table's name, in parentheses, a list of one, a cast to its
        // column's kind that leaves the value as it is, and Prisma's `1=1`)
        for spelled in ["(a = 1) AND b = 'x'", "(t.a = 1 AND \"t\".\"b\" = 'x')", "s.t.a IN (1) AND B = 'x' AND 1=1", "a = 1::INTEGER AND b = 'x'::VARCHAR", "a = CAST('1' AS BIGINT) AND b = 'x'::text"] {
            assert_eq!(key(spelled), k("1", "x"), "{spelled}");
        }
        for other in ["x.a = 1 AND b = 'x'", "s.a = 1 AND b = 'x'", "\"A\" = 1 AND b = 'x'", "a IN (1, 2) AND b = 'x'", "a NOT IN (1) AND b = 'x'", "a = 1 AND b = 'x' AND 1=2", "a = 1 AND b = 'x' AND 'y' = 'y'",
                      "a = 70000::SMALLINT AND b = 'x'", "a = 1.5::INT AND b = 'x'", "a = 1::DOUBLE AND b = 'x'", "a = 1::TEXT AND b = 'x'", "a = 1 AND b = 'xyz'::VARCHAR(2)", "a = 1 AND b = 5::TEXT", "a = TRY_CAST('1' AS INT) AND b = 'x'"] {
            assert_eq!(key(other), None, "{other}");
        }
        for other in ["a = 1", "a = 1 AND b = 'x' AND v = 3", "a = 1 AND a = 2", "a = 1 OR b = 'x'", "a > 1 AND b = 'x'", "a = NULL AND b = 'x'", "a = $1 AND b = 'x'", "a = 1 AND b = 'x' x", ""] {
            assert_eq!(key(other), None, "{other}");
        }
        // (a whole-number constant for an integer key is its value, as SQL works it out; any other expression is SQL's)
        for (folds, to) in [("a = 7 * 12345 AND b = 'x'", "86415"), ("a = -5 AND b = 'x'", "-5"), ("a = (1 + 2) * -(3 - 1) AND b = 'x'", "-6"), ("a = +4 AND b = 'x'", "4")] {
            assert_eq!(key(folds), k(to, "x"), "{folds}");
        }
        for other in ["a = 7 / 2 AND b = 'x'", "a = 7 % 2 AND b = 'x'", "a = 9223372036854775807 + 1 AND b = 'x'", "a = -(-9223372036854775807 - 1) AND b = 'x'",
                      "a = v + 1 AND b = 'x'", "a = $1 + 1 AND b = 'x'", "a = 1.5 * 2 AND b = 'x'", "a = 1 AND b = 1 + 2", "a = 1 AND b = 'x' || 'y'"] {
            assert_eq!(key(other), None, "{other}");
        }
        // (a string written any way Postgres takes is its value; a form not taken here is SQL's to answer)
        for spelled in ["b = E'O\\'Brien' AND a = 2", "b = $$O'Brien$$ AND a = 2", "b = $q$O'Brien$q$ AND a = 2", "b = N'O''Brien' AND a = 2"] {
            assert_eq!(key(spelled), k("2", "O'Brien"), "{spelled}");
        }
        assert_eq!(key("b = E'a\\tb' AND a = 2"), k("2", "a\tb"), "an escape as the character it stands for");
        for other in ["a = 1 AND b = X'61'", "a = 1 AND b = 5", "a = 1.5L AND b = 'x'", "a = 1 AND b = U&'x'", "a = true AND b = 'x'", "a = 1 AND b = true"] {
            assert_eq!(key(other), None, "{other}");
        }
        // (several keys, each once and in their order; and what else a row is to meet, by column)
        let keys = |cond: &str| sought_by(&meta, || asked_where(&meta, "s.t", cond)).map(|s| s.keys.iter().map(|k| k.text.join("/")).collect::<Vec<_>>().join(" "));
        assert_eq!(keys("b IN ('y', 'x') AND a IN (2, 1, 2)").as_deref(), Some("1/x 1/y 2/x 2/y"));
        let shown = |values: &ArrayRef| (0..values.len()).map(|i| datafusion::arrow::util::display::array_value_to_string(values, i).unwrap()).collect::<Vec<_>>().join("|");
        let checks = |cond: &str| {
            let checks = sought_by(&meta, || asked_where(&meta, "s.t", &format!("a = 1 AND {cond} AND b = 'x'")))?.checks;
            Some(checks.iter().map(|c| match c {
                Check::Null(c, none) => format!("{c} {none}"),
                Check::Any(c, values) => format!("{c} {}", shown(values)),
                Check::Than(c, op, value) => format!("{c} {op} {}", shown(value)),
            }).collect::<Vec<_>>().join(", "))
        };
        for (cond, asks) in [("v = 3", "v 3"), ("t.v IN (3, '4')", "v 3|4"), ("v IS NULL", "v true"), ("(\"t\".\"u\" IS NOT NULL)", "u false"), ("u = 'O''Brien' AND v = -1", "v -1, u O'Brien"), ("a IS NOT NULL", "a false"),
            ("v > 3", "v > 3"), ("v <> 3", "v != 3"), ("t.v <= -3 AND v >= CAST('-9' AS INT)", "v >= -9, v <= -3"), ("(v BETWEEN 3 AND 5)", "v >= 3, v <= 5"), ("u != 'O''Brien'", "u != O'Brien"), ("a < 9", "a < 9")] {
            assert_eq!(checks(cond).as_deref(), Some(asks), "{cond}");
        }
        for sqls in ["v > 1.5", "v < 99999999999999999999", "u > 'a'", "v > u", "v <> NULL", "v NOT BETWEEN 3 AND 5", "3 < v", "v = u", "v = NULL", "v = 1.5", "v = 'x'", "v NOT IN (1)", "u = 5", "v", "NOT v", "w IS NULL", "x.v = 3", "(v = 3 OR v IS NULL)", "v IS NOT DISTINCT FROM 3", "_version = 3"] {
            assert_eq!(checks(sqls), None, "SQL's to answer: {sqls}");
        }
        let flag = { let mut entry = TableMeta::with_columns(vec![("f".into(), "Boolean".into())]); entry.key = vec!["f".into()]; entry };
        assert_eq!([key_where(&flag, "t", "f = true"), key_where(&flag, "t", "f = 1")], [Some(vec!["true".to_string()]), None], "a boolean for a boolean's key alone, and no number for it");
        let uuid = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("u".into(), "Utf8".into())], sql_types: [("u".to_string(), "uuid".to_string())].into(), ..Default::default() }); entry.key = vec!["u".into()]; entry };
        assert_eq!(key_where(&uuid, "t", "u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"), Some(vec!["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_string()]), "a uuid as the column holds it");
        assert_eq!(key_where(&uuid, "t", "t.u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'::uuid"), Some(vec!["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_string()]), "and one cast to it");
        for other in ["u = 'junk'::uuid", "u = 'junk'::text"] {
            assert_eq!(key_where(&uuid, "t", other), None, "SQL refuses it: {other}");
        }
        let ttl = { let mut entry = meta.clone(); entry.ttl = Some(("v".into(), 60)); entry };
        assert_eq!(key_where(&ttl, "t", "a = 1 AND b = 'x'"), None, "a TTL's table: SQL answers it");
    }
}

/// This lake's row groups for lookups (`Groups`).
pub fn groups(lake: &Lake) -> Arc<Groups> { lake.state::<Groups>().expect("the engine keeps a lake's lookups (`engine::ENGINE`)") }
