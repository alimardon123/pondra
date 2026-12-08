//! Serving reads without SQL. The current row of one key in an upsert table is found the way an
//! LSM finds it: the log tail newest-first, then the files newest-first. Each file is narrowed to
//! the blocks whose key range can hold the key (its format's index: Parquet's row groups and their
//! statistics), and a block is decoded once and then kept in memory. A lookup costs a scan of one
//! cached block — tens of microseconds — instead of planning and running a query.
use crate::store::*;
use crate::ledger::{ByteLru, Charged};
use anyhow::{Context, Result};
use datafusion::arrow::array::{make_comparator, Array, BooleanArray, RecordBatch};
use datafusion::arrow::compute::kernels::cmp::{eq, lt_eq};
use datafusion::arrow::compute::{and, cast, SortOptions};
use datafusion::datasource::listing::ListingTableUrl;
use crate::file_formats::{BlockIndex, Stored};
use datafusion::scalar::ScalarValue;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Decoded blocks (least recently used out past `new`'s bytes), the rows lookups found in blocks too big to keep whole,
/// and files' indexes, per node.
pub struct Groups {
    rows: Mutex<ByteLru<(String, usize), (RecordBatch, bool, bool)>>, // (rows, sorted by key, whole: else its key alone), each charged its rows' memory
    found: Mutex<ByteLru<(String, usize, usize), RecordBatch>>,      // (by file, block and first place: rows read around a key, `SLAB`)
    indexes: Mutex<HashMap<String, Arc<dyn BlockIndex>>>,
}

/// The row groups and rows held for lookups (at most `max` bytes, and a quarter of it in rows), the least recently used
/// given back first, rows before blocks.
impl Charged for Groups {
    fn held(&self) -> usize { self.rows.held() + self.found.held() }

    fn give_back(&self, bytes: usize) -> usize {
        let rows = self.found.give_back(bytes);
        rows + self.rows.give_back(bytes.saturating_sub(rows))
    }

    fn gives_back(&self) -> bool { true }

    fn inside(&self) -> bool { !crate::store::own_cache_budget() }
}

impl Groups {
    /// At most `max` bytes in all: a quarter of it in rows found, the rest in blocks (each its own LRU: given `max`, the
    /// blocks held their whole budget beside the rows' quarter, 1.25 times it, 12-01 audit L15).
    pub fn new(max: usize) -> Self { Groups { rows: Mutex::new(ByteLru::new(max - max / 4)), found: Mutex::new(ByteLru::new(max / 4)), indexes: Default::default() } }
}

/// A lake's row groups for lookups, made as it opens (`lake_state::Registered::add_at_open`): its caches give memory back
/// in the order it lists them (`Lake::caches`), and every lookup reads them.
impl crate::lake_state::LakeState for Groups {
    const NAME: &'static str = "lookups";
    const ABOUT: &'static str = "decoded blocks and indexes of the files key lookups read";

    fn make() -> Self { Groups::new(crate::store::cache_mb() << 19) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self) }
}

impl Lake {
    /// This lake's row groups for lookups (`Groups`).
    pub fn groups(&self) -> Arc<Groups> { self.state::<Groups>().expect("the engine keeps a lake's lookups (`engine::ENGINE`)") }
}

/// The newest row of `key` (comma-separated values, in key order) in upsert table `meta`, if it
/// exists, isn't deleted and isn't past the table's TTL. Table metadata first, then the log: one consistent snapshot.
pub async fn lookup(lake: &Lake, table: &str, meta: &TableMeta, key: &str) -> Result<Option<RecordBatch>> {
    let parts: Vec<String> = key.split(',').map(str::to_string).collect();
    anyhow::ensure!(parts.len() == meta.key.len(), "the key of {table} has {} parts", meta.key.len());
    lookup_typed(lake, table, meta, &typed(meta, &parts)?).await
}

/// Each part of a key (in key order, each as its value is written, a comma and all) as its column's type.
fn typed<'a>(meta: &'a TableMeta, parts: &[String]) -> Result<Vec<(&'a str, ScalarValue)>> {
    let types: HashMap<&str, &str> = meta.columns().collect();
    meta.key.iter().zip(parts).map(|(c, v)| Ok((c.as_str(), ScalarValue::try_from_string(v.clone(), &types[c.as_str()].parse()?)?))).collect()
}

/// `lookup` of a key already typed (`typed`).
async fn lookup_typed(lake: &Lake, table: &str, meta: &TableMeta, keys: &[(&str, ScalarValue)]) -> Result<Option<RecordBatch>> {
    let row = match newest_in_log(lake, table, meta, keys).await? {
        Some((row, _, _)) => Some(row),
        None => newest_in_files(lake, meta, keys).await?,
    };
    // (a live row's `_deleted` is NULL, whose value bit is whatever the decoder left: check it's valid)
    let deleted = |r: &RecordBatch| r.column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<BooleanArray>().map(|b| b.is_valid(0) && b.value(0)));
    let Some(r) = row else { return Ok(None) };
    let now = crate::log::now_us() as i64;
    Ok((deleted(&r) != Some(true) && !meta.past_ttl(&r, now)?).then_some(r))
}

/// A SQL point query: exactly `SELECT <columns or *> FROM <upsert table> WHERE <key> = <value>
/// [AND …]` naming every key column, and nothing else. The value may be a literal or a parameter
/// (`$1`: a prepared statement's, whose columns and parameter types are known without planning).
pub struct Point {
    pub table: String,
    pub meta: Arc<TableMeta>,
    pub names: Vec<String>,      // the columns it returns
    pub shown: Vec<String>,      // what its answer calls them (`SELECT name AS n`: n)
    pub key: Vec<Option<String>>, // each key column's value, in key order (None: a parameter)
    params: HashMap<String, String>, // a key column a parameter stands for -> its name (`$1`: "1", `$id`: "id")
}

impl Point {
    /// Its answer's columns.
    pub fn schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { self.typed(&self.shown) }

    /// The columns it reads, by their table's names, as the answer's types.
    fn typed(&self, names: &[String]) -> Result<datafusion::arrow::datatypes::SchemaRef> {
        let types: HashMap<&str, &str> = self.meta.columns().collect();
        crate::answer::schema(&self.names.iter().zip(names).map(|(c, n)| (n.clone(), types[c.as_str()].to_string())).collect::<Vec<_>>())
    }

    /// What it holds of its own, as the node's line counts it (its table's meta is the catalog's, shared).
    fn bytes(&self) -> usize {
        let text = |s: &String| 24 + s.len();
        std::mem::size_of::<Point>() + self.table.len() + self.names.iter().chain(&self.shown).map(text).sum::<usize>()
            + self.key.iter().map(|k| 24 + k.as_ref().map_or(0, |k| k.len())).sum::<usize>()
            + self.params.iter().map(|(k, v)| text(k) + text(v)).sum::<usize>()
    }

    /// Which types its columns are (`pg_types`: a uuid, json or jsonb): its table's own, by name.
    pub fn types(&self) -> Vec<Option<crate::pg_types::Ty>> { self.names.iter().map(|n| self.meta.col(n).and_then(|c| c.held.as_deref()).and_then(crate::pg_types::Ty::of)).collect() }

    /// Its parameters' types (`$1`…, in order), as the key columns they stand for.
    pub fn parameters(&self, sql: &str) -> Vec<datafusion::arrow::datatypes::DataType> {
        let n = (1..).take_while(|i| sql.contains(&format!("${i}"))).count();
        let types: HashMap<&str, &str> = self.meta.columns().collect();
        let mut out = vec![datafusion::arrow::datatypes::DataType::Utf8; n];
        for (k, v) in self.meta.key.iter().zip(&self.key) {
            if v.is_none() {
                if let Some(i) = self.params.get(k).and_then(|p| p.parse::<usize>().ok()).filter(|i| (1..=n).contains(i)) {
                    out[i - 1] = crate::answer::dtype(types[k.as_str()]).unwrap_or(datafusion::arrow::datatypes::DataType::Utf8);
                }
            }
        }
        out
    }

    /// Its key's values in key order, as its columns' types, each parameter's taken from `params` (a request's, by name: a
    /// statement's `$1` is "1", its `$id` "id"). None when SQL answers it: a parameter with no value there (a session's
    /// variable, say), one SQL reads otherwise than the same text written in its place (NULL, an expression, a list, a
    /// number for a text key: `key_of`), or a value its column's type can't hold.
    pub fn key_by(&self, params: &HashMap<String, serde_json::Value>) -> Option<Vec<(&str, ScalarValue)>> {
        use serde_json::Value;
        let text = |c: &str| self.meta.columns().any(|(n, t)| n == c && t.contains("Utf8"));
        let parts = self.meta.key.iter().zip(&self.key).map(|(k, v)| match v {
            Some(v) => Some(v.clone()),
            None => match params.get(self.params.get(k)?)? {
                Value::String(s) => Some(spelled(&self.meta, k, s.clone())),
                Value::Number(n) if !text(k) => Some(n.to_string()),
                Value::Bool(b) => Some(b.to_string()),
                _ => None,
            },
        });
        typed(&self.meta, &parts.collect::<Option<Vec<String>>>()?).ok()
    }

    /// A row of its table (its columns by the table's names, as `lookup_versioned` or a transaction gives it) as its answer: its
    /// columns, by name (a row from before an ADD COLUMN lacks one), under the names its answer gives them.
    pub fn shaped(&self, r: &RecordBatch) -> Result<RecordBatch> {
        let read = crate::query::conform(r, &self.typed(&self.names)?)?;
        Ok(RecordBatch::try_new(self.schema()?, read.columns().to_vec())?)
    }

    /// The row of `key` (`key_by`), or no rows: as its columns.
    pub async fn row(&self, lake: &Lake, key: &[(&str, ScalarValue)]) -> Result<RecordBatch> {
        Ok(match lookup_typed(lake, &self.table, &self.meta, key).await? {
            Some(r) => self.shaped(&r)?,
            None => RecordBatch::new_empty(self.schema()?),
        })
    }
}

/// `sql` as a point query, if it is one (`Point`) the request being served may read (`rights::Scope::reads`: a user
/// granted some tables, every column it returns and its key's; SQL refuses the rest, naming the column). Worked out once
/// per version of what it reads (its table's entry, `Catalog::seen`; the catalog's version where that isn't known), for
/// everyone. Not per `visible()`, which only the log's segments move: an `ALTER TABLE` or a tiering round changes the
/// table's entry, and leaves no kept `Point` with the table's old columns and files. A node whose catalog has no version
/// (a follower between seeds) works it out each time.
pub async fn point(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<Arc<Point>>> {
    Ok(worked_out(lake, sql).await?.filter(|p| scope.reads(&p.table, p.names.iter().chain(&p.meta.key).map(String::as_str))))
}

async fn worked_out(lake: &Lake, sql: &str) -> Result<Option<Arc<Point>>> {
    let head = sql.trim_start();
    if !head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select")) {
        return Ok(None); // (most statements: no parse)
    }
    let Some(now) = lake.cat.version() else { return Ok(point_of(lake, sql).await?.map(Arc::new)) };
    let plans = lake.state::<PointPlans>()?;
    if let Some((kept, p)) = plans.0.lock().unwrap().get(sql) {
        if kept.holds(&lake.cat, now) {
            return Ok(p.clone());
        }
    }
    let p = point_of(lake, sql).await?.map(Arc::new);
    // (a plan holds its table's columns and files, which its entry says: the rows are read live, so only the entry keeps it)
    let kept = match &p {
        Some(p) => lake.cat.seen([p.table.clone()], crate::store::Part::Entries, now).map(crate::store::KeptBy::Seen).unwrap_or(crate::store::KeptBy::At(now)),
        None => crate::store::KeptBy::At(now),
    };
    let bytes = 64 + sql.len() + p.as_ref().map_or(0, |p| p.bytes());
    let left = plans.0.lock().unwrap().put(sql.to_string(), (kept, p.clone()), bytes);
    drop(left); // (after the lock)
    Ok(p)
}

/// The statements `point` worked out on a lake, by statement, with what each was worked out from (`KeptBy`: the versions
/// of its table's entry, or the catalog's version): the newest 4096, each charged its statement and plan to the lake's
/// line, which takes them back when it needs the memory (`cache_bytes{cache="point_plans"}`).
pub struct PointPlans(Arc<Mutex<ByteLru<String, (crate::store::KeptBy, Option<Arc<Point>>)>>>);

#[cfg(test)]
impl PointPlans {
    /// Was `sql` worked out as a point query (`point`), exactly as written?
    pub fn holds(&self, sql: &str) -> bool { self.0.lock().unwrap().get(sql).is_some_and(|(_, p)| p.is_some()) }
}

impl crate::lake_state::LakeState for PointPlans {
    const NAME: &'static str = "point_plans";
    const ABOUT: &'static str = "the statements worked out as point queries, with the versions of their tables' entries each was worked out at";

    fn make() -> Self { PointPlans(Arc::new(Mutex::new(ByteLru::new(usize::MAX).with_count(4096)))) }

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

async fn point_of(lake: &Lake, sql: &str) -> Result<Option<Point>> {
    use datafusion::sql::sqlparser::ast::*;
    let head = sql.trim_start();
    if !head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select")) || !sql.to_lowercase().contains(" where ") {
        return Ok(None); // (most statements: no parse)
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Ok(None) }; // (the statement's looks parsed it already: `parsed.rs`)
    let (Some(stmt), true) = (stmts.pop(), stmts.is_empty()) else { return Ok(None) };
    let Statement::Query(q) = &stmt else { return Ok(None) };
    let SetExpr::Select(s) = q.body.as_ref() else { return Ok(None) };
    let (Some(TableWithJoins { relation: TableFactor::Table { name, .. }, .. }), Some(filter)) = (s.from.first(), &s.selection) else { return Ok(None) };
    // Nothing but these parts: the statement must print back as exactly them.
    let items = s.projection.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    if stmt.to_string() != format!("SELECT {items} FROM {name} WHERE {filter}") {
        return Ok(None);
    }
    let table = crate::text::object(name);
    let Some(meta) = lake.cat.meta(&table_key(&table)).await? else { return Ok(None) };
    if !pointable(&meta) {
        return Ok(None);
    }
    let Some((key, params)) = key_of(&meta, filter) else { return Ok(None) };
    let Some((names, shown)) = answered(&meta, name, &s.projection) else { return Ok(None) };
    Ok(Some(Point { table, meta, names, shown, key, params }))
}

/// The columns a lookup's `SELECT` list reads, and what its answer calls each: `*`, or columns of `from` by name, bare
/// or qualified by the table (`kv.name`), each with an alias or none (`name AS n`), as SQL would answer them. None for
/// anything else, or two answer columns with one name: SQL answers those.
fn answered(meta: &TableMeta, from: &datafusion::sql::sqlparser::ast::ObjectName, items: &[datafusion::sql::sqlparser::ast::SelectItem]) -> Option<(Vec<String>, Vec<String>)> {
    use datafusion::sql::sqlparser::ast::*;
    if let [SelectItem::Wildcard(_)] = items {
        let all: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted").collect(); // (as `SELECT *` shows it)
        return Some((all.clone(), all));
    }
    let table: Vec<String> = from.0.iter().filter_map(|p| p.as_ident()).map(crate::text::ident).collect();
    let column = |e: &Expr| -> Option<String> {
        let c = match e {
            Expr::Identifier(c) => crate::text::ident(c),
            Expr::CompoundIdentifier(parts) => {
                let (c, by) = parts.split_last()?;
                let by: Vec<String> = by.iter().map(crate::text::ident).collect();
                if by.is_empty() || !table.ends_with(&by) {
                    return None;
                }
                crate::text::ident(c)
            }
            _ => return None,
        };
        (c != "_deleted" && meta.columns().any(|(n, _)| n == c)).then_some(c)
    };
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

/// A table a key lookup answers without SQL: keyed, with no merge, no renamed or moved columns, no event-time order and no
/// TTL (SQL answers those).
fn pointable(meta: &TableMeta) -> bool {
    !meta.key.is_empty() && meta.merge.is_empty() && !meta.mapped() && !meta.moved() && meta.order.is_none() && meta.ttl.is_none()
}

/// The key `filter` names: `<key> = <value> [AND …]`, each of `meta`'s key columns once and no other column. Its values in
/// key order (None: a parameter, whose name the map gives). None: any other condition.
fn key_of(meta: &TableMeta, filter: &datafusion::sql::sqlparser::ast::Expr) -> Option<(Vec<Option<String>>, HashMap<String, String>)> {
    use datafusion::sql::sqlparser::ast::{BinaryOperator, DollarQuotedString, Expr, Value};
    let text = |c: &str| meta.columns().any(|(n, t)| n == c && t.contains("Utf8"));
    let (mut eqs, mut params) = (vec![], HashMap::new());
    let mut stack = vec![filter];
    while let Some(e) = stack.pop() {
        match e {
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => stack.extend([left.as_ref(), right.as_ref()]),
            Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => match (left.as_ref(), right.as_ref()) {
                (Expr::Identifier(c), Expr::Value(v)) => match &v.value {
                    Value::Placeholder(p) => {
                        params.insert(c.value.clone(), p.trim_start_matches('$').to_string());
                        eqs.push((c.value.clone(), None));
                    }
                    // (a string's value, not the text it was typed as: `'O''Brien'`, `E'O\'Brien'`, `$$O'Brien$$` and
                    // `N'O''Brien'` are all `O'Brien`)
                    Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) | Value::NationalStringLiteral(s) | Value::DollarQuotedString(DollarQuotedString { value: s, .. }) => eqs.push((c.value.clone(), Some(s.clone()))),
                    // (a number for a text key is compared as SQL converts the two: SQL answers it)
                    Value::Number(n, false) if !text(&c.value) => eqs.push((c.value.clone(), Some(n.clone()))),
                    Value::Boolean(b) => eqs.push((c.value.clone(), Some(b.to_string()))),
                    _ => return None, // (NULL, X'…', b'…', U&'…' and the like: SQL answers them)
                },
                _ => return None,
            },
            _ => return None,
        }
    }
    let mut cols: Vec<&String> = eqs.iter().map(|(c, _)| c).collect();
    cols.sort();
    let mut key: Vec<&String> = meta.key.iter().collect();
    key.sort();
    if cols != key {
        return None;
    }
    // (a uuid key written another way Postgres takes, `'A0EE…'`, is looked up as the column holds it)
    let key = meta.key.iter().map(|k| eqs.iter().find(|(c, _)| c == k).and_then(|(_, v)| v.clone()).map(|v| spelled(meta, k, v))).collect();
    Some((key, params))
}

/// A key column's value as the column holds it: a uuid written another way Postgres takes (`'A0EE…'`), as its own.
fn spelled(meta: &TableMeta, column: &str, v: String) -> String {
    match meta.uuid(column) {
        true => crate::pg_casts::uuid_spelled(&v).unwrap_or(v),
        false => v,
    }
}

/// The key a write's `WHERE` names on `meta`'s table, as a key lookup's (`point`) would: from the condition alone, with no
/// statement around it to parse (an UPDATE's, `txn::point_key`). None: not one key's, or a parameter in it.
pub fn key_where(meta: &TableMeta, cond: &str) -> Option<Vec<String>> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    if !pointable(meta) {
        return None;
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(cond).ok()?;
    let filter = p.parse_expr().ok()?;
    if p.peek_token().token != Token::EOF {
        return None;
    }
    key_of(meta, &filter)?.0.into_iter().collect()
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

/// Each row's hash of its key columns, as the key's types.
fn hashes(batch: &RecordBatch, keys: &[(&str, ScalarValue)]) -> Result<Vec<u64>> {
    let cols = keys.iter().map(|(c, v)| {
        let col = batch.column_by_name(c).context("key column missing")?;
        Ok(if col.data_type() == &v.data_type() { col.clone() } else { cast(col, &v.data_type())? })
    }).collect::<Result<Vec<_>>>()?;
    let mut out = vec![0; batch.num_rows()];
    datafusion::common::hash_utils::create_hashes(&cols, &KEYS, &mut out)?;
    Ok(out)
}

/// The log tail's newest row of the key, with the commit that wrote it and when (`Tail`).
async fn newest_in_log(lake: &Lake, table: &str, meta: &TableMeta, keys: &[(&str, ScalarValue)]) -> Result<Option<(RecordBatch, u64, u64)>> {
    let types: Vec<_> = keys.iter().map(|(_, v)| v.data_type()).collect();
    let id = table.to_string();
    let tails = lake.state::<TailKeys>()?;
    let tail = {
        let mut all = tails.0.lock().unwrap();
        match all.get(&id).filter(|t| matches!(&*t.lock().unwrap(), t if t.tiered == meta.tiered && t.types == types)) {
            Some(t) => t.clone(),
            None => {
                let made = Tail { tiered: meta.tiered, types, upto: meta.tiered, rows: HashMap::new(), segs: HashMap::new() };
                let bytes = made.bytes();
                let t = Arc::new(Mutex::new(made));
                let left = all.put(id.clone(), t.clone(), bytes);
                drop(all);
                drop(left); // (after the lock)
                t
            }
        }
    };
    // The segments committed since, hashed outside the lock (their rows may have to be read).
    let from = tail.lock().unwrap().upto;
    let mut fresh = vec![];
    for (n, seg) in lake.segments_after(from).await? {
        let hashed = match seg.parts.contains_key(table) {
            true => lake.segment_rows(n, &seg, table).await?.iter().map(|b| hashes(b, keys)).collect::<Result<Vec<_>>>()?,
            false => vec![],
        };
        fresh.push((n, seg, hashed));
    }
    let (hit, grown) = {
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
        let hit = match t.rows.is_empty() {
            true => None, // (no rows of the table since its files)
            false => {
                let mut want = [0];
                datafusion::common::hash_utils::create_hashes(&keys.iter().map(|(_, v)| v.to_array()).collect::<Result<Vec<_>, _>>()?, &KEYS, &mut want)?;
                t.rows.get(&want[0]).map(|&(n, b, i)| (n, t.segs[&n].clone(), b as usize, i as usize))
            }
        };
        (hit, grown)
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
    let Some((n, seg, b, i)) = hit else { return Ok(None) };
    let row = lake.segment_rows(n, &seg, table).await?[b].slice(i, 1);
    if last_match(&row, keys, false)?.is_some() {
        return Ok(Some((row, n, seg.ts_ms)));
    }
    for (n, seg) in lake.segments_after(meta.tiered).await?.into_iter().rev() {
        if seg.parts.contains_key(table) {
            for batch in lake.segment_rows(n, &seg, table).await?.iter().rev() {
                if let Some(i) = last_match(batch, keys, false)? {
                    return Ok(Some((batch.slice(i, 1), n, seg.ts_ms)));
                }
            }
        }
    }
    Ok(None)
}

/// `lookup`, with the row's `_version` (the commit that wrote it) and `_created_at` (µs): what a
/// transaction's change of one key needs (`txn::point_change`), and the 23505 check of a key (`constraints::held`). None: no
/// such row, a deleted one, one past the TTL (gone, as a statement sees it), or one from before rows had their system columns
/// in files.
pub async fn lookup_versioned(lake: &Lake, table: &str, meta: &TableMeta, key: &[String]) -> Result<Option<(RecordBatch, u64, Option<i64>)>> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit, TimestampMicrosecondType};
    anyhow::ensure!(key.len() == meta.key.len(), "the key of {table} has {} parts", meta.key.len());
    let keys = typed(meta, key)?;
    let created = |r: &RecordBatch| -> Result<Option<i64>> {
        let Some(c) = r.column_by_name(crate::text::CREATED).filter(|c| c.is_valid(0)) else { return Ok(None) };
        Ok(Some(cast(c, &DataType::Timestamp(TimeUnit::Microsecond, None))?.as_primitive::<TimestampMicrosecondType>().value(0)))
    };
    let deleted = |r: &RecordBatch| r.column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<BooleanArray>().map(|b| b.is_valid(0) && b.value(0))) == Some(true);
    let now = crate::log::now_us() as i64;
    if let Some((r, n, ts)) = newest_in_log(lake, table, meta, &keys).await? {
        let at = created(&r)?.unwrap_or(ts as i64 * 1000); // (a new row's: its commit's time)
        return Ok((!deleted(&r) && !meta.past_ttl(&r, now)?).then_some((r, n, Some(at))));
    }
    let Some(r) = newest_in_files(lake, meta, &keys).await? else { return Ok(None) };
    let Some(v) = r.column_by_name(crate::text::VERSION).filter(|c| c.is_valid(0)).map(|c| cast(c, &DataType::Int64)).transpose()? else { return Ok(None) };
    let v = v.as_primitive::<Int64Type>().value(0) as u64;
    let at = created(&r)?;
    Ok((!deleted(&r) && !meta.past_ttl(&r, now)?).then_some((r, v, at)))
}

/// The files, newest first (each holds one row per key).
async fn newest_in_files(lake: &Lake, meta: &TableMeta, keys: &[(&str, ScalarValue)]) -> Result<Option<RecordBatch>> {
    let mut files: Vec<&DataFile> = meta.files.iter().collect();
    files.sort_by_key(|f| std::cmp::Reverse(f.ord));
    let names: Vec<&str> = keys.iter().map(|(c, _)| *c).collect();
    for f in files {
        let index = index(lake, f).await?;
        for g in index.holding(keys[0].0, &keys[0].1)? {
            let (batch, sorted, whole) = block(lake, f, index.as_ref(), g, &names).await?;
            if let Some(i) = last_match(&batch, keys, sorted)? {
                return Ok(Some(match whole {
                    true => batch.slice(i, 1),
                    false => row_at(lake, f, index.as_ref(), g, i).await?, // (a big block's key alone is kept: its row is read by its place)
                }));
            }
        }
    }
    Ok(None)
}

/// A block a lookup keeps whole, decoded, at most (about): one bigger is kept as its key alone, and the row a lookup finds
/// in it is read by its place with the rows around it (`row_at`, `BlockIndex::read_rows`: Parquet reads the pages that hold them), so a lookup of a wide table
/// doesn't decode a row group's every column (P1's spans: 135 MB row groups, 170 ms a lookup that missed) nor fill the
/// cache with them.
const WHOLE: u64 = 8 << 20;

/// Index of the last row whose key columns equal `keys`. In a batch `sorted` by key, a binary
/// search on the first key column narrows it to the matching rows first.
fn last_match(batch: &RecordBatch, keys: &[(&str, ScalarValue)], sorted: bool) -> Result<Option<usize>> {
    let (from, to) = match sorted {
        true => {
            let col = batch.column_by_name(keys[0].0).context("key column missing")?;
            let cmp = make_comparator(col.as_ref(), keys[0].1.to_array()?.as_ref(), SortOptions::default())?;
            let n = batch.num_rows();
            (first(n, |i| cmp(i, 0).is_lt()), first(n, |i| cmp(i, 0).is_le()))
        }
        false => (0, batch.num_rows()),
    };
    if from >= to {
        return Ok(None);
    }
    let batch = batch.slice(from, to - from);
    let mut hits: Option<BooleanArray> = None;
    for (c, v) in keys {
        let col = batch.column_by_name(c).context("key column missing")?;
        let col = if col.data_type() == &v.data_type() { col.clone() } else { cast(col, &v.data_type())? };
        let m = eq(&col, &v.to_scalar()?)?;
        hits = Some(match hits { Some(h) => and(&h, &m)?, None => m });
    }
    let hits = hits.context("no key")?;
    Ok((0..hits.len()).rev().find(|&i| hits.is_valid(i) && hits.value(i)).map(|i| i + from))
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
    if let Some(m) = lake.groups().indexes.lock().unwrap().get(&f.path) {
        return Ok(m.clone());
    }
    let format = crate::file_formats::of(f)?;
    let blocks = format.blocks().with_context(|| format!("{}: a key lookup reads a file by its blocks, which the {} format's can't be", f.path, format.name()))?;
    let m = blocks.index(&stored(lake, f)?).await?;
    lake.groups().indexes.lock().unwrap().insert(f.path.clone(), m.clone());
    Ok(m)
}

/// Block `g` of a file, decoded (through the SSD tier and read cache, like any query's reads): whole when it is small
/// (`WHOLE`), else its key columns `key` alone; whether it is sorted by the first (files are written sorted by key; older
/// ones may not be); and whether it is whole.
async fn block(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, key: &[&str]) -> Result<(RecordBatch, bool, bool)> {
    let id = (f.path.clone(), g);
    if let Some(b) = lake.groups().rows.lock().unwrap().get(&id) {
        return Ok(b.clone());
    }
    let whole = index.decoded(g).is_none_or(|b| b <= WHOLE);
    let batch = match whole {
        true => index.read(&stored(lake, f)?, g).await?,
        false => index.read_columns(&stored(lake, f)?, g, key).await?,
    };
    let col = batch.column_by_name(key[0]).context("key column missing")?;
    let n = col.len();
    let sorted = n < 2 || lt_eq(&col.slice(0, n - 1), &col.slice(1, n - 1))?.true_count() == n - 1;
    let bytes = batch.get_array_memory_size();
    let left = lake.groups().rows.lock().unwrap().put(id, (batch.clone(), sorted, whole), bytes);
    drop(left); // (let go of outside the lock)
    Ok((batch, sorted, whole))
}

/// About the bytes of a big block's rows `row_at` reads around the one it looks for, decoded: read at once and kept, so a
/// lookup of a key near another is a probe of what is kept. A row read alone kept only a key asked for again, and a
/// compacted table's lookups of other keys read pages every time: 4x a lookup of it before its compaction, which kept its
/// small blocks whole (G1, step 11's gate). Small beside `WHOLE`, so a lookup that misses decodes little.
const SLAB: u64 = 256 << 10;

/// Block `g`'s row at place `i` of a file whose block is too big to keep whole (`block`): read by its place with the rows
/// around it (`SLAB`'s bytes, a whole number of them a block, so a place has one slab), which are kept.
async fn row_at(lake: &Lake, f: &DataFile, index: &dyn BlockIndex, g: usize, i: usize) -> Result<RecordBatch> {
    let n = index.rows(g).zip(index.decoded(g)).map_or(1, |(rows, bytes)| (SLAB * rows as u64 / bytes.max(1)).clamp(1, rows.max(1) as u64) as usize);
    let from = i - i % n;
    let id = (f.path.clone(), g, from);
    let kept = lake.groups().found.lock().unwrap().get(&id).cloned();
    let slab = match kept {
        Some(slab) => slab,
        None => {
            let read = index.read_rows(&stored(lake, f)?, g, from, n).await?;
            // (in buffers of its own: rows decoded from their pages hold theirs, a MB a column of P1's spans)
            let slab = datafusion::arrow::compute::take_record_batch(&read, &datafusion::arrow::array::UInt32Array::from_iter_values(0..read.num_rows() as u32))?;
            let bytes = slab.get_array_memory_size();
            let left = lake.groups().found.lock().unwrap().put(id, slab.clone(), bytes);
            drop(left); // (let go of outside the lock)
            slab
        }
    };
    anyhow::ensure!(i - from < slab.num_rows(), "{}: block {g} has no row {i}", f.path);
    Ok(slab.slice(i - from, 1))
}

/// A file where it is, read through the store DataFusion uses for it.
fn stored(lake: &Lake, f: &DataFile) -> Result<Stored> {
    let url = ListingTableUrl::parse(lake.full(&f.path))?;
    Ok(Stored { store: lake.object_store(&url)?, path: url.prefix().clone(), bytes: f.bytes })
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let meta = Arc::new(TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into())]));
        let p = |b: &str| Point { table: "t".into(), meta: meta.clone(), names: vec!["a".into(), "b".into()], shown: vec!["a".into(), "b".into()], key: vec![Some(b.into())], params: HashMap::new() };
        assert_eq!(p(&"x".repeat(1000)).bytes() - p("").bytes(), 1000, "its key's text");
        assert!(p("").bytes() < 1024, "its table's columns aren't its own");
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
            let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &s.from[0].relation else { panic!("a table") };
            answered(&meta, name, &s.projection)
        };
        let both = |n: &[&str], s: &[&str]| Some((n.iter().map(|x| x.to_string()).collect(), s.iter().map(|x| x.to_string()).collect()));
        assert_eq!(read("SELECT * FROM kv WHERE id = 1"), both(&["id", "name"], &["id", "name"]));
        assert_eq!(read("SELECT name, id FROM kv WHERE id = 1"), both(&["name", "id"], &["name", "id"]));
        assert_eq!(read("SELECT name AS n, kv.id FROM kv WHERE id = 1"), both(&["name", "id"], &["n", "id"]));
        assert_eq!(read("SELECT public.kv.name AS \"N\", Name FROM public.kv WHERE id = 1"), both(&["name", "name"], &["N", "name"]));
        for other in ["SELECT other.name FROM kv WHERE id = 1", "SELECT name AS n, id AS n FROM kv WHERE id = 1", "SELECT name, name FROM kv WHERE id = 1",
                      "SELECT \"Name\" FROM kv WHERE id = 1", "SELECT _deleted FROM kv WHERE id = 1", "SELECT name || 'x' AS n FROM kv WHERE id = 1", "SELECT kv.* FROM kv WHERE id = 1"] {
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
                let row = newest_in_files(&lake, &meta, &[("id", ScalarValue::Int64(Some(k)))]).await?.unwrap_or_else(|| panic!("{}: {k} not found", f.path));
                assert_eq!(row.num_rows(), 1);
                assert_eq!(row.column_by_name("id").unwrap().as_primitive::<Int64Type>().value(0), k, "{}", f.path);
                assert_eq!(row.column_by_name("body").unwrap().as_string::<i32>().value(0), body(k, width), "{}: {k}'s body", f.path);
            }
            assert!(newest_in_files(&lake, &meta, &[("id", ScalarValue::Int64(Some(last + 1)))]).await?.is_none(), "a key not there");
            let (kept, sorted, kept_whole) = lake.groups().rows.lock().unwrap().get(&(f.path.clone(), 0)).cloned().expect("its block kept");
            assert!(sorted && kept_whole == whole, "{}: whole {kept_whole}", f.path);
            assert_eq!(kept.num_columns(), if whole { 2 } else { 1 }, "{}: a big block's key alone is kept", f.path);
            // (a big block's rows around one read by its place are kept: about SLAB's bytes, 52 of these 5 KB rows)
            let found = lake.groups().found.lock().unwrap().get(&(f.path.clone(), 0, 0)).cloned();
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

    #[test]
    fn a_writes_where_names_its_key_as_a_lookup_does() {
        let meta = { let mut entry = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into()), ("v".into(), "Int64".into()), ("u".into(), "Utf8".into())]); entry.key = vec!["a".into(), "b".into()]; entry };
        let key = |cond: &str| key_where(&meta, cond);
        let k = |a: &str, b: &str| Some(vec![a.to_string(), b.to_string()]);
        assert_eq!(key("a = 1 AND b = 'x'"), k("1", "x"));
        assert_eq!(key("b = 'O''Brien' AND a = 2"), k("2", "O'Brien"), "in key order, a string as its value");
        assert_eq!(key("(a = 1) AND b = 'x'"), None, "the shapes a lookup takes, no others");
        for other in ["a = 1", "a = 1 AND b = 'x' AND v = 3", "a = 1 AND a = 2", "a = 1 OR b = 'x'", "a > 1 AND b = 'x'", "a = NULL AND b = 'x'", "a = $1 AND b = 'x'", "a = 1 AND b = 'x' x", "a = -1 AND b = 'x'", ""] {
            assert_eq!(key(other), None, "{other}");
        }
        // (a string written any way Postgres takes is its value; a form not taken here is SQL's to answer)
        for spelled in ["b = E'O\\'Brien' AND a = 2", "b = $$O'Brien$$ AND a = 2", "b = $q$O'Brien$q$ AND a = 2", "b = N'O''Brien' AND a = 2"] {
            assert_eq!(key(spelled), k("2", "O'Brien"), "{spelled}");
        }
        assert_eq!(key("b = E'a\\tb' AND a = 2"), k("2", "a\tb"), "an escape as the character it stands for");
        for other in ["a = 1 AND b = X'61'", "a = 1 AND b = 5", "a = 1.5L AND b = 'x'", "a = 1 AND b = U&'x'"] {
            assert_eq!(key(other), None, "{other}");
        }
        assert_eq!(key("a = true AND b = 'x'"), k("true", "x"), "a boolean as before (its key's type converts it or SQL answers)");
        let uuid = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("u".into(), "Utf8".into())], sql_types: [("u".to_string(), "uuid".to_string())].into(), ..Default::default() }); entry.key = vec!["u".into()]; entry };
        assert_eq!(key_where(&uuid, "u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"), Some(vec!["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_string()]), "a uuid as the column holds it");
        let ttl = { let mut entry = meta.clone(); entry.ttl = Some(("v".into(), 60)); entry };
        assert_eq!(key_where(&ttl, "a = 1 AND b = 'x'"), None, "a TTL's table: SQL answers it");
    }
}
