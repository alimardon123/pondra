//! The Postgres port's types that Arrow's don't say: which columns of an answer, and which
//! parameters of a statement, are uuids, json or jsonb. Each is text in the lake (`types.rs`), so its Arrow type
//! says nothing; the port traces each column of an answer back, in the statement as written, to a
//! uuid column of a table or view it reads, a cast to `uuid` or a function that makes one, and marks
//! it on the answer's schema (`typed`). It then sends it as Postgres's `uuid` (oid 2950: `pg.rs`'s
//! `field_type`), and drivers hand it over as their uuid type (psycopg's `UUID`, pgjdbc's
//! `java.util.UUID`). Nothing plans or answers differently for the mark. A trace that can't tell
//! marks nothing, and the column goes as text, as before. The same parse gives each column's Postgres name
//! (`pg_names`), which `typed` keeps in the schema's metadata beside the mark: a statement is parsed once.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::ast::{self, Expr, Statement};

use crate::pg_names;
use crate::pg_trace::{first_arg, known, param, Known, Place, Trace};
pub(crate) use crate::pg_trace::{one, Ty};
use crate::store::Lake;
use crate::text::object;

/// The type an answer's column is marked with: `typed` marked it, or a catalog function that answers
/// json did (`pg_catalog.rs`).
pub fn marked_type(f: &Field) -> Option<Ty> { f.metadata().get(crate::column_types::MARK).and_then(|m| Ty::marked(m)) }

/// Postgres's one-byte `"char"`, which its catalogs' kinds are (`pg_type.typtype`): a catalog column marked with it
/// (`char_field`) is sent as one (`pg::field_type`). asyncpg reads a type's kind as that byte, and takes a codec for a
/// type (`set_type_codec`: pgvector's `register_vector`) only when it is one.
const CHAR: &str = "\"char\"";

/// Whether a column is marked as a `"char"` (`char_field`).
pub fn is_char(f: &Field) -> bool { f.metadata().get(crate::column_types::MARK).is_some_and(|m| m == CHAR) }

/// `f`, a text column, marked as Postgres's `"char"` (`CHAR`).
pub fn char_field(f: Field) -> Field {
    let mut meta = f.metadata().clone();
    meta.insert(crate::column_types::MARK.into(), CHAR.into());
    f.with_metadata(meta)
}

/// Which table's column each column of an answer is, where it is one as it stands (`pg_trace::Place`): RowDescription says it,
/// and pgjdbc's updatable ResultSet and `getTableName` read it, as PHP's `getColumnMeta` does.
pub type Places = Arc<[Option<Place>]>;

/// What an answer's columns are, from its statement as written: which types they are (`columns`), the
/// names Postgres gives them (`pg_names::of`; None when they can't be read the same way as the columns), and which tables'.
#[derive(Default, Clone)]
pub struct Shape {
    pub types: Vec<Option<Ty>>,
    names: Option<Vec<pg_names::Item>>,
    pub places: Places,
}

impl Shape {
    /// A join's answer (`serve::joined`): its columns' types, their names as its schema has them, and their places.
    pub fn of(types: Vec<Option<Ty>>, names: Vec<String>, places: Places) -> Shape { Shape { types, names: Some(names.into_iter().map(pg_names::Item::Named).collect()), places } }

    /// A key lookup's (`serve::Point::shape`): its columns have no names of their own.
    pub fn unnamed(types: Vec<Option<Ty>>, places: Places) -> Shape { Shape { types, names: None, places } }

    /// One column's that no table holds and the statement doesn't name (`SELECT 1`), as Postgres names it.
    pub fn nameless() -> Shape { Shape::named(pg_names::NAMELESS) }

    /// One column's that no table holds, called `name` as the statement names it (`count` for `count(*)`).
    pub fn named(name: &str) -> Shape { Shape { types: vec![None], names: Some(vec![pg_names::Item::Named(name.into())]), places: Arc::new([None]) } }
}

/// `schema` as an answer sends it: the columns `shape` marks with a type, and each column's Postgres name in its
/// metadata (`pg_names::shown` reads it), where `shape` has the names and they fit the schema. The fields keep
/// their Arrow names, and the batches are the same.
pub fn typed(schema: &SchemaRef, shape: &Shape) -> SchemaRef {
    let marked = marked(schema, &shape.types);
    let Some(names) = shape.names.as_ref().and_then(|items| pg_names::named(&marked, items)) else { return marked };
    let fields: Vec<Arc<Field>> = marked.fields().iter().zip(names).map(|(f, name)| {
        let mut meta = f.metadata().clone();
        meta.insert(pg_names::KEY.into(), name);
        Arc::new(f.as_ref().clone().with_metadata(meta))
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, marked.metadata().clone()))
}

/// `schema` with the column types the statement `stmt` gives marked on it (`marked`), for an answer's header to name
/// (`type_names::of_field`): the Postgres door's own trace (`columns`) over a tree another door's front parsed already
/// (`statement::stamp`). Only an answer with a text column is traced, since a mark lands only on text, and never a
/// query of Postgres's catalog (`text`), which `columns` doesn't trace either.
pub async fn stamped(lake: &Lake, stmt: &Statement, text: &str, scope: &crate::rights::Scope, schema: &SchemaRef) -> SchemaRef {
    let texts = |f: &Arc<Field>| matches!(f.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
    if !schema.fields().iter().any(texts) || crate::pg_catalog::wanted(text) {
        return schema.clone();
    }
    let known = known(&crate::host::Asking::of(lake, scope), stmt).await; // (names and types, traced for the asker)
    let types: Vec<Option<Ty>> = Trace::new(&known).statement(stmt).map(|c| c.into_iter().map(|(_, t, _)| t).collect()).unwrap_or_default();
    marked(schema, &types)
}

/// `stamped` as the registry keeps it (`statement::Stamps`, the postgres extension's: `pg_functions::POSTGRES`).
pub fn stamp<'a>(lake: &'a Lake, stmt: &'a Statement, text: &'a str, scope: &'a crate::rights::Scope, schema: &'a SchemaRef) -> futures::future::BoxFuture<'a, SchemaRef> {
    Box::pin(stamped(lake, stmt, text, scope, schema))
}

/// `schema` with each column `marks` gives a type marked with it. Only when there is a mark for each column
/// and each one marked holds text: anything else is a trace gone wrong, and marks nothing.
fn marked(schema: &SchemaRef, marks: &[Option<Ty>]) -> SchemaRef {
    let text = |f: &Field| matches!(f.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
    let fields = schema.fields();
    if marks.iter().all(Option::is_none) || marks.len() != fields.len() || fields.iter().zip(marks).any(|(f, m)| m.is_some() && !text(f)) {
        return schema.clone();
    }
    let fields: Vec<Arc<Field>> = fields.iter().zip(marks).map(|(f, m)| match m {
        Some(t) => Arc::new(match crate::column_types::named(&t.mark()) {
            Some(entry) => crate::column_types::mark(f.as_ref().clone(), entry),
            None => {
                // (a `varchar(n)` or an enum: its mark alone, `Ty::marked`, which no column type's entry reads)
                let mut meta = f.metadata().clone();
                meta.insert(crate::column_types::MARK.into(), t.mark().into_owned());
                f.as_ref().clone().with_metadata(meta)
            }
        }),
        None => f.clone(),
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The shape of the answer `sql` gives: which types its columns are, in order (a query's, or a write's
/// RETURNING; none when none is, or when it can't tell), the Postgres names of its columns, and which tables' they are. A
/// catalog query gets names only, as before: its types are never traced. The statement is parsed once for all.
pub async fn columns(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Shape {
    let Some(mut stmt) = one(sql) else { return Shape::default() };
    // (in a database whose names ignore case, each as it is stored, as the statement runs: a refusal is that run's to say)
    _ = crate::as_stored::rewrite(&crate::host::Asking::of(lake, scope), std::slice::from_mut(&mut stmt)).await;
    let names = pg_names::of(&stmt);
    if crate::pg_catalog::wanted(sql) {
        return Shape { names, ..Default::default() };
    }
    let mut known = known(&crate::host::Asking::of(lake, scope), &stmt).await; // (names and types, traced for the asker)
    placed(lake, &mut known, scope).await;
    let (types, places): (Vec<_>, Vec<_>) = Trace::new(&known).statement(&stmt).unwrap_or_default().into_iter().map(|(_, t, at)| (t, at)).unzip();
    Shape { types, names, places: places.into() }
}

/// Gives the columns of `known`'s relations their places in Postgres's catalog, as `scope` reads it there: a view's are the
/// view's own, as Postgres says them.
async fn placed(lake: &Lake, known: &mut Known, scope: &crate::rights::Scope) {
    for (name, cols) in known.iter_mut() {
        let Some(cols) = cols else { continue };
        let Some(oid) = crate::pg_catalog::relation_oid(lake, name, scope).await else { continue };
        for ((_, _, at), n) in cols.iter_mut().zip(1..) {
            *at = Some((oid, n));
        }
    }
}

/// `columns`, kept by the statement's text and its asker while the catalog stays at the version it was traced at, as
/// `serve::point` keeps a point plan: a query the door is sent again (a dashboard's, a pool's, one the results cache
/// answers) is neither parsed nor traced again. The door's columns are the statement's only parse on a remembered answer.
/// Traced each time where the session holds temporary tables or views, which may stand for the lake's (a stored view's
/// names too: `temp::columns_of`), and on a node whose catalog has no version (a follower between seeds).
pub async fn columns_kept(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Arc<Shape> {
    let now = traced_at(lake).filter(|_| !crate::temp::holds_relations());
    let (Some(now), Ok(shapes)) = (now, lake.state::<Shapes>()) else { return Arc::new(columns(lake, sql, scope).await) };
    let key = format!("{}{}{}|{sql}", scope.key(), scope.operator() as u8, scope.superuser() as u8); // (traced for the asker: `Asking::of`)
    if let Some((at, shape)) = shapes.0.lock().unwrap().get(&key) {
        if *at == now {
            return shape.clone();
        }
    }
    let shape = Arc::new(columns(lake, sql, scope).await);
    if shape.is_empty() {
        return shape; // (no columns, a write's or a DDL's: nothing to keep, and each text would take a slot: 12-20 audit L10)
    }
    let bytes = 64 + key.len() + shape.bytes();
    let left = shapes.0.lock().unwrap().put(key, (now, shape.clone()), bytes);
    drop(left); // (after the lock)
    shape
}

/// What a shape traced on `lake` holds at (`columns_kept`): its catalog's version, and each attached lake's, whose tables
/// and views a name may stand for (`ddl::resolve`). None where one has none.
fn traced_at(lake: &Lake) -> Option<u64> {
    use std::hash::{Hash, Hasher};
    let own = lake.cat.version()?;
    let attached = lake.attached.read().unwrap();
    if attached.is_empty() {
        return Some(own);
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    own.hash(&mut h);
    for (name, other) in attached.iter() {
        (name, other.cat.version()?).hash(&mut h);
    }
    Some(h.finish())
}

impl Shape {
    /// No column types and no names: a shape with nothing to keep.
    fn is_empty(&self) -> bool { self.types.is_empty() && self.names.as_ref().is_none_or(|n| n.is_empty()) }

    /// About what it holds, as `Shapes` charges it.
    fn bytes(&self) -> usize {
        let named = |i: &pg_names::Item| 32 + match i { pg_names::Item::Named(n) => n.len(), _ => 0 };
        self.types.len() * 32 + std::mem::size_of_val(&*self.places) + self.names.as_ref().map_or(0, |n| n.iter().map(named).sum())
    }
}

/// The shapes `columns_kept` traced on a lake, by asker and text, with the catalog's version each was traced at: the newest
/// 4096, each charged to the lake's line, which takes them back when it needs the memory (`cache_bytes{cache="pg_shapes"}`).
pub struct Shapes(Arc<std::sync::Mutex<crate::ledger::ByteLru<String, (u64, Arc<Shape>)>>>);

impl crate::lake_state::LakeState for Shapes {
    const NAME: &'static str = "pg_shapes";
    const ABOUT: &'static str = "the Postgres door's column types and names of the statements it answered, with the catalog's version each was traced at";

    fn make() -> Self { Shapes(Arc::new(std::sync::Mutex::new(crate::ledger::ByteLru::new(usize::MAX).with_count(4096)))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self.0.clone()) }
}

/// Which of `sql`'s parameters are uuids, jsons or jsonbs, by their number less one (`$1` is 0), with that type. A uuid: one cast
/// to uuid, one a uuid column is compared with in any expression (a WHERE, a join's ON, an item, a CASE), an INSERT's
/// value for a uuid column, an UPDATE's `SET c = $1`. A jsonb: one a jsonb column is compared with by equality, as its
/// string would be read as jsonb's text (`Trace::jsonb_string`). With `written`, for a Describe, also those a json or jsonb
/// column takes (`Trace::json_params`), whose text the write reads as well untyped.
pub async fn params(lake: &Lake, sql: &str, scope: &crate::rights::Scope, written: bool) -> Vec<(usize, Ty)> {
    if !sql.contains('$') {
        return vec![];
    }
    let Some((stmt, known)) = read(lake, sql, scope).await else { return vec![] };
    let t = Trace::new(&known);
    t.statement(&stmt);
    let _ = crate::walk::visit_expressions(&stmt, |e| {
        t.params.borrow_mut().extend(match e {
            Expr::Cast { expr, data_type: ast::DataType::Uuid, .. } => param(expr),
            Expr::Function(f) if object(&f.name) == "pondra_uuid" => first_arg(f).and_then(param),
            _ => None,
        });
        ControlFlow::<()>::Continue(())
    });
    let uuids = t.params.into_inner().into_iter().map(|i| (i, Ty::Uuid));
    let json = t.json_params.into_inner().into_iter().filter(|_| written);
    uuids.chain(t.jsonb_params.into_inner().into_iter().map(|i| (i, Ty::Jsonb))).chain(json).collect()
}

/// `sql` parsed, with the columns of every table and view it names. None for one with nothing to trace:
/// a query of Postgres's catalog (never a uuid there), or one that doesn't parse as one statement.
async fn read(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Option<(Statement, Known)> {
    if crate::pg_catalog::wanted(sql) {
        return None;
    }
    let stmt = one(sql)?;
    let known = known(&crate::host::Asking::of(lake, scope), &stmt).await; // (names and types, traced for the asker)
    Some((stmt, known))
}
