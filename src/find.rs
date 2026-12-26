//! Finding everything (ADR-065 §1): `pondra.parts`, every part inside every object the caller may
//! see, and `pondra.find('words' [, kind => 'k'])`, a search of objects, parts and the concepts in
//! `pondra.kinds` by name, comment and definition. Both read the registry (`objects.rs`), so a kind
//! added there is found as soon as its lister yields it.

use pondra_base::sorts::Sorts;
use crate::text::{join, PUBLIC};
use crate::objects::{expect_sql, ident, kind, lakes, list, list_sql, name_sql, Object, PARTS, PATTERNS, all_kinds, publishers};
use crate::store::{table_key, Lake};
use anyhow::{bail, ensure, Context, Result};
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use serde_json::{json as j, Value};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

/// One part of an object, as `pondra.parts` lists it: `kind` is the part's (a `PARTS` name),
/// `object` and `object_kind` the object it is inside.
#[derive(Debug)]
pub struct PartRow {
    pub kind: &'static str,
    pub lake: String,
    pub schema: Option<String>,
    pub object: String,
    pub object_kind: &'static str,
    pub name: String,
    /// A column's place among its relation's columns as the caller is shown them, from 1 (`information_schema.columns`'
    /// `ordinal_position`); None for any other part.
    pub position: Option<i32>,
    pub ty: Option<String>,
    pub comment: Option<String>,
    pub definition: Option<String>,
    /// What a column or measure means (`about.rs`): its label, synonyms and the rest.
    pub about: Option<crate::store::About>,
}

tokio::task_local! {
    /// How many `parts` this one is inside. Planning a view (for its columns) expands its SQL, which
    /// may search the catalog again (`pondra.find`), and so would list the same parts without end.
    static LISTING: usize;
}

/// The parts of `objects`, and only of these: the caller's rights decided which objects were
/// listed, so no other object is read. A view that won't plan has no column rows (no error).
pub async fn parts(lake: &Lake, objects: &[Object], scope: &crate::rights::Scope) -> Result<Vec<PartRow>> { looked(lake, objects, scope, true).await }

/// `parts`, with each view planned for its columns when `plan`; else a view's columns are those its entry says what they
/// mean of (`about.rs`), untyped: all `pondra.tags` reads, without planning every view (about 3 ms each) for it (12-02
/// audit M4).
async fn looked(lake: &Lake, objects: &[Object], scope: &crate::rights::Scope, plan: bool) -> Result<Vec<PartRow>> {
    let depth = LISTING.try_with(|d| *d).unwrap_or(0);
    ensure!(depth < 4, "pondra.parts: views that search the catalog they are in (asked {depth} deep)");
    LISTING.scope(depth + 1, parts_of(lake, objects, scope, plan)).await
}

/// Each object's parts, read from its own lake (`lakes`: this one and those attached that the
/// caller may use). Each lake's routines are listed once.
async fn parts_of(lake: &Lake, objects: &[Object], scope: &crate::rights::Scope, plan: bool) -> Result<Vec<PartRow>> {
    let lakes: HashMap<String, Arc<Lake>> = lakes(lake, scope).await.into_iter().collect();
    let here = crate::ddl::lake_name(lake);
    let mut routines = HashMap::new();
    let mut out = vec![];
    // Every view's columns are planned in one session: a session a view took 3 ms each (200 views, 0.6 s).
    let views: Vec<String> = objects.iter().filter(|o| matches!(o.kind, "view" | "external table")).map(|o| reached_as(o, &here)).collect();
    let session = match views.is_empty() || !plan {
        true => None,
        false => session_for(lake, &views, scope).await,
    };
    let state = session.as_ref().map(|s| s.state()); // (one copy of its state for every view: each is a clone of all of it)
    crate::query::mark("parts' views' session");
    // (each lake's column comments, read once: a read for each table was 1,000 reads of a lake of 1,000 tables)
    let mut notes: HashMap<String, HashMap<String, HashMap<String, String>>> = HashMap::new();
    for (name, l) in &lakes {
        let by_table = notes.entry(name.clone()).or_default();
        for (k, text) in l.cat.scan::<String>("cm/column/", "cm/column0").await? {
            if let Some((table, stored)) = k["cm/column/".len()..].rsplit_once('/') {
                by_table.entry(table.to_string()).or_default().insert(stored.to_string(), text);
            }
        }
    }
    let none = HashMap::new();
    for o in objects {
        let Some(l) = lakes.get(&o.lake) else { continue };
        let comments = notes.get(&o.lake).and_then(|n| n.get(&o.local())).unwrap_or(&none);
        let partial = match matches!(o.kind, "table" | "view" | "materialized view" | "external table") {
            true => partial_columns(scope, o, &here),
            false => None,
        };
        let more = match o.kind {
            "table" | "materialized view" => stored_parts(l, o, partial.as_ref(), comments, scope).await?,
            "view" | "external table" => view_parts(state.as_ref(), plan, l, o, &here, partial.as_ref(), comments, scope).await?,
            "function" | "macro" | "table function" | "procedure" => {
                if !routines.contains_key(&o.lake) {
                    routines.insert(o.lake.clone(), crate::routines::listed(l).await?);
                }
                routine_parts(&routines[&o.lake], o)
            }
            "type" => type_parts(l, o).await?,
            "schema" => match l.cat.get::<crate::ddl::Schema>(&crate::ddl::schema_key(&o.name)).await? {
                Some(s) => question_parts(o, &s.questions, scope),
                None => vec![],
            },
            _ => vec![],
        };
        out.extend(more);
    }
    Ok(out)
}

/// A part of `o`, placed inside it.
fn part(o: &Object, kind: &'static str, name: String, ty: Option<String>, comment: Option<String>, definition: Option<String>) -> PartRow {
    PartRow { kind, lake: o.lake.clone(), schema: o.schema.clone(), object: o.name.clone(), object_kind: o.kind, name, position: None, ty, comment, definition, about: None }
}

/// The columns of `o` that a limited caller may read, when it may read only some of them: None when
/// it may read them all (or the question doesn't arise). A column it may not read is not shown by
/// name either, so a caller granted only some columns gets only those, and none of the parts that
/// name columns (keys, links, checks, expectations). Empty when it may read none.
fn partial_columns(scope: &crate::rights::Scope, o: &Object, here: &str) -> Option<HashSet<String>> {
    let catalog = if o.lake == here { o.local() } else { format!("{}.{}", o.lake, o.local()) };
    match if o.lake == here { scope.columns(&catalog) } else { scope.columns_named(&catalog) } {
        Some(None) => None,
        Some(Some(cols)) => Some(cols),
        None => Some(HashSet::new()),
    }
}

/// A table's or materialized view's parts: its columns (under their SQL names, with their comments),
/// its key, its links and checks, and a materialized view's expectations. `partial`: the columns a
/// limited caller may see (`partial_columns`), and then nothing else.
async fn stored_parts(l: &Lake, o: &Object, partial: Option<&HashSet<String>>, comments: &HashMap<String, String>, scope: &crate::rights::Scope) -> Result<Vec<PartRow>> {
    let local = o.local();
    let meta = match &o.entry {
        Some(m) => m.clone(), // (as the listing read it: reading each again was a tenth of this listing on a lake of 1,000 tables)
        None => match l.cat.meta(&table_key(&local)).await? {
            Some(m) => m,
            None => return Ok(vec![]),
        },
    };
    let d = meta.as_read(); // (a history view's columns as it is read: `TableMeta::as_read`)
    let mut out = vec![];
    for c in &d.list().columns {
        let name = &c.name;
        if d.marker(name) {
            continue; // (a keyed table's `_deleted` is the table's own, not a column)
        }
        let stored = meta.stored(name).unwrap_or(name);
        if partial.is_some_and(|cols| !cols.contains(name) && !cols.contains(stored)) {
            continue;
        }
        // (its type by its one name, as DESCRIBE names it: a declared one's where its Arrow type doesn't say it, step 8 D2b)
        let ty = crate::types::one_name(c).unwrap_or_else(|| crate::types::shown(c));
        let comment = comments.get(stored).cloned();
        let position = Some(out.len() as i32 + 1);
        out.push(PartRow { about: c.about.as_deref().cloned(), position, ..part(o, "column", name.clone(), Some(ty), comment, None) });
    }
    // A materialized view's facts and expectations are its definition: a caller who may not see code is not shown them.
    if partial.is_some() || (o.kind == "materialized view" && !scope.shows_code()) {
        return Ok(out);
    }
    if !d.key.is_empty() {
        out.push(part(o, "key", d.key_called(&o.name), None, None, Some(format!("PRIMARY KEY ({})", list_sql(&d.key)))));
    }
    for c in &d.constraints {
        let link = c.kind == crate::constraints::Kind::ForeignKey;
        out.push(part(o, if link { "link" } else { "key" }, c.name.clone(), None, None, Some(c.def(&ident))));
    }
    out.extend(d.checks.iter().map(|(n, cond)| part(o, "check", n.clone(), None, None, Some(format!("CHECK ({cond})")))));
    out.extend(d.expect.iter().map(|e| part(o, "check", e.name.clone(), None, None, Some(expect_sql(e))))); // (a table's that keep or leave out a row)
    if o.kind == "materialized view" {
        out.extend(expectations(l, &local).await?.iter().map(|e| part(o, "check", e.name.clone(), None, None, Some(expect_sql(e)))));
    }
    Ok(out)
}

/// A materialized view's expectations. An EMIT FINAL view's entry is `{name}$open`, which `relations`
/// reads when the plain name has none; this reads the same.
async fn expectations(l: &Lake, local: &str) -> Result<Vec<crate::views::Expect>> {
    let view = match l.cat.get::<crate::views::View>(&crate::views::view_key(local)).await? {
        Some(v) => Some(v),
        None => l.cat.get::<crate::views::View>(&crate::views::view_key(&crate::once::open(local))).await?,
    };
    Ok(view.map(|v| v.expect).unwrap_or_default())
}

/// A stored view's or external table's columns, as its query names and types them now, with their
/// comments, planned in `session` (every view's, made once) under the name it is reached by there.
async fn view_parts(session: Option<&datafusion::execution::session_state::SessionState>, plan: bool, l: &Lake, o: &Object, here: &str, partial: Option<&HashSet<String>>, comments: &HashMap<String, String>, scope: &crate::rights::Scope) -> Result<Vec<PartRow>> {
    let local = o.local();
    let stored = l.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&local)).await?;
    let columns: Vec<(String, Option<String>)> = match (session, plan) {
        (Some(state), _) => columns_in(state, &reached_as(o, here)).await.unwrap_or_default().into_iter().map(|(c, t)| (c, Some(t))).collect(), // (a view that won't plan has no columns to list)
        (None, true) => vec![],
        (None, false) => stored.iter().flat_map(|v| v.about.keys()).map(|c| (c.clone(), None)).collect(), // (unplanned: those that say what they mean)
    };
    let measures: HashMap<String, String> = match &stored {
        Some(v) => crate::measure_views::listed(&v.sql).into_iter().collect(), // (a view's measures are parts of their own, with their expressions)
        None => HashMap::new(),
    };
    let columns = columns.into_iter().filter(|(name, _)| partial.is_none_or(|cols| cols.contains(name)));
    let mut out: Vec<PartRow> = columns.enumerate().map(|(i, (name, ty))| {
        let comment = comments.get(&name).cloned();
        let about = stored.as_ref().and_then(|v| v.about.get(&name).cloned()); // (what it means: `about.rs`)
        let p = match measures.get(&name) {
            Some(e) => part(o, "measure", name, ty, comment, crate::views::code_for_caller(scope, || e.clone())),
            None => part(o, "column", name, ty, comment, None),
        };
        PartRow { about, position: Some(i as i32 + 1), ..p }
    }).collect();
    // A view's key facts are listed as a table's are, unless a limited caller may not see the columns they name, or the
    // code they are written in (`views::code_for_caller`: a link names the table it refers to).
    if partial.is_none() && scope.shows_code() {
        for c in stored.iter().flat_map(|v| &v.facts) {
            let link = c.kind == crate::constraints::Kind::ForeignKey;
            out.push(part(o, if link { "link" } else { "key" }, c.name.clone(), None, None, Some(c.def(&ident))));
        }
    }
    if partial.is_none() {
        out.extend(question_parts(o, stored.as_ref().map_or(&[][..], |v| &v.questions), scope)); // (a caller granted some columns: none, as they may name others)
    }
    Ok(out)
}

/// A schema's or a view's questions (`questions.rs`): each its name, its words as its comment, and its query as its
/// definition for a caller who may see code (`views::code_for_caller`).
fn question_parts(o: &Object, questions: &[crate::questions::Question], scope: &crate::rights::Scope) -> Vec<PartRow> {
    questions.iter().map(|q| part(o, "question", q.name.clone(), None, Some(q.text.clone()), crate::views::code_for_caller(scope, || q.sql.clone()))).collect()
}

/// The verified questions (`questions.rs`) the questions tool gives, as `pondra.parts` lists them (`kind = 'question'`),
/// read straight from their schemas' and views' entries: no view is planned (12-02 audit M4). `object`, when given, names
/// the one object whose questions it gives, as SQL names it (`meant`, `crm.sales`, `lake.crm.sales`: 12-02 audit L13).
/// Its columns: schema, object, name, question (its words), sql (its query, to a caller who may see code).
pub async fn questions(lake: &Lake, scope: &crate::rights::Scope, object: Option<&str>) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    let here = crate::ddl::lake_name(lake);
    let wanted = object.map(crate::text::parts);
    let named = |o: &Object| {
        let schema = || o.schema.as_deref().unwrap_or(PUBLIC);
        match wanted.as_deref() {
            None => true,
            Some([n]) => &o.name == n,
            Some([s, n]) => &o.name == n && (schema() == s || (o.schema.is_none() && &o.lake == s)),
            Some([l, s, n]) => &o.lake == l && schema() == s && &o.name == n,
            Some(_) => false,
        }
    };
    let lakes: HashMap<String, Arc<Lake>> = lakes(lake, scope).await.into_iter().collect();
    let mut rows = vec![];
    for o in list(lake, scope).await?.iter().filter(|o| matches!(o.kind, "schema" | "view") && named(o)) {
        let Some(l) = lakes.get(&o.lake) else { continue };
        match o.kind {
            "schema" => if let Some(s) = l.cat.get::<crate::ddl::Schema>(&crate::ddl::schema_key(&o.name)).await? {
                rows.extend(question_parts(o, &s.questions, scope));
            },
            _ if partial_columns(scope, o, &here).is_none() => if let Some(v) = l.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&o.local())).await? {
                rows.extend(question_parts(o, &v.questions, scope)); // (a caller granted some columns: none, as `view_parts`)
            },
            _ => {}
        }
    }
    rows.order_by(|a, b| (a.schema.is_none(), &a.schema, &a.object, &a.name).cmp(&(b.schema.is_none(), &b.schema, &b.object, &b.name)));
    let column = |f: &dyn Fn(&PartRow) -> Option<String>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    Ok(RecordBatch::try_from_iter([
        ("schema", column(&|p| p.schema.clone())),
        ("object", column(&|p| Some(p.object.clone()))),
        ("name", column(&|p| Some(p.name.clone()))),
        ("question", column(&|p| p.comment.clone())),
        ("sql", column(&|p| p.definition.clone())),
    ])?)
}

/// The name an object is reached by from this lake: its own name here, `lake.schema.name` in another.
fn reached_as(o: &Object, here: &str) -> String {
    match o.lake == here {
        true => name_sql(&o.local()),
        false => format!("{}.{}", ident(&o.lake), name_sql(&join(o.schema.as_deref().unwrap_or(PUBLIC), &o.name))),
    }
}

/// One session with every view of `views` in it (None if it can't be made). (Boxed, as `columns_in`
/// is: making it expands the views' SQL, which may search the catalog, which comes back here.)
fn session_for<'a>(lake: &'a Lake, views: &'a [String], scope: &'a crate::rights::Scope) -> BoxFuture<'a, Option<SessionContext>> {
    Box::pin(async move { crate::query::session_for(lake, &format!("SELECT * FROM {}", views.join(", ")), "", None, scope).await.ok() })
}

/// A relation's columns, as a query in `state` names and types them: planned and analyzed, not run (`LIMIT 0`), so typed
/// as `query::run_schema` types them, a union column as its text (as `engine::sql` plans one). Planned in the state
/// itself, with no frame made: a frame holds a copy of the whole state, and a listing plans every view.
fn columns_in<'a>(state: &'a datafusion::execution::session_state::SessionState, named: &'a str) -> BoxFuture<'a, Result<Vec<(String, String)>>> {
    Box::pin(async move {
        let plan = state.create_logical_plan(&format!("SELECT * FROM {named} LIMIT 0")).await?;
        let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?;
        Ok(plan.schema().fields().iter().map(|f| (f.name().clone(), match f.data_type() {
            datafusion::arrow::datatypes::DataType::Union(..) => crate::type_names::name(&datafusion::arrow::datatypes::DataType::Utf8),
            t => crate::type_names::name(t),
        })).collect())
    })
}

/// A routine's parameters, each with its type and its default.
fn routine_parts(all: &HashMap<String, crate::expander::Routine>, o: &Object) -> Vec<PartRow> {
    let Some(r) = all.get(&o.local()) else { return vec![] };
    r.params.iter().map(|p| part(o, "parameter", p.name.clone(), p.ty.clone(), None, p.default.as_ref().map(|d| format!("DEFAULT {d}")))).collect()
}

/// An enum type's labels, in the order it allows them.
async fn type_parts(l: &Lake, o: &Object) -> Result<Vec<PartRow>> {
    let Some(t) = l.cat.get::<crate::types::Type>(&crate::types::key(&o.local())).await? else { return Ok(vec![]) };
    Ok(t.labels.iter().map(|label| part(o, "label", label.clone(), None, None, None)).collect())
}

/// What `pondra.find` gives: one object, part or concept (a kind in `pondra.kinds`) a search matched.
/// `rank` is its place in the answer; `matched` is the field that held the words.
#[derive(Debug)]
pub struct Found {
    pub rank: i64,
    pub is: &'static str,
    pub kind: String,
    pub lake: Option<String>,
    pub schema: Option<String>,
    pub object: Option<String>,
    pub name: String,
    pub about: Option<String>,
    pub matched: &'static str,
}

/// A candidate `found` tests: what it would return, and its fields in order of preference (each
/// label with its text, lower-cased).
type Candidate = (Found, Vec<(&'static str, String)>);

/// The search: every word of `text` (split on whitespace, lower-cased) must be in one field. A name
/// that is the whole text comes first; then the candidate whose first field holding the words is
/// earliest; then shorter names first. Concepts are searched only when no kind is asked for.
pub fn found(text: &str, kind: Option<&str>, objects: &[Object], parts: &[PartRow]) -> Vec<Found> {
    let words: Vec<String> = text.to_lowercase().split_whitespace().map(str::to_string).collect();
    let whole = text.trim().to_lowercase();
    let mut all: Vec<Candidate> = match kind {
        None => concepts(),
        Some(_) => vec![],
    };
    all.extend(objects.iter().filter(|o| kind.map_or(true, |k| o.kind == k)).map(object_candidate));
    all.extend(parts.iter().filter(|p| kind.map_or(true, |k| p.kind == k)).map(part_candidate));
    let mut hits: Vec<(usize, Found)> = all.into_iter().filter_map(|(mut f, fields)| {
        let (tier, matched) = match f.name.to_lowercase() == whole {
            true => (0, "name"),
            false => fields.iter().enumerate().find(|(_, (_, field))| words.iter().all(|w| field.contains(w.as_str()))).map(|(i, (label, _))| (i + 1, *label))?,
        };
        f.matched = matched;
        Some((tier, f))
    }).collect();
    hits.order_by(|(ta, a), (tb, b)| (ta, a.name.len(), &a.lake, &a.schema, &a.object, &a.name, &a.kind).cmp(&(tb, b.name.len(), &b.lake, &b.schema, &b.object, &b.name, &b.kind)));
    hits.into_iter().enumerate().map(|(i, (_, mut f))| {
        f.rank = i as i64 + 1;
        f
    }).collect()
}

/// The searched fields of a candidate, in order, lower-cased; a missing one is left out.
fn fields(list: &[(&'static str, Option<&str>)]) -> Vec<(&'static str, String)> {
    list.iter().filter_map(|&(label, text)| text.map(|t| (label, t.to_lowercase()))).collect()
}

/// Every kind, part, pattern and format, each as a concept of its own: found by its name, its `also` and its line.
fn concepts() -> Vec<Candidate> {
    let entries = all_kinds().map(|k| ("object", k.name, k.also, k.about))
        .chain(PARTS.iter().map(|p| ("part", p.name, p.also, p.about)))
        .chain(PATTERNS.iter().map(|p| ("pattern", p.name, p.also, p.about)))
        .chain(publishers().iter().map(|p| ("format", p.format, p.also, p.about)));
    entries.map(|(is, name, also, about)| {
        let also = also.join(", ");
        let found = Found { rank: 0, is, kind: name.into(), lake: None, schema: None, object: None, name: name.into(), about: Some(about.into()), matched: "" };
        (found, fields(&[("name", Some(name)), ("also", Some(also.as_str())), ("about", Some(about))]))
    }).collect()
}

fn object_candidate(o: &Object) -> Candidate {
    let found = Found { rank: 0, is: "object", kind: o.kind.into(), lake: Some(o.lake.clone()), schema: o.schema.clone(), object: Some(o.name.clone()), name: o.name.clone(), about: o.comment.clone(), matched: "" };
    // (what it means, `about.rs`: its label and the other words people use for it, searched after its name)
    let (label, synonyms) = (said(o.about.as_ref(), "label"), said(o.about.as_ref(), "synonyms"));
    (found, fields(&[("name", Some(o.name.as_str())), ("label", label.as_deref()), ("synonyms", synonyms.as_deref()), ("comment", o.comment.as_deref()), ("definition", o.definition.as_deref())]))
}

fn part_candidate(p: &PartRow) -> Candidate {
    let found = Found { rank: 0, is: "part", kind: p.kind.into(), lake: Some(p.lake.clone()), schema: p.schema.clone(), object: Some(p.object.clone()), name: p.name.clone(), about: p.comment.clone(), matched: "" };
    // (what it means, `about.rs`: its label and the other words people use for it, searched after its name)
    let (label, synonyms) = (about_text(p, "label"), about_text(p, "synonyms"));
    (found, fields(&[("name", Some(p.name.as_str())), ("label", label.as_deref()), ("synonyms", synonyms.as_deref()), ("comment", p.comment.as_deref()), ("definition", p.definition.as_deref())]))
}

/// One key of a part's meaning as text: a string as it is, a list's strings joined with ", ".
fn about_text(p: &PartRow, key: &str) -> Option<String> { said(p.about.as_ref(), key) }

/// One key of what a thing means as text (`about_text`).
pub(crate) fn said(about: Option<&crate::store::About>, key: &str) -> Option<String> {
    match about?.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Array(a) => Some(a.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")),
        v => Some(v.to_string()),
    }
}

/// `pondra.find('words' [, kind => 'k'])` where SQL comes in: each call becomes its rows, as a
/// subquery of VALUES (as `workspace::parameters_in` does for `pondra.parameters`). The catalog is read
/// once for all the calls in a statement. None: `sql` has none, and is as it was (a bulk INSERT's text isn't copied).
pub async fn functions_in(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    if !crate::text::contains_ci(sql, "pondra.find") || keeps_calls(sql) {
        return Ok(None);
    }
    let calls = calls(sql)?;
    if calls.is_empty() {
        return Ok(None);
    }
    let all = list(lake, scope).await?;
    let pieces = parts(lake, &all, scope).await?;
    let mut out = String::new();
    let mut last = 0;
    for (at, text, kind) in calls {
        out.push_str(&sql[last..at.start]);
        out.push_str(&found_rows(&found(&text, kind.as_deref(), &all, &pieces)));
        last = at.end;
    }
    out.push_str(&sql[last..]);
    Ok(Some(out))
}

/// Does `sql` make a view? A view keeps its calls of the catalog's functions (`pondra.find`, `pondra.describe`): it reads
/// the catalog as it is when read.
pub(crate) fn keeps_calls(sql: &str) -> bool {
    static VIEW: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^\s*create\s+(?:or\s+(?:replace|alter)\s+)?view\b").expect("a regex"));
    VIEW.is_match(sql)
}

/// The `pondra.find(…)` calls in `sql`: where each is, its words, and its kind if it names one. A
/// `pondra.find(` that doesn't read as `pondra.find('words' [, kind => 'k'])` is refused, and so is a
/// call with no words, or with a kind that is none of the registry's.
fn calls(sql: &str) -> Result<Vec<(Range<usize>, String, Option<String>)>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let mut out = vec![];
    for (at, args) in calls_of(sql, "find") {
        // (a call that doesn't read whole is refused, not skipped)
        let (text, named) = match &args[..] {
            [Token::SingleQuotedString(t)] => (t.clone(), None),
            [Token::SingleQuotedString(t), Token::Comma, Token::Word(w), Token::RArrow, Token::SingleQuotedString(k)] if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("kind") => (t.clone(), Some(k.clone())),
            _ => bail!(crate::codes::coded("22023", "pondra.find('words' [, kind => 'column']): the words to look for, in quotes")),
        };
        ensure!(!text.trim().is_empty(), crate::codes::coded("22023", "pondra.find: give the words to look for"));
        if let Some(k) = &named {
            ensure!(known_kind(k), crate::codes::coded("22023", format!("pondra.find: no kind {k} (pondra.kinds lists them)")));
        }
        out.push((at, text, named));
    }
    Ok(out)
}

/// The calls of `pondra.<function>(…)` in `sql`'s code, each where it is (from `pondra` to its closing parenthesis) and
/// its arguments' tokens, without whitespace and comments. Read from the text's tokens, so a string, a quoted name or a
/// comment that holds the words is no call (12-02 audit M3), and the rest of the text is left as written. No calls in a
/// text the tokenizer refuses (an unclosed string), which the parser then answers for, nor a call never closed.
pub(crate) fn calls_of(sql: &str, function: &str) -> Vec<(Range<usize>, Vec<datafusion::sql::sqlparser::tokenizer::Token>)> {
    calls_where(sql, function, false)
}

/// `calls_of`, and also the bare `function(…)` (no `pondra.` before it, `view_check('v')`), unless the word is after a `.`
/// (`x.view_check(` is no call). A bare call's range starts at the function word.
pub(crate) fn calls_of_either(sql: &str, function: &str) -> Vec<(Range<usize>, Vec<datafusion::sql::sqlparser::tokenizer::Token>)> {
    calls_where(sql, function, true)
}

/// Does the text's code hold the unquoted words `schema` `.` `name` (`pondra.expectations`, in any case)? A string, a
/// comment or a quoted name that holds them is no.
pub(crate) fn names(sql: &str, schema: &str, name: &str) -> bool {
    // (not tokenized when the text can't hold the word: every statement's session asks three times, 16k instructions each)
    if !schema.is_empty() && !sql.as_bytes().windows(schema.len()).any(|w| w.eq_ignore_ascii_case(schema.as_bytes())) {
        return false;
    }
    let Some(t) = crate::text::tokens(sql) else { return false };
    let solid = t.solid();
    (0..solid.len()).any(|i| is_word(&solid, i, schema) && matches!(solid.get(i + 1).map(|s| s.token), Some(datafusion::sql::sqlparser::tokenizer::Token::Period)) && is_word(&solid, i + 2, name))
}

/// Is token `i` of `solid` the unquoted word `w` (in any case)?
fn is_word(solid: &[crate::text::Solid<'_>], i: usize, w: &str) -> bool {
    matches!(solid.get(i).map(|s| s.token), Some(datafusion::sql::sqlparser::tokenizer::Token::Word(x)) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w))
}

fn calls_where(sql: &str, function: &str, bare: bool) -> Vec<(Range<usize>, Vec<datafusion::sql::sqlparser::tokenizer::Token>)> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(t) = crate::text::tokens(sql) else { return vec![] };
    let solid = t.solid();
    let lparen = |i: usize| matches!(solid.get(i).map(|s| s.token), Some(Token::LParen));
    let mut out = vec![];
    let mut i = 0;
    while i < solid.len() {
        // (the `(` that opens the call: after `pondra.function`, or after a bare `function`)
        let open = if is_word(&solid, i, "pondra") && matches!(solid.get(i + 1).map(|s| s.token), Some(Token::Period)) && is_word(&solid, i + 2, function) && lparen(i + 3) {
            Some(i + 3)
        } else if bare && is_word(&solid, i, function) && lparen(i + 1) && !(i > 0 && matches!(solid[i - 1].token, Token::Period)) {
            Some(i + 1)
        } else {
            None
        };
        let Some(open) = open else {
            i += 1;
            continue;
        };
        let mut depth = 0usize;
        let close = (open..solid.len()).find(|&j| {
            match solid[j].token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => {}
            }
            depth == 0
        });
        let Some(close) = close else { break };
        out.push((solid[i].start..solid[close].end, solid[open + 1..close].iter().map(|s| s.token.clone()).collect()));
        i = close + 1;
    }
    out
}

/// Is `name` a kind, a part, a pattern or a format: what `pondra.find`'s kind may name?
fn known_kind(name: &str) -> bool {
    kind(name).is_some() || PARTS.iter().any(|p| p.name == name) || PATTERNS.iter().any(|p| p.name == name) || publishers().iter().any(|p| p.format == name)
}

/// Found rows as a subquery of VALUES (one batch). With no rows, one row of NULLs that `WHERE false`
/// takes away: the shape `vars::rows` gives `pondra.parameters`.
fn found_rows(all: &[Found]) -> String {
    let text = |v: Option<&str>| v.map_or("CAST(NULL AS VARCHAR)".to_string(), |t| format!("CAST('{}' AS VARCHAR)", t.replace('\'', "''")));
    let row = |f: &Found| format!("(CAST({} AS BIGINT), {}, {}, {}, {}, {}, {}, {}, {})", f.rank, text(Some(f.is)), text(Some(f.kind.as_str())), text(f.lake.as_deref()),
        text(f.schema.as_deref()), text(f.object.as_deref()), text(Some(f.name.as_str())), text(f.about.as_deref()), text(Some(f.matched)));
    let values = match all.is_empty() {
        true => format!("(CAST(NULL AS BIGINT){})", ", CAST(NULL AS VARCHAR)".repeat(8)),
        false => all.iter().map(row).collect::<Vec<_>>().join(", "),
    };
    let only = if all.is_empty() { " WHERE false" } else { "" };
    format!("(SELECT * FROM (VALUES {values}) AS find(\"rank\", \"is\", kind, lake, schema, object, name, about, matched){only})")
}

/// The catalog's tools for agents (MCP), each a query: `find`, `questions`, `values`, `describe`, `measures` and
/// `rows_behind` now.
pub fn mcp_tools() -> Vec<Value> {
    vec![j!({"name": "find", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"text": {"type": "string", "description": "words to look for"},
            "kind": {"type": "string", "description": "only this kind: table, view, column, key, link, …"}}, "required": ["text"]},
        "description": "Find tables, views, columns, keys, links, routines and every other object or part by its name, comment or definition, \
            and the concepts Pondra has under other products' names (\"field\" finds column, \"relationship\" finds link). \
            Each row: rank, is (object, part, pattern or format), kind, lake, schema, object, name, about (its comment), matched (the field that matched)."}),
        j!({"name": "questions", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"object": {"type": "string", "description": "only the questions on this view or schema, as SQL names it (sales, crm.sales)"}}, "required": []},
        "description": "The questions the data's owners checked, each with the query that answers it: start from one of these before writing your own. \
            Each row: schema, object, name, question (in words), sql (the query that answers it; run it with query)."}),
        j!({"name": "values", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"object": {"type": "string", "description": "the table or view, as SQL names it, e.g. sales or crm.sales"},
            "column": {"type": "string", "description": "the column to read"},
            "text": {"type": "string", "description": "words in the value, any case"},
            "limit": {"type": "integer", "description": "at most this many values (the first found, in order), 20 by default, 200 at most"}}, "required": ["object", "column", "text"]},
        "description": "The distinct values of a column that contain the text (any case), to find how a value is written before filtering on it ('acme' finds 'ACME Corp.'). \
            Each row: value. It runs SELECT DISTINCT column … ILIKE '%text%' as your query does, so it shows only what you may read."}),
        j!({"name": "describe", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"name": {"type": "string", "description": "a table or view as SQL names it (sales, crm.sales), or one of its parts: a measure or a column (crm.sales.revenue)"}}, "required": ["name"]},
        "description": "Everything known of one table, view, measure or column, in one answer: what it means, how it is worked out, whether it is certified, which tables it reads and how current it is. \
            Each row: is (object, part, or reads: a table it reads), kind, lake, schema, object, name, type, comment, definition, what it means (label, synonyms, instructions, …), tags, \
            row_count, min_value, max_value and distinct_count (estimates from the files' records, read without a scan; null where unknown), fresh (how current a view is). It runs SELECT * FROM pondra.describe('name')."}),
        j!({"name": "measures", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"view": {"type": "string", "description": "the view with measures, as SQL names it (sales, crm.sales)"},
            "measures": {"type": "array", "items": {"type": "string"}, "description": "the measures to work out, each by its name (revenue)"},
            "by": {"type": "array", "items": {"type": "string"}, "description": "the view's columns to break them down by (region)"},
            "where": {"type": "string", "description": "a condition on the view's columns, as SQL (status = 'paid')"},
            "order": {"type": "array", "items": {"type": "string"}, "description": "name or 'name DESC', each a measure or a column above"},
            "limit": {"type": "integer", "description": "at most this many rows"}}, "required": ["view", "measures"]},
        "description": "A view's measures, broken down by its columns: the numbers as their owners defined them, never written out again. \
            Answers sql, the query it ran (SELECT region, MEASURE(revenue) AS revenue FROM sales WHERE … GROUP BY region ORDER BY … LIMIT n), and its rows. \
            In SQL: SELECT * FROM pondra.measures('sales', ['revenue'], by => ['region'])."}),
        j!({"name": "rows_behind", "annotations": {"readOnlyHint": true},
        "inputSchema": {"type": "object", "properties": {"view": {"type": "string", "description": "the view with measures, as SQL names it (sales, crm.sales)"},
            "measure": {"type": "string", "description": "the measure whose number is asked about, by its name (revenue); with query, one of its columns; none: each measure (each column that holds an aggregate)"},
            "query": {"type": "string", "description": "instead of a view: a query that selects, filters, joins and groups (SELECT region, sum(amount) AS revenue FROM orders GROUP BY region)"},
            "cell": {"type": "object", "description": "the number's place: each of the columns it is broken down by, with its value ({\"region\": \"north\"}); none for the total"},
            "where": {"type": "string", "description": "the condition the number was asked with, on the view's columns, as SQL"},
            "limit": {"type": "integer", "description": "at most this many rows, 100 by default"}}, "required": []},
        "description": "The rows a number of a measure (or of a query's aggregate) is made of, to check it before quoting it: the measure's table's rows in that cell, as the view joins and filters them. \
            Each row: _measure (the measures it is behind; a ratio gives its numerator's rows and its denominator's), the view's columns, the columns the measure reads, \
            _table, _row_id and _version (the commit that wrote it: read it again as it was with FROM t AT (VERSION => v)). \
            Answers sql, the query it ran: SELECT * FROM pondra.rows_behind(sales.revenue) WHERE region = 'north' LIMIT 100."})]
}

/// Is `name` one of the catalog's tools?
pub fn is_tool(name: &str) -> bool { matches!(name, "find" | "questions" | "values" | "describe" | "measures" | "rows_behind") }

/// The SQL a catalog tool runs, from its arguments.
pub fn mcp_sql(name: &str, args: &Value) -> Result<String> {
    match name {
        "find" => find_call(args),
        "values" => values_call(args),
        "describe" => describe_call(args),
        "measures" => crate::measure_query::Ask::of_json(args).and_then(|a| crate::measure_query::sql(&a)),
        "rows_behind" => crate::measure_query::Behind::of_json(args).map(|a| crate::measure_query::Behind { limit: a.limit.or(Some(100)), ..a }.call()),
        other => bail!("no catalog tool {other}"),
    }
}

/// The catalog's tools for agents (`mcp_tools`), added to the tools a door offers (`statement::Tools`): MCP lists and calls
/// them without naming this module (step 13-10's gate).
#[cfg(feature = "doors")]
pub static FIND: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "find",
    requires: &[],
    register: |r| r.section_mut::<crate::statement::Tools>().add(crate::statement::ToolSet { listed: mcp_tools, has: is_tool, asks }),
};

/// What a catalog tool asks: the questions tool, the verified questions read from their objects' entries (`questions`: no
/// view planned, 12-02 audit M4); each other, the query its arguments make (`mcp_sql`), shown in its answer for `measures`
/// (the query it wrote beside its rows, for the agent to read and to run changed) and `rows_behind` (the call it ran).
#[cfg(feature = "doors")]
fn asks<'a>(app: &'a crate::statement::App, scope: &'a crate::rights::Scope, name: &'a str, args: &'a Value) -> BoxFuture<'a, Result<crate::statement::Asked>> {
    Box::pin(async move {
        Ok(match name {
            "questions" => crate::statement::Asked::Rows(questions(&app.lake, scope, args["object"].as_str()).await?),
            _ => crate::statement::Asked::Query { sql: mcp_sql(name, args)?, shown: matches!(name, "measures" | "rows_behind") },
        })
    })
}

/// `find`'s arguments as its call, with the words and the kind quoted as SQL reads them.
fn find_call(args: &Value) -> Result<String> {
    let quote = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let text = args["text"].as_str().ok_or_else(|| crate::codes::coded("22023", "find takes text: the words to look for"))?;
    let kind = args["kind"].as_str().map(|k| format!(", kind => {}", quote(k))).unwrap_or_default();
    Ok(format!("SELECT * FROM pondra.find({}{kind})", quote(text)))
}

/// `values`' arguments as its call: the distinct values of a column that contain the text. The object's and the
/// column's names are quoted as identifiers (`quote_ident`, each `"` doubled); the text is a literal with `'` doubled,
/// and its `%`, `_` and `\` escaped, so they match themselves.
fn values_call(args: &Value) -> Result<String> {
    let quote = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let object = args["object"].as_str().ok_or_else(|| crate::codes::coded("22023", "values takes object: the table or view, as SQL names it"))?;
    let column = args["column"].as_str().ok_or_else(|| crate::codes::coded("22023", "values takes column: the column to read"))?;
    let text = args["text"].as_str().ok_or_else(|| crate::codes::coded("22023", "values takes text: words in the value"))?;
    let limit = args["limit"].as_i64().unwrap_or(20);
    ensure!(limit >= 1, crate::codes::coded("22023", "values takes a limit of at least 1"));
    let limit = limit.min(200);
    let object = object.split('.').map(quote_ident).collect::<Vec<_>>().join(".");
    let column = quote_ident(column);
    let escaped = text.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
    // (the first `limit` values found, then put in order: a DISTINCT with a LIMIT and no ORDER BY stops reading once it has
    // them, where one ordered reads the whole column every call, 12-02 audit L11. A text index, when there is one, will
    // stop sooner still.)
    Ok(format!("SELECT value FROM (SELECT DISTINCT {column} AS value FROM {object} WHERE CAST({column} AS VARCHAR) ILIKE {} ESCAPE '\\' LIMIT {limit}) AS found ORDER BY 1", quote(&format!("%{escaped}%"))))
}

/// `describe`'s argument as its call: `pondra.describe('name')`, the name a literal with `'` doubled.
fn describe_call(args: &Value) -> Result<String> {
    let name = args["name"].as_str().ok_or_else(|| crate::codes::coded("22023", "describe takes name: a table or view, or one of its parts (crm.sales.revenue)"))?;
    Ok(format!("SELECT * FROM pondra.describe('{}')", name.replace('\'', "''")))
}

/// One part of a name, always quoted: `"` doubled inside.
fn quote_ident(s: &str) -> String { format!("\"{}\"", s.replace('"', "\"\"")) }

/// `pondra.objects` and, when `parts` (a query names it), `pondra.parts`, as batches of `all`'s rows.
pub async fn batches(lake: &Lake, all: &[Object], (parts, tags): (bool, bool), scope: &crate::rights::Scope) -> Result<Vec<(&'static str, datafusion::arrow::array::RecordBatch)>> {
    crate::query::mark("objects listed");
    let mut out = vec![("objects", objects_batch(all)?)];
    if parts || tags {
        // (a column's tags are shown where the column is, `partial_columns`; its views planned only for `pondra.parts`)
        let rows = looked(lake, all, scope, parts).await?;
        crate::query::mark("parts found");
        if parts {
            out.push(("parts", parts_batch(&rows)?));
            crate::query::mark("parts' batch");
        }
        if tags {
            let taken = crate::column_lineage::inherited(lake).await?; // (the tags columns take from their values' columns: Q3)
            out.push(("tags", tags_batch(all, &rows, &taken, &crate::ddl::lake_name(lake), scope)?));
        }
    }
    Ok(out)
}

/// `pondra.tags` as a batch: one row per tag (`store::tags`) of an object, its `column_name` null, then of a column or a
/// measure of one; `kind` is the object's, and `value` null for a tag that has none. Then each tag a column of this lake
/// (`here`) takes from the columns its values come from (`taken`, `column_lineage::inherited`), `inherited` true, with
/// `source`, the column it is set on, where the asker may see that column's object.
fn tags_batch(all: &[Object], parts: &[PartRow], taken: &HashMap<(String, String), std::collections::BTreeSet<crate::column_lineage::Taken>>, here: &str, scope: &crate::rights::Scope) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
    let tagged = |about: Option<&crate::store::About>| about.into_iter().flat_map(crate::store::tags).map(|(t, v)| (t.to_string(), v.map(str::to_string))).collect::<Vec<_>>();
    let mut rows: Vec<[Option<String>; 8]> = vec![];
    for o in all {
        rows.extend(tagged(o.about.as_ref()).into_iter().map(|(t, v)| [Some(o.kind.to_string()), Some(o.lake.clone()), o.schema.clone(), Some(o.name.clone()), None, Some(t), v, None]));
    }
    for p in parts {
        rows.extend(tagged(p.about.as_ref()).into_iter().map(|(t, v)| [Some(p.object_kind.to_string()), Some(p.lake.clone()), p.schema.clone(), Some(p.object.clone()), Some(p.name.clone()), Some(t), v, None]));
    }
    let set = rows.len();
    let seen: HashSet<String> = all.iter().filter(|o| o.lake == here).map(Object::local).collect();
    let mut by_object: HashMap<&str, Vec<(&String, &crate::column_lineage::Taken)>> = HashMap::new();
    for ((object, column), ts) in taken {
        by_object.entry(object.as_str()).or_default().extend(ts.iter().map(|t| (column, t)));
    }
    for o in all.iter().filter(|o| o.lake == here) {
        let partial = partial_columns(scope, o, here);
        let mut mine = by_object.remove(o.local().as_str()).unwrap_or_default();
        mine.sort();
        for (column, t) in mine.into_iter().filter(|(c, _)| partial.as_ref().is_none_or(|cols| cols.contains(*c))) {
            let source = seen.contains(&t.from.0).then(|| format!("{}.{}", t.from.0, t.from.1));
            rows.push([Some(o.kind.to_string()), Some(o.lake.clone()), o.schema.clone(), Some(o.name.clone()), Some(column.clone()), Some(t.tag.clone()), t.value.clone(), source]);
        }
    }
    let column = |i: usize| Arc::new(rows.iter().map(|r| r[i].clone()).collect::<StringArray>()) as ArrayRef;
    let mut columns: Vec<(String, ArrayRef)> = TAGS_COLUMNS[..7].iter().enumerate().map(|(i, n)| (n.to_string(), column(i))).collect();
    columns.push(("inherited".into(), Arc::new((0..rows.len()).map(|r| Some(r >= set)).collect::<BooleanArray>())));
    columns.push(("source".into(), column(7)));
    Ok(RecordBatch::try_from_iter(columns)?)
}

/// `pondra.tags`' columns, in order.
const TAGS_COLUMNS: [&str; 9] = ["kind", "lake", "schema", "object", "column_name", "tag", "value", "inherited", "source"]; // (`column_name`, as information_schema has it: `column` is a word Postgres keeps)

/// The registry's keys of what `part` may say it means, now (`about.rs`): a column of `pondra.objects` or `parts` each.
pub(crate) fn meant_keys(part: crate::about::Part) -> Vec<&'static str> {
    crate::registry::get().find::<crate::about::Keys>().into_iter().flat_map(|k| k.all()).filter(|k| k.later.is_none() && k.on.contains(&part)).map(|k| k.name).collect()
}

/// `pondra.objects` as a batch: one row per object, then a column for each key of what an object means (label, …).
fn objects_batch(all: &[Object]) -> Result<datafusion::arrow::array::RecordBatch> {
    use crate::about::Part;
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    let o = |f: &dyn Fn(&Object) -> Option<String>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let mut keys = meant_keys(Part::Table);
    keys.extend(meant_keys(Part::View).into_iter().chain(meant_keys(Part::Schema)).chain(meant_keys(Part::Object)).filter(|k| !keys.contains(k)).collect::<Vec<_>>());
    Ok(RecordBatch::try_from_iter(vec![
        ("kind", o(&|o| Some(o.kind.to_string()))),
        ("lake", o(&|o| Some(o.lake.clone()))),
        ("schema", o(&|o| o.schema.clone())),
        ("name", o(&|o| Some(o.name.clone()))),
        ("comment", o(&|o| o.comment.clone())),
        ("definition", o(&|o| o.definition.clone())),
        ("id", o(&|o| o.id.clone())),
    ]
    .into_iter()
    .map(|(n, a)| (n.to_string(), a))
    .chain(keys.into_iter().map(|k| (k.to_string(), o(&|o| said(o.about.as_ref(), k)))))
    .collect::<Vec<_>>())?)
}

/// `pondra.parts` as a batch: one row per part, its object's place and kind beside it.
fn parts_batch(all: &[PartRow]) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    // (each column's text read where it is, not copied first: a listing has a row for every column of every table)
    let p = |f: &dyn Fn(&PartRow) -> Option<&str>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    Ok(RecordBatch::try_from_iter(vec![
        ("kind", p(&|p| Some(p.kind))),
        ("lake", p(&|p| Some(&p.lake))),
        ("schema", p(&|p| p.schema.as_deref())),
        ("object", p(&|p| Some(&p.object))),
        ("object_kind", p(&|p| Some(p.object_kind))),
        ("name", p(&|p| Some(&p.name))),
        ("position", Arc::new(all.iter().map(|p| p.position).collect::<datafusion::arrow::array::Int32Array>()) as ArrayRef),
        ("type", p(&|p| p.ty.as_deref())),
        ("comment", p(&|p| p.comment.as_deref())),
        ("definition", p(&|p| p.definition.as_deref())),
    ]
    .into_iter()
    .map(|(n, a)| (n.to_string(), a))
    // (then a column for each key of what a part means that the registry has now, `about.rs`: label, synonyms, …)
    .chain(meant_keys(crate::about::Part::Column).into_iter().map(|k| (k.to_string(), Arc::new(all.iter().map(|p| about_text(p, k)).collect::<StringArray>()) as ArrayRef)))
    .collect::<Vec<_>>())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(kind: &'static str, name: &str, comment: Option<&str>) -> Object {
        Object { kind, lake: "lake".into(), schema: None, name: name.into(), comment: comment.map(Into::into), definition: None, about: None, entry: None, id: None }
    }

    fn column(name: &str, comment: Option<&str>) -> PartRow {
        PartRow { kind: "column", lake: "lake".into(), schema: None, object: "sales".into(), object_kind: "table", name: name.into(), position: None, ty: Some("DOUBLE".into()), comment: comment.map(Into::into), definition: None, about: None }
    }

    /// `pondra.tags`: a row per tag, an object's own with no column_name, a column's with its object's kind, a value
    /// null where the tag has none; an object or a column with none has no row. Then a tag a column takes from another
    /// (Q3), `inherited`, its `source` named where the asker sees that object.
    #[test]
    fn tags_are_a_row_each() {
        use datafusion::arrow::array::{Array, AsArray};
        let tagged = |t: &[(&str, Option<&str>)]| Some(crate::store::About::from([(crate::store::TAGS.to_string(), serde_json::Value::Object(t.iter().map(|(n, v)| (n.to_string(), serde_json::json!(v))).collect()))]));
        let objects = [Object { about: tagged(&[("certified", None)]), ..object("table", "sales", None) }, object("table", "plain", None), object("view", "copy", None)];
        let parts = [PartRow { about: tagged(&[("domain", Some("sales")), ("pii", None)]), ..column("email", None) }, column("amount", None)];
        let taken = |from: &str| crate::column_lineage::Taken { tag: "pii".into(), value: None, from: (from.into(), "email".into()) };
        let taken = HashMap::from([(("copy".to_string(), "mail".to_string()), std::collections::BTreeSet::from([taken("sales"), taken("hidden")]))]);
        let b = tags_batch(&objects, &parts, &taken, "lake", &crate::rights::Scope::everything()).unwrap();
        let cell = |c: &str, r: usize| match c {
            "inherited" => Some(b.column_by_name(c).unwrap().as_boolean().value(r).to_string()),
            _ => { let a = b.column_by_name(c).unwrap().as_string::<i32>(); a.is_valid(r).then(|| a.value(r).to_string()) }
        };
        let rows: Vec<Vec<Option<String>>> = (0..b.num_rows()).map(|r| TAGS_COLUMNS.iter().map(|c| cell(c, r)).collect()).collect();
        let row = |v: [Option<&str>; 9]| v.map(|c| c.map(str::to_string)).to_vec();
        assert_eq!(rows, [row([Some("table"), Some("lake"), None, Some("sales"), None, Some("certified"), None, Some("false"), None]),
                          row([Some("table"), Some("lake"), None, Some("sales"), Some("email"), Some("domain"), Some("sales"), Some("false"), None]),
                          row([Some("table"), Some("lake"), None, Some("sales"), Some("email"), Some("pii"), None, Some("false"), None]),
                          row([Some("view"), Some("lake"), None, Some("copy"), Some("mail"), Some("pii"), None, Some("true"), None]),
                          row([Some("view"), Some("lake"), None, Some("copy"), Some("mail"), Some("pii"), None, Some("true"), Some("sales.email")])],
                   "a source the asker doesn't see is left unnamed");
    }

    #[test]
    fn find_ranks_the_name_first_then_names_then_comments() {
        let objects = [object("table", "revenue_daily", None), object("table", "revenue", None)];
        let got = found("revenue", None, &objects, &[column("amount", Some("revenue in euros"))]);
        let ranked: Vec<(i64, &str, &str)> = got.iter().map(|f| (f.rank, f.name.as_str(), f.matched)).collect();
        assert_eq!(ranked, [(1, "revenue", "name"), (2, "revenue_daily", "name"), (3, "amount", "comment")]);
    }

    #[test]
    fn find_keeps_one_kind_when_asked() {
        let parts = [column("revenue_total", None), column("amount", Some("revenue in euros"))];
        let got = found("revenue", Some("column"), &[object("table", "revenue", None)], &parts);
        let names: Vec<(&str, &str)> = got.iter().map(|f| (f.is, f.name.as_str())).collect();
        assert_eq!(names, [("part", "revenue_total"), ("part", "amount")]);
    }

    /// A column's label and the other words people use for it (`about.rs`) are searched after its name, before its
    /// comment.
    #[test]
    fn find_matches_a_label_and_synonyms() {
        let about = |label: &str, synonyms: &[&str]| Some(crate::store::About::from([("label".to_string(), j!(label)), ("synonyms".to_string(), j!(synonyms))]));
        let parts = [PartRow { about: about("Net revenue", &["sales", "turnover"]), ..column("revenue", None) }, PartRow { about: about("Area", &["territory"]), ..column("region", Some("net of sales tax")) }];
        let got = |text: &str| found(text, Some("column"), &[], &parts).into_iter().map(|f| (f.name, f.matched)).collect::<Vec<_>>();
        assert_eq!(got("turnover"), [("revenue".to_string(), "synonyms")]);
        assert_eq!(got("net"), [("revenue".to_string(), "label"), ("region".to_string(), "comment")]);
        assert_eq!(about_text(&parts[0], "synonyms").as_deref(), Some("sales, turnover"));
    }

    #[test]
    fn find_finds_a_concept_by_its_other_name() {
        let got = found("foreign key", None, &[], &[]);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].is, got[0].kind.as_str(), got[0].matched), ("part", "link", "also"));
    }

    #[test]
    fn find_wants_every_word() {
        let sales = Object { comment: Some("order total per day".into()), ..object("table", "sales", None) };
        let lines = object("table", "order_lines", None);
        let got = found("order total", None, &[sales, lines], &[]);
        assert_eq!(got.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["sales"]);
    }

    #[test]
    fn find_calls_are_read_whole_or_refused() {
        let sql = "SELECT * FROM pondra.find('it''s') WHERE x";
        let one = calls(sql).unwrap();
        assert_eq!((one.len(), &sql[one[0].0.clone()], one[0].1.as_str(), one[0].2.as_deref()), (1, "pondra.find('it''s')", "it's", None));
        let named = calls("SELECT * FROM pondra.find('margin', kind => 'column')").unwrap();
        assert_eq!((named[0].1.as_str(), named[0].2.as_deref()), ("margin", Some("column")));
        assert!(calls("SELECT * FROM pondra.find(margin)").unwrap_err().to_string().contains("pondra.find('words'"));
        assert!(calls("pondra.find('  ')").unwrap_err().to_string().contains("give the words"));
        assert!(calls("pondra.find('x', kind => 'nope')").unwrap_err().to_string().contains("no kind nope"));
        assert!(calls("SELECT 1").unwrap().is_empty());
        // (in a string or a comment the words are no call, 12-02 audit M3)
        assert!(calls("INSERT INTO notes VALUES ('pondra.find(x)') -- pondra.find(").unwrap().is_empty());
        let sql = "SELECT * FROM pondra.find( 'a', KIND => 'column' ) /* pondra.find('b') */";
        let one = calls(sql).unwrap();
        assert_eq!((one.len(), &sql[one[0].0.clone()], one[0].2.as_deref()), (1, "pondra.find( 'a', KIND => 'column' )", Some("column")));
    }

    #[test]
    fn find_as_a_tool_is_one_query() {
        let sql = |args: Value| mcp_sql("find", &args).map_err(|e| e.to_string());
        assert_eq!(sql(j!({"text": "it's", "kind": "column"})), Ok("SELECT * FROM pondra.find('it''s', kind => 'column')".to_string()));
        assert!(sql(j!({})).is_err());
        assert!(is_tool("find") && !is_tool("query"));
    }

    /// The catalog's tools are the registry's (`FIND`, `statement::Tools`), with the monitors' `health` after them
    /// (`health::HEALTH`): a door lists every one and knows each by name.
    #[cfg(feature = "doors")]
    #[test]
    fn the_catalog_tools_are_the_registrys() {
        let (listed, ours) = (crate::statement::tools_listed(), mcp_tools());
        assert_eq!(listed[..ours.len()], ours[..], "the catalog's first");
        assert_eq!(listed[ours.len()..].iter().filter_map(|t| t["name"].as_str()).collect::<Vec<_>>(), ["health"], "then health");
        assert!(["find", "questions", "values", "describe", "measures", "rows_behind", "health"].iter().all(|t| crate::statement::is_tool(t)));
        assert!(!crate::statement::is_tool("query") && !crate::statement::is_tool("list_tables"));
    }

    #[test]
    fn the_values_tool_quotes_what_it_is_given() {
        let sql = |args: Value| mcp_sql("values", &args).map_err(|e| e.to_string());
        assert_eq!(sql(j!({"object": "crm.sales", "column": "region", "text": "ac"})),
                   Ok("SELECT value FROM (SELECT DISTINCT \"region\" AS value FROM \"crm\".\"sales\" WHERE CAST(\"region\" AS VARCHAR) ILIKE '%ac%' ESCAPE '\\' LIMIT 20) AS found ORDER BY 1".to_string()));
        assert_eq!(sql(j!({"object": "o\"k", "column": "c\"ol", "text": "it's", "limit": 500})),
                   Ok("SELECT value FROM (SELECT DISTINCT \"c\"\"ol\" AS value FROM \"o\"\"k\" WHERE CAST(\"c\"\"ol\" AS VARCHAR) ILIKE '%it''s%' ESCAPE '\\' LIMIT 200) AS found ORDER BY 1".to_string()));
        assert_eq!(sql(j!({"object": "sales", "column": "region", "text": "50%_off\\"})),
                   Ok("SELECT value FROM (SELECT DISTINCT \"region\" AS value FROM \"sales\" WHERE CAST(\"region\" AS VARCHAR) ILIKE '%50\\%\\_off\\\\%' ESCAPE '\\' LIMIT 20) AS found ORDER BY 1".to_string()));
        assert!(sql(j!({"object": "sales", "text": "x"})).unwrap_err().contains("column"));
        assert!(sql(j!({"object": "sales", "column": "region", "text": "x", "limit": 0})).is_err());
        assert!(is_tool("values"));
    }

    /// `calls_of_either`: the call `view_check(…)` in code, bare or after `pondra.`, its quotes read; not one in a string,
    /// a comment, a quoted name, or after a `.`.
    #[test]
    fn calls_of_either_reads_only_code() {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let texts = |sql: &str| calls_of_either(sql, "view_check").into_iter().map(|(r, _)| sql[r].to_string()).collect::<Vec<_>>();
        assert_eq!(texts("SELECT * FROM view_check('a') UNION ALL SELECT * FROM pondra.view_check('b')"), ["view_check('a')", "pondra.view_check('b')"]);
        for sql in ["SELECT 'view_check(''a'')'", "SELECT 1 -- view_check('a')", "SELECT 1 /* view_check('a') */", "SELECT * FROM \"view_check\"('a')", "SELECT * FROM x.view_check('a')"] {
            assert!(texts(sql).is_empty(), "{sql}");
        }
        let (_, args) = calls_of_either("view_check('it''s')", "view_check").remove(0);
        assert_eq!(args, [Token::SingleQuotedString("it's".into())]);
    }

    /// `names`: the unquoted words `pondra` `.` `expectations` in code, in any case; not in a string or a comment.
    #[test]
    fn names_reads_only_code() {
        assert!(names("SELECT * FROM pondra.expectations", "pondra", "expectations"));
        assert!(names("SELECT * FROM PONDRA . Expectations", "pondra", "expectations"));
        assert!(!names("SELECT 'pondra.expectations'", "pondra", "expectations"));
        assert!(!names("SELECT 1 -- pondra.expectations", "pondra", "expectations"));
        assert!(!names("SELECT * FROM expectations", "pondra", "expectations"));
        assert!(names("SELECT * FROM PoNdRa.expectations", "pondra", "expectations"));
    }
}
