//! Schemas, names, and the statements that shape a lake: `CREATE`/`DROP SCHEMA`, `DROP TABLE`,
//! `CREATE VIEW` (a stored query), `CREATE MATERIALIZED VIEW` (a query kept current, `views.rs`) and
//! `DROP VIEW`.
//!
//! A lake is a database, and its tables live in schemas: `public` unless one is named. Inside the
//! lake a table of schema `s` is called `s.t`, and one of `public` just `t`, as before schemas
//! existed. So everything keyed by a table's name works unchanged: the catalog, the log, the
//! files, Kafka topics. In SQL:
//! - `t` is `public.t`;
//! - `s.t` is schema `s` here, or, if no schema here has that name, an attached lake's `public.t`
//!   (what two-part names meant before);
//! - `l.s.t` is lake `l`: this one (by its folder's name) or an attached one.
//!
//! Other lakes are attached with `--attach name=dir` when a node starts, or in SQL with
//! `ATTACH 'dir' AS name` (kept in the catalog, so every node attaches it) and `DETACH name`.
use crate::outside::Copies;
use crate::store::{json, table_key, Lake, TableMeta};
use crate::records::Of;
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::sync::Arc;
use crate::text::{join, local_in, mentions, split, PUBLIC};
use crate::kinds::{Kind, Uses};
use crate::registry::Registry;

pub fn schema_key(s: &str) -> String { format!("ns/{s}") }
/// The system's schema: `pondra.runs`, `pondra.tasks` and the rest (`query.rs` registers them). No schema of a user's may take
/// its name (`CREATE SCHEMA`, here, the one step that makes a schema's key), so none of them is ever hidden by one.
pub const SYSTEM_SCHEMA: &str = "pondra";
/// The schema kept for what extensions keep: a volume each for their files, and the tables one declares, named after it
/// (dashboards doc 3, D34). An extension's own step makes it; a user's CREATE SCHEMA doesn't, and nothing of a user's takes
/// its name (`not_system`), so an extension's place is always free when the first one comes.
pub const EXTENSIONS_SCHEMA: &str = "extensions";

/// Is `s` a schema no user makes: the system's, or the one kept for extensions?
pub(crate) fn kept_schema(s: &str) -> bool { s.eq_ignore_ascii_case(SYSTEM_SCHEMA) || s.eq_ignore_ascii_case(EXTENSIONS_SCHEMA) }
/// What a schema that is not there says (`resolve`, `new_name`): `CREATE SCHEMA` makes one, but pondra is the system's and no one
/// makes it, so its words name its tables (a write into them is read-only). `path::schema_in` says the same for pondra, and
/// names the database for any other schema.
/// Refuses `name` (42939) for a schema, a database or another engine's catalog when it is a kept schema's (`kept_schema`):
/// any of them called pondra would hide `pondra.runs` and the rest, and one called extensions the place extensions keep
/// their things. `then` says what to do instead.
pub(crate) fn not_system(name: &str, then: &str) -> Result<()> {
    if name.eq_ignore_ascii_case(SYSTEM_SCHEMA) {
        return Err(crate::codes::coded("42939", format!("pondra is the system's schema (pondra.runs, pondra.tasks, …): {then}")));
    }
    if name.eq_ignore_ascii_case(EXTENSIONS_SCHEMA) {
        return Err(crate::codes::coded("42939", format!("extensions is kept for what extensions keep (their files, and the tables one declares): {then}")));
    }
    Ok(())
}

/// What a node says as it starts when a schema or an attached database here already has the kept name `extensions` (made before
/// it was kept, #1768): it keeps working, but an extension will need the name.
pub(crate) async fn kept_name_taken(lake: &Lake) -> Option<String> {
    if has_schema(lake, EXTENSIONS_SCHEMA).await.unwrap_or(false) {
        return Some("a schema here is called extensions, the name kept for what extensions keep: it keeps working, but give it another name before installing an extension that keeps files".into());
    }
    if lake.cat.get::<Attachment>(&attachment_key(EXTENSIONS_SCHEMA)).await.unwrap_or(None).is_some() {
        return Some("an attached database here is called extensions, the name kept for what extensions keep: it keeps working, but give it another name before installing an extension that keeps files".into());
    }
    None
}

pub fn no_schema(s: &str) -> String {
    if s.eq_ignore_ascii_case(SYSTEM_SCHEMA) {
        return "pondra is the system's schema: its tables (pondra.runs, pondra.tasks, …) are read-only".into();
    }
    if s.eq_ignore_ascii_case(EXTENSIONS_SCHEMA) {
        return "extensions is kept for what extensions keep: an extension makes it, with the tables it declares, and no one else makes anything in it".into();
    }
    format!("no schema {s} (CREATE SCHEMA {s})")
}
/// A stored view (`CREATE VIEW`) or an external table (`StoredView`): a query with a name, run where it is used.
pub const QUERIES: Of<StoredView> = Of::new("q/");
pub fn query_key(v: &str) -> String { QUERIES.key(v) }

#[derive(Serialize, Deserialize, Default)]
pub struct Schema {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub created_ms: u64,
    /// What the schema means (`ALTER SCHEMA s SET (instructions = …)`, `about.rs`).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub about: crate::store::About,
    /// Its questions (`ALTER SCHEMA s ADD QUESTION …`, `questions.rs`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<crate::questions::Question>,
    /// Its defaults for a new table's format, `default_table_format` and `default_file_format` (`CREATE SCHEMA … WITH`, `ALTER
    /// SCHEMA … SET`), read by `set::table_format`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub defaults: std::collections::BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct StoredView {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub sql: String,
    /// Made by CREATE EXTERNAL TABLE (a view of files): DROP TABLE drops it too.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub external: bool,
    /// A view's key facts, NOT ENFORCED (ADR-065 §2): its own, so a rename, a drop and a clone take them along.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub facts: Vec<crate::constraints::Constraint>,
    /// Its query as its author wrote it, comments kept, while `sql` is still that query (`authored.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authored: Option<crate::authored::Authored>,
    /// What its columns mean, by column (`about.rs`): kept by CREATE OR REPLACE for the columns its new query still has.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub about: std::collections::BTreeMap<String, crate::store::About>,
    /// What the view itself means (`ALTER VIEW v SET (label = …)`, `about.rs`): kept by CREATE OR REPLACE.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub own: crate::store::About,
    /// Its questions (`ALTER VIEW v ADD QUESTION …`, `questions.rs`): kept by CREATE OR REPLACE.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<crate::questions::Question>,
}

/// Every lake attachment's record, by its name (`a/`): the one way to read them (`records::Of`).
pub const ATTACHMENTS: Of<Attachment> = Of::new("a/");

/// Another lake, attached in SQL (`ATTACH 'dir' AS name`): every node attaches it.
pub fn attachment_key(n: &str) -> String { format!("a/{n}") }

#[derive(Serialize, Deserialize, Clone)]
pub struct Attachment {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub dir: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool, // (a lake on another server, read with a read-only key: ADR-058)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>, // (its server's URL, where its leader is asked for a pin)
    /// A database as it was at a moment (`ATTACH shop AS shop_nov1 AT (…)`, `attach_at.rs`): no lake of its own to open
    /// (`dir` is empty), read as its database's tables at the moment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<crate::attach_at::Moment>,
    /// An agent's branch kept past what its own mark says (WRITES TO BRANCH's EXPIRING, counted from its last use:
    /// `agent::keep`), kept here, by this lake's leader: the branch's catalog is its own node's to write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<crate::branch::Agent>,
    /// A branch's copy of its base's attachment, not yet bound here (`branch::copied`): it opens nothing until bound.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting: bool,
}

pub use crate::naming::{check, lake_name}; // (the catalog's: a lake's objects' names are its folders')

/// What a database may be called: `check`'s, and not a name starting with `_`. Those are the server's own: its `_pondra`
/// folder (and the workspace there, ADR-054) sits beside the databases, so a database's folder must not take one.
pub fn database_name(name: &str) -> Result<()> {
    check(name)?;
    match name.starts_with('_') {
        true => Err(crate::codes::coded("42602", format!("'{name}': names starting with _ are the server's own (its _pondra folder), so name the database without the _"))),
        false => Ok(()),
    }
}

/// A table or view of a lake or one attached to it, as `pondra.tables`, the shell's `.tables` and
/// the console list it: read from the catalog alone, no query run.
pub struct Listed {
    pub lake: String,
    pub schema: String,
    pub name: String,
    /// `table`, `view`, `materialized view` (a window view's `_final` table too) or `external table`.
    pub kind: &'static str,
    pub meta: Option<TableMeta>, // (a table's, as its users see it)
    /// A table's entry as read (its stored names too): a listing of its parts reads its columns there, not again.
    pub entry: Option<Arc<TableMeta>>,
    pub sql: Option<String>,     // (a view's definition; a materialized view's query: for a caller who may see code, `views::code_for_caller`)
    /// The columns the asker may read: None for every one, or those a grant in part names (`Scope::columns`, S27).
    pub shown: Option<std::collections::HashSet<String>>,
    /// May the asker read every column and every row of it (what streaming a whole table asks: `Action::SelectAll`,
    /// `Scope::reads_all`)?
    pub whole: bool,
    /// Does a grant's filter on its rows let the asker read only some of them? Then its count, size and files are its
    /// hidden rows' too, so no listing tells them (`pg_class` neither).
    pub filtered: bool,
    /// What `COMMENT ON TABLE` or `VIEW` says of it.
    pub about: Option<String>,
    /// What a view's columns mean, by column (`about.rs`); a table's are on its columns (`meta`).
    pub columns_about: std::collections::BTreeMap<String, crate::store::About>,
    /// What it itself means (`about.rs`): a table's `TableMeta::about`, a view's `StoredView::own`.
    pub own: crate::store::About,
}

/// A listed column's type as SQL names it, for whoever writes SQL from the listing: as `SHOW CREATE` writes it
/// (`types::shown`), so it reads back in a `CREATE TABLE` or a `CAST`: `bigint`, `varchar(3)`, `numeric(10,2)`, `uuid`, an
/// enum's type. `t`, the recorded type, for a column the table doesn't name (a system column).
pub fn column_sql_type(m: &TableMeta, column: &str, t: &str) -> String { m.col(column).map_or_else(|| crate::objects::sql_type(t), crate::types::shown) }

impl Listed {
    /// May the asker read column `c`?
    pub fn reads(&self, c: &str) -> bool { self.shown.as_ref().is_none_or(|s| s.contains(c)) }

    /// A table's columns the asker may read, in SQL's order, with their types (`TableMeta::sql_columns`); a view's are
    /// planned, not kept in the catalog, so none.
    pub fn columns(&self) -> Vec<(String, String)> {
        self.meta.as_ref().map(|m| m.sql_columns().into_iter().filter(|(c, _)| self.reads(c)).collect()).unwrap_or_default()
    }

    /// Its key, when the asker may read every column of it; none otherwise, as that would say there is one.
    pub fn key(&self) -> &[String] {
        match &self.meta {
            Some(m) if m.key.iter().all(|c| self.reads(c)) => &m.key,
            _ => &[],
        }
    }

    /// Does the asker read its whole key (a table with none, too)? Only then may it be told the table's kind (upsert,
    /// merge) and its merge rules: of a key read in part, they would say there is one (`key`). MCP's list_tables and
    /// `/objects` tell them so.
    pub fn keyed(&self) -> bool { self.meta.as_ref().is_some_and(|m| self.key().len() == m.key.len()) }

    /// Its merge rules (`column → how`) of the columns the asker reads, when it reads the whole key (`keyed`); none
    /// otherwise.
    pub fn merge(&self) -> std::collections::BTreeMap<&String, &String> {
        match (&self.meta, self.keyed()) {
            (Some(m), true) => m.merge.iter().filter(|(c, _)| self.reads(c)).collect(),
            _ => Default::default(),
        }
    }

    /// Its name as this lake's catalog names it: `s.t` (`t` in public), with another lake's name first (`l.s.t`).
    pub fn named(&self, here: &str) -> String {
        match self.lake == here {
            true => join(&self.schema, &self.name),
            false => format!("{}.{}", self.lake, join(&self.schema, &self.name)),
        }
    }
}

/// Every table and view of this lake and the lakes attached to it, lake by lake, as `scope` may see them (the asker's, or
/// a planning session's: `query::session_for`).
pub async fn listed_for(lake: &Lake, scope: &crate::rights::Scope) -> Result<Vec<Listed>> { listed_in(lake, scope, true).await }

/// The listing of this lake's tables and views, and (`attached`) of the lakes attached to it that `scope` may use.
pub async fn listed_in(lake: &Lake, scope: &crate::rights::Scope, attached: bool) -> Result<Vec<Listed>> {
    let mut all = vec![];
    let attached: Vec<(String, Arc<Lake>)> = if attached { lake.attached.read().unwrap().clone() } else { vec![] };
    for (catalog, l) in std::iter::once((lake_name(lake), lake.arc())).chain(attached) {
        if catalog != lake_name(lake) && crate::users::across(lake, &l, &catalog, scope).await.is_err() {
            continue; // (another database that signs in on its own: not even its tables' names)
        }
        // (a materialized view of any kind: windows, sessions and joins keep more than its SQL)
        // (what COMMENT ON TABLE or VIEW says of each: an agent reads a table's meaning there)
        let about: std::collections::HashMap<String, String> =
            l.cat.scan::<String>("cm/relation/", "cm/relation0").await?.into_iter().map(|(k, v)| (k["cm/relation/".len()..].to_string(), v)).collect();
        let materialized = materialized_in(&l).await?;
        for (name, m) in crate::store::TABLES.all(&l.cat).await? {
            if crate::sys::hidden(&name) {
                continue;
            }
            let (schema, table) = split(&name);
            all.push(table_item(&catalog, schema, table, &name, Arc::new(m), &materialized, about.get(&name).cloned(), scope));
        }
        for (name, v) in QUERIES.all(&l.cat).await? {
            let (schema, view) = split(&name);
            all.push(view_item(&catalog, schema, view, &v, about.get(&name).cloned(), scope));
        }
    }
    if !scope.whole() {
        let here = lake_name(lake);
        all.retain_mut(|o| match seen(scope, (o.lake != here).then_some(o.lake.as_str()), &o.schema, &o.name) {
            Some(s) => {
                seen_on(o, &s);
                true
            }
            None => false,
        });
    }
    Ok(all)
}

/// A table's item in a listing (`listed_in`, `listed_named`): `kind` is `materialized view` when `materialized` keeps it,
/// its SQL where the asker may see code, and what it means (`about`) as `COMMENT ON TABLE` says it.
fn table_item(here: &str, schema: &str, table: &str, name: &str, m: Arc<TableMeta>, materialized: &std::collections::HashMap<String, String>, about: Option<String>, scope: &crate::rights::Scope) -> Listed {
    let found = materialized.get(name).or_else(|| materialized.get(&crate::once::open(name)));
    let kind = if found.is_some() { "materialized view" } else { "table" };
    let sql = scope.shows_code().then(|| found.filter(|s| !s.is_empty()).cloned()).flatten();
    Listed { lake: here.into(), schema: schema.into(), name: table.into(), kind, meta: Some(m.described()), entry: Some(m.clone()), sql, shown: None, whole: true, filtered: false, about, columns_about: Default::default(), own: m.about.clone() }
}

/// A view's item in a listing (`listed_in`, `listed_named`): `external table` for a view of files, else `view`; its SQL
/// where the asker may see code; its columns' and its own meaning.
fn view_item(here: &str, schema: &str, table: &str, v: &StoredView, about: Option<String>, scope: &crate::rights::Scope) -> Listed {
    Listed { lake: here.into(), schema: schema.into(), name: table.into(), kind: if v.external { "external table" } else { "view" }, meta: None, entry: None, sql: scope.shows_code().then(|| crate::views::shown(&v.sql)), shown: None, whole: true, filtered: false, about, columns_about: v.about.clone(), own: v.own.clone() }
}

/// Sets `item`'s `shown`, `whole` and `filtered` to what `s` says the asker sees of it (`seen`).
fn seen_on(item: &mut Listed, s: &Seen) { (item.shown, item.whole, item.filtered) = (s.shown.clone(), s.whole, s.filtered); }

/// The materialized views of `l` by name, and their kept tables (a window view's `_final`, an EMIT FINAL view's groups, a
/// once view's `into`, and the kept views of other kinds), each with the SQL that keeps it: what `listed_in` tells a table is one.
async fn materialized_in(l: &Lake) -> Result<std::collections::HashMap<String, String>> {
    let mut materialized: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for (k, v) in l.cat.scan::<Value>("v/", "v0").await? {
        let sql = crate::views::shown(v["written"].as_str().or(v["sql"].as_str()).unwrap_or_default());
        // (and the table it keeps beside its own, `views::kept_table`: a window view's `_final`, an EMIT FINAL view's groups. A
        // table named `{v}_final` beside a view that keeps none is a table of its own. Read as `Value` first, as today: an
        // attached lake's record this build can't read still lists, as a view keeping none)
        let kept = crate::from_json::held::<crate::views::View>(&v).ok().and_then(|view| crate::views::kept_table(&k[2..], &view));
        materialized.extend(kept.map(|kept| (kept, sql.clone())));
        materialized.insert(k[2..].to_string(), sql);
    }
    materialized.extend(crate::objects::kept_views(l).await?.into_iter().filter_map(|(n, k)| Some((n, k.written("")?.1)))); // (one kept by another record: a topic's feed)
    Ok(materialized)
}

/// `listed_for`, or the items of this lake for the names `wanted` lists (None: every one). A name is looked up on its own:
/// its table's record and its view's, its comment and its rights (`seen`), so a query that names one table reads that table's
/// records alone (`materialized_in` still reads the views' records, a kept table's name being in its view's). Gives what
/// `listed_for` gives for those names: the same items, as parity is tested.
pub async fn listed_named(lake: &Lake, scope: &crate::rights::Scope, wanted: Option<&std::collections::HashSet<String>>) -> Result<Vec<Listed>> {
    let Some(wanted) = wanted else { return listed_for(lake, scope).await };
    let mut names: Vec<&String> = wanted.iter().collect();
    names.sort();
    let mut all = vec![];
    if names.is_empty() {
        return Ok(all); // (no name, nothing listed: no `IN ()` either)
    }
    let (here, materialized) = (lake_name(lake), materialized_in(lake).await?);
    for name in names {
        let (schema, table) = split(name);
        let rights = match scope.whole() {
            true => None,
            false => match seen(scope, None, schema, table) {
                Some(s) => Some(s),
                None => continue, // (none of it is the asker's to see)
            },
        };
        let about = lake.cat.get::<String>(&format!("cm/relation/{name}")).await?;
        let mut items = vec![];
        if !crate::sys::hidden(name) {
            if let Some(m) = lake.cat.meta(&crate::store::table_key(name)).await? {
                items.push(table_item(&here, schema, table, name, m, &materialized, about.clone(), scope));
            }
        }
        if let Some(v) = lake.cat.get::<StoredView>(&query_key(name)).await? {
            items.push(view_item(&here, schema, table, &v, about, scope));
        }
        for mut o in items {
            if let Some(s) = &rights {
                seen_on(&mut o, s);
            }
            all.push(o);
        }
    }
    Ok(all)
}

/// What a listing shows `scope` of a table or view (`Listed`'s `shown`, `whole` and `filtered`).
pub struct Seen {
    pub shown: Option<std::collections::HashSet<String>>,
    pub whole: bool,
    pub filtered: bool,
}

/// What `scope` sees of `schema.name`, of this lake or of the one attached here as `attached`, at every listing
/// (`listed_for`, `pg_catalog`): none when it may read none of it (S27; another lake's by the grants naming it, as its
/// reads ask); else, of one granted in part, the columns granted, and whole when every column and every row are
/// (`rights::may`'s SelectAll).
pub fn seen(scope: &crate::rights::Scope, attached: Option<&str>, schema: &str, name: &str) -> Option<Seen> {
    let (select, table) = (crate::rights::Privilege::Select, join(schema, name));
    Some(match attached {
        None => {
            if !scope.sees(crate::rights::Object::Table(&table)) {
                return None;
            }
            Seen { shown: scope.columns(&table).flatten(), whole: scope.reads_all(&table), filtered: scope.rows(&select, &table).is_some() }
        }
        Some(db) => {
            let named = format!("{db}.{table}");
            if !scope.sees_named(&named) {
                return None;
            }
            Seen { shown: scope.columns_named(&named).flatten(), whole: scope.reads_all_named(&named), filtered: scope.rows_named(&select, &named).is_some() }
        }
    })
}

pub async fn schemas(lake: &Lake) -> Result<Vec<String>> {
    let mut out = vec![PUBLIC.to_string()];
    out.extend(lake.cat.scan::<Schema>("ns/", "ns0").await?.into_iter().map(|(k, _)| k[3..].to_string()));
    Ok(out)
}

/// What each schema made here means (`ALTER SCHEMA s SET (instructions = …)`, `about.rs`), by its name: the schemas that
/// say nothing are left out (public says nothing).
pub async fn schemas_about(lake: &Lake) -> Result<Vec<(String, crate::store::About)>> {
    Ok(lake.cat.scan::<Schema>("ns/", "ns0").await?.into_iter().filter(|(_, s)| !s.about.is_empty()).map(|(k, s)| (k[3..].to_string(), s.about)).collect())
}

pub async fn has_schema(lake: &Lake, s: &str) -> Result<bool> {
    Ok(s == PUBLIC || lake.cat.get::<Schema>(&schema_key(s)).await?.is_some())
}

/// Where a name points: this lake (None) or an attached one, and the name inside it. Names are as
/// SQL resolves them (`text::object`): unquoted parts already lower-case.
pub async fn resolve(lake: &Lake, name: &str) -> Result<(Option<Arc<Lake>>, String)> {
    let parts: Vec<&str> = name.split('.').collect();
    Ok(match parts[..] {
        [t] => (None, t.to_string()),
        [s, t] if has_schema(lake, s).await? => (None, join(s, t)),
        [l, t] => match attached(lake, l).await? {
            Some(other) => (Some(other), t.to_string()),
            None => bail!("{}", no_schema(l)),
        },
        [l, s, t] if l == lake_name(lake) => {
            ensure!(has_schema(lake, s).await?, "{}", no_schema(s));
            (None, join(s, t))
        }
        [l, s, t] => (Some(attached(lake, l).await?.ok_or_else(|| crate::codes::coded("3D000", format!("no lake {l}: this one is {}, and none is attached as {l}", lake_name(lake))))?), join(s, t)),
        _ => bail!(crate::codes::coded("42602", format!("{name}: a name is table, schema.table or lake.schema.table"))),
    })
}

/// The lake attached as `l`. One the catalog lists that this node hasn't attached yet (made a
/// moment ago on another node: `CREATE DATABASE`, `ATTACH`) is waited for, as the node attaches it
/// within a second (`sync`); one `sync` never attaches (`openable`) is refused at once, saying why.
async fn attached(lake: &Lake, l: &str) -> Result<Option<Arc<Lake>>> {
    let here = || lake.attached.read().unwrap().iter().find(|(n, _)| n == l).map(|(_, o)| o.clone());
    if here().is_some() {
        return Ok(here());
    }
    if let Some(a) = lake.cat.get::<Attachment>(&attachment_key(l)).await? {
        if let Some(m) = &a.at {
            return Err(crate::attach_at::refused(l, m)); // (no lake of its own: its tables are read by name, `query::session_reading`)
        }
        if a.waiting {
            return Err(crate::branch::attachment_waits(l)); // (its base's, not bound here: nothing is attached at all, so it is refused at once)
        }
        openable(&lake.url, &a.dir)?; // (said to whoever named it, not only once on the node's log: 11-03 audit L4)
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            if here().is_some() {
                break;
            }
        }
    }
    Ok(here())
}

/// The database called `name`: this lake (its own name) or an attached one; None when there is
/// none. Attachments are read here, so a name the catalog lists but this node hasn't attached yet
/// is waited for, as `attached` does.
pub async fn database(lake: &Lake, name: &str) -> Result<Option<Arc<Lake>>> {
    if name == lake_name(lake) {
        return Ok(Some(lake.arc()));
    }
    attached(lake, name).await
}

/// A table of this lake by its name inside it, from a name as SQL wrote it (`text::object`):
/// None for another lake's. (A two-part name may yet be an attached lake's: no table has it here.)
pub fn local(lake: &Lake, name: &str) -> Option<String> { local_in(&lake_name(lake), name) }

/// A name for something new in this lake: its schema exists and its parts are fine. `public.t`
/// is `t`.
pub async fn new_name(lake: &Lake, name: &str) -> Result<String> {
    let (s, t) = fine(name)?;
    ensure!(has_schema(lake, s).await?, "{}", no_schema(s));
    Ok(join(s, t))
}

/// The schema and the name in it that `name` says, each one a name may be.
pub(crate) fn fine(name: &str) -> Result<(&str, &str)> {
    let (s, t) = split(name);
    check(s)?;
    check(t)?;
    ensure!(!t.contains('.'), crate::codes::coded("42602", format!("{name}: a name is table, schema.table or lake.schema.table")));
    Ok((s, t))
}

/// What a `DROP … IF EXISTS` says of each of `names` that isn't there, in the words of Postgres's notice.
pub(crate) fn skipping(what: &str, names: &[String]) -> String {
    names.iter().map(|n| format!("{what} \"{n}\" does not exist, skipping")).collect::<Vec<_>>().join("; ")
}

/// Sequences and indexes share names with tables and views (as in Postgres's `pg_class`): a table
/// or view can't take a name one of them has.
pub async fn unclaimed(lake: &Lake, name: &str) -> Result<()> {
    for (key, what) in [(crate::seq::key(name), "a sequence"), (crate::index::key(name), "an index")] {
        ensure!(lake.cat.get::<Value>(&key).await?.is_none(), "relation \"{name}\" already exists: {what} has the name");
    }
    Ok(())
}

// ---------------------------------------------------------------- statements

/// A statement that changes what the lake holds, not its rows: the leader carries it out.
#[derive(Serialize, Deserialize, Clone)]
#[serde(remote = "Self", rename_all = "snake_case")]
pub enum Ddl {
    CreateSchema { name: String, if_not_exists: bool, #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")] defaults: std::collections::BTreeMap<String, String> }, // (`defaults`: CREATE SCHEMA … WITH (default_table_format = …), `set.rs`)
    DropSchema { name: String, if_exists: bool, cascade: bool },
    // (made_by: only the table that job made, a failed CREATE TABLE … AS undoing itself; any other table under the name is left)
    DropTable { name: String, if_exists: bool, #[serde(default)] purge: bool, #[serde(default, skip_serializing_if = "Option::is_none")] made_by: Option<String> }, // (PURGE: not kept to be undropped)
    Undrop { name: String },                                                   // UNDROP TABLE (ADR-043)
    UndropKept { kind: String, name: String },                                 // UNDROP VIEW, FUNCTION, TASK, …: a kept definition (`undrop.rs`)
    Clone { name: String, from: String },                                      // CREATE TABLE c CLONE t: t's files, none copied (ADR-043)
    CreateView { name: String, sql: String, replace: bool, #[serde(default)] facts: Option<Vec<crate::constraints::Constraint>>, #[serde(default, skip_serializing_if = "Option::is_none")] text: Option<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] about: Vec<crate::about::Change> }, // (None: as before, or kept through OR REPLACE: `facts.rs`; `text`: its query as written, `authored.rs`; `about`: what its outputs say inline, `about::inline`)
    CreateExternal { name: String, sql: String, replace: bool, if_not_exists: bool }, // DataFusion's CREATE EXTERNAL TABLE: a view of files (`ext::external`)
    CreateMaterialized { name: String, sql: String, options: std::collections::BTreeMap<String, String>, #[serde(default, skip_serializing_if = "Option::is_none")] text: Option<String> }, // (`views::options`; `text`: its query as written, `authored.rs`)
    DropView { name: String, if_exists: bool },
    Entry { words: String, object: String, tree: Value }, // an extension's statement, by its words (`statements.rs`): `object` is what it changes
    Attach { name: String, dir: String, #[serde(default, skip_serializing_if = "std::ops::Not::not")] read_only: bool, #[serde(default, skip_serializing_if = "Option::is_none")] endpoint: Option<String> }, // (READ_ONLY and ENDPOINT: a lake on another server, ADR-058)
    AttachAt { name: String, of: String, at: String, expr: String }, // `ATTACH shop AS name AT (at => expr)`: shop as it was then, read-only (`attach_at.rs`)
    Detach { name: String, if_exists: bool },
    CreateDatabase { name: String, if_not_exists: bool, dir: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] clone: Option<crate::branch::CloneOf> }, // a new lake (beside this one unless `dir`), attached; a branch of another (ADR-047)
    Branch(crate::branch::Make),            // the new lake's leader: make it its base as that is now (ADR-047)
    Pin { lake: String, ms: Option<u64>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] lease: bool, #[serde(default, skip_serializing_if = "Option::is_none")] release: Option<String>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] renewed: bool, #[serde(default, skip_serializing_if = "Option::is_none")] maker: Option<crate::branch::Maker> }, // a base's leader: keep the files a branch reads (lease: renewed by a branch on another server, let go when it isn't: `branch::lapse`; release: the asking server's, stamped where its call comes in, `branch::said_release`; renewed: kept on, nothing listed now, `Pin::listed_ms`; maker: whose branch it is, said as it is made)
    Unpin { lake: String },
    Uses { path: String, uses: Vec<crate::file_uses::Used>, version: String }, // what a workspace file says it uses, after a save of it as `version` (`file_uses.rs`; none: its entry deleted; no version: the file's delete)
    Refresh { database: Option<String>, tables: Vec<String>, #[serde(default, skip_serializing_if = "Option::is_none")] pinned: Option<u64>, #[serde(default, skip_serializing_if = "Option::is_none")] reads: Option<crate::branch::Reads> }, // ALTER DATABASE b REFRESH t, …: b's leader (ADR-047); `pinned`: when its base's leader, which asks it, pinned what it is to read, and `reads`: the tables its pin says the branch's maker reads whole
    SetLocation { database: String, to: String }, // ALTER DATABASE m SET LOCATION 'dir': a lake in memory moved there (memory.rs)
    BackupDatabase { database: Option<String>, to: String, #[serde(default, skip_serializing_if = "Option::is_none")] retention_days: Option<u64> }, // BACKUP DATABASE [b] TO 'url': run on the node the statement reaches, as its owner (ADR-070, `backup.rs`)
    RestoreDatabase { name: String, from: String, #[serde(default, skip_serializing_if = "Option::is_none")] dir: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] at: Option<u64> }, // RESTORE DATABASE b FROM 'url': a new lake, attached
    Backup(crate::backup::Take), // the backup's (or the restored lake's) leader: a run
    Protect { database: String, on: bool, #[serde(default)] by: String }, // ALTER DATABASE b SET (protected = …): b's leader (ADR-058, `protect.rs`)
    Approval { database: String, set: Option<bool>, own: Option<bool>, #[serde(default)] by: String }, // ALTER DATABASE b SET (approval = …) or (self_approval = …): b's leader (E3, `protect::set_approval`); an older leader refuses it by name
    Binding { database: String, #[serde(default, skip_serializing_if = "Option::is_none")] binding: Option<Binding> }, // ALTER DATABASE d SET (binding = …) | RESET (binding): d's default for a rename's readers (`binding_default`)
    SchemaDefaults { name: String, #[serde(default)] set: std::collections::BTreeMap<String, String>, #[serde(default)] reset: Vec<String> }, // ALTER SCHEMA s SET (default_table_format = …) | RESET (…): the schema's default format for a new table (`schema_defaults`)
    DatabaseDefaults { database: String, #[serde(default)] set: std::collections::BTreeMap<String, String>, #[serde(default)] reset: Vec<String> }, // ALTER DATABASE d SET (default_file_format = …) | RESET (…): the database's (`database_defaults`)
    // (the wire op keeps the old word: a node of the last release sends it to the leader)
    #[serde(rename = "deploy")]
    Apply { claim: bool, after: u64, record: Vec<u8> }, // an apply's entry: its claim, its record, a migration done (`applies::keep`, ADR-047 §4)
    DropDatabase { name: String, if_exists: bool, #[serde(default, skip_serializing_if = "std::ops::Not::not")] purge: bool }, // a folder of databases' (`dbserver.rs`): its node stopped, its folder kept to be undropped (`undrop::LAKE_MARK`), or deleted with PURGE (ADR-030)
    AlterColumn { table: String, column: String, change: Change }, // ALTER TABLE … RENAME/DROP/ALTER COLUMN (ADR-022)
    RenameTable { name: String, to: String, #[serde(default, skip_serializing_if = "std::ops::Not::not")] stays: bool, #[serde(default, skip_serializing_if = "Option::is_none")] binding: Option<Binding> }, // ALTER TABLE | VIEW … RENAME TO (ADR-030); `stays`: its readers and grants stay on the name; `binding`: the RENAME's `WITH (binding = …)` (`readers_follow`)
    Swap { name: String, with: String }, // ALTER TABLE … SWAP WITH … (write-audit-publish)
    // CREATE OR REPLACE TABLE: the staged table takes name's place in one commit (`replace::replace`, audit M3); a rewrite's
    // (ALTER TABLE … ADD PRIMARY KEY) says what it read, so a change since refuses it (`replace::Rewrite`)
    ReplaceTable {
        name: String,
        staged: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rewrite: Option<crate::replace::Rewrite>,
    },
    GiveOut { name: String, format: String }, // ALTER TABLE name SET USING format: its versions kept by that format from now on (I12a, `give_out`)
    CreateRoutine { name: String, routine: crate::expander::Routine, replace: bool }, // CREATE MACRO, CREATE PROCEDURE (ADR-023)
    DropRoutine {
        name: String,
        if_exists: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        takes: Option<Vec<String>>, // (its arguments' types, where the statement gives them)
    },
    CreateSecret { name: String, params: std::collections::BTreeMap<String, String>, replace: bool, if_not_exists: bool }, // (ADR-026: `ext.rs`)
    AttachOutside {
        name: String,
        url: String,
        kind: String,
        options: std::collections::BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        connection: Option<String>, // (`ATTACH shop`: a connection's tables, its url, type and options read from it)
    }, // another engine's tables (`ext.rs`)
    DropSecret { name: String, if_exists: bool, #[serde(default, skip_serializing_if = "std::ops::Not::not")] purge: bool }, // (PURGE: not kept, and the copies earlier drops kept go too)
    FetchExtension { name: String, from: String, version: Option<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] network: Vec<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] secrets: Vec<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] files: Vec<String> }, // INSTALL name FROM 'file or URL' [WITH (network = '…', secrets = '…', files = '…')]: the node that got it reads the file, then sends the record (`extension.rs`)
    InstallExtension { name: String, record: crate::extension::Installed }, // the record of an extension, kept by the leader (ADR-075 §6: `extension.rs`)
    UninstallExtension { name: String, if_exists: bool, #[serde(default, skip_serializing_if = "std::ops::Not::not")] cascade: bool }, // UNINSTALL name [CASCADE]: the leader drops its record, and its dependents' with CASCADE (`extension.rs`)
    CreateTask { name: String, task: crate::runs::Task, replace: bool }, // CREATE TASK … SCHEDULE … AS … (ADR-027: `runs.rs`)
    DropTask { name: String, if_exists: bool },
    ExecuteTask { name: String, params: std::collections::HashMap<String, Value> }, // EXECUTE TASK name (…): a tick claimed now (ADR-045)
    AlterTask { name: String, suspended: bool },                  // ALTER TASK name SUSPEND | RESUME
    RefreshView { name: String }, // REFRESH MATERIALIZED VIEW name: a view that runs its query again runs now, and this waits for it (M17)
    RunLog, // the run log's table (`pondra.runs`), made when a node first has a line for it, or given the columns a newer build adds
    AuditLog, // the audit log's (`pondra.audit`), the same way (`audit.rs`)
    HistoryLog, // the query history's (`pondra.history`, `history.rs`)
    MonitorsLog, // the monitors' sweep's (`pondra$monitors`, `monitors.rs`)
    Fed { table: String, columns: std::collections::BTreeMap<String, crate::column_lineage::Sources> }, // what a write's columns come from (`column_lineage.rs`)
    UsersEach(Vec<crate::users::Change>), // one statement's several, `GRANT SELECT ON a, b TO r`, `DROP ROLE a, b`
    Users(crate::users::Change), // CREATE USER and ROLE, GRANT, REVOKE, CREATE TOKEN (ADR-035: `users.rs`)
    Shares(crate::shares::Change), // CREATE SHARE and RECIPIENT, GRANT SELECT ON SHARE (ADR-046: `shares.rs`)
    Unless { name: String, kind: String, then: Box<Ddl> }, // CREATE … IF NOT EXISTS: nothing if a `kind` ("relation", "routine", "task") of that name is there
    Replacing { name: String, then: Box<Ddl> },              // CREATE OR REPLACE MATERIALIZED VIEW: the old one dropped first (refused while another follows it)
    Remade { views: Vec<Ddl> }, // `pondra apply`: views changed and those that follow them, made again together, all of them or none (`remake`)
    Staged { name: String, job: String, step: Step }, // CREATE OR REPLACE MATERIALIZED VIEW in steps: the new one made under `sys::next(name, job)`, then swapped in (`write::ddl_listed`)
    DetachView { name: String },                             // ALTER MATERIALIZED VIEW v DETACH: its rows stop following, and stay a table
    SuspendView { // ALTER MATERIALIZED VIEW v SUSPEND | RESUME [FROM …]: one that runs its query again holds still (M17), or a topic's
        name: String,
        suspended: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<crate::views::ReadFrom>, // (a topic's view: where it reads on from)
    },
    KeepView { name: String, set: Vec<(String, String)>, reset: Vec<String> }, // ALTER MATERIALIZED VIEW v SET (lateness = '…') | RESET (idle): how it's kept (M5)
    About(crate::about::Change), // ALTER TABLE | [MATERIALIZED] VIEW | SCHEMA x [ALTER [COLUMN] c] SET (label = …) | RESET (…): what it means (`about.rs`)
    Question(crate::questions::Change), // ALTER SCHEMA | VIEW x ADD QUESTION … | DROP QUESTION …: its verified questions (`questions.rs`)
    ViewFacts { view: String, #[serde(default)] if_exists: bool, change: crate::constraints::Change }, // ALTER [MATERIALIZED] VIEW [IF EXISTS] v ADD | DROP CONSTRAINT: a view's key facts (ADR-065 §2, `facts.rs`)
    PlaceViewColumn { view: String, column: String, place: Place, #[serde(default)] materialized: bool }, // ALTER [MATERIALIZED] VIEW v ALTER COLUMN c FIRST | AFTER b
    Object(crate::objects::Op),                              // the registry's: COMMENT ON, CREATE OR ALTER TABLE (`objects.rs`)
    Sequence(crate::seq::Change),                            // CREATE, ALTER, DROP SEQUENCE (`seq.rs`)
    Index(crate::index::Change),                             // CREATE, ALTER, DROP INDEX (`index.rs`)
    Type(crate::types::Change),                              // CREATE TYPE … AS ENUM, ALTER TYPE, DROP TYPE (`types.rs`)
    Constraint { table: String, change: crate::constraints::Change }, // ALTER TABLE … ADD | DROP CONSTRAINT (`constraints.rs`)
}
pondra_base::kind_inside!(Ddl, "op");

impl Ddl {
    /// The tables it makes, changes or drops, by the names it gives them (`write::Stmt::wrote`): none for what isn't a table's, a
    /// view's definition, a routine, a grant or a comment.
    pub(crate) fn tables(&self) -> Vec<String> {
        match self {
            Ddl::DropTable { name, .. } | Ddl::Undrop { name } | Ddl::Clone { name, .. } | Ddl::GiveOut { name, .. } | Ddl::Object(crate::objects::Op::OrAlterTable { name, .. }) => vec![name.clone()],
            Ddl::AlterColumn { table, .. } | Ddl::Constraint { table, .. } | Ddl::Index(crate::index::Change::Create { table, .. }) => vec![table.clone()],
            Ddl::RenameTable { name, to, .. } => vec![name.clone(), crate::protect::beside(name, to)],
            Ddl::Swap { name, with } => vec![name.clone(), with.clone()],
            Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => then.tables(),
            _ => vec![],
        }
    }
}

/// One step of a staged replace (`Ddl::Staged`, audit 12-10 M1): `Make` holds the statement's `Ddl::Replacing` as sent; `Swap` takes
/// the staged view's place in one commit; `Drop` lets the staged view go. `Unmake` lets go of the view of this id that a plain CREATE made and
/// its fill refused (`unmade`), and of the mark that CREATE left, so the same statement sent again makes it or is refused again.
#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Make(Box<Ddl>),
    Swap,
    Drop,
    Unmake { id: String, #[serde(default, skip_serializing_if = "Option::is_none")] mark: Option<String> },
}

/// What `ALTER TABLE` does to a column: rename it, drop it, or widen its type (a SQL type).
#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Rename(String),
    Drop { if_exists: bool },
    Type(String),
    Default(Option<String>), // SET DEFAULT expr (Some), DROP DEFAULT (None): `defaults::alter`
    NotNull(bool),           // SET NOT NULL (true), DROP NOT NULL (false): `defaults::alter`
    Place(Place),            // FIRST, AFTER b: where SQL lists it (`TableMeta::set_order`)
    Identity { always: bool, declared: Vec<crate::seq::Opt>, sequence: Option<String> }, // ADD GENERATED … AS IDENTITY (SEQUENCE NAME …): `defaults::alter`
    Fill(Box<Filled>),       // ADD COLUMN with a value for the rows there, of a table that has none: `defaults::alter`
}

/// `ADD COLUMN c type` that owes the rows there a value (ADR-090): NOT NULL, a DEFAULT, or both. A file has no value for a
/// column that came after it, and reads as NULL in it. So a table with no rows takes the column in its entry alone
/// (`defaults::fill`, `txn::Alter::Fill`), and one with rows is made again with it, each row given its value
/// (`replace::add_filled`), or has its rows changed by the transaction that adds it (`txn::filled_kept`).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields)] // (`txn::Commit::sent`)
pub struct Filled {
    pub column: String,
    pub sql_type: String,
    #[serde(default)]
    pub not_null: bool,
    #[serde(default)]
    pub default: Option<String>, // (none where it is NULL)
    #[serde(default)]
    pub place: Option<Place>,
    /// What the table's entry says of it (`TableMeta::filled`), so a write shaped before the column came is sent again: given
    /// where the ALTER is carried out, once, so a transaction's own rows are held to the id its COMMIT writes.
    #[serde(default)]
    pub id: String,
    /// The commit as of which the transaction that keeps the ALTER gave the rows there the value itself (`txn::filled_kept`): its
    /// COMMIT is refused where one came since (`defaults::unwritten`). None: there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<u64>,
}

/// `ALTER COLUMN c TYPE type [USING expr]` whose rows are written again (`replace::retyped`), or that `write::on_node_listed`'s
/// pass leaves to the entry alone when `reads_as` says so. `using` is the expression as Pondra's SQL prints it, if one is given.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields)] // (`txn::Commit::sent`)
pub struct Retyped {
    pub column: String,
    pub sql_type: String,
    #[serde(default)]
    pub using: Option<String>,
}

/// Where a column goes among a table's columns as SQL lists them: `ALTER COLUMN c FIRST | AFTER b`, `ADD COLUMN … FIRST |
/// AFTER b` (Databricks' and MySQL's words).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    First,
    After(String),
}

impl Place {
    /// `order` (SQL names, SQL's order) with `column` put here; `column` may be new to it. Err: the column it goes after
    /// isn't one of them, or is `column` itself.
    pub fn put(&self, order: &[String], column: &str) -> Result<Vec<String>, String> {
        let mut new: Vec<String> = order.iter().filter(|c| *c != column).cloned().collect();
        let at = match self {
            Place::First => 0,
            Place::After(b) if b == column => return Err(format!("{column} can't go after itself")),
            Place::After(b) => new.iter().position(|c| c == b).ok_or_else(|| b.clone())? + 1,
        };
        new.insert(at, column.to_string());
        Ok(new)
    }

    /// As SQL says it.
    pub fn sql(&self) -> String {
        match self {
            Place::First => "FIRST".into(),
            Place::After(b) => format!("AFTER {}", crate::objects::ident(b)),
        }
    }
}

/// What a statement makes, drops or undrops when its name is another lake's (`l.s.t`, as `USE l`
/// places a name), and that name. It isn't carried to that lake: its name was refused with other
/// words ("no table l.public.t", a name check), and `DROP … IF EXISTS` did nothing, saying it was
/// done. Renames, swaps, ALTERs and indexes already refuse such a name, naming the lake.
fn in_another<'a>(lake: &Lake, d: &'a Ddl) -> Option<(&'static str, &'a str)> {
    let (what, name) = match d {
        Ddl::DropTable { name, .. } => ("DROP TABLE", name),
        Ddl::Undrop { name } => ("UNDROP TABLE", name),
        Ddl::UndropKept { name, .. } => ("UNDROP", name),
        Ddl::Clone { name, .. } => ("CREATE TABLE … CLONE", name),
        Ddl::CreateView { name, .. } => ("CREATE VIEW", name),
        Ddl::CreateExternal { name, .. } => ("CREATE EXTERNAL TABLE", name),
        Ddl::CreateMaterialized { name, .. } => ("CREATE MATERIALIZED VIEW", name),
        Ddl::DropView { name, .. } => ("DROP VIEW", name),
        Ddl::DetachView { name } => ("ALTER MATERIALIZED VIEW … DETACH", name),
        Ddl::SuspendView { name, suspended, .. } => (if *suspended { "ALTER MATERIALIZED VIEW … SUSPEND" } else { "ALTER MATERIALIZED VIEW … RESUME" }, name),
        Ddl::KeepView { name, .. } => ("ALTER MATERIALIZED VIEW … SET", name),
        Ddl::CreateRoutine { name, routine, .. } => (if routine.kind == crate::expander::Kind::Procedure { "CREATE PROCEDURE" } else { "CREATE FUNCTION" }, name),
        Ddl::DropRoutine { name, .. } => ("DROP FUNCTION", name), // (or a procedure: the text says which, the name is the same)
        Ddl::Sequence(crate::seq::Change::Create { name, .. }) => ("CREATE SEQUENCE", name),
        Ddl::Staged { step: Step::Make(then), .. } => return in_another(lake, then),
        Ddl::Staged { name, .. } => ("CREATE OR REPLACE MATERIALIZED VIEW", name),
        Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => return in_another(lake, then),
        _ => return None,
    };
    match name.split('.').collect::<Vec<_>>()[..] {
        [l, _, _] if l != lake_name(lake) => Some((what, name.as_str())),
        _ => None,
    }
}

/// Leader: carry one out (under the lake's lock). Comments follow what it renames, and go with
/// what it drops (`objects::follow`). `by`: its asker, whom a new definition's query is planned for (a view's, a
/// materialized view's, a task's); what the lake keeps already (the views a column's move reads) plans as the node's own.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16; and
/// what calls it back, `objects::Alter`, needs a future the compiler can see is `Send`, which a recursive one isn't.)
pub fn apply<'a>(lake: &'a Lake, d: Ddl, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(apply_body(lake, d, by))
}

/// `apply`'s body, as its box polls it.
async fn apply_body(lake: &Lake, d: Ddl, by: &crate::auth::Principal) -> Result<Value> {
    let moves = crate::objects::moves(&d);
    let out = carry_out(lake, d, by).await?;
    if moves {
        crate::objects::follow(lake, &out).await?;
        crate::index::follow(lake, &out).await?;
    }
    Ok(out)
}

/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn carry_out<'a>(lake: &'a Lake, d: Ddl, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(carry_out_body(lake, d, by))
}

/// `carry_out`'s body, as its box polls it.
async fn carry_out_body(lake: &Lake, d: Ddl, by: &crate::auth::Principal) -> Result<Value> {
    if let Some((what, name)) = in_another(lake, &d) {
        let db = name.split('.').next().unwrap_or_default();
        return Err(crate::codes::coded("0A000", format!("{what} {name}: {db} is an attached lake, whose tables, views and routines are made, dropped and changed from a node of that lake (from here, its rows are written and its tables made with CREATE TABLE)")));
    }
    // (this lake's own three-part names, as dbt writes them: `"lake"."schema"."t"` is `schema.t`)
    let here = |n: String| match n.split('.').collect::<Vec<_>>()[..] {
        [l, s, t] if l == lake_name(lake) => join(s, t),
        [s, t] => join(s, t), // (`public.t` is `t`, invariant 49: `DROP TABLE public.t` found no table)
        _ => n,
    };
    let d = match d {
        Ddl::DropTable { name, if_exists, purge, made_by } => Ddl::DropTable { name: here(name), if_exists, purge, made_by },
        Ddl::Undrop { name } => Ddl::Undrop { name: here(name) },
        Ddl::UndropKept { kind, name } => Ddl::UndropKept { name: here(name), kind },
        Ddl::Clone { name, from } => Ddl::Clone { name: here(name), from: here(from) },
        Ddl::CreateView { name, sql, replace, facts, text, about } => Ddl::CreateView { name: here(name), sql, replace, facts, text, about },
        Ddl::CreateExternal { name, sql, replace, if_not_exists } => Ddl::CreateExternal { name: here(name), sql, replace, if_not_exists },
        Ddl::CreateMaterialized { name, sql, options, text } => Ddl::CreateMaterialized { name: here(name), sql, options, text },
        Ddl::DropView { name, if_exists } => Ddl::DropView { name: here(name), if_exists },
        Ddl::RenameTable { name, to, stays, binding } => Ddl::RenameTable { name: here(name), to, stays, binding },
        Ddl::Swap { name, with } => Ddl::Swap { name: here(name), with: here(with) },
        Ddl::ReplaceTable { name, staged, rewrite } => Ddl::ReplaceTable { name: here(name), staged: here(staged), rewrite },
        Ddl::GiveOut { name, format } => Ddl::GiveOut { name: here(name), format },
        Ddl::CreateRoutine { name, routine, replace } => Ddl::CreateRoutine { name: here(name), routine, replace },
        Ddl::DropRoutine { name, if_exists, takes } => Ddl::DropRoutine { name: here(name), if_exists, takes },
        Ddl::Unless { name, kind, then } => Ddl::Unless { name: here(name), kind, then },
        Ddl::Replacing { name, then } => Ddl::Replacing { name: here(name), then },
        Ddl::Staged { name, job, step } => Ddl::Staged {
            name: here(name),
            job,
            step: match step {
                Step::Make(d) => Step::Make(Box::new(match *d {
                    Ddl::Replacing { name: asked, then } => Ddl::Replacing { name: here(asked), then }, // (the statement's name, as the staged step's check reads it)
                    d => d,
                })),
                step => step,
            },
        },
        Ddl::DetachView { name } => Ddl::DetachView { name: here(name) },
        Ddl::SuspendView { name, suspended, from } => Ddl::SuspendView { name: here(name), suspended, from },
        Ddl::KeepView { name, set, reset } => Ddl::KeepView { name: here(name), set, reset },
        Ddl::ViewFacts { view, if_exists, change } => Ddl::ViewFacts { view: here(view), if_exists, change },
        Ddl::PlaceViewColumn { view, column, place, materialized } => Ddl::PlaceViewColumn { view: here(view), column, place, materialized },
        d => d,
    };
    match d {
        Ddl::Unless { name, kind, then } => {
            let name = new_name(lake, &name).await?;
            let there = match kind.as_str() {
                "routine" => lake.cat.get::<Value>(&crate::routines::key(&name)).await?.is_some(),
                "task" => lake.cat.get::<Value>(&crate::runs::task_key(&name)).await?.is_some(),
                _ => lake.cat.get::<StoredView>(&query_key(&name)).await?.is_some() || lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some(), // (a view, a materialized view or a table)
            };
            if there {
                return Ok(j!({"name": name, "exists": true}));
            }
            apply(lake, *then, by).await
        }
        Ddl::Replacing { name, mut then } => {
            let here = new_name(lake, &name).await?;
            // (what a materialized view's outputs say inline is set over what it meant, once that is carried over: V5)
            let said = said_inline(&mut then)?;
            if let Some(kept) = reorder_only(lake, &here, &then, &said).await? {
                return Ok(kept); // (only its columns' order changes: its rows stay)
            }
            if let Some(before) = lake.cat.get::<StoredView>(&query_key(&here)).await?.filter(|v| !v.external) {
                return view_to_materialized(lake, &here, before, then, said, by).await;
            }
            let mut before = None; // (what the replace takes away, put back if anything after its drop fails: 12-09 audit H1)
            let shared = shared_of(lake, &here).await?;
            if is_materialized(lake, &here).await? {
                replace_checks(lake, &here, &then, &said, by).await?;
                before = Before::of(lake, &here).await?;
                drop_view(lake, &here, true, Removal::Replaced).await?; // (refused, saying so, while another view follows it; replaced, not kept)
            }
            let made = made_over(lake, &here, *then, before.as_ref().and_then(Before::meant), said, by).await;
            let made = match (made, before) {
                (Err(e), Some(b)) => Err(b.back(lake, &here, by, e).await), // (the new one goes, the old one is back)
                (made, _) => made,
            };
            let shared = crate::shares::given_back(lake, &shared).await; // (the drop took it out of them)
            made.and_then(|made| shared.map(|()| made))
        }
        Ddl::Remade { .. } => bail!("views made again together take the lake's lock themselves"), // (`write::ddl_here`: `remake`)
        Ddl::Staged { name, job, step } => staged(lake, &name, &job, step, by).await,
        Ddl::DetachView { name } => detach_view(lake, &new_name(lake, &name).await?).await,
        Ddl::SuspendView { name, suspended, from } => suspend_view(lake, &new_name(lake, &name).await?, suspended, from).await,
        Ddl::KeepView { name, set, reset } => crate::views::keep(lake, &new_name(lake, &name).await?, &set, &reset).await,
        Ddl::About(c) => crate::about::apply(lake, c).await,
        Ddl::Question(c) => crate::questions::apply(lake, c).await,
        Ddl::PlaceViewColumn { view, column, place, materialized } => {
            let name = local(lake, &view).ok_or_else(|| crate::codes::coded("0A000", format!("{view} is an attached lake's: ALTER it from a node of that lake")))?;
            match materialized {
                false => place_view_column(lake, &name, &column, &place).await,
                true => place_materialized_column(lake, &name, &column, &place).await,
            }
        }
        Ddl::Object(op) => crate::objects::apply(lake, op, &by.scope, &|d| apply(lake, d, by)).await,
        Ddl::Entry { words, tree, .. } => crate::statements::carry_out(lake, &words, tree, &by.user()).await,
        Ddl::Sequence(c) => crate::seq::apply(lake, c).await,
        Ddl::Index(c) => crate::index::apply(lake, c).await,
        Ddl::Type(c) => crate::types::apply(lake, c, &by.user()).await,
        Ddl::Constraint { table, change } => {
            let (other, table) = resolve(lake, &table).await?;
            ensure!(other.is_none(), crate::codes::coded("0A000", format!("{table} is an attached lake's: change its constraints from a node of that lake")));
            crate::facts::not_a_view(lake, &table).await?; // (a view's name here: ALTER VIEW says how, 42809)
            crate::constraints::apply(lake, &table, change).await
        }
        Ddl::ViewFacts { view, if_exists, change } => {
            let (other, view) = resolve(lake, &view).await?;
            ensure!(other.is_none(), crate::codes::coded("0A000", format!("{view} is an attached lake's: change its facts from a node of that lake")));
            crate::facts::apply(lake, &view, if_exists, change, &by.scope).await
        }
        Ddl::CreateSchema { name, if_not_exists, defaults } => {
            check(&name)?;
            let there = has_schema(lake, &name).await?;
            if !(there && name.eq_ignore_ascii_case(EXTENSIONS_SCHEMA)) {
                not_system(&name, "name the schema another way")?; // (one made before the name was kept answers as it did)
            }
            if there {
                ensure!(if_not_exists, "schema {name} already exists");
                return Ok(j!({"schema": name, "unchanged": true}));
            }
            own_default(lake, &defaults).await?;
            lake.cat.commit(vec![(schema_key(&name), json(&Schema { created_ms: crate::log::now_ms(), defaults, ..Default::default() }))], &[]).await?;
            Ok(j!({"schema": name}))
        }
        Ddl::DropSchema { name, if_exists, cascade } => {
            ensure!(name != PUBLIC, crate::codes::coded("0A000", "the public schema stays: drop what is in it"));
            if !has_schema(lake, &name).await? {
                ensure!(if_exists, "no schema {name}");
                return Ok(j!({"schema": name, "dropped": false}));
            }
            let (views, routines, tables) = schema_objects(lake, &name).await?;
            if !cascade && !(views.is_empty() && tables.is_empty() && routines.is_empty()) {
                // (dependent_objects_still_exist, as Postgres answers it: Iceberg REST's NamespaceNotEmptyException reads the code)
                return Err(crate::codes::coded("2BP01", format!("schema {name} isn't empty ({}): drop them first, or DROP SCHEMA {name} CASCADE", [&views[..], &tables[..], &routines[..]].concat().join(", "))));
            }
            if cascade {
                // (before the first drop: a reader outside the schema that DROP SCHEMA won't drop refuses it, and nothing goes)
                let outside = read_from_outside(lake, &name).await?;
                ensure!(outside.is_empty(), still_used(&format!("schema {name}"), "read", &outside, None));
            }
            let by = &by.user();
            // (each kept in its own record, and named in the schema's, so UNDROP SCHEMA brings them back with it)
            let (mut with, mut lost, mut keep_ms) = (vec![], vec![], KEEP_MS);
            for r in &routines {
                let kind = lake.cat.get::<crate::expander::Routine>(&crate::routines::key(r)).await?.map(|r| r.kind_name());
                crate::routines::drop(lake, r, None, true, Removal::Schema(by)).await?;
                with.extend(kind.map(|k| (k.to_string(), r.clone())));
            }
            for v in &views {
                if crate::sys::staged_view(v) { // (a staged view is not kept: UNDROP would make it under a name `new_name` refuses)
                    drop_view(lake, v, true, Removal::Replaced).await?;
                    continue;
                }
                match drop_view(lake, v, true, Removal::Schema(by)).await? {
                    (_, Some(kind)) => with.push((kind.to_string(), v.clone())),
                    (out, None) if out["dropped"] == true => lost.push(j!({"kind": "view", "name": v, "why": "a topic's view isn't kept (its offsets would start over): make it again from its topic"})),
                    _ => {}
                }
            }
            // (a window view's `_final` went with its view: its entry is gone, so its drop_table below finds none (if_exists), as an
            // EMIT FINAL view's groups table already does. A user's `{v}_final` is the schema's own table)
            for t in tables.iter().filter(|t| !views.iter().any(|v| *t == v)) {
                let meta = lake.cat.get::<TableMeta>(&table_key(t)).await?;
                drop_table(lake, t, true, false, None, &tables, by).await?;
                if let Some(m) = meta.filter(|m| keeps(t, m, false)) {
                    keep_ms = keep_ms.max(m.retention_secs.map_or(KEEP_MS, |s| s * 1000));
                    with.push(("table".to_string(), t.clone()));
                }
            }
            let mut kept = crate::undrop::kept_as_long(lake, &with, keep_ms).await?; // (its views and routines as long as it)
            kept.extend(crate::undrop::aside_with(lake, "schema", &name, &[schema_key(&name)], with, lost.clone(), keep_ms, by).await?);
            lake.cat.commit(kept, &[schema_key(&name)]).await?;
            let mut out = j!({"schema": name, "dropped": true});
            if !lost.is_empty() {
                out["not_kept"] = j!(lost); // (what UNDROP SCHEMA won't bring back, named by both)
            }
            Ok(out)
        }
        Ddl::DropTable { name, if_exists, purge, made_by } => drop_table(lake, &name, if_exists, purge, made_by.as_deref(), &[], &by.user()).await,
        Ddl::Undrop { name } => undrop(lake, &new_name(lake, &name).await?, by).await,
        Ddl::UndropKept { kind, name } if kind == "database" => undrop_database(lake, &crate::text::database(&name), by).await,
        Ddl::UndropKept { kind, name } => crate::undrop::undrop(lake, &kind, &crate::undrop::named(lake, &kind, &name).await?, by).await,
        Ddl::Clone { name, from } => clone(lake, &new_name(lake, &name).await?, &from).await,
        Ddl::CreateView { name, sql, replace, facts, text, about } => create_view(lake, &name, sql, replace, false, facts, text, about, &by.scope).await,
        Ddl::CreateExternal { name, sql, replace, if_not_exists } => {
            let name = new_name(lake, &name).await?;
            let taken = lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some() || lake.cat.get::<StoredView>(&query_key(&name)).await?.is_some()
                || lake.cat.get::<Value>(&crate::views::view_key(&name)).await?.is_some();
            if taken && if_not_exists {
                return Ok(j!({"table": name, "unchanged": true}));
            }
            ensure!(replace || !taken, "{name} already exists (CREATE OR REPLACE EXTERNAL TABLE, or IF NOT EXISTS)");
            create_view(lake, &name, sql, replace, true, None, None, vec![], &by.scope).await
        }
        Ddl::CreateMaterialized { name, sql, options, text } => {
            let name = new_name(lake, &name).await?;
            materialized(lake, &name, sql, options, text, by).await
        }
        Ddl::DropView { name, if_exists } => Ok(drop_view(lake, &name, if_exists, Removal::User(&by.user())).await?.0),
        Ddl::Attach { name, dir, read_only, endpoint } => {
            let had = lake.cat.get::<Attachment>(&attachment_key(&name)).await?.filter(|a| !a.waiting); // (a waiting copy is replaced: ATTACH binds it)
            if !(had.is_some() && name.eq_ignore_ascii_case(EXTENSIONS_SCHEMA)) {
                attachable(lake, &name, false).await?; // (one attached before the name was kept answers as it did)
            }
            openable(&lake.url, &dir)?; // (what `sync` would never open is refused here, at once)
            ensure!(endpoint.is_none() || read_only, "ENDPOINT goes with READ_ONLY: a database on another server is read with its bucket's read-only key and asked through its leader's URL");
            ensure!(endpoint.as_deref().is_none_or(|e| e.starts_with("http://") || e.starts_with("https://")), crate::codes::coded("22023", "ENDPOINT is its server's URL: https://…"));
            if let Some(a) = had {
                ensure!(a.at.is_none(), crate::codes::coded("42710", format!("{name} is attached already, as a database at a moment (ATTACH … AT)")));
                ensure!(a.dir == full(&dir)? && a.read_only == read_only && a.endpoint == endpoint, crate::codes::coded("42710", format!("{name} is attached already, to {}{}", a.dir, if a.read_only { " (READ_ONLY)" } else { "" })));
                return Ok(j!({"attached": name, "dir": a.dir, "unchanged": true}));
            }
            ensure!(!lake.attached.read().unwrap().iter().any(|(n, _)| *n == name), crate::codes::coded("42710", format!("{name} is attached already (--attach, or found beside this lake by the shell)")));
            ensure!(full(&dir)? != lake.url, crate::codes::coded("22023", format!("{dir} is this lake")));
            let (dir, created) = match read_only {
                true => {
                    let dir = full(&dir)?;
                    crate::ext::reach(lake, &dir, true, endpoint.as_deref(), &by.scope).await?; // (its key and its server, before it is opened)
                    dropped_here(&dir, &name, Some(&lake.node.reaches)).await?; // (read with that key: this node's own may not reach its bucket)
                    if !has_catalog(&dir, Some(&lake.node.reaches)).await? {
                        return Err(crate::codes::coded("58P01", format!("{dir} holds no lake: a READ_ONLY attachment reads one that is there")));
                    }
                    (dir, false)
                }
                false => {
                    dropped_here(&full(&dir)?, &name, Some(&lake.node.reaches)).await?;
                    lake_dir(&dir, &lake.node).await?
                }
            };
            lake.cat.commit(vec![(attachment_key(&name), json(&Attachment { object_id: Default::default(), dir: dir.clone(), read_only, endpoint, at: None, agent: None, waiting: false }))], &[]).await?;
            Ok(match (created, read_only) {
                (true, _) => j!({"attached": name, "dir": dir, "created": true}),
                (false, true) => j!({"attached": name, "dir": dir, "read_only": true}),
                (false, false) => j!({"attached": name, "dir": dir}),
            })
        }
        Ddl::AttachAt { name, of, at, expr } => crate::attach_at::attach(lake, &name, &of, &at, &expr, &by.scope).await,
        Ddl::CreateDatabase { name, if_not_exists, dir, clone: Some(of) } => crate::branch::create(lake, &name, if_not_exists, dir, of, by).await,
        Ddl::Branch(m) => crate::branch::make(lake, m, &by.scope).await,
        Ddl::Pin { lake: branch, ms, lease, release, renewed, maker } => crate::branch::pin(lake, &branch, ms, lease, release, renewed, Some(by), maker).await,
        Ddl::Unpin { lake: branch } => crate::branch::unpin(lake, &branch).await,
        Ddl::Uses { path, uses, version } => crate::file_uses::carry_out(lake, &path, uses, version).await,
        Ddl::Refresh { .. } => bail!("ALTER DATABASE … REFRESH is done by its database's leader (write::handle)"),
        Ddl::SetLocation { .. } => bail!("ALTER DATABASE … SET LOCATION is done by its database's leader (memory::set_location)"),
        Ddl::BackupDatabase { .. } | Ddl::RestoreDatabase { .. } => bail!("BACKUP and RESTORE DATABASE are run on the node the statement reaches (backup::statement), not recorded as DDL"),
        Ddl::Backup(t) => crate::backup::take(lake, t).await,
        Ddl::Protect { database, on, by } => crate::protect::set(lake, &database, on, &by).await,
        Ddl::Approval { database, set, own, by } => crate::protect::set_approval(lake, &database, set, own, &by).await,
        Ddl::Binding { database, binding } => binding_default(lake, &database, binding).await,
        Ddl::SchemaDefaults { name, set, reset } => schema_defaults(lake, &name, set, reset).await,
        Ddl::DatabaseDefaults { database, set, reset } => database_defaults(lake, &database, set, reset).await,
        Ddl::Apply { claim, after, record } => crate::applies::keep(lake, claim, after, &record, &crate::applies::by_name(by)).await,
        Ddl::CreateDatabase { name, if_not_exists, dir, clone: None } => {
            database_name(&name)?;
            let dir = dir.unwrap_or_else(|| beside(&lake.url, &name));
            let gone = let_go(&full(&dir)?, &name, Some(&lake.node.reaches)).await?; // (a dropped one there, kept to be undropped: a new one takes its place)
            if has_catalog(&full(&dir)?, Some(&lake.node.reaches)).await? {
                ensure!(if_not_exists, crate::codes::coded("42P04", format!("a lake is at {dir} already: ATTACH '{dir}' AS {name} (or CREATE DATABASE IF NOT EXISTS {name})")));
            }
            let mut out = apply(lake, Ddl::Attach { name, dir, read_only: false, endpoint: None }, by).await?;
            if let Some(n) = gone {
                out["notice"] = n.into();
            }
            Ok(out)
        }
        Ddl::DropDatabase { name, if_exists, purge } => {
            ensure!(name != lake_name(lake), crate::codes::coded("55006", format!("this is database {name}: drop it from another one")));
            // (a branch's pins in its bases go with it; a base goes only after its branches: ADR-047)
            let target = lake.attached.read().unwrap().iter().find(|(n, _)| *n == name).map(|(_, l)| l.clone());
            let (mut bases, mut branches) = (None, vec![]);
            if let Some(t) = &target {
                // (as the lake is now, not as this node last saw it: a branch made or dropped just now counts)
                let now = Lake::open(&t.url, false, false, lake.node.clone()).await?;
                bases = now.cat.get::<crate::branch::Bases>(crate::branch::BASES).await?;
                branches = now.cat.scan::<crate::branch::Pin>("pn/", "pn0").await?.into_iter().map(|(_, p)| p.lake).collect();
            }
            if !branches.is_empty() {
                // (a branch dropped and kept to be undropped reads its base's files until its time is up)
                let mut named = vec![];
                for b in &branches {
                    named.push(match crate::undrop::lake_kept(b, Some(&lake.node.reaches)).await? {
                        Some(k) => format!("{b}, dropped and kept until {}", crate::undrop::when(k.until())),
                        None => b.clone(),
                    });
                }
                bail!(crate::codes::coded("2BP01", format!("{name} has branches ({}): drop them first; a dropped one reads {name}'s files until its time is up", named.join("; "))));
            }
            if target.is_none() && if_exists && !lake.node.settings.is_set("PONDRA_SERVER_URL") {
                return Ok(j!({"database": name, "dropped": false, "notice": format!("database \"{name}\" does not exist, skipping")}));
            }
            // (kept to be undropped, its folder as it was, under a mark: `undrop::LAKE_MARK`. A branch's pins in its
            // bases stay as long, so their files do: its base's sweep lets them go once its folder is gone)
            let by = by.user();
            let dropped = match (lake.node.settings.get("PONDRA_SERVER_URL").map(str::to_string), &bases, &target) {
                (Some(server), ..) => {
                    // (the server names a database by its folder: a branch's is `{here}_{name}`, not `name`)
                    let folder = target.as_ref().map_or(name.clone(), |t| lake_name(t));
                    let query = format!("if_exists={if_exists}&purge={purge}&by={}", url::form_urlencoded::byte_serialize(by.as_bytes()).collect::<String>());
                    let answer = databases_call(&lake.node, &server, true, format!("/databases/{folder}?{query}")).await?;
                    // (asked by its folder, a database the server doesn't have is one it didn't drop: nothing below is touched then)
                    ensure!(target.is_none() || answer["dropped"].as_bool() == Some(true), "{name} is attached here, but the server didn't drop its folder {folder}: nothing changed");
                    answer
                }
                (None, Some(_), Some(t)) if purge => {
                    delete_lake(&t.url, Some(&lake.node.reaches)).await?; // (its own objects alone: its bases' files are theirs)
                    j!({"database": name, "dropped": true})
                }
                (None, Some(_), Some(t)) => {
                    let kept = crate::undrop::keep_lake(&t.url, &by, Some(&lake.node.reaches)).await?;
                    j!({"database": name, "dropped": true, "kept_until": kept.until()})
                }
                _ => bail!(crate::codes::coded("42809", format!("DROP DATABASE drops a branch (CREATE DATABASE … CLONE) or one of the databases `pondra serve <folder>` serves, folder and all; on a node serving one lake, DETACH {name} (its folder stays)"))),
            };
            // (its attachment kept with it: UNDROP DATABASE puts it back)
            let attachment = [attachment_key(&name)];
            if lake.cat.get::<Attachment>(&attachment[0]).await?.is_some() {
                let kept = match dropped["kept_until"].is_u64() {
                    true => crate::undrop::aside(lake, "database", &name, &attachment, &by).await?,
                    false => vec![],
                };
                lake.cat.commit(kept, &attachment).await?;
            }
            lake.attached.write().unwrap().retain(|(n, _)| *n != name); // (its tables are gone from here too)
            if let (Some(b), None) = (bases, dropped["kept_until"].as_u64()) {
                crate::branch::release(lake, &b).await; // (deleted: with PURGE, or by a server of an older release)
            }
            Ok(dropped)
        }
        Ddl::AlterColumn { table, column, change } => alter_column(lake, &table, &column, change).await,
        Ddl::RenameTable { name, to, stays, binding } => rename(lake, &name, &to, stays, binding).await,
        Ddl::Swap { name, with } => swap(lake, &name, &with).await,
        Ddl::ReplaceTable { name, staged, rewrite } => crate::replace::replace(lake, &name, &staged, rewrite.as_ref(), &by.user()).await,
        Ddl::GiveOut { name, .. } => bail!("ALTER TABLE {name} SET USING …: given out on the leader, under its lock (`write::apply_once`)"),
        Ddl::CreateRoutine { name, routine, replace } => crate::routines::create(lake, &name, routine, replace, &by.scope).await,
        Ddl::DropRoutine { name, if_exists, takes } => crate::routines::drop(lake, &name, takes.as_deref(), if_exists, Removal::User(&by.user())).await,
        Ddl::CreateSecret { name, params, replace, if_not_exists } => crate::ext::create(lake, &name, params, replace, if_not_exists).await,
        Ddl::DropSecret { name, if_exists, purge } => crate::ext::drop(lake, &name, if_exists, purge, &by.user()).await,
        Ddl::InstallExtension { name, record } => crate::extension::install(lake, &name, record).await,
        Ddl::UninstallExtension { name, if_exists, cascade } => crate::extension::uninstall(lake, &name, if_exists, cascade).await,
        Ddl::FetchExtension { name, .. } => anyhow::bail!("INSTALL {name} FROM is read by the node the statement reached, not the leader"),
        Ddl::CreateTask { name, task, replace } => crate::runs::create_task(lake, &name, task, replace).await,
        Ddl::DropTask { name, if_exists } => crate::runs::drop_task(lake, &name, if_exists, &by.user()).await,
        Ddl::ExecuteTask { name, params } => crate::runs::execute_task(lake, &name, params).await,
        Ddl::AlterTask { name, suspended } => crate::runs::alter_task(lake, &name, suspended).await,
        Ddl::RefreshView { name } => crate::rerun::refresh_here(lake, &name).await, // (outside the lake's lock: `write::ddl_here`)
        Ddl::RunLog => crate::runs::create_log(lake).await,
        Ddl::AuditLog => crate::audit::create_log(lake).await,
        Ddl::HistoryLog => crate::history::create_log(lake).await,
        Ddl::MonitorsLog => crate::monitors::create_log(lake).await,
        Ddl::Fed { table, columns } => crate::column_lineage::keep(lake, &table, columns).await,
        Ddl::Users(c) => crate::users::apply(lake, c).await,
        Ddl::UsersEach(all) => crate::users::apply_each(lake, all).await,
        Ddl::Shares(c) => crate::shares::apply(lake, c).await,
        Ddl::AttachOutside { name, url, kind, options, connection } => {
            not_system(&name, "attach it under another name")?;
            ensure!(!has_schema(lake, &name).await?, crate::codes::coded("42710", format!("a schema here is called {name}: attach under another name")));
            if let Some(a) = lake.cat.get::<Attachment>(&attachment_key(&name)).await? {
                return Err(if a.waiting { crate::branch::attachment_waits(&name) } else { crate::codes::coded("42710", format!("{name} is an attached lake: attach under another name")) });
            }
            match connection {
                Some(c) => crate::ext::attach_connection(lake, &name, &c, &by.scope).await,
                None => crate::ext::attach(lake, &name, &url, &kind, options, &by.scope).await,
            }
        }
        Ddl::Detach { name, if_exists } => {
            if crate::ext::detach(lake, &name).await? {
                return Ok(j!({"detached": name})); // (another engine's tables)
            }
            if lake.cat.get::<Attachment>(&attachment_key(&name)).await?.is_none() {
                let flag = lake.attached.read().unwrap().iter().any(|(n, _)| *n == name);
                ensure!(!flag, crate::codes::coded("0A000", format!("{name} was attached when the node started (--attach, or found beside this lake by the shell): it stays")));
                ensure!(if_exists, crate::codes::coded("42704", format!("{name} isn't attached")));
                return Ok(j!({"detached": name, "unchanged": true}));
            }
            lake.cat.commit(vec![], &[attachment_key(&name)]).await?;
            Ok(j!({"detached": name}))
        }
    }
}

/// Whether a database can be attached here as `name`: a name of its own (not this lake's, a
/// schema's or another engine's tables'), and (`fresh`: one about to be made) no database's.
pub async fn attachable(lake: &Lake, name: &str, fresh: bool) -> Result<()> {
    database_name(name)?;
    not_system(name, "give the database another name")?;
    ensure!(name != lake_name(lake), crate::codes::coded("42710", format!("this lake is called {name}: attach the other under another name")));
    ensure!(!has_schema(lake, name).await?, crate::codes::coded("42710", format!("a schema here is called {name}: attach the other under another name")));
    ensure!(!crate::ext::is_attached(lake, name).await?, crate::codes::coded("42710", format!("{name} is attached already, as another engine's tables")));
    if fresh {
        let taken = lake.cat.get::<Attachment>(&attachment_key(name)).await?.is_some() || lake.attached.read().unwrap().iter().any(|(n, _)| n == name);
        ensure!(!taken, crate::codes::coded("42710", format!("a database here is called {name} already: give the new one another name")));
    }
    Ok(())
}

/// Where a lake to attach is, as its nodes open it: a bucket's URL, or a folder's full path (a
/// relative one would mean something else on every machine); and whether it was made just now.
/// Nothing there yet (no catalog): a new, empty lake is made there, as DuckDB's ATTACH makes a
/// new database file.
async fn lake_dir(dir: &str, node: &crate::node_state::NodeState) -> Result<(String, bool)> {
    let dir = &crate::memory_lake::place(dir); // (`:memory:`: a new lake in memory, which only opening makes: `Lifecycle::lead_elsewhere`)
    let dir = match dir.contains("://") {
        true => full(dir)?,
        false => crate::store::open_store(dir, None)?.0, // (made if it isn't there, its user's alone: `folders::make`)
    };
    if has_catalog(&dir, Some(&node.reaches)).await? {
        return Ok((dir, false));
    }
    node.life.lead_elsewhere(&dir, &node.reaches).await?; // (whoever leads a lake first makes it)
    ensure!(has_catalog(&dir, Some(&node.reaches)).await?, "couldn't make a lake at {dir}");
    Ok((dir, true))
}

/// A lake's place as its nodes name it: a bucket's URL as it is, a folder's full path.
pub fn full(dir: &str) -> Result<String> {
    Ok(match dir.contains("://") {
        true => dir.trim_end_matches('/').to_string(),
        false => match std::fs::canonicalize(dir) {
            Ok(p) => p.to_string_lossy().trim_start_matches(r"\\?\").to_string(), // (as `store::open_store` has it)
            Err(_) => {
                // Not there yet: absolute, with `.` and `..` taken out (object stores refuse them).
                let mut p = std::path::PathBuf::new();
                for c in std::path::absolute(dir)?.components() {
                    match c {
                        std::path::Component::ParentDir => drop(p.pop()),
                        std::path::Component::CurDir => {}
                        c => p.push(c),
                    }
                }
                p.to_string_lossy().to_string()
            }
        },
    })
}

/// Refused while a process leads the lake at `dir` (reached as `reaches` say, the asking node's: `store::open_store`):
/// what deletes it, or marks it dropped, stops that process first. Its leader's mark is judged on that lake's bucket's
/// clock, read for it (`terms::age` with no node), never on this machine's alone: a minute ahead, a live leader's mark
/// looked a minute old and its lake was deleted under it (11-29 audit H2). Nor on the asking node's reading of its own
/// lake's bucket, which this other lake's may not share, and which is left as it is (audit M2).
pub async fn unled(dir: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<()> {
    let store = crate::store::open_store(dir, reaches)?.1;
    if let crate::terms::Holder::Led(t) | crate::terms::Holder::Recording(t) = crate::terms::holder(&store, None).await? {
        bail!("another process leads the lake at {dir} ({}): stop it first", if t.addr.is_empty() { "a pondra sql" } else { &t.addr });
    }
    Ok(())
}

/// Refused when the lake at `dir` is a dropped database's, kept to be undropped: it is no database until then. (A mark
/// that can't be read is no refusal: the open that follows says what is wrong with the place.)
async fn dropped_here(dir: &str, name: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<()> {
    if let Some(k) = crate::undrop::lake_kept(dir, reaches).await.ok().flatten() {
        let until = crate::undrop::when(k.until());
        return Err(crate::codes::coded("3D000", format!("database {name} ({dir}) was dropped, and is kept until {until}: UNDROP DATABASE {name} brings it back")));
    }
    Ok(())
}

/// A new database made where a dropped one is kept (`undrop::LAKE_MARK`): that one is let go, its folder deleted, and
/// the words that say so (the CREATE's notice).
pub async fn let_go(dir: &str, name: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<Option<String>> {
    let Some(k) = crate::undrop::lake_kept(dir, reaches).await? else { return Ok(None) };
    delete_lake(dir, reaches).await?;
    Ok(Some(format!("database {name} dropped at {}, kept until {}, is let go: this one takes its name", crate::undrop::when(k.at_ms), crate::undrop::when(k.until()))))
}

/// A call to the server that serves this folder's databases (`DROP DATABASE`, a DELETE; `UNDROP DATABASE`, a POST): its
/// answer, or its refusal as the error.
async fn databases_call(node: &crate::node_state::NodeState, server: &str, delete: bool, path: String) -> Result<Value> {
    use crate::calls::{call, Call};
    let r = call(node, server, if delete { Call::delete(path) } else { Call::post(path, Vec::new()) }).await?;
    let (ok, text) = (r.ok(), r.text().await?);
    ensure!(ok, "{text}");
    Ok(serde_json::from_str(&text)?)
}

/// `UNDROP DATABASE name` (an admin's): the database dropped under `name` beside this one, back as it was, and attached
/// here again. On a server it asks the server (`dbserver::undrop_db`), whose folder holds them. Refused, 42710, while a
/// database is attached here as `name` (before the mark comes off, so the folder is still kept if it is refused).
async fn undrop_database(lake: &Lake, name: &str, by: &crate::auth::Principal) -> Result<Value> {
    ensure!(by.scope.whole(), crate::codes::coded("42501", format!("permission denied: UNDROP DATABASE {name} needs an admin")));
    database_name(name)?;
    // (where its attachment, kept with it, says; else beside this one, where a branch is made)
    let kept = crate::undrop::newest(lake, "database", name).await?;
    let at = kept.and_then(|k| k.records.into_iter().find(|(k, _)| *k == attachment_key(name)).and_then(|(_, a)| a["dir"].as_str().map(String::from)));
    let server = lake.node.settings.get("PONDRA_SERVER_URL").map(str::to_string);
    let taken = lake.attached.read().unwrap().iter().any(|(n, _)| n == name) || lake.cat.get::<Attachment>(&attachment_key(name)).await?.is_some();
    let dir = match &server {
        Some(server) => {
            // (the server names it by its folder, which the kept attachment names; a server refuses a taken name itself
            // when it can't see one here, so one attached here is refused)
            let folder = at.as_deref().and_then(|d| d.trim_end_matches('/').rsplit('/').next()).unwrap_or(name).to_string();
            if taken {
                return Err(taken_name(name));
            }
            let answer = databases_call(&lake.node, server, false, format!("/databases/{folder}/undrop")).await?;
            full(answer["dir"].as_str().context("the server's answer names no folder")?)?
        }
        None => {
            let dir = full(&at.unwrap_or_else(|| beside(&lake.url, name)))?;
            if crate::undrop::lake_kept(&dir, Some(&lake.node.reaches)).await?.is_none() {
                return Err(crate::codes::coded("3D000", format!("no dropped database {name} is kept beside this one (pondra.dropped lists those that are)")));
            }
            if taken {
                return Err(taken_name(name));
            }
            crate::undrop::unkeep_lake(&dir, Some(&lake.node.reaches)).await?;
            dir
        }
    };
    // (attached here again: by its record, kept with it when it had one, else as the shell finds its siblings)
    let follow = !lake.node.life.one_off();
    if crate::undrop::has(lake, "database", name).await? {
        Box::pin(crate::undrop::undrop(lake, "database", name, by)).await?;
        sync(lake, follow).await?;
    }
    if !lake.attached.read().unwrap().iter().any(|(n, _)| n == name) {
        attach(lake, name, &dir, follow, false).await?;
    }
    crate::agent::undropped(lake, name).await?; // (an agent's branch brought back: `expire` leaves it until its next sign-in)
    Ok(j!({"database": name, "undropped": true, "dir": dir}))
}

/// The refusal for UNDROP DATABASE `name` while a database of that name is attached here (its fresh one, or one made
/// since the drop): DROP it with PURGE first, as the one dropped without PURGE is what UNDROP brings back.
fn taken_name(name: &str) -> anyhow::Error {
    crate::codes::coded("42710", format!("database {name} exists: DROP DATABASE {name} PURGE first (dropped without PURGE, that one is what UNDROP brings back), then UNDROP DATABASE {name}"))
}

/// What a new lake is refused with in a place that has one (Postgres's duplicate_database).
pub(crate) const TAKEN: &str = "42P04";

/// A new lake at `dir` (a clone's, a restore's) that failed with `e`: what was half made there goes, and true. False, and it
/// all stays, where it may be a whole one: another was made there first (`TAKEN`), or only the answer was lost, and what makes
/// it may have finished or be at it still (deleted under it, a lake would stand with files missing). 12-22 hunt G5.
pub(crate) async fn never_was(dir: &str, reaches: Option<&crate::reaches::Reaches>, e: anyhow::Error) -> (anyhow::Error, bool) {
    if crate::codes::of(&e) == TAKEN {
        return (e, false);
    }
    if crate::codes::of(&e) == "40003" || e.downcast_ref::<crate::log::Refusal>().is_some_and(|r| r.lost) {
        return (e.context(format!("{dir} may hold a whole database: look there before making it again, and empty it first if it holds no tables")), false);
    }
    let _ = delete_lake(dir, reaches).await;
    (e, true)
}

/// Delete a lake no process leads (a dropped database's time up, or a branch half made): its folder, or every object
/// under its prefix, reached as `reaches` say (the asking node's: `store::open_store`). A dropped one's mark goes last: while
/// it is there no database takes the name, whose files these deletes would take with them.
pub async fn delete_lake(dir: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<()> {
    unled(dir, reaches).await?;
    let store = crate::store::open_store(dir, reaches)?.1;
    match dir.contains("://") {
        false => {
            let gone = || {
                for e in std::fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?.iter().filter(|e| e.file_name() != crate::undrop::LAKE_MARK) {
                    match e.file_type()?.is_dir() {
                        true => std::fs::remove_dir_all(e.path())?,
                        false => std::fs::remove_file(e.path())?,
                    }
                }
                std::fs::remove_dir_all(dir)
            };
            gone().with_context(|| format!("deleting {dir}"))?
        }
        true => {
            use futures::{StreamExt, TryStreamExt};
            use object_store::ObjectStoreExt;
            let listed = store.list(None).map_ok(|o| o.location).try_filter(|p| std::future::ready(p.as_ref() != crate::undrop::LAKE_MARK)).boxed();
            store.delete_stream(listed).try_collect::<Vec<_>>().await.with_context(|| format!("deleting {dir}"))?;
            match store.delete(&object_store::path::Path::from(crate::undrop::LAKE_MARK)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(anyhow::Error::new(e).context(format!("deleting {dir}"))),
            }
        }
    }
    Ok(())
}

/// Is a lake at `dir`, reached as `reaches` say (the asking node's: `store::open_store`)?
pub async fn has_catalog(dir: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<bool> {
    if (!dir.contains("://") && !std::path::Path::new(dir).exists()) || (crate::memory_lake::in_memory(dir) && !crate::memory_lake::memory_held(dir)) {
        return Ok(false); // (asking a lake in memory that nothing here opened would make an empty one)
    }
    let store = crate::store::open_store(dir, reaches)?.1;
    Ok(futures::StreamExt::next(&mut store.list(Some(&object_store::path::Path::from("catalog")))).await.transpose()?.is_some())
}

/// The lakes in a folder, or under a bucket's prefix: (name, where), each a subfolder that holds
/// one, by name (ADR-030, ADR-032: a folder of databases, the shell's lakes side by side). A bucket is reached as
/// `reaches` say (the asking node's: `store::open_store`).
pub async fn lakes_in(folder: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<Vec<(String, String)>> {
    let mut out = vec![];
    for (name, dir) in lakes_found(folder, reaches).await? {
        if crate::undrop::lake_kept(&dir, reaches).await?.is_none() {
            out.push((name, dir)); // (a dropped one, kept to be undropped, is no database: `undrop::LAKE_MARK`)
        }
    }
    Ok(out)
}

/// `lakes_in`'s, the dropped ones too.
pub async fn lakes_found(folder: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<Vec<(String, String)>> {
    let folder = folder.trim_end_matches('/');
    let names: Vec<String> = match folder.contains("://") {
        false => match std::fs::read_dir(folder) {
            Ok(entries) => entries.collect::<std::io::Result<Vec<_>>>().with_context(|| format!("listing {folder}"))?
                .into_iter().filter(|e| e.path().join("catalog").is_dir()).filter_map(|e| e.file_name().to_str().map(str::to_string)).collect(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![], // (a folder not made yet)
            Err(e) => return Err(e).with_context(|| format!("listing {folder}")),
        },
        true => {
            let store = crate::store::open_store(folder, reaches)?.1;
            let listed = store.list_with_delimiter(None).await?;
            let mut out = vec![];
            for p in listed.common_prefixes {
                let Some(name) = p.filename().map(str::to_string) else { continue };
                if futures::StreamExt::next(&mut store.list(Some(&p.clone().join("catalog")))).await.transpose()?.is_some() {
                    out.push(name);
                }
            }
            out
        }
    };
    // (a name starting `_` is refused for a new database only: one made before that rule is still listed, and attached
    // at start, with a line saying so: `attach_found`)
    let mut out: Vec<(String, String)> = names.into_iter().filter(|n| check(n).is_ok()).map(|n| (n.clone(), format!("{folder}/{n}"))).collect();
    out.sort();
    Ok(out)
}

/// Lake `name` in the folder (or prefix) this lake's is in.
pub fn beside(url: &str, name: &str) -> String {
    match url.contains("://") {
        true => format!("{}/{name}", folder_of(url)),
        false => std::path::Path::new(url).parent().unwrap_or(std::path::Path::new(".")).join(name).to_string_lossy().to_string(),
    }
}

/// The folder (or prefix) the lake at `url` is in: where the databases beside it are.
pub fn folder_of(url: &str) -> String {
    match url.contains("://") {
        true => url.trim_end_matches('/').rsplit_once('/').map_or(url, |(p, _)| p).to_string(),
        false => std::path::Path::new(url).parent().unwrap_or(std::path::Path::new(".")).to_string_lossy().to_string(),
    }
}

/// Attach lake `dir` as `name` here, and return it. A node (`follow`) keeps it fresh from its catalog, until it
/// is detached; `live` opens it to follow its leader's commit stream too (`--attach`: for good, `node::attach`).
pub async fn attach(home: &Lake, name: &str, dir: &str, follow: bool, live: bool) -> Result<Arc<Lake>> {
    dropped_here(dir, name, Some(&home.node.reaches)).await?;
    let other = Lake::open(dir, false, live, home.node.clone()).await?;
    let node = home.node.clone();
    if follow {
        let (home, weak) = (Arc::downgrade(&home.arc()), Arc::downgrade(&other));
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let (Some(home), Some(other)) = (home.upgrade(), weak.upgrade()) else { return }; // (detached)
                if !home.attached.read().unwrap().iter().any(|(_, o)| Arc::ptr_eq(o, &other)) {
                    return;
                }
                if let Err(e) = other.refresh().await {
                    eprintln!("background job failed: {e:#}");
                }
            }
        });
    }
    home.attach(name, other.clone())?;
    Ok(other)
}

/// The lakes in `folder` (its subfolders that hold one), attached under their folder names for as
/// long as this node runs: the shell's own folder, so the lakes side by side are its databases, as
/// a database server's are (ADR-024). Nothing is written to the catalog. Left out: this lake, a
/// name the catalog attaches (that ATTACH says where), a schema's name here, and a lake that won't
/// open (said on the log). The names attached.
pub async fn attach_found(home: &Lake, folder: &str) -> Vec<String> {
    let lakes = lakes_in(folder, Some(&home.node.reaches)).await.unwrap_or_else(|e| {
        eprintln!("listing the lakes in {folder}: {e:#}");
        vec![]
    });
    let mut found = vec![];
    for (name, dir) in lakes {
        let (name, Ok(dir)) = (crate::text::database(&name), full(&dir)) else { continue };
        let taken = dir == home.url || check(&name).is_err() || name == lake_name(home)
            || home.attached.read().unwrap().iter().any(|(n, _)| *n == name)
            || !matches!(home.cat.get::<Attachment>(&attachment_key(&name)).await, Ok(None))
            || has_schema(home, &name).await.unwrap_or(true);
        if taken || !has_catalog(&dir, Some(&home.node.reaches)).await.unwrap_or(false) {
            continue;
        }
        match attach(home, &name, &dir, true, false).await {
            Ok(_) => {
                if name.starts_with('_') {
                    eprintln!("database {name} in {folder} starts with _, a name a new database may not take (database_name): it was made before that rule, and stays attached");
                }
                found.push(name)
            }
            Err(e) => eprintln!("attaching {name} ({dir}), found in {folder}: {e:#}"),
        }
    }
    found
}

/// The lakes a home lake attached because its catalog said so, and the attachments it refused.
#[derive(Default)]
pub struct Attached {
    from_sql: std::sync::Mutex<Vec<String>>, // (the names attached because the catalog lists them)
    refused: std::sync::Mutex<Vec<String>>, // (`key=dir` of each attachment `sync` refused (`openable`), said on the log once)
}

impl crate::lake_state::LakeState for Attached {
    const NAME: &'static str = "attached";
    const ABOUT: &'static str = "the lakes it attached because the catalog said so, and the attachments it refused";
    fn make() -> Self { Attached::default() }
}

/// May a node open lake `dir` because the catalog of lake `home` names it? Every node opens what its catalog names, whoever
/// wrote it there: a node's lake (`pondra://`) with this node's admin token, a folder from this node's own disk. Only a
/// node's owner names those (`branch::places`, `ext::owners_only`), and a catalog in a bucket is anyone's who may write the
/// bucket, so from one a node opens neither (11-02 audit M4): it is attached with `--attach` on the nodes that should open
/// it. A catalog in a folder, in memory or on a node is the machine's own, or the admin token's. A place no door knows is
/// refused everywhere (`store::place`).
pub(crate) fn openable(home: &str, dir: &str) -> Result<()> {
    let place = crate::store::place(&crate::memory_lake::place(dir))?;
    if matches!(crate::store::place(home), Ok(crate::store::Place::Bucket)) && matches!(place, crate::store::Place::Served | crate::store::Place::Folder) {
        let what = if place == crate::store::Place::Served { "a node's lake, opened with this node's admin token" } else { "a folder on this machine" };
        return Err(crate::codes::coded("42501", format!("{dir} is {what}, which only a node's owner names, and this database's catalog is in a bucket, which whoever may write the bucket can change: attach it with --attach on the nodes that should open it")));
    }
    Ok(())
}

/// Attach here the lakes the catalog lists (`ATTACH`), and let go of those it no longer does
/// (`DETACH`). Lakes attached with `--attach` stay. One that can't be opened is skipped (and
/// tried again next time).
pub async fn sync(lake: &Lake, follow: bool) -> Result<()> {
    let ours = lake.state::<Attached>()?;
    let listed = lake.cat.scan::<Attachment>("a/", "a0").await?;
    for (key, a) in &listed {
        let name = &key[2..];
        if a.at.is_some() || a.waiting || lake.attached.read().unwrap().iter().any(|(n, _)| n == name) {
            continue; // (a database at a moment opens nothing: `attach_at.rs`; a branch's copy waits to be bound: `branch::copied`)
        }
        if let Err(e) = openable(&lake.url, &a.dir) {
            let seen = format!("{key}={}", a.dir);
            let mut refused = ours.refused.lock().unwrap();
            if !refused.contains(&seen) {
                eprintln!("not attaching {name}: {e:#}");
                refused.push(seen);
            }
            continue;
        }
        if a.read_only {
            if let Err(e) = crate::ext::reach(lake, &a.dir, true, a.endpoint.as_deref(), &crate::auth::Principal::node().scope).await {
                eprintln!("attaching {name} ({}): {e:#}", a.dir);
                continue;
            }
        }
        if crate::undrop::lake_kept(&a.dir, Some(&lake.node.reaches)).await.ok().flatten().is_some() {
            // (a database dropped, kept to be undropped: not one until it is, said once; read with its key, above)
            let seen = format!("{key}={} dropped", a.dir);
            let mut refused = ours.refused.lock().unwrap();
            if !refused.contains(&seen) {
                eprintln!("not attaching {name}: {} was dropped, and is kept to be undropped (UNDROP DATABASE {name})", a.dir);
                refused.push(seen);
            }
            continue;
        }
        match attach(lake, name, &a.dir, follow, false).await {
            Ok(_) => ours.from_sql.lock().unwrap().push(name.to_string()),
            Err(e) => eprintln!("attaching {name} ({}): {e:#}", a.dir),
        }
    }
    let gone: Vec<String> = ours.from_sql.lock().unwrap().iter().filter(|n| !listed.iter().any(|(k, _)| &k[2..] == *n)).cloned().collect();
    if !gone.is_empty() {
        lake.attached.write().unwrap().retain(|(n, _)| !gone.contains(n));
        ours.from_sql.lock().unwrap().retain(|n| !gone.contains(n));
    }
    Ok(())
}

/// Why a view's fill or first run fails, with the code its words give: known here by what the run that failed said.
fn unready(said: String) -> anyhow::Error {
    let e = anyhow::anyhow!(said);
    crate::codes::coded(crate::codes::of(&e), format!("{e:#}"))
}

/// Is a view's failed fill a row's value's or the query's fault, which a try after it would meet again?
fn rows_refuse(e: &anyhow::Error) -> bool {
    let code = crate::codes::of(e);
    ["22", "23", "42", "0A", "38"].iter().any(|c| code.starts_with(c))
}

/// `e`, a view's fill that fails (`filled`), as the statement that made `name` answers it: the view goes, as a refused CREATE
/// makes nothing (`Step::Unmake`), when what fails is a row's value or the query, which a try after it would meet again. It
/// stays for any other failure (a lost node, no memory left), and is filled by the leader's next try. `of`: the job it was sent with.
pub(crate) async fn unmade<F, Fut>(lake: &Lake, d: &Ddl, answer: &Value, of: Option<&str>, e: anyhow::Error, send: F) -> anyhow::Error
where
    F: Fn(Ddl) -> Fut,
    Fut: std::future::Future<Output = Result<Value>>,
{
    let name = match d {
        Ddl::CreateMaterialized { name, .. } => name,
        Ddl::Unless { then, .. } => match &**then {
            Ddl::CreateMaterialized { name, .. } if answer["exists"] != true => name, // (one there already isn't this statement's to drop)
            _ => return e,
        },
        _ => return e,
    };
    let here = local(lake, name).unwrap_or_default();
    if let (true, Ok(Some((_, view)))) = (rows_refuse(&e), materialized_entry(lake, &here).await) {
        let undo = Ddl::Staged { name: name.clone(), job: of.unwrap_or_default().to_string(), step: Step::Unmake { id: crate::views::identity(&view).to_string(), mark: crate::write::once_mark(of, d) } };
        if send(undo).await.is_ok_and(|v| v["dropped"].is_string()) {
            return crate::codes::coded(crate::codes::of(&e), format!("{e:#}. {here} isn't made"));
        }
    }
    crate::codes::coded(crate::codes::of(&e), format!("{e:#}. {here} is made, and this is tried again: changes of the rows it reads wait until it is filled, or dropped"))
}

/// Once materialized view `name` is filled from the rows already there, or its first run (kept by
/// key) has worked every group out: refused, saying why, while that fails.
async fn filled(lake: &Lake, name: &str) -> Result<()> {
    let name = name.to_string();
    let open = crate::once::open(&name);
    let name = if lake.cat.get::<crate::views::View>(&crate::views::view_key(&open)).await?.is_some() { open } else { name }; // (EMIT FINAL's)
    let (began, mut told) = (crate::clock::now(), 30); // (a wait past 30 s says why, then at 60, 120, … s)
    for _ in 0..12_000 {
        let view = lake.cat.get::<crate::views::View>(&crate::views::view_key(&name)).await?;
        let Some(view) = view else { break };
        let Some(ready) = crate::views::first_mark(&name, &view) else { break };
        if lake.cat.get::<u64>(&ready).await?.is_some() {
            break;
        }
        if let Some(e) = view.rerun.as_ref().and_then(|_| crate::rerun::failing(lake, &name, crate::views::identity(&view))) {
            return Err(unready(format!("{name}: its first run fails: {e}")));
        }
        if let Some(e) = view.fill.as_ref().and_then(|_| crate::views::failing(lake, &name, crate::views::identity(&view))) {
            return Err(unready(format!("{name}: filling it from {}'s rows fails: {e}", view.source)));
        }
        if began.elapsed().as_secs() >= told {
            let end = match view.fill.as_ref().map(|f| f.upto) {
                Some(Some(u)) => format!("its filling ends at commit {u}"),
                Some(None) => "its filling's end not set yet (the leader's next commit sets it)".into(),
                None => "kept by key".into(),
            };
            eprintln!("{name} is made, but not ready after {told} s: waiting for {ready} ({end}); {}", crate::views::waits(lake, &name, crate::views::identity(&view)));
            told *= 2;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Ok(())
}

/// A staged replace's wait for its new view (`replace::view_staged`, outside the lake's lock): first until `staged` shows in this
/// node's catalog (a guest writing through the inbox may not see it yet, and `filled` returns at once for a view it can't see),
/// bounded as `filled` is; refused if it never shows. Then `filled`.
pub(crate) async fn staged_filled(lake: &Lake, staged: &str) -> Result<()> {
    let open = crate::once::open(staged);
    for _ in 0..12_000 {
        let shown = lake.cat.get::<crate::views::View>(&crate::views::view_key(staged)).await?.is_some()
            || lake.cat.get::<crate::views::View>(&crate::views::view_key(&open)).await?.is_some(); // (EMIT FINAL's entry)
        if shown {
            return filled(lake, staged).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    bail!("{staged}: its new view never showed in this node's catalog")
}

/// After this node sent an `ATTACH` or `DETACH`: once its catalog shows it, as it does here. After
/// `CREATE MATERIALIZED VIEW`, or an UNDROP that makes one again: once it is filled from the rows
/// already there (`views::fill_all`).
pub async fn settle(lake: &Lake, d: &Ddl) -> Result<()> {
    match d {
        // (CREATE OR REPLACE makes what it says, so it is waited for as when made plainly; IF NOT
        // EXISTS a materialized view only: one there already was filled when it was made, and a
        // routine there already may differ from the one asked for)
        Ddl::Replacing { then, .. } => return Box::pin(settle(lake, then)).await,
        Ddl::Remade { views } => {
            for v in views {
                Box::pin(settle(lake, v)).await?;
            }
            return Ok(());
        }
        // (a staged replace's fill is waited for between its steps, `staged_filled`, where the statement came. Its leader waits as it
        // makes the view, for another node's: it alone knows that a first run fails)
        Ddl::Staged { name, job, step: Step::Make(_) } => {
            let here = new_name(lake, name).await?;
            let staged = crate::sys::next(&here, job);
            return match materialized_entry(lake, &staged).await? {
                Some(_) => filled(lake, &staged).await.map_err(|e| crate::replace::named(e, &staged, &here)),
                None => Ok(()),
            };
        }
        Ddl::Staged { .. } => return Ok(()),
        Ddl::Unless { then, .. } if matches!(**then, Ddl::CreateMaterialized { .. }) => return Box::pin(settle(lake, then)).await,
        _ => {}
    }
    if let Ddl::CreateMaterialized { name, .. } = d {
        return filled(lake, &local(lake, name).unwrap_or_default()).await;
    }
    if let Ddl::UndropKept { kind, name } = d {
        // (made again from its query, alone or in its schema: waited for as when it was made)
        let name = crate::undrop::named(lake, kind, name).await?;
        let made: Vec<String> = match kind.as_str() {
            "materialized view" => vec![name],
            "schema" => lake.cat.scan::<Value>("v/", "v0").await?.into_iter().map(|(k, _)| k[2..].to_string()).filter(|v| v.contains('.') && split(v).0 == name).collect(),
            _ => vec![],
        };
        for v in made {
            filled(lake, &v).await?;
        }
        return Ok(());
    }
    if let Ddl::AlterColumn { table, column, change } = d {
        // (a write to this node right after uses the new names: it must know them)
        let key = table_key(&local(lake, table).unwrap_or_default());
        for _ in 0..200 {
            let Some(m) = lake.cat.get::<TableMeta>(&key).await? else { break };
            let done = match change {
                Change::Rename(to) => m.stored(to).is_some(),
                Change::Drop { .. } => m.stored(column).is_none(),
                Change::Type(_) => true, // (the same names either way)
                Change::Default(d) => m.stored(column).is_none_or(|s| m.col(s).and_then(|c| c.default.as_ref()) == d.as_ref()),
                Change::NotNull(on) => m.stored(column).is_none_or(|s| m.col(s).is_some_and(|c| c.not_null) == *on),
                Change::Identity { .. } => m.stored(column).is_none_or(|s| m.col(s).is_some_and(|c| c.identity.is_some())),
                Change::Fill(_) => m.stored(column).is_some(),
                Change::Place(p) => {
                    let order: Vec<String> = m.sql_names();
                    m.stored(column).is_none() || p.put(&order, column).is_ok_and(|o| o == order) // (put again, nothing moves)
                }
            };
            if done {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        return Ok(());
    }
    if let Ddl::PlaceViewColumn { view, column, place, materialized } = d {
        // (a read on this node right after lists the new order: a materialized view's table, or a view's query, as moved)
        let name = local(lake, view).unwrap_or_default();
        for _ in 0..200 {
            let order: Vec<String> = match materialized {
                true => match lake.cat.get::<TableMeta>(&table_key(&name)).await? {
                    Some(m) => m.described().into_columns().into_iter().map(|(c, _)| c).filter(|c| !m.marker(c)).collect(),
                    None => break,
                },
                false => match lake.cat.get::<StoredView>(&query_key(&name)).await? {
                    Some(v) => match view_outputs(lake, &v.sql).await {
                        Ok(o) => o.into_iter().map(|(c, ..)| c).collect(),
                        Err(_) => break,
                    },
                    None => break,
                },
            };
            if !order.contains(column) || place.put(&order, column).is_ok_and(|o| o == order) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        return Ok(());
    }
    if let Ddl::CreateRoutine { name, .. } | Ddl::DropRoutine { name, .. } = d {
        // (a statement sent here right after may use it, or expect it gone)
        let (key, want) = (crate::routines::key(&local(lake, name).unwrap_or_default()), match d {
            Ddl::CreateRoutine { routine, .. } => Some(routine.clone()),
            _ => None,
        });
        for _ in 0..200 {
            if lake.cat.get::<crate::expander::Routine>(&key).await? == want {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        return Ok(());
    }
    let (Ddl::Attach { name, .. } | Ddl::AttachAt { name, .. } | Ddl::Detach { name, .. } | Ddl::CreateDatabase { name, .. } | Ddl::RestoreDatabase { name, .. }) = d else { return Ok(()) };
    let want = !matches!(d, Ddl::Detach { .. });
    for _ in 0..100 {
        if lake.cat.get::<Attachment>(&attachment_key(name)).await?.is_some() == want {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    sync(lake, true).await
}

/// `CREATE VIEW` (and CREATE EXTERNAL TABLE's view of files): a query by name, planned once here
/// to be sure it can be, and kept as written.
async fn create_view(lake: &Lake, name: &str, sql: String, replace: bool, external: bool, facts: Option<Vec<crate::constraints::Constraint>>, text: Option<String>, inline: Vec<crate::about::Change>, scope: &crate::rights::Scope) -> Result<Value> {
    let name = new_name(lake, name).await?;
    unclaimed(lake, &name).await?;
    let mat = is_materialized(lake, &name).await?; // (a materialized view a view replaces in place: it has a table's entry too, so this is first)
    if mat && !external {
        if !replace {
            return Err(crate::codes::coded("42P07", format!("{name} is a materialized view: CREATE OR REPLACE VIEW {name} replaces it")));
        }
    } else {
        let taken = if replace { "42809" } else { "42P07" }; // (it is no view to replace; the name is taken)
        ensure!(lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_none(), crate::codes::coded(taken, format!("{name} is a table")));
        ensure!(!mat, crate::codes::coded("42809", format!("{name} is a materialized view")));
    }
    let before = lake.cat.get::<StoredView>(&query_key(&name)).await?;
    if !replace && before.as_ref().is_some_and(|b| b.external) {
        return Err(external_table_taken(&name));
    }
    ensure!(replace || before.is_none(), "view {name} already exists (CREATE OR REPLACE VIEW)");
    if before.as_ref().is_some_and(|b| b.sql != sql) {
        made_from(lake, &name, "replace", &[]).await?;
    }
    if mat || before.is_some() {
        not_of_itself(lake, &name, &sql).await?;
    }
    let over = sql.clone();
    let Viewed { entry, mut puts, mut gone, unkept } = viewed(lake, &name, sql, &over, (replace, external, mat), before, facts, text, inline, scope).await?;
    // (the materialized view goes in the view's own commit: no crash between two leaves neither; 12-09 audit L4)
    let mut dropping = match mat {
        true => view_dropping(lake, &name, Removal::Replaced).await?, // (every check that can fail has passed, and its meaning is read)
        false => None,
    };
    if let Some(d) = &mut dropping {
        puts.append(&mut d.puts);
        gone.append(&mut d.gone);
    }
    puts.push((query_key(&name), json(&entry)));
    lake.cat.commit(puts, &gone).await?;
    if let Some(d) = dropping {
        d.dropped(lake).await;
    }
    Ok(match (external, unkept) {
        (true, _) => j!({"table": name, "files": true}),
        (false, false) => j!({"view": name}),
        (false, true) => j!({"view": name, "notice": crate::authored::UNKEPT}),
    })
}

/// Refused: a view made anew over itself, by its own name or by that of a view that reads it. Nothing could read it, nor drop it.
async fn not_of_itself(lake: &Lake, name: &str, sql: &str) -> Result<()> {
    let over: Vec<String> = crate::spmd::relations(sql).unwrap_or_default().iter().filter_map(|t| local(lake, t)).collect();
    let through = readers_through(lake, name, &["q/", "v/"]).await?;
    let reads = |t: &String| t == name || through.contains(&query_key(t)) || through.contains(&crate::views::view_key(t));
    match over.iter().find(|t| reads(t)) {
        Some(t) if t == name => Err(crate::codes::coded("42P17", format!("infinite recursion: the view {name} can't read itself"))),
        Some(t) => Err(crate::codes::coded("42P17", format!("infinite recursion: the view {name} can't read {t}, which reads {name}"))),
        None => Ok(()),
    }
}

/// A plain view worked out, not written: its entry, what else its commit puts and deletes, and whether its comments aren't kept.
struct Viewed {
    entry: StoredView,
    puts: Vec<(String, Vec<u8>)>,
    gone: Vec<String>,
    unkept: bool,
}

/// Plain view `name` as `sql` makes it (`create_view`), planned as `over` says it: `sql` itself, or, for one of a set, over the set's
/// staged views (`beside`). `mat`: it replaces a materialized view; `before`: the plain one there.
#[allow(clippy::too_many_arguments)] // (a CREATE VIEW's parts, as `create_view` takes them)
async fn viewed(lake: &Lake, name: &str, sql: String, over: &str, (replace, external, mat): (bool, bool, bool), before: Option<StoredView>, facts: Option<Vec<crate::constraints::Constraint>>, text: Option<String>, inline: Vec<crate::about::Change>, scope: &crate::rights::Scope) -> Result<Viewed> {
    crate::facts::measures_checked(lake, over).await?; // (a view with measures: its shape, and each join onto a key: ADR-065 §3)
    let df = crate::star_names::made(view_planned(lake, over, if external { "reading its files" } else { "the view's query" }, scope)).await?;
    crate::friendly::planned_twice(df.schema().fields().iter().map(|f| f.name().as_str()))?; // (its columns: one of each name)
    let facts = crate::facts::settled(lake, name, &sql, df.schema(), facts, replace).await?; // (its key facts: `facts.rs`)
    let (authored, unkept) = match text {
        Some(text) if crate::authored::proved(lake, &text, &sql, false, scope).await => (Some(crate::authored::Authored { text, of: sql.clone() }), false),
        Some(text) => (None, crate::authored::commented(&text)),
        None => (None, false),
    };
    let has = |c: &str| df.schema().fields().iter().any(|f| f.name() == c);
    // (what it and its columns still there mean, and its questions: a view's, or a materialized view's being replaced in place)
    let meant = match mat {
        true => crate::about::before_replace(lake, name).await?.map(|(own, columns)| (own, columns.into_iter().collect())),
        false => before.as_ref().map(|b| (b.own.clone(), b.about.clone())),
    };
    let questions = before.map(|b| b.questions).unwrap_or_default();
    let (mut about, own): (std::collections::BTreeMap<String, crate::store::About>, crate::store::About) = match meant {
        Some((own, about)) => (about.into_iter().filter(|(c, _)| has(c)).collect(), crate::about::kept(own, &has)),
        None => Default::default(),
    };
    let (puts, gone) = crate::about::said_inline(name, &sql, &mut about, inline, &has)?; // (and what its outputs say inline)
    crate::about::kept_on_entry(lake, !about.is_empty() || !own.is_empty() || !questions.is_empty()).await?;
    let entry = StoredView { object_id: Default::default(), sql, external, facts, authored, about, own, questions };
    Ok(Viewed { entry, puts, gone, unkept })
}

/// A view's query, planned: refused, saying what was being done, where it can't be. (Kept as written: macros are read when it is
/// used.)
async fn view_planned(lake: &Lake, sql: &str, doing: &'static str, scope: &crate::rights::Scope) -> Result<datafusion::prelude::DataFrame> {
    let expanded = crate::routines::expand(lake, sql, scope).await?;
    let planned = crate::sys::planned(&expanded)?;
    Ok(crate::engine::sql(&crate::query::session_for(lake, &planned, "", None, scope).await?, &planned).await.context(doing)?)
}

/// `DROP TABLE`: the table leaves the catalog at once. Refused while a view or task reads it or it
/// is a view's own. It is kept to be undropped for its `retention` (7 days unless set: ADR-043),
/// its rows in the log sent to files first, so nothing of it is left in a log that moves on; with
/// PURGE, or `retention = '0 seconds'`, it isn't, and its files go once a day old
/// (`tier::collect_orphans`; an own table's whole folder at the next round instead: `set_aside`, I9e). It leaves the shares
/// that hand it out (`shares::tables_moved`).
/// `made_by` (a failed `CREATE TABLE … AS SELECT`'s undo): only a table that job made is dropped, and not one its rows are in
/// (`undo_leaves`). The leader decides it here, under the lake's lock: a follower may not see the table yet, and another
/// statement's table under the name stays.
/// `with`: the tables the same drop also drops (a DROP SCHEMA's, a transaction's), whose links to it go too (`droppable`).
/// `by`: who drops it, which its kept copy says (`Principal::user`).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn drop_table<'a>(lake: &'a Lake, name: &'a str, if_exists: bool, purge: bool, made_by: Option<&'a str>, with: &'a [String], by: &'a str) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(drop_table_body(lake, name, if_exists, purge, made_by, with, by))
}

/// The answer of an undo that leaves the table it was sent for, `name`, made by `job`: another try of the job's statement filled
/// it, and was answered (12-23 audit H3). The job's rows are in, and in this table, since none is made for rows that are in
/// already (`write::table_def`): the undoing try is a `duplicate`. Or the table holds a row, whatever its mark is (one expires;
/// an INSERT tried again has another): rows land with their mark, so a table to undo holds none. None: it goes. A staged
/// table always does: nobody was answered with one, and a replace whose last step was refused lets its filled one go.
async fn undo_leaves(lake: &Lake, name: &str, job: &str) -> Result<Option<Value>> {
    if crate::sys::staged_for(name).is_some() {
        return Ok(None);
    }
    Ok(match crate::write::wrote(lake, job).await? {
        true => Some(j!({"table": name, "dropped": false, "kept": true, "duplicate": true})),
        false => crate::write::holds_rows(lake, name).await?.then(|| j!({"table": name, "dropped": false, "kept": true})),
    })
}

/// `drop_table`'s body, as its box polls it.
async fn drop_table_body(lake: &Lake, name: &str, if_exists: bool, purge: bool, made_by: Option<&str>, with: &[String], by: &str) -> Result<Value> {
    if let Some(job) = made_by {
        if lake.cat.get::<TableMeta>(&table_key(name)).await?.and_then(|m| m.made_by).as_deref() != Some(job) {
            return Ok(j!({"table": name, "dropped": false, "kept": true}));
        }
        if let Some(kept) = undo_leaves(lake, name, job).await? {
            return Ok(kept);
        }
    }
    if lake.cat.get::<StoredView>(&query_key(name)).await?.is_some_and(|v| v.external) {
        ensure_unread(lake, name, "read", Some(format!("DROP TABLE {name} CASCADE"))).await?; // (DROP TABLE is the one caller that reaches an external table here)
        let kept = match purge {
            true => vec![],
            false => crate::undrop::aside(lake, "external table", name, &[query_key(name)], by).await?,
        };
        lake.cat.commit(kept, &[query_key(name)]).await?; // (CREATE EXTERNAL TABLE's: its files stay)
        return Ok(j!({"table": name, "dropped": true}));
    }
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(name)).await? else {
        ensure!(if_exists, "no table {name}");
        return Ok(j!({"table": name, "dropped": false}));
    };
    let mut d = dropping(lake, name, &meta, purge, with, by).await?;
    if let Some(job) = made_by {
        // (asked again now that the table's appends are held, `dropping`: the lake's lock stops no log flush, so its rows may
        // have landed since. Nothing of the drop is written yet, and its hold ends with it)
        if let Some(kept) = undo_leaves(lake, name, job).await? {
            return Ok(kept);
        }
    }
    lake.cat.commit(std::mem::take(&mut d.puts), &std::mem::take(&mut d.gone)).await?;
    Ok(d.dropped(lake, &[]).await)
}

/// The checks every DROP TABLE meets, as the leader drops the table (`dropping`) and as a transaction's DROP TABLE comes
/// (`txn::kept_ddl`): not a view's own table or one a topic feeds (`table_only`), and read by no view or task, nor referenced
/// by a link (`labelled`) from a table outside `with`: the tables dropped in the same go, whose links go with them.
pub(crate) async fn droppable(lake: &Lake, name: &str, with: &[String]) -> Result<()> {
    table_only(lake, name, "dropped").await?;
    let mut keys = refusing_keys(lake, name).await?;
    keys.retain(|k| !k.strip_prefix("t/").is_some_and(|child| with.iter().any(|w| w == child)));
    let readers = labelled(lake, &[name.to_string()], &[], &keys).await?;
    ensure!(readers.is_empty(), still_used(name, "read", &readers, Some(format!("DROP TABLE {name} CASCADE"))));
    Ok(())
}

/// A table's drop worked out by the leader, under the lake's lock, but not written: its checks met (`droppable`), its rows
/// in files and none coming until it is written (`still`), and the commit's puts and deletes, which `drop_table` commits at
/// once and a transaction's DROP TABLE writes in the commit that writes the rest of it (step 10, T2: `txn::write_changes`).
/// Then `dropped`, once that commit is in.
pub(crate) struct Dropping {
    pub name: String,
    pub puts: Vec<(String, Vec<u8>)>,
    pub gone: Vec<String>,
    copies: Copies,
    meta: TableMeta,
    kept: bool,
    from: Vec<String>,
    _held: Option<crate::log::Hold>, // (until it's gone: rows sent since are sent again, to whichever table has the name then)
}

/// `name`'s drop by `by` (`Dropping`), its entry `meta` as the leader read it.
pub(crate) async fn dropping(lake: &Lake, name: &str, meta: &TableMeta, purge: bool, with: &[String], by: &str) -> Result<Dropping> {
    droppable(lake, name, with).await?;
    let kept = keeps(name, meta, purge);
    let deleted = crate::sys::deleted(name);
    // (kept or not: a rename or CREATE onto the name in the same commit takes it before the commit)
    let _held = match (kept, lake.to.get()) {
        (true, _) => Some(still(lake, &[name.to_string(), deleted.clone()]).await?),
        (false, _) => rows_held(lake, &[name.to_string(), deleted.clone()]).await?,
    };
    let meta = lake.cat.get::<TableMeta>(&table_key(name)).await?.ok_or_else(|| anyhow::anyhow!("no table {name}"))?; // (its rows in files now: the entry as it is)
    let (puts, from, _) = set_aside(lake, name, &meta, kept, false, purge, by).await?;
    let publish: &[String] = if meta.kept_by().is_some() { &[] } else { &meta.publish }; // (a kept table's metadata is its format's, none of ours to delete: I9)
    let copies = Copies::of(lake, name, meta.folder(name), publish).await?; // (their states go in this commit)
    let mut gone: Vec<String> = [table_key(name), table_key(&deleted)].into_iter().chain(copies.keys()).collect(); // (and its replaced rows)
    if !kept {
        gone.extend(crate::rules::whole::tables_of(&meta.expect)); // (its whole-table rules' totals; kept with it otherwise, `tier::expire`)
    }
    Ok(Dropping { name: name.to_string(), puts, gone, copies, meta, kept, from, _held })
}

impl Dropping {
    /// Its commit is in: its published copies' objects go, and a table not kept to be undropped lets its identity's sequences
    /// go, under the names that commit gave them (`swaps`: `seq::again`). The drop's answer.
    pub(crate) async fn dropped(self, lake: &Lake, swaps: &[(String, String)]) -> Value {
        self.copies.delete(lake).await;
        crate::links::let_off(lake, &self.meta).await; // (the tables its FOREIGN KEYs named)
        if !self.kept {
            // (a table kept to be undropped keeps its identity's sequences)
            crate::write::landed(&format!("dropping {}'s sequences", self.name), crate::seq::drop_owned(lake, &self.meta, swaps).await);
        }
        left_shares(j!({"table": self.name, "dropped": true}), self.from)
    }
}

/// What a statement on a table leaves alone, for `doing` (the verb its refusal names: "dropped", "renamed", "swapped",
/// "replaced"): a materialized view's own table, a window view's `_final` part (`views::final_of`), its open table, and a table a topic feeds
/// (`views::feed_key`: a feed has no view of its own, so a drop missed it before). Drop, rename, swap and replace all call it.
pub(crate) async fn table_only(lake: &Lake, name: &str, doing: &str) -> Result<()> {
    let open = crate::once::open(name);
    for (key, view) in [(name, name), (open.as_str(), name)] {
        if lake.cat.get::<Value>(&crate::views::view_key(key)).await?.is_some() {
            bail!(kept_by(name, view, doing));
        }
    }
    // (`{v}_final` is `v`'s part only when `v` keeps it, a window view's: beside any other view it is a table of its own)
    if let Some(owner) = crate::views::final_of(lake, name).await? {
        bail!(kept_by(name, &owner, doing));
    }
    ensure!(lake.cat.get::<Value>(&crate::views::feed_key(name)).await?.is_none(), crate::codes::coded("42809", format!("{name} is fed by a topic, so it can't be {doing}: DROP MATERIALIZED VIEW {name}")));
    Ok(())
}

/// The refusal for a table that materialized view `view` keeps: `name` is the view's own table, or its `_final` part. A rename
/// of the view itself is `rename_view`; a part (`m_final`) is refused, and says to rename the view. The other statements say
/// `DROP MATERIALIZED VIEW`.
fn kept_by(name: &str, view: &str, doing: &str) -> anyhow::Error {
    let hint = match doing {
        "renamed" => format!("rename {view} (ALTER MATERIALIZED VIEW {view} RENAME TO …)"),
        _ => format!("DROP MATERIALIZED VIEW {view}"),
    };
    let what = match name == view {
        true => "a materialized view".to_string(),
        false => format!("part of materialized view {view}"),
    };
    crate::codes::coded("42809", format!("{name} is {what}, so it can't be {doing}: {hint}"))
}

/// The materialized views and tasks that read a table (`refusing_readers`, but not a stored view, which reads a table by name,
/// nor a link, which follows a rename and which a swap or a replace keeps by name, nor a workspace file, whose text names it).
pub(crate) async fn followed_by(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(refusing_readers(lake, name).await?.into_iter().filter(|r| !r.starts_with("view ") && link_of(r).is_none() && !file_label(r)).collect())
}

/// Refused while a table has followers (`followed_by`). `why` says what the followers keep, as the refusal words it.
pub(crate) async fn no_followers(lake: &Lake, name: &str, why: &str) -> Result<()> {
    let followers = followed_by(lake, name).await?;
    ensure!(followers.is_empty(), crate::codes::coded("2BP01", format!("{name} is followed by {}: {why}, so drop them first", followers.join(", "))));
    Ok(())
}

/// Is a dropped table kept to be undropped (ADR-043)? Not with PURGE, not a hidden table, and not with a retention of 0.
pub(crate) fn keeps(name: &str, meta: &TableMeta, purge: bool) -> bool { meta.retention_secs.map_or(KEEP_MS, |s| s * 1000) > 0 && !purge && !crate::sys::hidden(name) }

/// DDL's own records beside the kinds' (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "dt/", owner: "ddl", holds: "a dropped table, kept while it can be undropped (dt/name/at)" },
    crate::records::Prefix { prefix: FOLDER_USES, owner: "ddl", holds: "a folder a table uses: its own, a clone's share, a dropped one's kept (fu/folder/entry)" },
    crate::records::Prefix { prefix: DEPENDS, owner: "ddl", holds: "an object another reads or calls, and who (dep/name/entry, dep/%fn/name/entry, dep/%task/name/entry)" },
    crate::records::Prefix { prefix: DEFAULT_KEY, owner: "ddl", holds: "a database's default setting for a rename's readers, 'object' or 'name' (ALTER DATABASE d SET (binding = …))" },
    crate::records::Prefix { prefix: FORMAT_DEFAULTS_KEY, owner: "ddl", holds: "a database's default table and file format for a new table (ALTER DATABASE d SET (default_table_format = …))" },
    crate::records::Prefix { prefix: RELEASED, owner: "ddl", holds: "a registered table's folder its DROP handed back: its files are its engine's (rf/folder)" },
];

/// Where the folders tables use are recorded: `fu/{folder}/{entry}`, the entry `t/{name}` or `dt/{name}/{at}`.
pub(crate) const FOLDER_USES: &str = "fu/";

/// Where a registered table's folder its DROP handed back is recorded (`rf/{folder}`, `Released`): the folder's files are another
/// engine's, kept, until a register of its metadata takes the folder again (`write::kept_registered`).
pub(crate) const RELEASED: &str = "rf/";

/// The folders handed back (`RELEASED`), by `folder_part`.
pub(crate) const RELEASED_FOLDERS: Of<Released> = Of::new(RELEASED);

/// Who reads each object: `dep/{to}/{from}`, `to` a name the entry `from` (`q/shop.v`, `v/daily`, `k/feed`, `j/nightly`, `r/f`,
/// `ix/i`, `sh/s`, `t/orders`, which reads the parents its links name) reads, escaped as `folder_part`; `dep/%/{from}` for SQL
/// that won't parse. The value says how (`reads`, `source`, `target`, `writes`, `after`, `indexes`, `shares`, `references`,
/// `unparsed`, `calls`).
pub(crate) const DEPENDS: &str = "dep/";

/// Who calls each user function: `dep/%fn/{name}/{from}`, the key `calls` writes (`CALLS`). `folder_part` escapes every `%`, so no
/// table's key starts `dep/%fn/` and a function named as a table isn't that table's reader.
const CALLS: &str = "dep/%fn/";

/// Who runs after each task: `dep/%task/{name}/{from}`, the key `after` writes (`AFTER`): a task `from` (`j/`) or a materialized
/// view (`v/`) that runs after the task `name`. Like `CALLS`, its `%` is no table's.
const AFTER: &str = "dep/%task/";

/// The core's entries `depends_hook` reads: the kinds that read a table (`read_by`), and a table, which reads its links' parents.
const READ_KINDS: [&str; 9] = ["q/", "v/", "k/", "j/", "r/", "ix/", "sh/", "t/", crate::file_uses::USES];

/// The kinds an extension adds that say what their objects read (`Kind::lineage`): lineage's nodes beside the core's, with no
/// code here (the governance design's registry seam).
fn lineage_kinds(r: &Registry) -> impl Iterator<Item = &'static Kind> + '_ {
    r.find::<crate::kinds::Kinds>().into_iter().flat_map(|k| k.0.iter().copied()).filter(|k| k.lineage.is_some())
}

/// Every kind of entry that reads, by its prefix: the core's (`READ_KINDS`), then each kind that says what it reads.
fn read_kinds(r: &Registry) -> Vec<&'static str> {
    let mut out = READ_KINDS.to_vec();
    out.extend(lineage_kinds(r).map(|k| k.prefix).filter(|p| !READ_KINDS.contains(p)));
    out.dedup();
    out
}

/// Who reads what, kept with the entries by the catalog (`CatalogHook`): `readers` is one scan of a name's records.
pub fn depends_hook() -> crate::store::CatalogHook {
    crate::store::CatalogHook { name: "depends", reads: read_kinds, records: DEPENDS, derive: depends_records }
}

/// What an entry reads: its names with how, the tasks it runs after (as written), and the SQL texts that won't parse (`dep/%/`).
#[derive(Default)]
struct Reads {
    names: Vec<(String, &'static str)>,
    after: Vec<String>,
    unparsed: Vec<String>,
}

impl Reads {
    /// The relations a SQL text names, as `how` (`spmd::relations`, as `stored_name` keeps them): none for a query that names
    /// none, the text itself for SQL we can't read (`dep/%/`).
    fn sql(&mut self, sql: &str, how: &'static str) {
        match crate::spmd::relations(sql) {
            Some(names) => self.names.extend(names.iter().filter_map(|t| stored_name(t)).map(|t| (t, how))),
            None => self.unparsed.push(sql.to_string()),
        }
    }

    /// SQL that may write (a task's, a procedure's statement): the table it writes first, as `writes` (`depends_records` keeps
    /// the first how a name has, so a table it reads and writes is one `writes` record), then what it names as `reads` (`sql`).
    fn run(&mut self, sql: &str) {
        self.wrote(sql);
        self.sql(sql, "reads");
    }

    /// The tables a statement writes, as `writes`. (`write::parse` runs the write front: only here, never for a view's SQL)
    fn wrote(&mut self, sql: &str) {
        let (tables, _) = crate::write::parse(sql).and_then(|s| s.wrote()).unwrap_or_default();
        self.names.extend(tables.iter().filter_map(|t| stored_name(t)).map(|t| (t, "writes")));
    }

    /// What an extension's object says it reads and writes (`Kind::lineage`): what it writes first, as `run` keeps it, so a
    /// table it reads and writes is one `writes` record; then what it reads.
    fn uses(&mut self, uses: &[Uses]) {
        for u in uses {
            match u {
                Uses::Writes(t) => self.table(t, "writes"),
                Uses::Runs(sql) => self.wrote(sql),
                Uses::Reads(_) | Uses::Query(_) => {}
            }
        }
        for u in uses {
            match u {
                Uses::Reads(name) => self.table(name, "reads"),
                Uses::Query(sql) | Uses::Runs(sql) => self.sql(sql, "reads"),
                Uses::Writes(_) => {}
            }
        }
    }

    /// A table an entry names outright (an index's, a share's), as `how`: as `stored_name` keeps it.
    fn table(&mut self, table: &str, how: &'static str) {
        self.names.extend(stored_name(table).map(|t| (t, how)));
    }
}

/// What an entry reads, and how (`Reads`): a view's or stored view's relations by `spmd::relations`; a materialized view's
/// source and its tasks it runs after, and a task's source and target as written; a scheduled task's SQL (what it writes, and
/// what it reads), its `WHEN` and its `AFTER` tasks; a function's body (a macro's as `SELECT` of it, a table function's as a
/// query, a procedure's statement by statement; a Python one reads nothing we can see); an index's and a share's tables; and
/// what an extension's object says it reads and writes (`Kind::lineage`, `extension_reads`). None for any other entry, or one
/// that won't decode.
fn read_by(entry: &str, value: &[u8]) -> Option<Reads> {
    let mut r = Reads::default();
    if let Some(child) = entry.strip_prefix("t/") {
        if crate::sys::hidden(child) || !std::str::from_utf8(value).is_ok_and(|s| s.contains(r#""references":"#)) {
            return None; // (a hidden table, and most tables: no FOREIGN KEY, no parse)
        }
        let l: Linked = serde_json::from_slice(value).ok()?;
        for (parent, _) in l.constraints.iter().filter(|c| c.is_link()).filter_map(|c| c.references.as_ref()) {
            if parent != child {
                r.table(parent, "references");
            }
        }
    } else if entry.starts_with(crate::file_uses::USES) {
        let d: crate::file_uses::Declared = serde_json::from_slice(value).ok()?;
        for u in &d.uses {
            r.table(&u.name, "declares"); // (a measure's view: the file reads the view)
        }
    } else if entry.starts_with("k/") {
        let t: crate::tasks::Task = serde_json::from_slice(value).ok()?;
        r.names = vec![(t.source, "source"), (t.target, "target")];
    } else if entry.starts_with("v/") {
        let v: crate::views::View = serde_json::from_slice(value).ok()?;
        r.names.push((v.source, "source"));
        r.after = v.rerun.map(|rr| rr.moves.after).unwrap_or_default();
        r.sql(&v.sql, "reads");
    } else if entry.starts_with("q/") {
        let q: StoredView = serde_json::from_slice(value).ok()?;
        r.sql(&q.sql, "reads");
    } else if entry.starts_with("j/") {
        let t: crate::runs::Task = serde_json::from_slice(value).ok()?;
        if let crate::runs::Runs::Sql(sql) = t.runs() {
            r.run(sql); // (an extension's job reads no SQL of its own: its text is `EXTENSION JOB`, so no table is read by it)
        }
        r.after = t.after;
        if let Some(when) = &t.when {
            r.sql(when, "reads");
        }
    } else if entry.starts_with("r/") {
        let f: crate::expander::Routine = serde_json::from_slice(value).ok()?;
        if f.language != "python" {
            match f.kind {
                crate::expander::Kind::Macro => r.sql(&format!("SELECT {}", f.body), "reads"), // (an expression)
                crate::expander::Kind::Table => r.sql(&f.body, "reads"),
                crate::expander::Kind::Procedure => {
                    for statement in crate::routines::split(&f.body) {
                        r.run(&statement);
                    }
                }
            }
        }
    } else if entry.starts_with("ix/") {
        let i: crate::index::Index = serde_json::from_slice(value).ok()?;
        r.table(&i.table, "indexes");
    } else if entry.starts_with("sh/") {
        let s: crate::shares::Share = serde_json::from_slice(value).ok()?;
        for t in &s.tables {
            r.table(&t.table, "shares");
        }
    } else {
        return extension_reads(crate::registry::get(), entry, value);
    }
    Some(r)
}

/// What an extension's object reads and writes (`read_by`), by its kind's own word (`Kind::lineage`) on the definition the
/// catalog keeps for it as JSON. None for an entry of no such kind, or one that won't decode.
fn extension_reads(r: &Registry, entry: &str, value: &[u8]) -> Option<Reads> {
    let lineage = lineage_kinds(r).find(|k| entry.starts_with(k.prefix))?.lineage?;
    let mut reads = Reads::default();
    reads.uses(&lineage(&serde_json::from_slice(value).ok()?));
    Some(reads)
}

/// A table's constraints as `read_by` needs them: its links name the parents it reads.
#[derive(Deserialize)]
struct Linked {
    #[serde(default)]
    constraints: Vec<crate::table_record::Constraint>,
}

/// The SQL an entry runs, as its kind keeps it: a view's, a stored view's, a task's (`j/`, `k/`). None for any other entry.
fn sql_of(entry: &str, value: &[u8]) -> Option<String> {
    if entry.starts_with("v/") {
        serde_json::from_slice::<crate::views::View>(value).ok().map(|v| v.sql)
    } else if entry.starts_with("q/") {
        serde_json::from_slice::<StoredView>(value).ok().map(|q| q.sql)
    } else if entry.starts_with("j/") {
        serde_json::from_slice::<crate::runs::Task>(value).ok().and_then(|t| if let crate::runs::Runs::Sql(sql) = t.runs() { Some(sql.to_string()) } else { None })
    } else if entry.starts_with("k/") {
        serde_json::from_slice::<crate::tasks::Task>(value).ok().map(|t| t.sql)
    } else {
        None
    }
}

/// The user functions an entry's SQL calls (`Mentioned::functions`: each by the last part of its name, lower-cased), but the
/// engine's own (`engine::own_functions`: a view calling one of them has no `calls` edge to keep). A view, stored view,
/// materialized view or task (`j/`, `k/`) with SQL.
fn calls_of(entry: &str, value: &[u8]) -> Vec<String> {
    let Some(sql) = sql_of(entry, value) else { return vec![] };
    crate::mentioned::Mentioned::of_text(&sql, true).map(|m| m.functions.into_iter().filter(|f| !crate::engine::own_functions().contains(f)).collect()).unwrap_or_default()
}

/// A table name a query reads, as the records keep it: one or two parts as `local_in` makes them (`public.t` is `t`), three
/// as they are (`lake.s.t`), four or more never.
fn stored_name(name: &str) -> Option<String> {
    if name.matches('.').count() == 2 { Some(name.to_string()) } else { local_in("", name) }
}

/// The stored names that table `local` is read by in lake `lake`: its own, and its name with the lake's (`t` and
/// `memory.public.t`, `s.t` and `memory.s.t`).
fn spellings(lake: &str, local: &str) -> Vec<String> {
    let (s, t) = split(local);
    vec![local.to_string(), format!("{lake}.{s}.{t}")]
}

/// `entry`'s records (`dep/`): one per name it reads (the first how kept for one it reads twice), one `after` record per task
/// it runs after, `dep/%/` when its SQL won't parse, and one `calls` record per user function its SQL calls.
fn depends_records(entry: &str, value: &[u8]) -> Vec<(String, Vec<u8>)> {
    let Some(r) = read_by(entry, value) else { return vec![] };
    let mut uses: Vec<(String, &str)> = r.names.into_iter().map(|(n, how)| (format!("{DEPENDS}{}/{entry}", folder_part(&n)), how)).collect();
    uses.extend(r.after.iter().map(|a| (format!("{AFTER}{}/{entry}", folder_part(a)), "after")));
    if !r.unparsed.is_empty() {
        uses.push((format!("{DEPENDS}%/{entry}"), "unparsed")); // (not `folder_part`ed: a bare `%` is no name's)
    }
    uses.extend(calls_of(entry, value).into_iter().map(|f| (format!("{CALLS}{}/{entry}", folder_part(&f)), "calls")));
    let mut seen = std::collections::BTreeSet::new();
    uses.into_iter().filter(|(key, _)| seen.insert(key.clone())).map(|(key, how)| (key, json(&how))).collect()
}

/// The folders each table entry uses (redesign step 5, piece 10c), kept with the entries by the catalog
/// (`store::CatalogHook`): a live table's own folder and its shares, and a dropped one's kept to be undropped (its own, its
/// sources', its changed rows' old versions'). So a new table's folder check reads one folder's records, not every table.
pub fn folder_hook() -> crate::store::CatalogHook {
    crate::store::CatalogHook { name: "folders", reads: |_| vec!["t/", "dt/"], records: FOLDER_USES, derive: folder_records }
}

/// `entry`'s folder records: `fu/{folder}/{entry}`, its use as the value (`own`, `shares`, `kept`). One folder a table uses
/// twice is one record, the first use's.
fn folder_records(entry: &str, value: &[u8]) -> Vec<(String, Vec<u8>)> {
    #[derive(Deserialize)]
    struct Places {
        #[serde(default)]
        folder: Option<String>,
        #[serde(default)]
        shares: Vec<String>,
    }
    #[derive(Deserialize)]
    struct Kept {
        meta: Places,
        #[serde(default)]
        deleted: Option<Places>,
    }
    let uses: Vec<(String, &str)> = if let Some(name) = entry.strip_prefix("t/") {
        let Ok(p) = serde_json::from_slice::<Places>(value) else { return vec![] };
        std::iter::once((p.folder.unwrap_or_else(|| name.to_string()), "own")).chain(p.shares.into_iter().map(|f| (f, "shares"))).collect()
    } else if let Some(rest) = entry.strip_prefix("dt/") {
        let name = rest.rsplit_once('/').map_or(rest, |(n, _)| n);
        let Ok(d) = serde_json::from_slice::<Kept>(value) else { return vec![] };
        let deleted = d.deleted.map(|m| m.folder.unwrap_or_else(|| crate::sys::deleted(name)));
        std::iter::once(d.meta.folder.unwrap_or_else(|| name.to_string())).chain(d.meta.shares).chain(deleted).map(|f| (f, "kept")).collect()
    } else {
        return vec![];
    };
    let mut out: Vec<(String, Vec<u8>)> = vec![];
    for (folder, how) in uses {
        let key = format!("{FOLDER_USES}{}/{entry}", folder_part(&folder));
        if !out.iter().any(|(k, _)| *k == key) {
            out.push((key, json(&how)));
        }
    }
    out
}

/// A folder's name as one part of a record's key: `/` and `%` escaped, so one folder's records never start another's.
fn folder_part(folder: &str) -> String { folder.replace('%', "%25").replace('/', "%2F") }

/// `folder_part`'s inverse. `%2F` first: an escaped `%` is `%25`, and no `%2F` starts inside one (`%252F` is `%2F`, not `/`).
pub(crate) fn folder_unpart(part: &str) -> String { part.replace("%2F", "/").replace("%25", "%") }

/// The tables that use `folder`, and how: its records where the catalog keeps them (`folder_hook`), else from every table
/// (a lake a guest leads: `pondra sql`).
pub async fn folder_used(lake: &Lake, folder: &str) -> Result<Vec<(String, Use)>> {
    if !lake.cat.records_kept() {
        return Ok(folder_users(lake).await?.remove(folder).unwrap_or_default());
    }
    let from = format!("{FOLDER_USES}{}/", folder_part(folder));
    let to = format!("{FOLDER_USES}{}0", folder_part(folder));
    let mut used: Vec<(String, Use)> = lake.cat.scan::<String>(&from, &to).await?.into_iter().map(|(k, how)| {
        let entry = &k[from.len()..];
        let name = match (entry.strip_prefix("t/"), entry.strip_prefix("dt/")) {
            (Some(n), _) => n,
            (_, Some(rest)) => rest.rsplit_once('/').map_or(rest, |(n, _)| n),
            _ => entry,
        };
        (name.to_string(), match how.as_str() { "own" => Use::Own, "shares" => Use::Shares, _ => Use::Kept })
    }).collect();
    if let Some(r) = lake.cat.get::<Released>(&released_key(folder)).await? {
        used.push((r.name, Use::Released));
    }
    Ok(used)
}

/// A registered table's folder its DROP handed back (`rf/{folder}`, `RELEASED`): the table that held it, and when it was handed back.
/// Its files are another engine's: the orphan sweep never takes them, a new table never gets the folder (`free_folder`), and a
/// register of its metadata takes it again (`kept_registered`).
#[derive(Serialize, Deserialize)]
pub(crate) struct Released {
    pub name: String,
    pub at_ms: u64,
}

/// The record that holds `folder` handed back (`Released`).
pub(crate) fn released_key(folder: &str) -> String { RELEASED_FOLDERS.key(&folder_part(folder)) }

/// A table's entries set aside as a drop sets them (leader, under the lock): kept to be undropped when `kept`, as `dt/` with
/// its changed rows' old versions; taken out of every share (`shares::tables_moved`). The caller's commit deletes the table's own
/// entries and its published states (`outside::Copies`), and deletes their objects after it: until then other engines still
/// find the table's copies, so nothing is unpublished here. Returns the puts, and the shares it left. An own table (`TableMeta::kept_by`)
/// not kept is set aside too, for none (`keep_ms` 0, I9e): the next round deletes its folder whole (`tier::expire_with`), and until then
/// its entry keeps the folder from a new table. `given`: ALTER TABLE … SET USING keeps the entry the table had (I12a, `give_out`), marked so (`Dropped::given`).
/// `purge`: the drop's PURGE (`Dropped::purge`), which a registered table's expiry needs to tell a hand-back from a delete.
/// `by`: whose statement it is (`Dropped::by`).
pub(crate) async fn set_aside(lake: &Lake, name: &str, meta: &TableMeta, kept: bool, given: bool, purge: bool, by: &str) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>, Option<String>)> {
    let mut puts = vec![];
    let mut aside = None;
    if kept || meta.kept_by().is_some() {
        let mut at_ms = crate::log::now_ms();
        // (a name set aside twice in one millisecond, a replace and then a drop: the second takes the next, else its put
        // would take the first's key, and that copy would be gone with nothing said. Every writer of `dt/` holds the lake's
        // lock from here to its commit, so no other takes the key between; one write sets a name aside once: a transaction's
        // drops are each a live table of its own name, `txn::write_changes`)
        while lake.cat.get_raw(&format!("dt/{name}/{at_ms:020}")).await?.is_some() {
            at_ms += 1;
        }
        let keep_ms = if kept { meta.retention_secs.map_or(KEEP_MS, |s| s * 1000) } else { 0 }; // (I9e: an own table purged)
        let deleted = lake.cat.get::<TableMeta>(&table_key(&crate::sys::deleted(name))).await?;
        let key = format!("dt/{name}/{at_ms:020}");
        puts.push((key.clone(), json(&Dropped { at_ms, keep_ms, meta: meta.clone(), deleted, by: by.to_string(), given, purge })));
        aside = Some(key);
    }
    let (unshared, from) = crate::shares::tables_moved(lake, &[(name, None)]).await?; // (UNDROP doesn't share it again)
    puts.extend(unshared);
    Ok((puts, from, aside))
}

/// The name a table set aside at `key` (`dt/{name}/{at}`) had when it was.
pub(crate) fn aside_name(key: &str) -> Option<&str> { key.strip_prefix("dt/")?.rsplit_once('/').map(|(name, _)| name) }

/// A drop's answer, with the shares it took the table out of.
pub(crate) fn left_shares(mut out: Value, shares: Vec<String>) -> Value {
    if !shares.is_empty() {
        out["unshared"] = j!(shares);
    }
    out
}

/// How long a table's past is kept unless its `retention` says: read as it was, or undropped.
pub const KEEP_MS: u64 = 7 * 24 * 3_600_000; // (7 days, as Delta keeps a table's past; a day before 2026-11-08)

/// A dropped table, kept while it can be undropped (`dt/{name}/{at_ms}`, ADR-043): its entries as
/// they were when it was dropped, every row in files. `tier::expire` lets it go after `keep_ms`;
/// until then its files are in use (`tier::collect_orphans`) and its folder taken (`free_folder`). An own table's folder goes whole
/// then (`tier::expire_with`, I9e); one purged is kept for none (`set_aside`).
#[derive(Serialize, Deserialize)]
pub struct Dropped {
    pub at_ms: u64,
    pub keep_ms: u64,
    pub meta: TableMeta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted: Option<TableMeta>, // (its changed rows' old versions: `{t}$deleted`)
    /// Who dropped it (`Principal::user`; empty: a release before 2026-11-08 kept it).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub by: String,
    /// Kept aside by ALTER TABLE … SET USING (I12a, `give_out`): the table is there still, its format's now, and what it was before reads
    /// this (`past::table`, I12b); never UNDROP (`undrop`) nor `pondra.dropped`, and its folder is the live table's (`tier::expire_with`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub given: bool,
    /// Dropped with PURGE: a registered table's folder is then deleted whole at its expiry, not handed back (`RELEASED`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub purge: bool,
}

/// Table `name`'s newest drop, while it keeps the table's folder with whatever is written in it now: kept to be undropped till its
/// time (its expiry deletes only what was written by its end, `tier::own_folder_gone`), or a registered table's, handed back as it
/// is at its expiry (no PURGE). A purge's, or one past its time, doesn't (None). What a give-out kept aside is the live table's past
/// (`Dropped::given`), never a drop's.
pub(crate) async fn keeping_folder(lake: &Lake, name: &str) -> Result<Option<Dropped>> {
    let now = crate::log::now_ms();
    let newest = drops_of(lake, name).await?.pop().map(|(_, d)| d);
    Ok(newest.filter(|d| !d.given && (now < d.at_ms.saturating_add(d.keep_ms) || (d.meta.registered && !d.purge))))
}

/// Table `name`'s drops kept (`dt/{name}/{at}`), by key: oldest first.
async fn drops_of(lake: &Lake, name: &str) -> Result<Vec<(String, Dropped)>> {
    lake.cat.scan::<Dropped>(&format!("dt/{name}/"), &format!("dt/{name}0")).await
}

/// Every dropped table still kept: (its name, what was kept), oldest first for each name.
pub async fn dropped(lake: &Lake) -> Result<Vec<(String, Dropped)>> {
    Ok(lake.cat.scan::<Dropped>("dt/", "dt0").await?.into_iter().map(|(k, d)| (k[3..].rsplit_once('/').map_or(&k[3..], |(n, _)| n).to_string(), d)).collect())
}

/// `retention = '7 days'`: in seconds ('0 seconds' keeps nothing).
pub fn retention(text: &str) -> Result<u64> {
    match crate::runs::every(text) {
        Ok(crate::runs::Every::Seconds(s)) => Ok(s),
        _ if text.split_whitespace().next().is_some_and(|n| n.parse() == Ok(0u64)) => Ok(0),
        _ => bail!(crate::codes::coded("22023", format!("retention: a time such as '7 days', '12 hours' or '0 seconds', not {text:?}"))),
    }
}

/// `UNDROP TABLE t`: the table dropped last under that name, back as it was. It reads the log from
/// now on (its rows went to files when it was dropped; the log since may hold another table's of
/// its name). Refused while something else has the name: rename that first. An own table's drop past its time isn't brought back:
/// its folder is being deleted (I9e).
pub(crate) async fn undrop(lake: &Lake, name: &str, by: &crate::auth::Principal) -> Result<Value> {
    let taken = lake.cat.get::<TableMeta>(&table_key(name)).await?.is_some() || lake.cat.get::<StoredView>(&query_key(name)).await?.is_some()
        || lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some();
    if taken {
        return Err(crate::codes::coded("42P07", format!("{name} exists: rename it (ALTER TABLE {name} RENAME TO …), then UNDROP TABLE {name}")));
    }
    let mut kept = drops_of(lake, name).await?;
    let now = crate::log::now_ms();
    kept.retain(|(_, d)| !d.given && (d.meta.kept_by().is_none() || now < d.at_ms.saturating_add(d.keep_ms))); // (an own table's past its time: `tier::expire_with` deletes its folder, I9e; what a give-out kept aside is the live table's past, I12a)
    let Some((key, mut d)) = kept.pop() else {
        if crate::undrop::has(lake, "external table", name).await? {
            return Box::pin(crate::undrop::undrop(lake, "external table", name, by)).await; // (DROP TABLE drops one too)
        }
        return Err(crate::codes::coded("42P01", format!("no dropped table {name} is kept (pondra.dropped lists those that are)")));
    };
    names_kept(lake).await?;
    let at = lake.visible();
    crate::outside::forget(lake, d.meta.folder(name)); // (its Delta log went with the drop: published again from version 0)
    let mut notes = vec![];
    for c in d.meta.links() {
        let Some((parent, _)) = c.references.as_ref() else { continue };
        if parent != name && lake.cat.get::<TableMeta>(&table_key(parent)).await?.is_none() {
            notes.push(format!("{name}'s constraint {} references {parent}, which isn't there: no row holds its keys until a table {parent} is made (or ALTER TABLE {name} DROP CONSTRAINT {})", c.name, c.name));
        }
    }
    // (while it was gone nothing kept its rows' keys in their parents, nor its keys for those that named it: each comes back checked
    // on its own writes alone)
    for c in d.meta.constraints.iter_mut().filter(|c| c.is_link() && c.enforced) {
        (c.enforced, c.held) = (false, Default::default());
        notes.push(format!("{name}'s constraint {0} is back NOT ENFORCED: rows may name keys that went meanwhile (ALTER TABLE {name} ALTER CONSTRAINT {0} ENFORCED looks at them all, and enforces it again)", c.name));
    }
    d.meta.kept_for = None;
    let mut puts = vec![];
    for (t, meta) in [(name.to_string(), Some(d.meta)), (crate::sys::deleted(name), d.deleted)] {
        if let Some(mut meta) = meta {
            meta.takes_name(at); // (the log under its name since it was dropped is another table's)
            puts.push((table_key(&t), json(&meta)));
        }
    }
    lake.cat.commit(puts, &[key]).await?;
    crate::outside::publish_all(lake).await?; // (other engines see it again, if it published)
    Ok(match notes.is_empty() {
        true => j!({"table": name, "undropped": true}),
        false => j!({"table": name, "undropped": true, "notice": notes.join("; ")}),
    })
}

/// `CREATE TABLE c CLONE t`: a table whose files are t's as they are now, none copied. Its rows in
/// the log go to files first; then c lists t's files (and its changed rows' old versions') where
/// they are, and writes its own to a folder of its own. Files in another table's folder are never
/// deleted by expiry, only by the orphan sweep once no table lists them (`TableMeta::shares`), so
/// t's merges, a drop of t, or c's own merges free nothing the other still reads. It isn't
/// published (Delta and Iceberg name files under a table's folder), and its past starts now.
async fn clone(lake: &Lake, name: &str, from: &str) -> Result<Value> {
    let from = local(lake, from).ok_or_else(|| crate::codes::coded("0A000", format!("{from} is an attached lake's, and a clone is of a table in this lake: copy it, CREATE TABLE … AS SELECT * FROM {from}")))?;
    let taken = lake.cat.get::<TableMeta>(&table_key(name)).await?.is_some() || lake.cat.get::<StoredView>(&query_key(name)).await?.is_some()
        || lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some();
    ensure!(!taken, "{name} exists already");
    let source = lake.cat.get::<TableMeta>(&table_key(&from)).await?.ok_or_else(|| anyhow::anyhow!("no table {from}"))?;
    if let Some(f) = source.kept_by() {
        return Err(TableMeta::kept_elsewhere(&from, f, "a clone shares its files, which only that format's metadata lists"));
    }
    ensure!(!crate::sys::hidden(&from), crate::codes::coded("42809", format!("{from} is a hidden table")));
    names_kept(lake).await?;
    let deleted = crate::sys::deleted(&from);
    let _held = still(lake, &[from.clone(), deleted.clone()]).await?; // (every row before the clone is in it)
    let (at, now) = (lake.visible(), crate::log::now_ms());
    let mut puts = vec![];
    for (source, target) in [(from.clone(), name.to_string()), (deleted.clone(), crate::sys::deleted(name))] {
        let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(&source)).await? else { continue };
        let folder = m.folder(&source).to_string();
        m.shares.push(folder);
        m.shares.sort();
        m.shares.dedup();
        m.folder = free_folder(lake, &target).await?;
        m.takes_name(at); // (its log under the name starts now: t's `made` is before it)
        m.publish.clear();
        m.garbage.clear(); // (the source's to delete, not ours)
        m.garbage_deletes.clear();
        m.replaced.clear();
        m.in_place_of = None; // (a clone's past starts at the clone)
        m.marks = Some(crate::log::new_marks()); // (its producers start over: `log::mark_name`)
        m.object_id = Default::default(); // (a new object: the write gives it its own id, from its new marks)
        m.kept_for = None; // (no key names the clone: its source's keys name its source; a clone of a child is one more child of parents already marked)
        if source == from {
            m.past_from = (!crate::tier::upsert(&m)).then_some((at, now)); // (a keyed one's past begins at its first round: `tier::keeps_past`)
            // (its checks are its own: counted under ids of their own, its whole-table rules' totals from the rows it starts with,
            // which are t's now, none coming)
            m.expect.iter_mut().for_each(|e| e.id = uuid::Uuid::new_v4().to_string());
            m.unproven.iter_mut().for_each(|(_, id)| *id = uuid::Uuid::new_v4().to_string()); // (a VALIDATE under way on the source never takes the clone's marks for its own)
            let rows = m.to_rules()?.schema;
            for e in &m.expect {
                puts.extend(crate::views::rule_table(lake, e, &rows, Some(&from)).await?);
            }
        }
        puts.push((table_key(&target), json(&m)));
    }
    lake.cat.commit(puts, &[]).await?;
    Ok(j!({"table": name, "cloned": from}))
}

/// `tables`' rows all in files, and no more coming until the hold is dropped, for a statement that
/// moves their entries (rename, swap, drop, clone). Their rows go to files while appends still go
/// in; then their appends are held (`Sequencer::hold`: a node sends them again, to whichever table
/// has the name then) and the rows that came meanwhile go to files too. Looking at the log again
/// instead left a row sequenced between the last look and the statement's commit under a name no
/// table read, and refused the statement while writers kept up.
pub(crate) async fn still(lake: &Lake, tables: &[String]) -> Result<crate::log::Hold> {
    to_files(lake, tables).await?;
    let Some(crate::log::To::Local(seq)) = lake.to.get() else { bail!("a table's entry is moved by the leader") };
    let hold = seq.hold(tables).await?;
    to_files(lake, tables).await?;
    Ok(hold)
}

/// Send `tables`' rows in the log to files, up to its end now.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn to_files<'a>(lake: &'a Lake, tables: &'a [String]) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(to_files_body(lake, tables))
}

/// `to_files`'s body, as its box polls it.
async fn to_files_body(lake: &Lake, tables: &[String]) -> Result<()> {
    for t in tables {
        crate::tier::all_to_files(lake, t, lake.visible(), &["here".to_string()], "here").await?;
    }
    Ok(())
}

/// `ALTER TABLE name SET USING format` (I12a; the leader's: `write::apply_once`, from `write::set_using`): table `name` given to `format`,
/// which keeps its versions from now on, in one commit, in three steps so writers of other tables don't wait for the long one (12-14
/// audit L2). First, under the lake's `lock`, its rows in the log go to files with its appends held (`still`), its changes become
/// position-delete files (`tier::purge`, as `iceberg::up_to_date` does before a load) and the lake is raised (`write::own_tables`):
/// `give_ready`. Then, without the lock or the hold (a writer that submits under the lock would wait for that hold for ever, and the lock
/// with it: L1's review), its format writes its first metadata of the files (`TableFormat::given`: every file's, the long part):
/// `give_written`. Last, under the lock again, its appends held again till the end: if the table is as it was read, the commit; else
/// (a write's rows, a tiering or a merge of it meanwhile) the first two again, under the lock this time, as a busy table's must be
/// (`give_committed`). The commit, if it still may be given, points the entry at that metadata (`ext`), lists none of Pondra's files in
/// it, makes it anew at the log's version when its metadata was written (`made`: its snapshot's id and time; its rows were those till
/// the commit), and keeps the entry it had aside with its `$deleted` (`set_aside`, `Dropped::given`; for its retention, `keeps`): a
/// moment before reads it (`past::table`, I12b) and what it names stays while it is kept (`tier::own_orphans`, I12b). The same entry
/// otherwise: its grants, tags, comments, meaning and column ids (its Iceberg field ids, `iceberg::fields`) stay. Given already:
/// unchanged (a retry, or one another give-out beat, at any of its looks: `to_give`). Refused by name: `given_refused`. A resend finds
/// it given, so it takes no once-mark.
pub(crate) async fn give_out(lake: &Lake, lock: &crate::lake_lock::LakeLock, name: &str, format: &str, by: &str) -> Result<Value> {
    let giving = match give_ready(lake, lock, name, format).await? {
        std::ops::ControlFlow::Continue(giving) => giving,
        std::ops::ControlFlow::Break(out) => return out,
    };
    let written = give_written(lake, name, format, &giving).await?;
    give_committed(lake, lock, name, format, giving, written, by).await
}

/// A table `give_out` gives, as its look under the lake's lock and its appends' hold left it (`give_read`): its entry, and the bytes
/// of its entry and its `$deleted`'s then, which its commit finds unchanged or gives it again.
pub(crate) struct Giving {
    meta: TableMeta,
    raw: Option<bytes::Bytes>,
    raw_deleted: Option<bytes::Bytes>,
}

/// The first metadata a give-out's format wrote of a table's files (`give_written`), at `path`, made at the log's version and time
/// `made`.
pub(crate) struct Written {
    path: String,
    made: (u64, u64),
}

/// The tables a give-out holds the appends of: `name` and its `$deleted`.
fn given_tables(name: &str) -> [String; 2] { [name.to_string(), crate::sys::deleted(name)] }

/// `give_out`'s first step: its looks before the lock (`to_give`, `given_refused`), then `give_read` under the lock and the hold, both
/// let go after.
pub(crate) async fn give_ready(lake: &Lake, lock: &crate::lake_lock::LakeLock, name: &str, format: &str) -> Result<std::ops::ControlFlow<Result<Value>, Giving>> {
    use std::ops::ControlFlow::{Break, Continue};
    let meta = match to_give(name, format, lake.cat.get::<TableMeta>(&table_key(name)).await?) {
        Continue(meta) => meta,
        Break(out) => return Ok(Break(out)),
    };
    given_refused(lake, name, &meta, format).await?;
    giver(name, format)?;
    let _guard = lock.lock().await;
    let _held = still(lake, &given_tables(name)).await?; // (its appends wait, then go again: in the next step's gap, before the commit)
    give_read(lake, name, format).await
}

/// Under the lake's lock with table `name`'s appends held: every change's old rows as delete files (`retain_ms` MAX lets none of
/// `$deleted` go here: the entry kept aside reads it), the lake raised for it (`write::own_tables`), and the table read as it is then.
async fn give_read(lake: &Lake, name: &str, format: &str) -> Result<std::ops::ControlFlow<Result<Value>, Giving>> {
    use std::ops::ControlFlow::{Break, Continue};
    let (key, deleted) = (table_key(name), crate::sys::deleted(name));
    crate::tier::purge(lake, name, &["here".to_string()], "here", u64::MAX, true).await?;
    crate::write::own_tables(lake).await?;
    let (raw, raw_deleted) = (lake.cat.get_raw(&key).await?, lake.cat.get_raw(&table_key(&deleted)).await?);
    let meta = match to_give(name, format, lake.cat.get::<TableMeta>(&key).await?) {
        Continue(meta) => meta,
        Break(out) => return Ok(Break(out)),
    };
    ensure!(!crate::tier::unpurged(lake, name, &meta).await?, crate::codes::coded("40001", format!("{name}'s changes are still being written as delete files: run ALTER TABLE {name} SET USING {format} again")));
    Ok(Continue(Giving { meta, raw, raw_deleted }))
}

/// `give_out`'s second step, the long one, without the lake's lock: `format`'s first metadata of the table's files as `giving` read
/// them, put at a fresh name (one that doesn't commit is left for its folder's orphan pass).
pub(crate) async fn give_written(lake: &Lake, name: &str, format: &str, giving: &Giving) -> Result<Written> {
    let made = (lake.visible(), crate::log::now_ms());
    let (path, bytes) = giver(name, format)?(lake, name, &giving.meta, made).await?;
    lake.put(&path, bytes).await?;
    Ok(Written { path, made })
}

/// The format's give-out (`TableFormat::given`), or the refusal of a build without one.
#[allow(clippy::type_complexity)]
fn giver(name: &str, format: &str) -> Result<for<'a> fn(&'a Lake, &'a str, &'a TableMeta, (u64, u64)) -> futures::future::BoxFuture<'a, Result<(String, Vec<u8>)>>> {
    crate::table_formats::named(format).and_then(|f| f.given).ok_or_else(|| crate::codes::coded("0A000", format!("ALTER TABLE {name} SET USING {format}: this build gives no table to {format}")))
}

/// `give_out`'s last step, under the lake's lock with the table's appends held till its end: the commit, of what `written` wrote if
/// the table is as `giving` read it, else of the first two steps again, here.
pub(crate) async fn give_committed(lake: &Lake, lock: &crate::lake_lock::LakeLock, name: &str, format: &str, giving: Giving, written: Written, by: &str) -> Result<Value> {
    use std::ops::ControlFlow::{Break, Continue};
    let (key, deleted) = (table_key(name), crate::sys::deleted(name));
    let _guard = lock.lock().await;
    let _held = still(lake, &given_tables(name)).await?; // (till the commit: appends that come then go again and are refused, `log::kept`)
    if let Break(out) = to_give(name, format, lake.cat.get::<TableMeta>(&key).await?) {
        return out; // (another give-out's commit, or a DROP, meanwhile)
    }
    let same = lake.cat.get_raw(&key).await? == giving.raw && lake.cat.get_raw(&table_key(&deleted)).await? == giving.raw_deleted;
    let (meta, Written { path, made }) = match same {
        true => (giving.meta, written),
        false => {
            // (changed in its gap: given again, its files' metadata written under the lock this time)
            let giving = match give_read(lake, name, format).await? {
                Continue(giving) => giving,
                Break(out) => return out,
            };
            let written = give_written(lake, name, format, &giving).await?;
            (giving.meta, written)
        }
    };
    given_refused(lake, name, &meta, format).await?; // (what may list, follow, share or index it, made meanwhile)
    let (mut puts, _, aside) = set_aside(lake, name, &meta, keeps(name, &meta, false), true, false, by).await?;
    let mut own = meta.clone();
    own.ext = Some(crate::table_record::Spec { format: format.into(), urls: vec![path], options: Default::default() });
    // (its files are its format's now: the entry kept aside keeps what Pondra's named, its garbage too)
    own.files.clear();
    own.sealed = None;
    own.replaced.clear();
    own.versions.clear();
    own.garbage.clear();
    own.garbage_deletes.clear();
    own.purges.clear();
    own.sketch.clear();
    own.changed = false;
    own.shadows = false;
    own.past_from = None;
    own.made = Some(made);
    own.in_place_of = aside;
    puts.push((key, json(&own)));
    lake.cat.commit(puts, &[table_key(&deleted)]).await?;
    crate::table_formats::hint_own(lake, name); // (its published hint names `v{n}`: this names its own metadata now)
    Ok(j!({"table": name, "kept_by": format, "version": made.0}))
}

/// `give_out`'s look at table `name` as it is (`meta`): to go on with its entry, or its answer (`Break`): none, given to `format`
/// already (unchanged), or kept by another format.
fn to_give(name: &str, format: &str, meta: Option<TableMeta>) -> std::ops::ControlFlow<Result<Value>, TableMeta> {
    use std::ops::ControlFlow::{Break, Continue};
    let Some(meta) = meta else { return Break(Err(crate::codes::coded("42P01", format!("no table {name}")))) };
    match meta.kept_by().map(str::to_string) {
        Some(f) if f == format => Break(Ok(j!({"table": name, "unchanged": true}))),
        Some(f) => Break(Err(TableMeta::kept_elsewhere(name, &f, &format!("ALTER TABLE … SET USING {format} gives only Pondra's own tables")))),
        None => Continue(meta),
    }
}

/// Why table `name` (`meta`, its entry) can't be given to `format` yet (I12a, `give_out`), by name, before anything is written: Pondra's own
/// tables and a view's (a materialized view's own table, a topic's feed: `table_only`); what the table it would be doesn't take
/// (`write::not_taken`, CREATE … USING's list); a branch's tables; struct files still to check; and what lists, follows, shares or indexes
/// its Pondra files (a clone, a view or task kept from its log, a share, an index).
async fn given_refused(lake: &Lake, name: &str, meta: &TableMeta, format: &str) -> Result<()> {
    let refused = |what: &str| TableMeta::given_elsewhere(name, format, what);
    if crate::sys::hidden(name) {
        return Err(refused("it is Pondra's own"));
    }
    table_only(lake, name, &format!("given to {format}")).await?;
    let takes = crate::write::Takes::of(meta);
    if let Some(what) = crate::write::not_taken(&takes) {
        // (R1: CREATE's words, and a keyed table's name MERGE INTO, which a table Iceberg keeps refuses too: `TableMeta::rules`; L1's answer 1)
        return Err(refused(&match takes.key {
            true => format!("{what}, nor is MERGE INTO, which would change its rows by key"),
            false => what.to_string(),
        }));
    }
    if let Some(what) = crate::write::column_not_taken(meta) {
        return Err(refused(&what)); // (CREATE's words, 12-14 audit M2)
    }
    if crate::branch::is_clone(lake).await? {
        return Err(refused("a branch's tables are its base's: ALTER it in the base")); // (R1: the give-out's own words; CREATE keeps its own)
    }
    if crate::tier::unchecked(meta) {
        return Err(refused("its struct columns' files wait to be checked for their fields' ids, which tiering does (CHECKPOINT does it now)"));
    }
    if !meta.shares.is_empty() {
        return Err(refused(&format!("it is a clone, whose files are partly another table's: give out a copy (CREATE TABLE … USING {format} AS SELECT * FROM {name})")));
    }
    let others: Vec<String> = folder_used(lake, meta.folder(name)).await?.into_iter().filter(|(n, _)| n != name).map(|(n, _)| n).collect();
    if !others.is_empty() {
        return Err(refused(&format!("{} list its files too (a clone of it, or one dropped and kept to be undropped), which its format would let go", others.join(", "))));
    }
    no_followers(lake, name, &format!("they follow Pondra's log of its changes, which a table {format} keeps has none of")).await?;
    let readers = reader_keys(lake, name).await?;
    let of = |p: &str| readers.iter().filter_map(|k| k.strip_prefix(p)).collect::<Vec<_>>().join(", ");
    let (shares, indexes) = (of("sh/"), of("ix/"));
    if !shares.is_empty() {
        return Err(refused(&format!("Delta Sharing shares Pondra's own tables, and it is in {shares}: ALTER SHARE … REMOVE TABLE {name} first")));
    }
    if !indexes.is_empty() {
        return Err(refused(&format!("an index is kept from Pondra's own files: DROP INDEX {indexes} first")));
    }
    Ok(())
}

/// `ALTER TABLE | VIEW name RENAME TO to` (ADR-030). A stored view's entry moves. A table's
/// entries move in one commit — its own, its replaced rows' table, its Delta and Iceberg states —
/// and its files stay where they are: the table keeps its folder (`TableMeta::folder`). Its rows
/// still in the log go to files first, so none is left under the old name. A materialized view or a streaming task that follows
/// the table is carried (`carried_readers`); refused while one would stay on the name or a view is still being filled. The
/// plain views and the grants that name it follow
/// the rename (`carried_readers`, `tables_renamed`), except where `stays` (`readers_follow`); a share
/// hands out the renamed table, under the name it had there. A materialized view's rename is `rename_view`.
async fn rename(lake: &Lake, name: &str, to: &str, stays: bool, binding: Option<Binding>) -> Result<Value> {
    let said = to;
    let (name, to) = rename_names(lake, name, said).await?;
    if taken(lake, &to).await? {
        if in_place(&name, said, &to) {
            return Ok(j!({"table": name, "renamed": to}));
        }
        if !taken(lake, &name).await? {
            renamable_alone(lake, &name).await?; // (what isn't there is told first)
        }
        bail!("{to} exists already");
    }
    unclaimed(lake, &to).await?;
    let staying: Vec<&str> = if stays { vec![name.as_str()] } else { vec![] };
    let said: Vec<(&str, Binding)> = binding.map(|b| (name.as_str(), b)).into_iter().collect();
    let renames = [(name.as_str(), to.as_str())];
    if let Some(v) = lake.cat.get::<StoredView>(&query_key(&name)).await? {
        made_from(lake, &name, "rename", &[]).await?;
        let carried = carried_readers(lake, &renames, &said, &staying, lake.visible()).await?;
        let (mut puts, readers) = (carried.puts, carried.labels);
        puts.push((query_key(&to), json(&v)));
        lake.cat.commit(puts, &[query_key(&name)]).await?;
        let mut out = j!({"view": name, "renamed": to});
        if !readers.is_empty() {
            out["readers"] = j!(readers);
        }
        return Ok(out);
    }
    if let Some((entry, view)) = materialized_entry(lake, &name).await? {
        return rename_view(lake, &name, &to, &entry, view, &said, &staying).await;
    }
    renamable_alone(lake, &name).await?;
    // Its rows in the log go to files, so none is left under the old name; its changed rows' old
    // versions (`{name}$deleted`) too, or they would show again. Appends wait meanwhile, then go to
    // whatever has the name, or are refused if nothing does. The materialized views that follow it
    // are carried in this commit (`carried_readers`), or refused.
    let _held = still(lake, &[name.clone(), crate::sys::deleted(&name)]).await?;
    let (puts, gone, readers, producers) = moved(lake, &renames, &[], &said, &staying).await?;
    lake.cat.commit(puts, &gone).await?;
    crate::table_formats::hint_own(lake, &to);
    after_moved(lake, &renames, &producers);
    let mut out = j!({"table": name, "renamed": to});
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(out)
}

/// The sequencer's side of a rename, after its commit and before its hold goes (`log::tables_renamed`, then `views::forget`, which
/// makes the views it packs inline again under the names they have then). `producers` are the marks a carried streaming task
/// moved (`Carried::producers`): the sequencer forgets them, so it reads them again, or refuses the task's next run as stale.
fn after_moved(lake: &Lake, renames: &[(&str, &str)], producers: &[String]) {
    let deleted = crate::sys::deleted;
    crate::log::tables_renamed(lake, renames.iter().flat_map(|(f, t)| [(f.to_string(), t.to_string()), (deleted(f), deleted(t))]));
    crate::log::forget_producers(lake, producers.iter().cloned());
    crate::views::forget(lake);
}

/// `ALTER MATERIALIZED VIEW name RENAME TO to` (`rename`, `entry` its entry: `name`, or `{name}$open` for EMIT FINAL). The view
/// keeps its rows, files, state and place in its source's log under the new name, and goes on following. Its tables move as a
/// table's do (`moved`: `$deleted`, folders, shares, grants), and so do its plain readers and the materialized views that follow
/// it (`carried_readers`: each one's query rewritten, kept by key or made again as it was), and its indexes and comments (in the
/// same commit, `followers`, as `index::follow` reads the view's table only). A streaming task that follows it is carried too, and
/// so is one kept by key with changes still to run, which works every key out on its next run; refused are one still being
/// filled, and a follower that would stay on the name (`binding = 'name'`).
/// Its entry moves; its positions (its producers' marks, its session bound) are keyed by its id and stay (`views::job_id`; a view
/// made before takes its old name as its id, `format::JOB_IDS`).
/// Concurrency: a rerun, a version or a match re-checks `v/{view}` under the lake's lock, which this takes; an emission, session or
/// stream join run is held off while it moves (`views::hold_runs`), and an append to a table that is gone is refused. Its tables are held (`still`) until the entries have moved, and a source's flush that derives rows for them goes back
/// to be sent again (`log`, step 1).
async fn rename_view(lake: &Lake, name: &str, to: &str, entry: &str, view: crate::views::View, said: &[(&str, Binding)], staying: &[&str]) -> Result<Value> {
    let _runs = runs_held(lake, name, entry, &view, "rename").await?;
    let moves = [Moving { name: name.to_string(), to: to.to_string(), entry: entry.to_string(), says: view.clone(), view }];
    let r = renaming(lake, &moves, said, staying, &[]).await?;
    moved_entry(lake, r.puts, &r.gone, r.kept).await?;
    let renames: Vec<(&str, &str)> = r.renames.iter().map(|(f, t)| (f.as_str(), t.as_str())).collect();
    after_moved(lake, &renames, &r.producers);
    drop(r.held);
    let mut out = j!({"view": name, "renamed": to});
    if !r.readers.is_empty() {
        out["readers"] = j!(r.readers);
    }
    Ok(out)
}

/// A materialized view's runs held for a statement that moves or replaces its entry (`rename_view`, `swap_in`): None when no run
/// of it appends under its name, else the hold the caller keeps until its commit. Refused while the view is still being filled,
/// or while one of its runs is going, saying what to do again (`verb`: "rename" or "replace"). Its tables are not held here
/// (`renaming`, `still`).
async fn runs_held(lake: &Lake, name: &str, entry: &str, view: &crate::views::View, verb: &str) -> Result<Option<crate::jobs::Turn<Option<crate::clock::Instant>>>> {
    ensure!(!crate::views::unfilled(lake, entry, view).await?,
        crate::codes::coded("55006", format!("{name} is still being filled from its source's rows: {verb} it once it's filled (pondra.flows says when)")));
    // (no run of it goes on under the old name while it moves: an emission's, a session's or a stream join's append there would land
    // in a table made under that name meanwhile. Views kept by key and matches re-check their entry under the lake's lock, which a
    // matches run waits for: none is held)
    Ok(match appends(view) && view.matches.is_none() {
        true => Some(crate::views::hold_runs(lake, entry, crate::views::identity(view)).await?
            .ok_or_else(|| crate::codes::coded("55006", format!("{name} is running: {verb} it again in a moment")))?),
        false => None,
    })
}

/// Does a view take each row once, in runs that append (windows, sessions, EMIT FINAL, a stream join, MATCH_RECOGNIZE)?
fn appends(view: &crate::views::View) -> bool {
    view.emit.is_some() || view.sessions.is_some() || view.once.is_some() || view.join.is_some() || view.matches.is_some()
}

/// A materialized view's rename up to its commit (`renaming`): what the commit writes and deletes, the names it moves (`renames`,
/// for `after_moved`), the producers of the streaming tasks it carried, the tables held until the commit (`held`) and the readers
/// carried (`readers`). It has no answer: each caller builds its own. `kept` has one check per view moved.
struct Renaming {
    puts: Vec<(String, Vec<u8>)>,
    gone: Vec<String>,
    kept: Vec<(String, crate::store::Change<'static>)>,
    renames: Vec<(String, String)>,
    producers: Vec<String>,
    held: crate::log::Hold,
    readers: Vec<String>,
}

/// One view a rename or a swap moves: `name` becomes `to`, its entry `entry` (`name`, or `{name}$open` for EMIT FINAL), its
/// `view` as read, and as it is said under the new name (`says`: another than `view` in a set, whose views say each other's names).
struct Moving {
    name: String,
    to: String,
    entry: String,
    view: crate::views::View,
    says: crate::views::View,
}

/// `rename_view`'s work up to its commit, which the caller makes, its runs held first (`runs_held`). `moves` are the views that the
/// same commit moves, all of them or none; `freed` are the table names that the same commit deletes (a swap's `here`s, `swap_in`;
/// none for a rename). A table of a view may take one of them, as the commit takes it away, but every name is still asked
/// `unclaimed`. `freed` and their `$deleted` are held (`still`) with the views' own tables, so an append to them can't land between
/// the read and the commit.
async fn renaming(lake: &Lake, moves: &[Moving], said: &[(&str, Binding)], staying: &[&str], freed: &[String]) -> Result<Renaming> {
    let (mut puts, mut gone, mut kept) = (vec![], vec![], vec![]);
    let mut pairs: Vec<(String, String)> = vec![];
    let mut entries = vec![];
    for Moving { name, to, entry, view, says } in moves {
        // (a view made before has no id: its positions are under its entry's name, which becomes its id here, so they stay where they
        // are; a node from before would read them under the new name: `format::JOB_IDS`)
        if view.id.is_none() {
            crate::format::require(lake, crate::format::JOB_IDS, "a materialized view's rename").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))?;
        }
        let tables = view_tables(entry, view);
        let new_entry = match entry == name {
            true => to.to_string(),
            false => crate::once::open(to), // (EMIT FINAL's entry)
        };
        // (the entry moves as it was read: a change in the write order checks that it still is, so a field another write set meanwhile,
        // such as a fill's end (`views::bound`), is never lost under the new name from this copy; the move is refused then, to be
        // made again. 12-18 audit L1)
        let read = serde_json::to_value(view)?;
        let what = name.to_string();
        let check: crate::store::Change<'static> = Box::new(move |now: Option<&[u8]>| -> Result<Option<Vec<u8>>> {
            let now = now.map(serde_json::from_slice::<crate::views::View>).transpose()?.map(|v| serde_json::to_value(&v)).transpose()?;
            match now == Some(read) {
                true => Ok(None), // (as read: the commit deletes it)
                false => Err(crate::codes::coded("40001", format!("{what}'s entry changed while it moved: run the statement again"))),
            }
        });
        kept.push((crate::views::view_key(entry), check));
        let mut renamed = says.clone();
        renamed.id = Some(crate::views::job_id(entry, view).to_string());
        if let Some(once) = renamed.once.as_mut() {
            once.into = to.to_string();
        }
        let new_tables = view_tables(&new_entry, &renamed);
        // (every name the view's tables take must be free, even one the old view doesn't have: a user's `{to}_final` would otherwise
        // become part of a window view, and a DROP of it would delete it. A view that keeps none takes none: `views::kept_table`)
        for new in new_tables.iter().flat_map(|t| [t.clone(), crate::sys::deleted(t)]) {
            let freed_here = freed.iter().any(|f| *f == new || crate::sys::deleted(f) == new);
            ensure!(freed_here || !taken(lake, &new).await?, "{name}'s rename would take {new}, which exists already");
            unclaimed(lake, &new).await?;
        }
        for (old, new) in tables.iter().zip(new_tables) {
            if lake.cat.get::<TableMeta>(&table_key(old)).await?.is_some() {
                pairs.push((old.clone(), new));
            }
        }
        entries.push((new_entry, renamed));
        gone.push(crate::views::view_key(entry));
    }
    let mut stilled: Vec<String> = pairs.iter().flat_map(|(old, _)| [old.clone(), crate::sys::deleted(old)]).collect();
    stilled.extend(freed.iter().flat_map(|f| [f.clone(), crate::sys::deleted(f)]));
    let held = still(lake, &stilled).await?;
    let renames: Vec<(&str, &str)> = pairs.iter().map(|(old, new)| (old.as_str(), new.as_str())).collect();
    let froms: Vec<&str> = renames.iter().map(|(f, _)| *f).collect();
    for ((new_entry, mut renamed), m) in entries.into_iter().zip(moves) {
        // (one that reads another moved here, with changes of it still to run: as `carried_readers` carries a reader from outside)
        let at = lake.visible();
        if crate::rerun::behind(lake, &m.entry, &m.view, at, &froms).await? {
            crate::format::require(lake, crate::format::RENAMED, "a view carried by a rename with changes still to run").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))?;
            renamed.rerun.iter_mut().for_each(|r| r.renamed = Some(at));
        }
        puts.push((crate::views::view_key(&new_entry), json(&renamed)));
    }
    // (the RENAME's binding and `stays` hold for each of the views' tables, as the view's own name does)
    let said: Vec<(&str, Binding)> = said.first().map(|(_, b)| pairs.iter().map(|(o, _)| (o.as_str(), *b)).collect()).unwrap_or_default();
    let staying: Vec<&str> = if staying.is_empty() { vec![] } else { pairs.iter().map(|(o, _)| o.as_str()).collect() };
    let (more, moved_gone, readers, producers) = moved(lake, &renames, &[], &said, &staying).await?;
    puts.extend(more);
    gone.extend(moved_gone);
    // (the indexes and comments on the tables move in this commit too: `index::follow` reads only the table a RENAME answers,
    // so the view's own answer would have it delete them)
    let index_moves: Vec<(&str, Option<&str>)> = renames.iter().map(|(f, t)| (*f, Some(*t))).collect();
    let (more, index_gone) = followers(lake, &index_moves, &[]).await?;
    puts.extend(more);
    gone.extend(index_gone);
    Ok(Renaming { puts, gone, kept, renames: pairs, producers, held, readers })
}

/// The names `ALTER TABLE name RENAME TO to` means: this lake's `name`, and `to`, in `name`'s schema unless it names one (as
/// Postgres has it). At once (`rename`) and in a transaction (`txn::kept_ddl`).
pub(crate) async fn rename_names(lake: &Lake, name: &str, to: &str) -> Result<(String, String)> {
    let name = local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name} is an attached lake's: rename it from a node of that lake")))?;
    let to = match to.split('.').collect::<Vec<_>>()[..] {
        [t] => join(split(&name).0, t), // (Postgres: the same schema)
        _ => local(lake, to).ok_or_else(|| crate::codes::coded("0A000", format!("{to}: a table is renamed within its lake: give a name of this lake's")))?,
    };
    let to = new_name(lake, &to).await?;
    Ok((name, to))
}

/// Is a rename to `said`, read as `to`, `name`'s own whole name? A SET SCHEMA to the schema it is in, which is done as it is
/// (Postgres's; Rails and Alembic write one for every table). A bare name of its own is refused as taken.
pub(crate) fn in_place(name: &str, said: &str, to: &str) -> bool {
    said.contains('.') && name == to
}

/// Does the lake have a table or view called `name`? (A sequence's or an index's name: `unclaimed`.)
pub(crate) async fn taken(lake: &Lake, name: &str) -> Result<bool> {
    Ok(lake.cat.get::<TableMeta>(&table_key(name)).await?.is_some() || lake.cat.get::<StoredView>(&query_key(name)).await?.is_some()
        || lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some())
}

/// What a table's rename asks of it, at once (`rename`): a table of its own (not part of a materialized view), not one Pondra
/// writes alone. Its followers are `carried_readers`' to carry or refuse.
pub(crate) async fn renamable_alone(lake: &Lake, name: &str) -> Result<()> {
    table_only(lake, name, "renamed").await?;
    let meta = lake.cat.get::<TableMeta>(&table_key(name)).await?;
    // (but a transaction's CREATE TABLE … AS made its table under a hidden name, which its COMMIT renames: `txn::made_as`. SQL
    // names no hidden table, `rights::asks`)
    ensure!(!crate::sys::hidden(name) || crate::sys::staged_in_txn(name, meta.as_ref().and_then(|m| m.made_by.as_deref())), crate::codes::coded("42809", format!("{name} is written by Pondra alone")));
    ensure!(meta.is_some(), "no table or view {name}");
    Ok(())
}

/// What a table's rename asks of it at a transaction's COMMIT (`txn::write_changes`): `renamable_alone`, and that nothing
/// follows it by name (a COMMIT's rename refuses any follower already).
pub(crate) async fn renamable(lake: &Lake, name: &str) -> Result<()> {
    renamable_alone(lake, name).await?;
    no_followers(lake, name, "they follow it by name").await
}

/// A transaction's RENAME of `name` is refused while a link names it: its COMMIT may write that child's entry too, and two puts
/// of one key in one commit lose one. (Outside a transaction `moved` makes the links follow.)
pub(crate) async fn renamed_alone(lake: &Lake, name: &str) -> Result<()> {
    let keys: std::collections::BTreeSet<String> = linked(lake, name).await?.iter().map(|child| table_key(child)).collect();
    let readers = labelled(lake, &[name.to_string()], &[], &keys).await?;
    ensure!(readers.is_empty(), crate::codes::coded("0A000", format!("{name} is referenced by {}: rename it outside a transaction, where the constraint follows it", readers.join(", "))));
    Ok(())
}

/// Asked before a table takes a name after it was made (`TableMeta::takes_name`): a node from before would drop the mark
/// (`format::NAMED`), so it is refused by name while one runs.
pub(crate) async fn names_kept(lake: &Lake) -> Result<()> {
    crate::format::require(lake, crate::format::NAMED, "a table that takes a name after it was made").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))
}

/// Asked before a database's or a view's `binding` is set: a leader from before renames by the built-in rule alone; every
/// release that knows `format::NAMED` reads it (12-09 audit L5).
pub(crate) async fn bindings_kept(lake: &Lake) -> Result<()> {
    crate::format::require(lake, crate::format::NAMED, "a setting for a rename's readers (binding)").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))
}

/// Tables' renames (`from`, `to`) as one commit's puts and deletes, at once (`rename`) and at a transaction's COMMIT
/// (`txn::write_changes`): each one's entries (`move_entry`), and each share changed once, for them and for the tables the
/// commit drops (`dropped`); a share hands a renamed table out under the name it had. Their rows are in files and their
/// appends held (`still`) first. Each moved entry takes its name at the log's end now (`TableMeta::takes_name`), as a clone's does:
/// it reads its log rows after that, by name, and so do the log's readers, as the log before the end may hold rows another
/// table wrote under its new name, already in that one's files (the name's owner before a swap by three renames, `a → t, b → a, t → b`, or a dropped
/// table's). The links of each renamed table's children follow it too (`follow`), and the plain views and grants that name
/// a renamed table follow it (`carried_readers`, `tables_renamed`) unless its name is `staying`; the labels of the readers
/// carried come back too, and the producers of the streaming tasks carried (`Carried::producers`, for `after_moved`).
pub(crate) async fn moved(lake: &Lake, renames: &[(&str, &str)], dropped: &[&str], said: &[(&str, Binding)], staying: &[&str]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>, Vec<String>, Vec<String>)> {
    if !renames.is_empty() {
        names_kept(lake).await?; // (a rename, or a transaction's CREATE TABLE named at its COMMIT, takes a name)
    }
    let (mut puts, mut gone) = (vec![], vec![]);
    let at = lake.visible();
    for (from, to) in renames {
        let (p, g) = move_entry(lake, from, to, |m| {
            m.takes_name(at);
            follow(m, renames);
        })
        .await?;
        puts.extend(p);
        gone.extend(g);
    }
    // (a child whose links name a renamed table, and that this commit neither renames nor drops, is read once and followed)
    let mut read = std::collections::BTreeSet::new();
    for (from, _) in renames {
        for child in linked(lake, from).await? {
            if renames.iter().any(|(f, _)| *f == child) || dropped.contains(&child.as_str()) || !read.insert(child.clone()) {
                continue;
            }
            if let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(&child)).await? {
                follow(&mut m, renames);
                puts.push((table_key(&child), json(&m)));
            }
        }
    }
    let moves: Vec<(&str, Option<&str>)> = dropped.iter().map(|d| (*d, None)).chain(renames.iter().map(|(f, t)| (*f, Some(*t)))).collect();
    puts.extend(crate::shares::tables_moved(lake, &moves).await?.0);
    let carried = carried_readers(lake, renames, said, staying, at).await?;
    puts.extend(carried.puts);
    Ok((puts, gone, carried.labels, carried.producers))
}

/// `m`'s links follow renames: each one whose parent is a renamed table (`renames`: from, to) names its `to`. (A
/// transaction's reads its tables' links so too, until its COMMIT: `txn::Kept::named`.)
pub(crate) fn follow(m: &mut TableMeta, renames: &[(&str, &str)]) {
    for c in m.constraints.iter_mut().filter(|c| c.is_link()) {
        if let Some((parent, _)) = c.references.as_mut() {
            if let Some((_, to)) = renames.iter().find(|(from, _)| *from == parent.as_str()) {
                *parent = to.to_string();
            }
        }
    }
}

/// What follows the tables a commit drops (`moves`' `None`) and renames (`Some(to)`), and the tables whose new entries it
/// writes (`entries`), in that commit, as `apply`'s followers do after each at once (a transaction's COMMIT,
/// `txn::write_changes_in`): the indexes on them (`index::followed`), then the comments on those tables and on the indexes
/// that go (`objects::followed`). The commit's puts and deletes.
pub(crate) async fn followers(lake: &Lake, moves: &[(&str, Option<&str>)], entries: &[(String, Arc<TableMeta>)]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let (mut puts, index_gone) = crate::index::followed(lake, moves, entries).await?;
    let mut gone: Vec<String> = index_gone.iter().map(|n| crate::index::key(n)).collect();
    let index_moves: Vec<(&str, Option<&str>)> = moves.iter().copied().chain(index_gone.iter().map(|n| (n.as_str(), None))).collect();
    let (comment_puts, comment_gone) = crate::objects::followed(lake, &index_moves, entries).await?;
    puts.extend(comment_puts);
    gone.extend(comment_gone);
    Ok((puts, gone))
}

/// A table's entries under another name (`rename`, `replace`): its entry and its `$deleted` entry move, each with the folder it
/// has (`TableMeta::folder`), and so do its published states (`x/`, `i/`). `change` sets what the new name's entries take. The
/// names left behind are returned as deletes; a caller that puts a key over one of them keeps only the put.
pub(crate) async fn move_entry(lake: &Lake, from: &str, to: &str, change: impl Fn(&mut TableMeta)) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let moved = |mut m: TableMeta, n: &str| {
        m.folder = Some(m.folder(n).to_string());
        change(&mut m);
        m
    };
    let meta = lake.cat.get::<TableMeta>(&table_key(from)).await?.ok_or_else(|| anyhow::anyhow!("no table {from}"))?;
    let mut puts = vec![(table_key(to), json(&moved(meta, from)))];
    let mut gone = vec![table_key(from)];
    let from_deleted = crate::sys::deleted(from);
    if let Some(d) = lake.cat.get::<TableMeta>(&table_key(&from_deleted)).await? {
        puts.push((table_key(&crate::sys::deleted(to)), json(&moved(d, &from_deleted))));
        gone.push(table_key(&from_deleted));
    }
    for state in ["x", "i"] {
        if let Some(v) = lake.cat.get::<Value>(&format!("{state}/{from}")).await? {
            puts.push((format!("{state}/{to}"), json(&v)));
            gone.push(format!("{state}/{from}"));
        }
    }
    Ok((puts, gone))
}

/// `ALTER TABLE a SWAP WITH b` (write-audit-publish): two tables alike but for their rows exchange
/// names in one commit. Each keeps its files, row ids, past, changed rows and folder, under the
/// other's name, so a table written beside the one readers use is published by one step. Comments,
/// indexes and grants stay with the names, and a stored view reads whichever table has its name now.
/// Refused for what would change a table's definition or leave its readers reading the wrong rows
/// (`swappable`, `alike`).
async fn swap(lake: &Lake, name: &str, with: &str) -> Result<Value> {
    let a = local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name} is an attached lake's: run the swap on a node of that lake")))?;
    let b = local(lake, with).ok_or_else(|| crate::codes::coded("0A000", format!("{with} is an attached lake's: run the swap on a node of that lake")))?;
    ensure!(a != b, crate::codes::coded("22023", format!("{a} is swapped with itself: name two tables")));
    swappable(lake, &a).await?;
    swappable(lake, &b).await?;
    alike(lake, &a, &b).await?;
    // Their rows in the log go to files first, as rename does: a row left there would show under the
    // other table's name after the swap.
    let (da, db) = (crate::sys::deleted(&a), crate::sys::deleted(&b));
    let _held = still(lake, &[a.clone(), da, b.clone(), db]).await?;
    exchange(lake, &a, &b).await?;
    Ok(j!({"table": a, "swapped": b}))
}

/// The share that hands table `n` out, if one does: its recipients read its files by name, so a swap or a rewrite
/// (`replace::add_key`) of it is refused.
pub(crate) async fn share_of(lake: &Lake, n: &str) -> Result<Option<String>> {
    Ok(crate::shares::shares(lake).await?.into_iter().find(|(_, s)| s.tables.iter().any(|x| x.table == n)).map(|(s, _)| s))
}

/// What a swap needs of one of its tables: a table, not a view or part of a materialized view,
/// that nothing keeps rows derived from, and that no other engine reads or a share hands out.
async fn swappable(lake: &Lake, n: &str) -> Result<()> {
    ensure!(lake.cat.get::<StoredView>(&query_key(n)).await?.is_none(), "{n} is a view: a swap exchanges two tables (CREATE OR REPLACE VIEW changes a view)");
    table_only(lake, n, "swapped").await?;
    ensure!(!crate::sys::hidden(n), crate::codes::coded("42809", format!("{n} is written by Pondra alone")));
    let meta = lake.cat.get::<TableMeta>(&table_key(n)).await?.ok_or_else(|| anyhow::anyhow!("no table {n}"))?;
    crate::links::in_no_key(lake, n, &meta, "swapped").await?;
    // (a stored view reads by name, so it keeps working after a swap; what keeps rows derived from the table does not)
    no_followers(lake, n, "they keep rows derived from what it holds").await?;
    // (a share publishes its table as Delta, so its share is named before its publishing)
    if let Some(s) = share_of(lake, n).await? {
        bail!(crate::codes::coded("55000", format!("{n} is in share {s}: its recipients read its files by name")));
    }
    ensure!(meta.publish.is_empty(), crate::codes::coded("55000", format!("{n} is published ({}): other engines read its folder, which a swap doesn't move", meta.publish.join(", "))));
    Ok(())
}

/// Two tables swap only when they differ in nothing but their rows: the same definition (what a
/// deploy and a protected database see) and the same stored columns, which the files are read by.
async fn alike(lake: &Lake, a: &str, b: &str) -> Result<()> {
    let ma = lake.cat.get::<TableMeta>(&table_key(a)).await?.ok_or_else(|| anyhow::anyhow!("no table {a}"))?;
    let mb = lake.cat.get::<TableMeta>(&table_key(b)).await?.ok_or_else(|| anyhow::anyhow!("no table {b}"))?;
    fn stored(m: &TableMeta) -> Vec<(u32, &str, &str, &str, bool)> { m.list().columns.iter().map(|c| (c.id, c.stored_name(), c.name.as_str(), c.dtype.as_str(), c.dropped)).collect() }
    let same = crate::objects::definition("t", &ma) == crate::objects::definition("t", &mb) && stored(&ma) == stored(&mb);
    ensure!(same, crate::codes::coded("42809", format!("{a} and {b} differ in more than their rows: a swap exchanges two tables alike (CREATE TABLE {b} CLONE {a} makes one)")));
    Ok(())
}

/// The largest `tiered` mark of the entries given (0 if none): the entries that move together take it (see `exchange`).
pub(crate) fn mark<'a>(metas: impl IntoIterator<Item = Option<&'a TableMeta>>) -> u64 {
    metas.into_iter().flatten().map(|m| m.tiered).max().unwrap_or(0)
}

/// The swap itself, in one commit (leader), the four tables' rows all in files and their appends held
/// (`still`). Each name takes the other's entry, and its `$deleted` entry (or none, when the other had
/// none), keeping the folder it had. Every moved entry takes the largest of the four `tiered` marks: a
/// table reads its log rows after its mark, by name, and the log between the two marks holds rows the
/// other table wrote under this name, already in its files.
async fn exchange(lake: &Lake, a: &str, b: &str) -> Result<()> {
    names_kept(lake).await?;
    let (da, db) = (crate::sys::deleted(a), crate::sys::deleted(b));
    let (ea, eb) = (lake.cat.get::<TableMeta>(&table_key(a)).await?, lake.cat.get::<TableMeta>(&table_key(b)).await?);
    let (eda, edb) = (lake.cat.get::<TableMeta>(&table_key(&da)).await?, lake.cat.get::<TableMeta>(&table_key(&db)).await?);
    let mark = mark([ea.as_ref(), eb.as_ref(), eda.as_ref(), edb.as_ref()]);
    let (mut puts, mut gone) = (vec![], vec![]);
    for (to, from, from_name) in [(a, eb, b), (b, ea, a), (&da[..], edb, &db[..]), (&db[..], eda, &da[..])] {
        match from {
            Some(mut m) => {
                m.folder = Some(m.folder(from_name).to_string());
                m.takes_name(mark);
                puts.push((table_key(to), json(&m)));
            }
            None => gone.push(table_key(to)), // (the other had no changed rows: none is left under this name)
        }
    }
    lake.cat.commit(puts, &gone).await?;
    crate::table_formats::hint_own(lake, a);
    crate::table_formats::hint_own(lake, b);
    Ok(())
}

/// A folder under `data/` for a new table: its name's, unless another table has that one (a
/// renamed table keeps its folder, a dropped one while it can be undropped): then `name__2`, `name__3`… (characters a bucket's paths
/// take as they are).
pub async fn free_folder(lake: &Lake, name: &str) -> Result<Option<String>> {
    if !lake.cat.records_kept() {
        let users = folder_users(lake).await?; // (every table, once)
        return Ok(match users.contains_key(name) {
            false => None,
            true => (2..).map(|i| format!("{name}__{i}")).find(|f| !users.contains_key(f)),
        });
    }
    if folder_used(lake, name).await?.is_empty() {
        return Ok(None);
    }
    for i in 2.. {
        let f = format!("{name}__{i}");
        if folder_used(lake, &f).await?.is_empty() {
            return Ok(Some(f));
        }
    }
    unreachable!("a free folder is found")
}

/// How a table uses a folder under `data/` (`folder_users`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Use {
    /// A live table's own folder: where its files and published copies are written.
    Own,
    /// A live clone's source's folder (`TableMeta::shares`, even once the source is gone: ADR-043).
    Shares,
    /// A dropped table's, kept to be undropped (its own, its sources', its changed rows' old versions').
    Kept,
    /// A registered table's folder its DROP handed back (`RELEASED`): its files are another engine's, and a register takes it again.
    Released,
}

/// The tables that use each folder under `data/`, and how: the live tables, and the dropped ones kept to be undropped.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn folder_users<'a>(lake: &'a Lake) -> futures::future::BoxFuture<'a, Result<std::collections::BTreeMap<String, Vec<(String, Use)>>>> {
    Box::pin(folder_users_body(lake))
}

/// `folder_users`'s body, as its box polls it.
async fn folder_users_body(lake: &Lake) -> Result<std::collections::BTreeMap<String, Vec<(String, Use)>>> {
    let mut users: std::collections::BTreeMap<String, Vec<(String, Use)>> = Default::default();
    for (name, m) in crate::store::TABLES.all(&lake.cat).await? {
        users.entry(m.folder(&name).to_string()).or_default().push((name.clone(), Use::Own));
        for folder in m.shares {
            users.entry(folder).or_default().push((name.clone(), Use::Shares));
        }
    }
    for (n, d) in dropped(lake).await? {
        let deleted = d.deleted.as_ref().map(|m| m.folder(&crate::sys::deleted(&n)).to_string()); // (its changed rows' old versions)
        for folder in std::iter::once(d.meta.folder(&n).to_string()).chain(d.meta.shares).chain(deleted) {
            users.entry(folder).or_default().push((n.clone(), Use::Kept));
        }
    }
    for (part, r) in RELEASED_FOLDERS.all(&lake.cat).await? {
        users.entry(folder_unpart(&part)).or_default().push((r.name, Use::Released));
    }
    Ok(users)
}

/// Refuses publishing `name` in `folder` when another live table's files are written there too (`except`: the tables this
/// statement is about): each table's Delta log and Iceberg metadata would be written in one place. `ALTER TABLE … RENAME`
/// keeps a folder, so `t` renamed and `t` undropped share one.
pub async fn publishes_alone(lake: &Lake, name: &str, folder: &str, except: &[&str]) -> Result<()> {
    let users = folder_used(lake, folder).await?;
    if let Some((other, _)) = users.iter().find(|(o, u)| *u == Use::Own && !except.contains(&o.as_str())) {
        let why = format!("{name} can't be published: its folder ({folder}) is {other}'s too, and two tables can't publish in one folder (CREATE TABLE … AS SELECT * FROM {name} copies it into a folder of its own)");
        return Err(crate::codes::coded("55000", why)); // object_not_in_prerequisite_state
    }
    Ok(())
}

/// What reads or writes table `name` by its columns, as the labels `labels` gives: views, stored views, tasks (streaming and
/// scheduled), functions, indexes and shares. From the records (`depends_hook`) where the catalog keeps them, else by a scan
/// of every entry (`reader_keys_in`, unkept). (A refusal asks `refusing_readers`; this is the whole list, for the tests.)
#[cfg(test)]
pub(crate) async fn readers(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(labels(&reader_keys(lake, name).await?))
}

/// The entries a DROP refuses for: views, stored views and streaming tasks (`v/`, `q/`, `k/`), and the tables whose links name
/// it (`t/`: a child's, named by `labelled`). Not refused: scheduled tasks (`j/`), functions (`r/`), indexes and shares that
/// read a table; they go with it, as they did (a function is refused only by a view that calls it: `callers`).
const REFUSING: [&str; 5] = ["v/", "q/", "k/", "t/", crate::file_uses::USES];

/// The entries `refusing_readers` names, by key.
async fn refusing_keys(lake: &Lake, name: &str) -> Result<std::collections::BTreeSet<String>> {
    Ok(reader_keys(lake, name).await?.into_iter().filter(|k| REFUSING.iter().any(|p| k.starts_with(p))).collect())
}

/// `readers` for a DROP, an ALTER or a migration that refuses while a reader is there: the entries `REFUSING` names.
pub(crate) async fn refusing_readers(lake: &Lake, name: &str) -> Result<Vec<String>> {
    labelled(lake, &[name.to_string()], &[], &refusing_keys(lake, name).await?).await
}

/// The readers `refusing_readers` names that an ALTER of `columns` (a column, and for a RENAME its new name too) of table
/// `name` must wait for: a view (`q/`) whose SQL may read one of them (`rules::alter::reads_column`; one we can't read
/// counts), and every materialized view and streaming task (their options and kept state name source and target columns
/// their SQL doesn't: a session's time, a stream join's time, a task's target filled by position, `shard_by`).
pub(crate) async fn column_readers(lake: &Lake, name: &str, columns: &[&str]) -> Result<Vec<String>> {
    labelled(lake, &[name.to_string()], columns, &column_reader_keys(lake, name, columns).await?).await
}

/// The keys `column_readers` names (`REFUSING` entries), so that a RENAME can carry some of them (`carried_views`).
pub(crate) async fn column_reader_keys(lake: &Lake, name: &str, columns: &[&str]) -> Result<std::collections::BTreeSet<String>> {
    let mut kept = std::collections::BTreeSet::new();
    for key in refusing_keys(lake, name).await?.into_iter().filter(|k| !k.starts_with(crate::file_uses::USES)) {
        // (a file says it uses a table or a measure, not a column: an ALTER of a column waits for none)
        let reads = match key.strip_prefix("t/") {
            Some(child) => !links_of(lake, child, &[name.to_string()], columns).await?.is_empty(),
            None => match key.starts_with("q/") {
                false => true,
                true => match lake.cat.get_raw(&key).await? {
                    Some(raw) => sql_of(&key, &raw).is_none_or(|sql| columns.iter().any(|c| crate::rules::alter::reads_column(&sql, c))),
                    None => true,
                },
            },
        };
        if reads {
            kept.insert(key);
        }
    }
    Ok(kept)
}

/// The views, materialized views and streaming tasks that call user function `local` (labels, as `refusing_readers`). `calls_of`
/// keys a call by the function's last name part, so a function `s.f` and a function `f` can't be told apart: when another
/// function has the same last part, this names none (M14 can key calls by the resolved name). A lake that keeps no records
/// reads each `REFUSING` entry instead.
pub(crate) async fn callers(lake: &Lake, local: &str) -> Result<Vec<String>> {
    Ok(labels(&caller_keys(lake, local).await?))
}

/// The entries `callers` names, by key.
async fn caller_keys(lake: &Lake, local: &str) -> Result<std::collections::BTreeSet<String>> {
    let last = crate::text::split(local).1.to_lowercase();
    let other = crate::routines::listed(lake).await?.keys().any(|k| k != local && crate::text::split(k).1.to_lowercase() == last);
    if other {
        return Ok(Default::default());
    }
    let prefix = format!("{CALLS}{}/", folder_part(&last));
    let mut from: std::collections::BTreeSet<String> = records_under(lake, std::slice::from_ref(&prefix), lake.cat.records_kept()).await?.into_iter().map(|(k, _)| k[prefix.len()..].to_string()).collect();
    from.retain(|k| REFUSING.iter().any(|p| k.starts_with(p)));
    Ok(from)
}

/// Schema `name`'s views and materialized views (`v/`, `q/`), routines (`r/`) and tables (`t/`), by name: what DROP SCHEMA drops.
pub(crate) async fn schema_objects(lake: &Lake, name: &str) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
    let inside = |k: &str, p: usize| split(&k[p..]).0 == name && k[p..].contains('.');
    let views: Vec<String> = lake.cat.scan::<Value>("v/", "v0").await?.into_iter().chain(lake.cat.scan::<Value>("q/", "q0").await?)
        .filter(|(k, _)| inside(k, 2)).map(|(k, _)| k[2..].to_string()).collect();
    let routines: Vec<String> = lake.cat.scan::<Value>("r/", "r0").await?.into_iter().filter(|(k, _)| inside(k, 2)).map(|(k, _)| k[2..].to_string()).collect();
    let tables: Vec<String> = crate::store::TABLES.all(&lake.cat).await?.into_iter().map(|(t, _)| t).filter(|t| inside(t, 0) && !crate::sys::hidden(t)).collect();
    Ok((views, routines, tables))
}

/// The readers of schema `name`'s objects that DROP SCHEMA won't drop, as labels (`labels`): the `REFUSING` entries that read
/// each view and table, and call each routine, less the views and materialized views DROP SCHEMA drops itself (`v/`, `q/` keys
/// in the schema). A streaming task in the schema is not dropped by it, so one counts as outside. The DROP's own refusal and the
/// CASCADE's plan (`routines::cascade_steps`) both read this. A link from one of the schema's own tables is not outside: it goes with it.
pub(crate) async fn read_from_outside(lake: &Lake, name: &str) -> Result<Vec<String>> {
    let (views, routines, tables) = schema_objects(lake, name).await?;
    let mut from = std::collections::BTreeSet::new();
    for object in views.iter().chain(&tables) {
        from.extend(refusing_keys(lake, object).await?);
    }
    for r in &routines {
        from.extend(caller_keys(lake, r).await?);
    }
    from.retain(|k| !((k.starts_with("v/") || k.starts_with("q/")) && views.iter().any(|v| v == &k[2..])));
    from.retain(|k| !k.strip_prefix("t/").is_some_and(|child| tables.iter().any(|t| t == child)));
    labelled(lake, &tables, &[], &from).await
}

/// The `dep/` records under each of `prefixes` (each a key's start, ending in `/`: `dep/`, `dep/t/`, `dep/%fn/f/`), as (key, how):
/// a scan of each where the catalog keeps them (`kept`, `records_kept`), else every `READ_KINDS` entry's records derived again
/// (`depends_records`), once, those under a prefix kept. So a lake that keeps none says the same.
pub(crate) async fn records_under(lake: &Lake, prefixes: &[String], kept: bool) -> Result<Vec<(String, String)>> {
    let mut out = vec![];
    if kept {
        for prefix in prefixes {
            out.extend(lake.cat.scan::<String>(prefix, &format!("{}0", &prefix[..prefix.len() - 1])).await?);
        }
        return Ok(out);
    }
    for kind in read_kinds(crate::registry::get()) {
        for (k, raw) in lake.cat.scan_raw(kind, &format!("{}0", &kind[..kind.len() - 1])).await? {
            for (key, value) in depends_records(&k, &raw) {
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    out.push((key, serde_json::from_slice::<String>(&value)?));
                }
            }
        }
    }
    Ok(out)
}

/// The tasks and materialized views that run after task `task` (labels, as `labels` gives them): from its `after` records
/// (`AFTER`), or derived from the entries where the catalog keeps none.
pub(crate) async fn waiting(lake: &Lake, task: &str) -> Result<Vec<String>> {
    let prefix = format!("{AFTER}{}/", folder_part(task));
    let from: std::collections::BTreeSet<String> = records_under(lake, std::slice::from_ref(&prefix), lake.cat.records_kept()).await?.into_iter().map(|(k, _)| k[prefix.len()..].to_string()).collect();
    Ok(labels(&from))
}

/// A link's label, as `labelled` names it: `constraint {constraint} on table {table}` (the table is the child that holds the link).
pub(crate) fn link_label(constraint: &str, table: &str) -> String { format!("constraint {constraint} on table {table}") }

/// A link's label read back (`link_label`): its constraint and its child table. None for any other reader.
pub(crate) fn link_of(label: &str) -> Option<(&str, &str)> { label.strip_prefix("constraint ")?.split_once(" on table ") }

/// A reader's name, from its label (`labels`): `mv` from "materialized view mv", `v` from "view v", a link's table.
pub(crate) fn reader_name(label: &str) -> &str {
    if let Some((_, table)) = link_of(label) {
        return table;
    }
    reader_labels(crate::registry::get()).iter().find_map(|(_, what)| label.strip_prefix(what).and_then(|rest| rest.strip_prefix(' '))).unwrap_or(label)
}

/// A reader's label (`labels`) split into what a DROP … CASCADE drops it as, and its name: a view or a materialized view.
pub(crate) fn view_label(r: &str) -> Option<(&'static str, &str)> {
    match (r.strip_prefix("materialized view "), r.strip_prefix("view ")) {
        (Some(v), _) => Some(("MATERIALIZED VIEW", v)),
        (None, Some(v)) => Some(("VIEW", v)),
        _ => None,
    }
}

/// The drops `left`, each with what it drops and what reads that, in the order they go: each after every one of them that reads it, so
/// none is refused for a reader that goes too. A cycle keeps the order it had.
pub(crate) fn readers_first<T>(mut left: Vec<(T, String, Vec<String>)>) -> Vec<T> {
    let mut out = vec![];
    while !left.is_empty() {
        let at = left.iter().position(|(_, _, readers)| !readers.iter().any(|r| left.iter().any(|(_, name, _)| name == r))).unwrap_or(0);
        out.push(left.remove(at).0);
    }
    out
}

/// The views among `with`, which one DROP names, that read view `name`; refused, in `drop_view`'s words, while anything else does.
pub(crate) async fn view_readers(lake: &Lake, name: &str, with: &[String]) -> Result<Vec<String>> {
    let (what, how, readers) = match materialized_entry(lake, name).await? {
        Some((entry, view)) => ("MATERIALIZED VIEW", "followed", view_followers(lake, &entry, name, crate::views::kept_table(&entry, &view).as_deref()).await?),
        None => ("VIEW", "read", refusing_readers(lake, name).await?),
    };
    let goes = |r: &String| view_label(r).map(|(_, v)| v.to_string()).filter(|v| with.contains(v));
    let (own, others): (Vec<String>, Vec<String>) = readers.into_iter().partition(|r| goes(r).is_some());
    ensure!(others.is_empty(), still_used(name, how, &others, Some(format!("DROP {what} {name} CASCADE"))));
    Ok(own.iter().filter_map(goes).collect())
}

/// `still_used` for the constraint `name` of `table`, which FOREIGN KEYs (`keys`) rest on.
pub(crate) fn constraint_used(name: &str, table: &str, keys: &[String]) -> anyhow::Error {
    still_used(&link_label(name, table), "read", keys, Some(format!("ALTER TABLE {table} DROP CONSTRAINT {name} CASCADE")))
}

/// The 2BP01 refusal (dependent_objects_still_exist) for a drop that `readers` (`how`: read, followed, called) stand in the way
/// of: the links among them are said as `referenced by`, the workspace files that list it upstream (`file_uses.rs`) as `listed
/// in the upstream of`. `cascade` names the statement that drops them too; it is offered only when every reader is a view, a
/// materialized view or a link. A file is never dropped for it: its upstream is its text, changed by saving it again.
pub(crate) fn still_used(name: &str, how: &str, readers: &[String], cascade: Option<String>) -> anyhow::Error {
    let (links, rest): (Vec<String>, Vec<String>) = readers.iter().cloned().partition(|r| link_of(r).is_some());
    let (files, rest): (Vec<String>, Vec<String>) = rest.into_iter().partition(|r| file_label(r));
    let mut said = vec![];
    if !rest.is_empty() || (links.is_empty() && files.is_empty()) {
        said.push(format!("{how} by {}", rest.join(", ")));
    }
    if !links.is_empty() {
        said.push(format!("referenced by {}", links.join(", ")));
    }
    if !files.is_empty() {
        said.push(format!("listed in the upstream of {}", files.join(", ")));
    }
    let hint = match (cascade, files.is_empty()) {
        (Some(c), true) if readers.iter().all(|r| view_label(r).is_some() || link_of(r).is_some()) => format!("{c} drops them too, or drop them first"),
        (_, true) => "drop them first".to_string(),
        (_, false) if rest.is_empty() && links.is_empty() => format!("take {name} out of the files' upstream (their front matter) first"),
        (_, false) => format!("drop them, and take {name} out of the files' upstream (their front matter), first"),
    };
    crate::codes::coded("2BP01", format!("{name} is {}: {hint}", said.join(" and ")))
}

/// Refused (`still_used`) while a view, materialized view or streaming task reads `name` (`refusing_readers`).
pub(crate) async fn ensure_unread(lake: &Lake, name: &str, how: &str, cascade: Option<String>) -> Result<()> {
    let readers = refusing_readers(lake, name).await?;
    ensure!(readers.is_empty(), still_used(name, how, &readers, cascade));
    Ok(())
}

/// The entries that read table `name`, by key (`v/daily`, `j/nightly`…): its `dep/` records (`kept`), and the SQL that won't
/// parse that mentions it. A lake from before keeps its records as its leader starts (`keep_records`), so no migration is
/// needed for them.
async fn reader_keys_in(lake: &Lake, name: &str, kept: bool) -> Result<std::collections::BTreeSet<String>> {
    let me = lake_name(lake);
    debug_assert!(local_in(&me, name).as_deref() == Some(name), "{name} is a table of this lake");
    let prefixes: Vec<String> = spellings(&me, name).iter().map(|s| format!("{DEPENDS}{}/", folder_part(s))).chain(["dep/%/".to_string()]).collect();
    let mut from = std::collections::BTreeSet::new();
    let kinds = read_kinds(crate::registry::get());
    for (key, _) in records_under(lake, &prefixes, kept).await? {
        let Some((of, _, entry)) = split_depends_key(&key, &kinds) else { continue };
        match of {
            Some(_) => {
                from.insert(entry);
            }
            None => {
                // (the SQL that won't parse counts only where its text mentions `name`)
                if let Some(raw) = lake.cat.get_raw(&entry).await? {
                    if read_by(&entry, &raw).is_some_and(|r| r.unparsed.iter().any(|sql| mentions(sql, name))) {
                        from.insert(entry);
                    }
                }
            }
        }
    }
    Ok(from)
}

/// The entries that read table `name` (`reader_keys_in`), from the records where the catalog keeps them.
pub(crate) async fn reader_keys(lake: &Lake, name: &str) -> Result<std::collections::BTreeSet<String>> {
    reader_keys_in(lake, name, lake.cat.records_kept()).await
}

/// The index objects (their `ix/` keys) on table `table`, from the `dep/` records of its indexes alone: `reader_keys` derives
/// every reader's records on a node that doesn't keep them, which a file begun on every write does not want. A missing
/// record only means no filter (`index::built`), never a wrong answer.
pub(crate) async fn indexes_on(lake: &Lake, table: &str) -> Result<Vec<String>> {
    let folder = format!("{DEPENDS}{}/", folder_part(table));
    let mut out: Vec<String> = records_under(lake, &[format!("{folder}ix/")], true).await?.into_iter().filter_map(|(k, _)| k.strip_prefix(&folder).map(str::to_string)).collect();
    out.sort();
    out.dedup();
    Ok(out)
}

/// The tables whose links name `name` (the `t/` keys of `reader_keys`).
pub(crate) async fn linked(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(reader_keys(lake, name).await?.iter().filter_map(|k| k.strip_prefix("t/")).map(str::to_string).collect())
}

/// `m`'s links to table `parent` that key `column` key `to` now: a RENAME of `parent`'s column (`carried_links`, and a
/// self-reference in its own entry).
fn rename_link_key(m: &mut TableMeta, parent: &str, column: &str, to: &str) {
    for c in m.constraints.iter_mut().filter(|c| c.is_link()) {
        if let Some((_, keys)) = c.references.as_mut().filter(|(p, _)| p == parent) {
            for k in keys.iter_mut().filter(|k| k.as_str() == column) {
                *k = to.to_string();
            }
        }
    }
}

/// `readers` by a scan of every entry (a lake the catalog keeps no records of: `pondra sql`): the answer its records must give
/// (`node::tests::the_dependency_records_say_what_a_scan_says`).
#[cfg(test)]
pub(crate) async fn readers_scanned(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(labels(&reader_keys_in(lake, name, false).await?))
}

/// The entries' labels as `readers` gives them: every materialized view, then every view, then every task (streaming, then
/// scheduled), then every function, index and share, each by name.
fn labels(from: &std::collections::BTreeSet<String>) -> Vec<String> {
    let mut out = vec![];
    for (prefix, what) in reader_labels(crate::registry::get()) {
        out.extend(from.range(prefix.to_string()..).take_while(|k| k.starts_with(prefix)).map(|k| format!("{what} {}", &k[prefix.len()..])));
    }
    out
}

/// `labels`, but each table among `keys` (`t/{child}`) is named by its links to one of `parents` that use one of `columns` (any,
/// when empty): `constraint orders_customer_fkey on table orders`, after the other readers. Children by key order, each one's
/// links in its constraint order (`links_of`).
async fn labelled(lake: &Lake, parents: &[String], columns: &[&str], keys: &std::collections::BTreeSet<String>) -> Result<Vec<String>> {
    let mut out = labels(&keys.iter().filter(|k| !k.starts_with("t/")).cloned().collect());
    for key in keys.iter().filter(|k| k.starts_with("t/")) {
        out.extend(links_of(lake, &key[2..], parents, columns).await?);
    }
    Ok(out)
}

/// The labels of table `child`'s links that name one of `parents` and use one of `columns` (any, when empty), as `labelled` names them.
async fn links_of(lake: &Lake, child: &str, parents: &[String], columns: &[&str]) -> Result<Vec<String>> {
    let Some(meta) = lake.cat.meta(&table_key(child)).await? else { return Ok(vec![]) };
    Ok(meta.links().filter_map(|c| c.references.as_ref().filter(|(p, keys)| parents.contains(p) && (columns.is_empty() || keys.iter().any(|k| columns.contains(&k.as_str())))).map(|_| link_label(&c.name, child))).collect())
}

/// Is a reader's label (`labels`) a workspace file's (`file_uses.rs`): it names the object in its text, so no statement drops,
/// carries or makes it again.
pub(crate) fn file_label(r: &str) -> bool {
    r.starts_with("file ")
}

/// What each of the core's kinds of entry that reads is called (`labels`, `pondra.depends`' `reader_kind`), by its prefix.
const READER_LABELS: [(&str, &str); 9] = [("v/", "materialized view"), ("q/", "view"), ("k/", "task"), ("j/", "task"), ("r/", "function"), ("ix/", "index"), ("sh/", "share"), ("t/", "table"), (crate::file_uses::USES, "file")];

/// What each kind of entry that reads is called (`READER_LABELS`): the core's, then each kind that says what it reads
/// (`Kind::lineage`), by its own name (`dashboard sales`).
fn reader_labels(r: &Registry) -> Vec<(&'static str, &'static str)> {
    let mut out = READER_LABELS.to_vec();
    for k in lineage_kinds(r) {
        if !out.iter().any(|(p, _)| *p == k.prefix) {
            out.push((k.prefix, k.name));
        }
    }
    out
}

/// What a `dep/` record's name names: a relation (a table, view or materialized view, or a function a FROM calls), a user
/// function a SQL text calls (`dep/%fn/`), or a task an entry runs after (`dep/%task/`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) enum Space {
    Relation,
    Function,
    Task,
}

/// A `dep/` key, split (`depends_records`): the name it is for (`None` for `dep/%/`, the SQL that won't parse), the `Space` it is
/// in (`dep/%fn/` a function, `dep/%task/` a task, else a relation), and its entry (`q/shop.v`), one of `kinds`' (`read_kinds`).
/// A name holds no `/` (`folder_part` escapes it), so the first one after `dep/` ends the name, and any `/` after it is the entry's own.
fn split_depends_key(key: &str, kinds: &[&str]) -> Option<(Option<String>, Space, String)> {
    let rest = key.strip_prefix(DEPENDS)?;
    let (space, rest) = match (rest.strip_prefix("%fn/"), rest.strip_prefix("%task/")) {
        (Some(r), _) => (Space::Function, r),
        (None, Some(r)) => (Space::Task, r),
        (None, None) => (Space::Relation, rest),
    };
    let (name, entry) = rest.split_once('/')?;
    if !kinds.iter().any(|p| entry.starts_with(p)) {
        return None;
    }
    let name = match (name, space) {
        ("%", Space::Relation) => None, // (`folder_part` escapes a name's `%`, so a bare one is the marker)
        _ => Some(folder_unpart(name)),
    };
    Some((name, space, entry.to_string()))
}

/// One edge `pondra.depends` lists (`edges`): the entry `entry` (its key, `q/shop.v`) reads `name` (`None` for SQL that won't
/// parse) as `how`, in `space` (a relation, a user function it calls, or a task it runs after).
pub(crate) struct Edge {
    pub(crate) name: Option<String>,
    pub(crate) space: Space,
    pub(crate) entry: String,
    pub(crate) how: String,
}

/// Every edge `pondra.depends` lists: the `dep/` records where the catalog keeps them (`depends_hook`), else the records each
/// entry derives (`depends_records`, of the kinds `READ_KINDS`): the one function (`records_under`), so the table says what the
/// records say, and a lake that keeps none says the same.
pub(crate) async fn edges(lake: &Lake) -> Result<Vec<Edge>> {
    let keys = records_under(lake, &[DEPENDS.to_string()], lake.cat.records_kept()).await?;
    let kinds = read_kinds(crate::registry::get());
    Ok(keys.into_iter().filter_map(|(key, how)| split_depends_key(&key, &kinds).map(|(name, space, entry)| Edge { name, space, entry, how })).collect())
}

/// What `name` (a stored name, as `edges` has it) is in this lake, for `pondra.depends`' `kind`: the first of a materialized
/// view, table, view and function (a relation), a user function (a function a SQL text calls), or a task with a record under its
/// local name, else none. A function a SQL text calls is one only where its `r/` record is.
async fn kind_of(lake: &Lake, name: Option<&str>, space: Space) -> Result<Option<&'static str>> {
    let Some(local) = name.and_then(|n| local_in(&lake_name(lake), n)) else { return Ok(None) };
    let kinds: &[(&str, &'static str)] = match space {
        Space::Function => &[("r/", "function")],
        Space::Task => &[("j/", "task")],
        Space::Relation => &[("v/", "materialized view"), ("t/", "table"), ("q/", "view"), ("r/", "function")], // (an MV has a `t/` entry too)
    };
    for &(prefix, kind) in kinds {
        if lake.cat.get_raw(&format!("{prefix}{local}")).await?.is_some() {
            return Ok(Some(kind));
        }
    }
    Ok(None)
}

/// An edge as `pondra.depends` shows it (`seen_edges`): `name` (of `kind`, where this lake has one) read by `reader`, an
/// entry of `reader_kind`, as `how`.
pub(crate) struct SeenEdge {
    pub(crate) name: Option<String>,
    pub(crate) kind: Option<&'static str>,
    pub(crate) reader: String,
    pub(crate) reader_kind: &'static str,
    pub(crate) how: String,
}

/// `edges`, with each materialized view made from plain views reading what its query names, as SQL wrote it. It runs those views'
/// queries, written in (`View::from`), so the records, which say whose rows move it, have the tables under them.
async fn written_edges(lake: &Lake) -> Result<Vec<Edge>> {
    let mut all = edges(lake).await?;
    let mut read: std::collections::HashMap<String, (bool, std::collections::HashSet<String>)> = std::collections::HashMap::new(); // (by entry: whether its query says so, and what it reads)
    for (name, v) in crate::views::VIEWS.all(&lake.cat).await?.into_iter().filter(|(_, v)| !v.from.is_empty()) {
        let named: std::collections::HashSet<String> = crate::spmd::relations(v.query()).into_iter().flatten().filter_map(|t| stored_name(&t)).collect();
        let said = v.from.iter().any(|f| named.contains(f)); // (a view that keeps each group once keeps its query its own way)
        all.extend(v.from.into_iter().filter(|f| !said || named.contains(f)).map(|f| Edge { name: Some(f), space: Space::Relation, entry: crate::views::view_key(&name), how: "reads".into() }));
        read.insert(crate::views::view_key(&name), (said, named));
    }
    all.retain(|e| match (&e.name, read.get(&e.entry)) {
        (Some(name), Some((true, named))) if e.space == Space::Relation => named.contains(name),
        _ => true,
    });
    Ok(all)
}

/// The edges `written_edges` gives, each as `kind_of` names it, and only those `scope` may see (`depends_seen`): `pondra.depends`'
/// rows, and the catalog's part of `pondra.lineage` (`lineage.rs`).
pub(crate) async fn seen_edges(lake: &Lake, scope: &crate::rights::Scope) -> Result<Vec<SeenEdge>> {
    let mut rows = vec![];
    let mut kinds: std::collections::HashMap<(Option<String>, Space), Option<&'static str>> = std::collections::HashMap::new(); // (a name read by many: looked up once)
    let labels = reader_labels(crate::registry::get());
    for e in written_edges(lake).await? {
        let Some((reader_kind, reader)) = labels.iter().copied().find(|(p, _)| e.entry.starts_with(*p)).map(|(p, what)| (what, &e.entry[p.len()..])) else { continue };
        let kind = match kinds.get(&(e.name.clone(), e.space)) {
            Some(k) => *k,
            None => {
                let k = kind_of(lake, e.name.as_deref(), e.space).await?;
                kinds.insert((e.name.clone(), e.space), k);
                k
            }
        };
        if !depends_seen(lake, scope, e.name.as_deref(), kind, reader, reader_kind) || reader_kind == "index" && !scope.whole() && crate::index::unread(lake, reader, scope).await? {
            continue;
        }
        rows.push(SeenEdge { name: e.name, kind, reader: reader.to_string(), reader_kind, how: e.how });
    }
    Ok(rows)
}

/// `pondra.depends`, as it is now (when `text` names it): the edges `seen_edges` gives.
pub async fn depends_tables(lake: &Lake, text: &str, scope: &crate::rights::Scope) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    use datafusion::datasource::MemTable;
    if !crate::find::names(text, "pondra", "depends") {
        return Ok(vec![]);
    }
    let rows: Vec<[Option<String>; 5]> = seen_edges(lake, scope).await?.into_iter().map(|e| [e.name, e.kind.map(str::to_string), Some(e.reader), Some(e.reader_kind.to_string()), Some(e.how)]).collect();
    let col = |i: usize| Arc::new(rows.iter().map(|r| r[i].clone()).collect::<StringArray>()) as ArrayRef;
    let batch = RecordBatch::try_from_iter(["name", "kind", "reader", "reader_kind", "how"].into_iter().enumerate().map(|(i, n)| (n.to_string(), col(i))))?;
    let table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?);
    Ok(vec![("depends", table)])
}

/// Does `scope` see an edge of `pondra.depends`, both ends: its name as `pondra.tables` and `pondra.objects` filter it (a table,
/// view or materialized view when the scope may read it, `sees` or `sees_named` for another lake's; a function or task for anyone,
/// as `pondra.objects` lists them to every scope; nothing it can't name a kind for, unless it may read it as a table), and its
/// reader the same way (a view or materialized view by `sees`; a share for a whole scope only, as `pondra.objects` shows a share's
/// tables to the lake's admin; an index is its table's, which the name is, and `seen_edges` asks of its columns).
fn depends_seen(lake: &Lake, scope: &crate::rights::Scope, name: Option<&str>, kind: Option<&str>, reader: &str, reader_kind: &str) -> bool {
    use crate::rights::Object;
    let name_seen = name.is_none_or(|n| seen_by(lake, scope, n, kind));
    let reader_seen = match reader_kind {
        "view" | "materialized view" | "table" => scope.sees(Object::Table(reader)),
        "share" => scope.sees(Object::Lake),
        _ => true,
    };
    name_seen && reader_seen
}

/// Does `scope` see `name`, an object of `kind` (`relation_kind`), as `pondra.depends` shows an edge's end (`depends_seen`)?
pub(crate) fn seen_by(lake: &Lake, scope: &crate::rights::Scope, name: &str, kind: Option<&str>) -> bool {
    match kind {
        Some("function" | "task") => true,
        _ => match local_in(&lake_name(lake), name) {
            Some(local) => scope.sees(crate::rights::Object::Table(&local)),
            None => scope.sees_named(name),
        },
    }
}

/// What relation `name` (a stored name) is in this lake, as `pondra.depends`' `kind` says: a materialized view, table, view or
/// function, or none.
pub(crate) async fn relation_kind(lake: &Lake, name: &str) -> Result<Option<&'static str>> { kind_of(lake, Some(name), Space::Relation).await }

/// Why a column that isn't held as `t` (uuid, json or jsonb) can't become one: its rows were never
/// checked as `t`. A uuid's words are as they were; JSON's name the type.
fn not_held(column: &str, t: &str) -> String {
    if t == "uuid" {
        return format!("{column} can't become a uuid by changing its type: the rows there were never checked as uuids, so ALTER TABLE t ALTER COLUMN {column} TYPE uuid USING {column}::uuid checks and writes them");
    }
    let shown = t.to_lowercase();
    format!("{column} can't become {shown} by changing its type: the rows there were never checked as {shown}, so ALTER TABLE t ALTER COLUMN {column} TYPE {shown} USING {column}::{t} checks and writes them")
}

/// What a column's rows must fit for a type that holds less than its own to be taken (`narrowed`).
pub(crate) enum Narrowed {
    /// A text column's length: a shorter one than it has, or its first.
    Length(usize),
    /// A moment column's digits past the second (its held type, `timestamp(3)`): fewer than it has, or its first.
    Places(String, u32),
}

/// What the rows of `column` must fit for `sql_type` to be taken: a length (a column held as uuid, JSON, jsonb or an enum counts
/// too, as Postgres casts them by assignment), or a moment's digits. None for a type that holds as much or more (taken at once),
/// the one it has, and any other type. `alter_column` looks at the rows for it before the entry changes (`rows_fit`), and a
/// transaction's ALTER of it runs at once (`txn::alter_kept`).
pub(crate) fn narrowed(m: &TableMeta, column: &str, sql_type: &str) -> Result<Option<Narrowed>> {
    use crate::type_names::{length, places, rounded_to};
    let Some(stored) = m.stored(column) else { return Ok(None) };
    let Some(wanted) = crate::types::declared(sql_type)? else { return Ok(None) };
    let col = m.col(stored).expect("a live column");
    let had = col.held.as_deref();
    let dtype = crate::answer::dtype(&col.dtype)?;
    if let Some(n) = length(&wanted) {
        return Ok((dtype.is_string() && had.and_then(length).is_none_or(|k| n < k)).then_some(Narrowed::Length(n)));
    }
    let fewer = rounded_to(&wanted).filter(|p| had.and_then(rounded_to).is_none_or(|k| *p < k));
    let same = places(&wanted).is_some_and(|(word, _)| crate::type_names::moment(&dtype) == Some(word)); // (another type is refused, `column_changed`)
    Ok(fewer.filter(|_| same).map(|p| Narrowed::Places(wanted, p)))
}

impl Narrowed {
    /// The condition a row that doesn't fit meets. `character_length` counts a row longer only by its last spaces too, though
    /// Postgres takes those and cuts them: such a row is told of, and the UPDATE `refused` names cuts it. A uuid or JSON column
    /// is cast to text.
    fn past(&self, column: &str) -> String {
        let c = crate::text::quoted(column);
        match self {
            Narrowed::Length(n) => format!("character_length(CAST({c} AS VARCHAR)) > {n}"),
            Narrowed::Places(_, p) => format!("{c} <> {}({c}, {p})", crate::meant::ROUNDED),
        }
    }

    /// The refusal, where `rows` of the table's don't fit: with the UPDATE that makes them.
    fn refused(&self, table: &str, column: &str, rows: u64) -> anyhow::Error {
        match self {
            Narrowed::Length(n) => crate::codes::coded("22001", format!("value too long for type character varying({n}) ({rows} rows of {table} are longer): UPDATE {table} SET {column} = left({column}, {n}) WHERE length({column}) > {n} first")),
            Narrowed::Places(t, p) => crate::codes::coded("42804", format!("{rows} rows of {table} have more than {p} digits past the second in {column}: ALTER TABLE {table} ALTER COLUMN {column} TYPE {} rounds them, writing the rows again", crate::types::written(t))),
        }
    }
}

/// A column whose name says it is the system's (`_row_id`, `_deleted`, a stored name's `~2`…): no ALTER changes it.
fn system_column(c: &str) -> bool { crate::text::NAMES.contains(&c) || c == "_old_version" || c == "_deleted" || c.contains('~') }

/// What an ALTER of table `name`'s `column` asks first (`alter_column`, and a transaction's, `txn::kept_ddl`): a table not a
/// materialized view's own, whose columns are its query's, and a column of its own, not the system's.
pub(crate) async fn column_alterable(lake: &Lake, name: &str, column: &str) -> Result<()> {
    if let Some(owner) = query_owned(lake, name).await? {
        bail!(crate::codes::coded("42809", format!("{name} is materialized view {owner}'s: its columns are its query's")));
    }
    ensure!(!system_column(column), "{column} is a system column: it stays as it is");
    Ok(())
}

/// The materialized view whose rows table `name` holds (its own, a window view's `{v}_final`: `views::final_of`, or a run's), if
/// one does: its columns are its query's.
pub(crate) async fn query_owned(lake: &Lake, name: &str) -> Result<Option<String>> {
    let owned = lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::views::view_key(&crate::once::open(name))).await?.is_some();
    match owned {
        true => Ok(Some(name.to_string())),
        false => crate::views::final_of(lake, name).await,
    }
}

async fn alter_column(lake: &Lake, table: &str, column: &str, change: Change) -> Result<Value> {
    let name = local(lake, table).ok_or_else(|| crate::codes::coded("0A000", format!("{table} is an attached lake's: ALTER it from a node of that lake")))?;
    if let Change::Place(place) = &change {
        // (a view's columns move with its own ALTER, which says how its query changes)
        let materialized = lake.cat.get::<Value>(&crate::views::view_key(&name)).await?.is_some();
        if materialized || lake.cat.get::<StoredView>(&query_key(&name)).await?.is_some_and(|v| !v.external) {
            let kind = if materialized { "a materialized view: ALTER MATERIALIZED VIEW" } else { "a view: ALTER VIEW" };
            return Err(crate::codes::coded("42809", format!("{name} is {kind} {name} ALTER COLUMN {} {}", crate::objects::ident(column), place.sql())));
        }
    }
    let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(&name)).await? else { anyhow::bail!("no table {name}") };
    if let Some(f) = m.kept_by() {
        return Err(TableMeta::kept_elsewhere(&name, f, "its columns are Iceberg's: ALTER COLUMN would change only Pondra's record"));
    }
    column_alterable(lake, &name, column).await?;
    if let c @ (Change::Default(_) | Change::NotNull(_) | Change::Identity { .. } | Change::Fill(_)) = change {
        return crate::defaults::alter(lake, &name, column, c).await; // (no name or type changes: a view that reads the table doesn't stop it)
    }
    if let Change::Place(place) = change {
        return place_column(lake, &name, m, column, &place).await;
    }
    let dropped = matches!(change, Change::Drop { .. });
    if dropped {
        crate::seq::droppable(lake, &name, &m, column).await?;
    }
    let was = (dropped && crate::links::holds(&m)).then(|| m.clone()); // (the tables its FOREIGN KEY named, let off once the DROP is in)
    let had = m.expect.clone();
    // (a column's rows that must fit a type that holds less are looked at before the entry changes: `rows_fit`)
    let looks = match &change {
        Change::Type(sql_type) => narrowed(&m, column, sql_type)?.map(|n| (n, m.clone())),
        _ => None,
    };
    let Some((what, carried)) = column_changed(lake, &name, &mut m, column, change, true).await? else { return Ok(j!({"table": name, "unchanged": true})) };
    if let Some((n, before)) = looks {
        rows_fit(lake, &name, &before, &m, column, n).await?;
        if !m.publish.is_empty() {
            crate::outside::publish_all(lake).await?; // (other engines see it at once, as the other type changes)
        }
        return Ok(j!({"table": name, "altered": what}));
    }
    let mut puts = vec![(table_key(&name), json(&m))];
    puts.extend(carried);
    puts.extend(deleted_follows(lake, &name, &m).await?);
    lake.cat.commit(puts, &crate::rules::whole::gone(&had, &m.expect)).await?; // (a dropped column's whole-table rules' totals go with them)
    if dropped {
        crate::seq::drop_owned(lake, &m, &[]).await?; // (an identity's sequence goes with its column, as in Postgres)
    }
    if let Some(was) = &was {
        crate::links::let_off(lake, was).await;
    }
    if !m.publish.is_empty() {
        crate::outside::publish_all(lake).await?; // (other engines see the new names at once: they write by them)
    }
    Ok(j!({"table": name, "altered": what}))
}

/// A column's new type that holds less (`narrowed`): its rows are looked at as SET NOT NULL's are (`held_from_now`), every row
/// and not the asker's view of them. The entry keeps the type only when each of them fits.
async fn rows_fit(lake: &Lake, table: &str, before: &TableMeta, after: &TableMeta, column: &str, to: Narrowed) -> Result<()> {
    let past = format!("SELECT count(*) AS n FROM {} WHERE {}", crate::write::sql_name(table), to.past(column));
    let back = before.clone();
    let off = move |m: &mut TableMeta| *m = m.with_columns_of(&back); // (the columns as the ALTER found them, under the lake's lock)
    match crate::constraints::held_from_now(lake, table, (before, after), off, &past).await? {
        0 => Ok(()),
        rows => Err(crate::codes::About::column(table, column).on(to.refused(table, column, rows))),
    }
}

/// What refuses a change of `columns[0]` by whoever reads it, for `column_changed` and `retypable` alike: the views, functions and
/// tasks that name it (`readers`, from `column_reader_keys`; a RENAME's views are carried when `carries`), who the history saw
/// read it (`read_by::check`), and the table's own links that name it as a parent (a self-reference), for a DROP or a TYPE.
pub(crate) async fn readers_refuse(lake: &Lake, name: &str, m: &TableMeta, columns: &[&str], change: &Change, readers: &std::collections::BTreeSet<String>, carries: bool) -> Result<()> {
    let column = columns[0];
    // (a link refuses a TYPE as a DROP does, 2BP01: a view alone keeps 0A000)
    let drop = matches!(change, Change::Drop { .. }) || (matches!(change, Change::Type(_)) && readers.iter().any(|k| k.starts_with("t/")));
    if !carries && !readers.is_empty() {
        return Err(crate::rules::alter::used_by(name, &labelled(lake, &[name.to_string()], columns, readers).await?, drop));
    }
    Box::pin(crate::read_by::check(lake, name, m, column, change)).await?; // (and who the history saw read it: Q4, in a protected database)
    // (its own links, the ones naming its own table (a self-reference): a DROP or TYPE of one of their parent keys refuses as
    // another table's link does; their own columns go as any child's do, `constraints::without_column`)
    if matches!(change, Change::Drop { .. } | Change::Type(_)) {
        let own: Vec<String> = m.links().filter(|c| c.references.as_ref().is_some_and(|(p, k)| p == name && k.iter().any(|x| x == column))).map(|c| link_label(&c.name, name)).collect();
        if !own.is_empty() {
            return Err(crate::rules::alter::used_by(name, &own, matches!(change, Change::Drop { .. })));
        }
    }
    Ok(())
}

/// Do the rows there already read as `sql_type`, so that the column's entry alone changes and no row is written (`Retype`)? True
/// where the stored type is the column's own or widens (`widens`), and no other check of the rows is needed: false for an enum;
/// a type the lake checks as it is written (uuid, JSON, JSONB, one `column_types::stored` knows) when the column doesn't hold
/// that very type; a moment that loses digits past the second (`Narrowed::Places`: rounded, so the rows are written again); a
/// column a partition, a spec or a whole-table rule reads; and a REAL a CHECK or a UNIQUE's expression reads (`c::text` and `c * c` are others of the same
/// value as a DOUBLE).
pub(crate) async fn reads_as(lake: &Lake, m: &TableMeta, column: &str, sql_type: &str) -> Result<bool> {
    let Some(stored) = m.stored(column).map(str::to_string) else { return Ok(false) };
    let (planned, held, enumerated) = crate::write::column_type(lake, sql_type).await?;
    let own = m.col(&stored).and_then(|c| c.held.clone());
    let checked = |h: &str| matches!(h, "uuid" | "json" | "jsonb") || crate::column_types::stored(h).is_some();
    if enumerated.is_some() || (held != own && (held.as_deref().is_some_and(checked) || own.as_deref().is_some_and(checked))) {
        return Ok(false);
    }
    if matches!(narrowed(m, column, sql_type)?, Some(Narrowed::Places(..))) {
        return Ok(false);
    }
    let partition = m.partition.iter().chain(m.specs.values()).filter_map(|p| crate::partition::Spec::parse(p).ok()).any(|s| s.columns().iter().any(|c| *c == stored));
    let (old, new) = (crate::answer::dtype(&m.col(&stored).expect("a live column").dtype)?, crate::answer::dtype(&planned)?);
    let real = old != new && matches!(old, datafusion::arrow::datatypes::DataType::Float32);
    let reads = |check: &str| crate::rules::alter::check_reads(check, column);
    let checked = m.expect.iter().any(|e| reads(&e.check) && crate::rules::whole::is_whole(e)) || real && (m.checks.iter().any(|(_, check)| reads(check)) || m.constraints.iter().any(|c| c.over.is_some() && crate::over::reads(c).iter().any(|r| r == column)));
    if partition || checked {
        return Ok(false);
    }
    Ok(old == new || widens(&old, &new))
}

/// What refuses a column's type changing by a table made again (`replace::retyped`): what `column_changed` refuses for a type
/// (`readers_refuse`, over the readers of the column), the column's grants' row filters, the expectations that drop a row
/// reading it (the copy would drop rows), a table that merges its columns, and an identity column's type, a whole number.
pub(crate) async fn retypable(lake: &Lake, name: &str, m: &TableMeta, r: &Retyped) -> Result<()> {
    let column = r.column.as_str();
    let Some(stored) = m.stored(column).map(str::to_string) else { bail!(crate::rules::alter::no_column(name, column)) };
    if let Some(f) = m.kept_by() {
        return Err(TableMeta::kept_elsewhere(name, f, "its columns are Iceberg's: ALTER COLUMN would change only Pondra's record"));
    }
    column_alterable(lake, name, column).await?;
    let change = Change::Type(r.sql_type.clone());
    let readers = column_reader_keys(lake, name, &[column]).await?;
    readers_refuse(lake, name, m, &[column], &change, &readers, false).await?;
    let (_, refused, _) = crate::users::columns_followed(lake, name, column, None).await?;
    if !refused.is_empty() {
        return Err(crate::codes::coded("0A000", format!("cannot alter type of a column used in a policy definition: {column} of {name} is read by {}", refused.join(", "))));
    }
    if let Some(e) = m.expect.iter().find(|e| matches!(e.on, crate::table_record::OnViolation::Drop) && crate::rules::alter::check_reads(&e.check, column)) {
        return Err(crate::codes::coded("0A000", format!("{column} is read by {} in {name}, which drops the rows it refuses: the copy of {name} would drop them: drop the expectation, change the type, then add it again", e.name)));
    }
    if !m.merge.is_empty() {
        return Err(crate::codes::coded("0A000", format!("{name} merges its columns by key: a table that merges can't have {column}'s type changed by a copy: change the table's merge first")));
    }
    use datafusion::arrow::datatypes::DataType as Arrow;
    if m.col(&stored).is_some_and(|c| c.identity.is_some()) && !matches!(crate::answer::dtype(&crate::write::column_type(lake, &r.sql_type).await?.0)?, Arrow::Int16 | Arrow::Int32 | Arrow::Int64) {
        return Err(crate::codes::coded("22023", "identity column type must be smallint, integer, or bigint"));
    }
    Ok(())
}

/// `ALTER TABLE t RENAME COLUMN a TO b`, `DROP COLUMN [IF EXISTS] a`, `ALTER COLUMN a TYPE t` made to table `name`'s entry `m`, as
/// `alter_column` makes it at once, but not written: what changed (None: nothing did, a column dropped IF EXISTS that isn't
/// there or a type it has). A transaction keeps it until COMMIT (step 10, T3b: `txn::kept_ddl`), and the leader makes it again
/// there on the entry it holds. The catalog changes, the files never do (ADR-022). A column keeps the name it was written under
/// (`TableMeta::columns`); `names` says what SQL calls it, `dropped` that nothing reads it again. A type only widens (what every
/// file holds still reads as it). Refused as at once: a column there or not, a view that names the column (or a RENAME's new
/// name) or any materialized view or task over the table (`column_readers`), a role a dropped column has, a type that doesn't widen.
/// With `carry` (`alter_column`, at once), a RENAME also rewrites the plain views it can (`carried_views`), in the puts it
/// returns with what changed; a transaction's kept RENAME doesn't (`carry` false), so it refuses while a view names the column.
/// The grants on the column follow the same way (`users::columns_followed`): a DROP that a row filter reads refuses, always.
pub(crate) async fn column_changed(lake: &Lake, name: &str, m: &mut TableMeta, column: &str, change: Change, carry: bool) -> Result<Option<(Value, Vec<(String, Vec<u8>)>)>> {
    let system = system_column;
    let Some(stored) = m.stored(column).map(str::to_string) else {
        ensure!(matches!(change, Change::Drop { if_exists: true }), crate::rules::alter::no_column(name, column));
        return Ok(None);
    };
    // (Postgres's codes for a column a view uses: `rules::alter::used_by`)
    let mut columns = vec![column];
    if let Change::Rename(to) = &change {
        columns.push(to);
    }
    let mut readers = column_reader_keys(lake, name, &columns).await?;
    let carries = carry && matches!(change, Change::Rename(_)); // (the rename refuses for the views it can't carry, after it)
    readers_refuse(lake, name, m, &columns, &change, &readers, carries).await?;
    let mut puts = vec![];
    // (its own: the edits below take the entry; a spec before it too, `TableMeta::specs`, whose files are read, and published,
    // by its columns)
    let partition: Vec<String> = m.partition.iter().chain(m.specs.values()).filter_map(|p| crate::partition::Spec::parse(p).ok()).flat_map(|s| s.columns().into_iter().map(str::to_string).collect::<Vec<_>>()).collect();
    let what = match change {
        Change::Rename(to) => {
            ensure!(!to.is_empty(), crate::codes::coded("42601", "a column needs a name"));
            ensure!(!system(&to), crate::codes::coded("42701", format!("{to} is a system column's name")));
            ensure!(m.stored(&to).is_none(), crate::rules::alter::has_column(name, &to));
            let (grant_puts, _, changed) = crate::users::columns_followed(lake, name, column, Some(to.as_str())).await?;
            if !carry && changed {
                return Err(crate::rules::alter::named_by_grants(name, column, false));
            }
            m.rename_column(&stored, &to);
            rename_link_key(m, name, column, &to); // (its own links to its own column, a self-reference, follow it in a transaction too)
            m.constraints.iter_mut().for_each(|c| crate::over::renamed(c, column, &to));
            for condition in m.checks.iter_mut().map(|(_, c)| c).chain(m.expect.iter_mut().map(|e| &mut e.check)) {
                *condition = crate::rules::alter::check_renamed(condition, column, &to); // (its checks are in SQL's names: they follow it)
            }
            if carry {
                puts = carried_views(lake, name, m, column, &to, &mut readers).await?;
                puts.extend(carried_links(lake, name, column, &to, &mut readers).await?);
                if !readers.is_empty() {
                    return Err(crate::rules::alter::used_by(name, &labelled(lake, &[name.to_string()], &[column, to.as_str()], &readers).await?, false));
                }
            }
            puts.extend(grant_puts); // (its grants follow the rename: none in a transaction, which refused above)
            j!({"renamed": column, "to": to})
        }
        Change::Drop { .. } => {
            let role = match () {
                _ if m.key.contains(&stored) => "key",
                _ if partition.contains(&stored) => "partition_by",
                _ if m.ttl.as_ref().is_some_and(|(c, _)| *c == stored) => "ttl",
                _ if m.order.as_ref() == Some(&stored) => "order_by",
                _ => "",
            };
            ensure!(role.is_empty(), crate::rules::alter::stays(name, column, role));
            ensure!(m.live().count() > 1 + usize::from(m.stored("_deleted").is_some()), crate::rules::alter::last_column(name, column));
            let (grant_puts, refused, changed) = crate::users::columns_followed(lake, name, column, None).await?;
            if !refused.is_empty() {
                return Err(crate::rules::alter::filtered_by(name, column, &refused));
            }
            if !carry && changed {
                return Err(crate::rules::alter::named_by_grants(name, column, true));
            }
            puts.extend(grant_puts); // (its grants lose the column, or go)
            m.cluster.retain(|c| *c != stored);
            m.merge.remove(&stored);
            crate::constraints::without_column(m, &stored); // (its UNIQUE and the facts naming it go with it, as in Postgres)
            m.checks.retain(|(_, condition)| !crate::rules::alter::check_reads(condition, column)); // (and its checks, with the marks of those said NOT VALID)
            m.unproven.retain(|(check, _)| m.checks.iter().any(|(name, _)| name == check));
            m.expect.retain(|e| !crate::rules::alter::check_reads(&e.check, column));
            m.drop_column(&stored);
            j!({"dropped": column})
        }
        Change::Type(sql_type) => {
            let (held, declared) = (m.col(&stored).and_then(|c| c.held.clone()), crate::types::declared(&sql_type)?);
            if let Some(t) = declared.as_deref().filter(|t| matches!(*t, "uuid" | "json" | "jsonb")) {
                if held.as_deref() != Some(t) {
                    return Err(crate::codes::coded("42804", not_held(column, t)));
                }
                return Ok(None);
            }
            if held.is_some() && held == declared {
                return Ok(None); // (the type it is held as already: unchanged)
            }
            let ctx = crate::column_sql::reads_types(Default::default());
            // (a moment's digits are the column's, not its storage's: its plain type is what is stored)
            let plain = declared.as_deref().and_then(crate::rules::create::plain_moment).map_or_else(|| sql_type.clone(), |t| t.to_string());
            ctx.sql(&format!("CREATE TABLE t (c {plain})")).await?;
            let new = crate::answer::stored(ctx.table("t").await?.schema().field(0).data_type());
            let old = crate::answer::dtype(&m.col(&stored).expect("a live column").dtype)?;
            if let Some(wanted) = declared.clone().filter(|_| old == new) {
                // A length on text, or a moment's digits: one that holds more is taken at once; one that holds less, once the rows
                // there fit it, which `alter_column` looks at first (`narrowed`). A column held as uuid, JSON or an enum is text
                // too (Postgres casts them by assignment), so its held type and labels are taken off before the length is put on.
                if let Some(Narrowed::Places(..)) = narrowed(m, column, &sql_type)? {
                    // (its rows are written again, rounded, by the ALTER: `replace::retyped`; an entry alone can't round them)
                    return Err(crate::codes::coded("42804", format!("{column} has more digits past the second than {sql_type}: ALTER TABLE {name} ALTER COLUMN {column} TYPE {sql_type} rounds its rows, writing them again")));
                }
                if !carry && narrowed(m, column, &sql_type)?.is_some() {
                    return Err(crate::codes::coded("42804", format!("{column}'s type changed meanwhile: its rows are looked at for one that holds less when its ALTER runs, so run the ALTER again")));
                }
                m.hold_column(&stored, None);
                m.hold_column(&stored, Some(wanted.clone()));
                j!({"column": column, "type": wanted.to_lowercase()})
            } else {
                if old == new && (held.is_some() || m.col(&stored).is_some_and(|c| c.labels.is_some())) {
                    // (a uuid, a length or an enum is text held a way: as text, every row reads as it did, as Postgres casts them)
                    m.hold_column(&stored, None);
                } else if old == new {
                    return Ok(None);
                }
                if !(old == new || widens(&old, &new)) {
                    // (a type of the types section by its own name, a FILE's not its struct: `column_types`)
                    let shown = held.as_deref().filter(|h| crate::column_types::stored(h).is_some()).map_or_else(|| crate::type_names::name(&old), str::to_lowercase);
                    return Err(crate::codes::coded("42804", format!("{column} is {shown}: a column's type can only widen (a smaller integer to a bigger one, REAL to DOUBLE, a DECIMAL to more digits), which every file already written still reads as: ALTER TABLE {name} ALTER COLUMN {column} TYPE {sql_type} USING {column}::{sql_type} writes its rows again")));
                }
                if old != new && partition.contains(&stored) {
                    return Err(crate::codes::coded("0A000", format!("{column} is {name}'s partition_by column, and its files are in folders named by its values as they are written now: its type stays (CREATE TABLE … WITH (partition_by = …) AS SELECT … with a CAST makes a table with the other)")));
                }
                if let Some(e) = m.expect.iter().find(|e| old != new && crate::rules::alter::check_reads(&e.check, column) && crate::rules::whole::is_whole(e)) {
                    // (its totals' types are the column's: the rows written so far summed as it was)
                    return Err(crate::codes::coded("0A000", format!("{column} is read by whole-table rule {}, whose running totals keep its type: drop the rule, change the type, then add it again", e.name)));
                }
                m.retype_column(&stored, crate::answer::type_name(&new));
                m.constraints.iter().filter(|c| crate::over::reads(c).iter().any(|r| r == column)).try_for_each(|c| crate::over::planned(m, c))?;
                j!({"column": column, "type": m.col(&stored).map(|c| c.dtype.as_str())})
            }
        }
        Change::Default(_) | Change::NotNull(_) | Change::Identity { .. } | Change::Fill(_) | Change::Place(_) => unreachable!("defaults::alter and place_column take them"),
    };
    Ok(Some((what, puts)))
}

/// What a setting says of the readers of a renamed object (`readers_follow`): `object` follows the object a reader reads
/// through renames, `name` stays on the name it reads. Stored as the about key `binding` of a view, as the statement's
/// option of a RENAME, and as the database's default under the plain key `binding`.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Binding {
    Object,
    Name,
}

impl Binding {
    /// The words a setting takes, in the order of the variants.
    pub const WORDS: &'static [&'static str] = &["object", "name"];

    /// The word a setting is said by.
    pub(crate) fn word(self) -> &'static str { Self::WORDS[self as usize] }

    /// The setting a word says (22023 for another word, naming the two).
    pub(crate) fn parse(word: &str) -> Result<Binding> {
        match Self::WORDS.iter().position(|w| *w == word) {
            Some(i) => Ok([Binding::Object, Binding::Name][i]),
            None => Err(crate::codes::coded("22023", format!("binding is {}, not '{word}'", Self::WORDS.iter().map(|w| format!("'{w}'")).collect::<Vec<_>>().join(" or ")))),
        }
    }

    /// The setting an about's `binding` key holds, if it holds one.
    pub(crate) fn of(about: &crate::store::About) -> Option<Binding> { about.get("binding")?.as_str().and_then(|w| Self::parse(w).ok()) }
}

/// The plain key a database's default setting is kept under (`ALTER DATABASE d SET (binding = …)`): read by `carried_readers`.
pub(crate) const DEFAULT_KEY: &str = "binding";

/// The plain key a database's default table and file format is kept under (`ALTER DATABASE d SET (default_table_format = …)`),
/// a map of the two keys' values (not to be confused with `DEFAULT_KEY`): read by `set::table_format`.
pub(crate) const FORMAT_DEFAULTS_KEY: &str = "defaults";

/// A default_table_format other than Pondra's, stored (I11b): the lake is raised first (`format::OWN_TABLES`).
async fn own_default(lake: &Lake, set: &std::collections::BTreeMap<String, String>) -> Result<()> {
    match set.get("default_table_format").map(String::as_str) {
        None | Some("pondra" | "default") => Ok(()),
        Some(_) => crate::format::require(lake, crate::format::OWN_TABLES, "a default_table_format other than pondra").await,
    }
}

/// `ALTER SCHEMA s SET (…)` and `RESET (…)` of a schema's default format (`set.rs`): run by the leader under the lake lock, as
/// `about::schema` changes a schema's meaning. public has no record of its own, so its defaults are the database's.
async fn schema_defaults(lake: &Lake, name: &str, set: std::collections::BTreeMap<String, String>, reset: Vec<String>) -> Result<Value> {
    if name == PUBLIC {
        return Err(crate::codes::coded("0A000", format!("public takes its defaults from the database: ALTER DATABASE {} SET (…)", crate::naming::lake_name(lake))));
    }
    let key = schema_key(name);
    let Some(mut s) = lake.cat.get::<Schema>(&key).await? else {
        return Err(crate::codes::coded("3F000", no_schema(name)));
    };
    own_default(lake, &set).await?;
    s.defaults.extend(set);
    for k in &reset {
        s.defaults.remove(k);
    }
    lake.cat.commit(vec![(key, json(&s))], &[]).await?;
    Ok(j!({"schema": name, "defaults": s.defaults}))
}

/// `ALTER DATABASE d SET (…)` and `RESET (…)` of a database's default format, run on d's own leader as `binding_default` is. A
/// database with none left has no record.
async fn database_defaults(lake: &Lake, database: &str, set: std::collections::BTreeMap<String, String>, reset: Vec<String>) -> Result<Value> {
    let here = lake_name(lake);
    ensure!(database == here, crate::codes::coded("0A000", format!("this is the database {here}: ALTER DATABASE {database} SET (…) is run on {database}")));
    let mut defaults = lake.cat.get::<std::collections::BTreeMap<String, String>>(FORMAT_DEFAULTS_KEY).await?.unwrap_or_default();
    own_default(lake, &set).await?;
    defaults.extend(set);
    for k in &reset {
        defaults.remove(k);
    }
    let (puts, gone) = match defaults.is_empty() {
        true => (vec![], vec![FORMAT_DEFAULTS_KEY.to_string()]),
        false => (vec![(FORMAT_DEFAULTS_KEY.to_string(), json(&defaults))], vec![]),
    };
    lake.cat.commit(puts, &gone).await?;
    Ok(j!({"database": database, "defaults": defaults}))
}

/// `ALTER DATABASE d SET (binding = …)` or `RESET (binding)`: run on d's own leader, as `protect::set` is (`database == here`).
async fn binding_default(lake: &Lake, database: &str, binding: Option<Binding>) -> Result<Value> {
    let here = lake_name(lake);
    ensure!(database == here, crate::codes::coded("0A000", format!("this is the database {here}: ALTER DATABASE {database} SET (binding = …) is run on {database}")));
    if binding.is_some() {
        bindings_kept(lake).await?;
    }
    let (puts, gone) = match binding {
        Some(b) => (vec![(DEFAULT_KEY.to_string(), json(&b))], vec![]),
        None => (vec![], vec![DEFAULT_KEY.to_string()]),
    };
    lake.cat.commit(puts, &gone).await?;
    Ok(j!({"database": database, "binding": binding}))
}

/// The about key `binding` of a view (`ALTER VIEW v SET (binding = …)`): what a rename of a table or view it reads does to it.
/// Tasks and functions stay on the name.
pub const BINDING: crate::about::Key = crate::about::Key {
    name: "binding",
    holds: crate::about::Holds::OneOf(Binding::WORDS),
    about: "what a rename of what this view reads does to it: 'object' follows the object through renames, 'name' stays on the name",
    on: &[crate::about::Part::View],
    later: None,
};

/// `ALTER TABLE t RENAME TO u WITH (binding = 'object' | 'name')`, `ALTER VIEW v RENAME TO w WITH (…)` and `ALTER MATERIALIZED VIEW m
/// RENAME TO n WITH (…)` (`readers_follow`): the
/// RENAME's own setting, kept on its `Ddl::RenameTable`. Anything else in the WITH, or the option on another statement, is 42601.
pub(crate) fn with_tail(sql: &str) -> Option<crate::write::Stmt> {
    use crate::write::Stmt;
    static TAIL: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*(ALTER\s+(?:TABLE|(?:MATERIALIZED\s+)?VIEW)\b[^']*?)\s+WITH\s*\((.*)\)\s*;?\s*$").expect("a regex"));
    static SAID: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*binding\s*=\s*'([^']*)'\s*$").expect("a regex"));
    let c = TAIL.captures(sql)?;
    let Some(word) = SAID.captures(&c[2]) else {
        return Some(Stmt::Refused("42601", "WITH takes binding = 'object' or 'name' on a RENAME TO (ALTER TABLE t RENAME TO u WITH (binding = 'name'))".into()));
    };
    let binding = match Binding::parse(&word[1]) {
        Ok(b) => b,
        Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
    };
    match crate::write::parse(&c[1]) {
        Some(Stmt::Ddl(mut d)) if d.len() == 1 && matches!(d[0], Ddl::RenameTable { .. }) => {
            if let Ddl::RenameTable { binding: b, .. } = &mut d[0] {
                *b = Some(binding);
            }
            Some(Stmt::Ddl(d))
        }
        _ => Some(Stmt::Refused("42601", "binding is an option of ALTER TABLE | VIEW … RENAME TO only: WITH (binding = 'object' | 'name')".into())),
    }
}

/// Do a rename's readers (plain views) and grants follow it? The first setting given decides, the most specific first: the
/// reader's own (`reader`), the RENAME statement's (`statement`), the database's default (`database`); with none, a rename
/// follows unless its name `stays` (another rename or a table the transaction makes takes it: `staying`, or it runs at once
/// in a transaction). Any setting given replaces the built-in rule entirely.
pub(crate) fn readers_follow(reader: Option<Binding>, statement: Option<Binding>, database: Option<Binding>, stays: bool) -> bool {
    match reader.or(statement).or(database) {
        Some(setting) => setting == Binding::Object,
        None => !stays,
    }
}

/// The `from` names of `renames` that stay: another rename takes the name, or the transaction makes a table under it (dbt's
/// rename-and-replace: readers and grants stay on the name, which reads whatever takes it).
pub(crate) fn staying<'a>(renames: &[(&'a str, &'a str)], made: &[&str]) -> Vec<&'a str> {
    renames.iter().map(|(from, _)| *from).filter(|from| renames.iter().any(|(_, to)| to == from) || made.contains(from)).collect()
}

/// What `carried_readers` carries: the puts that rewrite the readers that follow the renames, the labels of the readers carried,
/// and the producers of the streaming tasks carried whose marks moved (`after_moved` has the sequencer forget them).
pub(crate) struct Carried {
    pub puts: Vec<(String, Vec<u8>)>,
    pub labels: Vec<String>,
    pub producers: Vec<String>,
}

/// The plain views (`q/`, not external) and the materialized views that follow the renames (`readers_follow`: each view's own
/// setting, `said` by the RENAME, the database's default, and `staying`), rewritten once with the renames each one follows: their
/// puts, and the labels of the views carried. A materialized view is carried with its names and texts moved (`View::tables_renamed`,
/// its authored text proved again); one kept by key with changes still to run on a table renamed here (`rerun::behind`, at `at`,
/// the log's end the renames take) is carried too, marked `Rerun::renamed`, so its next run works every key out (`ran_before`): a
/// node from before that doesn't know the mark is refused (`format::RENAMED`). A plain view is carried when it plans to the outputs
/// it had. A streaming task is carried too (`Task::tables_renamed`): it reads and writes the new name from the rename on, and when
/// its source is renamed, its marks move to the rename's end (`Carried::producers`), which needs it caught up (`tasks::caught_up`).
/// The grants on the renamed tables that follow come with them. Refused, first that applies: a streaming task or a materialized
/// view that would stay on its name (`binding = 'name'`, `staying`); one still being filled (`views::unfilled`); a streaming task
/// whose source is renamed and hasn't read its newest rows within a second (`tasks::caught_up`; 55006: rename it again in a
/// moment); then a reader that can't be
/// rewritten (`renamed_by_views`). Scheduled tasks and functions stay on the name.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn carried_readers<'a>(lake: &'a Lake, renames: &'a [(&'a str, &'a str)], said: &'a [(&'a str, Binding)], staying: &'a [&'a str], at: u64) -> futures::future::BoxFuture<'a, Result<Carried>> {
    Box::pin(carried_readers_body(lake, renames, said, staying, at))
}

/// `carried_readers`'s body, as its box polls it.
async fn carried_readers_body(lake: &Lake, renames: &[(&str, &str)], said: &[(&str, Binding)], staying: &[&str], at: u64) -> Result<Carried> {
    let database = lake.cat.get::<Binding>(DEFAULT_KEY).await?;
    let follows = |reader: Option<Binding>, from: &str| readers_follow(reader, said.iter().find(|(f, _)| *f == from).map(|(_, b)| *b), database, staying.contains(&from));
    // (each reader key with the renames it reads, over every rename)
    let mut reads: std::collections::BTreeMap<String, Vec<(&str, &str)>> = Default::default();
    for &(from, to) in renames {
        for key in reader_keys(lake, from).await? {
            reads.entry(key).or_default().push((from, to));
        }
    }
    // (pass 1: the streaming tasks and the materialized views, which are carried or refused here; the plain views are for pass 2)
    let (mut stays, mut fills, mut reading) = (std::collections::BTreeSet::new(), std::collections::BTreeSet::new(), std::collections::BTreeSet::new());
    let (mut refused, mut carried, mut files) = (std::collections::BTreeSet::new(), std::collections::BTreeSet::new(), std::collections::BTreeSet::new());
    let (mut puts, mut plain, mut producers) = (vec![], vec![], vec![]);
    let mut late = false; // (a view carried with changes still to run: the format it needs, below)
    for (key, of) in reads {
        // (an entry is never its own reader: a view's own key moves with it, as `rename_view` moves it)
        if renames.iter().any(|(from, _)| key == crate::views::view_key(from) || key == crate::views::view_key(&crate::once::open(from))) {
            continue;
        }
        // (a workspace file that says it uses a name its readers move from: its text can't move with them, `file_uses.rs`)
        if key.starts_with(crate::file_uses::USES) {
            if of.iter().any(|(from, _)| follows(None, from)) {
                files.insert(key);
            }
            continue;
        }
        if !(key.starts_with("k/") || key.starts_with("v/")) {
            if key.starts_with("q/") {
                plain.push((key, of));
            }
            continue;
        }
        // (the names a reader takes and the texts it moves, built once for both kinds: the same as a plain view's)
        let name_of = |w: &str| of.iter().find(|(f, _)| *f == w).map_or_else(|| w.to_string(), |(_, t)| t.to_string());
        let to_of = |w: &str| local(lake, w).and_then(|n| of.iter().find(|(f, _)| *f == n).map(|(_, t)| t.to_string()));
        let edit = |text: &str| crate::rules::alter::relations_renamed(text, &to_of);
        if key.starts_with("k/") {
            let Some(task) = lake.cat.get::<crate::tasks::Task>(&key).await? else { continue };
            // (a task has no binding of its own: it follows a rename as its tables do)
            if of.iter().any(|(from, _)| !follows(None, from)) {
                stays.insert(key);
                continue;
            }
            // (a task reads its source's rows by name from its marks: its source's rows not yet read would be missed under the new
            // name, so it must be caught up first; the rename then moves its marks to `at`, and it reads the new name from there)
            let source_renamed = of.iter().any(|(from, _)| *from == task.source);
            if source_renamed && !crate::tasks::caught_up(lake, &key[2..], &task, at).await? {
                reading.insert(key);
                continue;
            }
            match task.tables_renamed(&edit, &name_of) {
                Some(r) => {
                    if source_renamed {
                        for p in crate::tasks::producers(&key[2..], &r) {
                            let done: u64 = lake.cat.get(&crate::store::producer_key(&p)).await?.unwrap_or(0);
                            puts.push((crate::store::producer_key(&p), json(&done.max(at))));
                            producers.push(p);
                        }
                    }
                    puts.push((key.clone(), json(&r)));
                    carried.insert(key);
                }
                None => {
                    refused.insert(key);
                }
            }
        } else {
            let entry = key[2..].to_string();
            let Some(v) = lake.cat.get::<crate::views::View>(&key).await? else { continue };
            if of.iter().any(|(from, _)| !follows(None, from)) {
                stays.insert(key);
            } else if crate::views::unfilled(lake, &entry, &v).await? {
                fills.insert(key);
            } else {
                // (behind on a table renamed here: its changes are under the old name, so the rewritten view works every key out once)
                let froms: Vec<&str> = of.iter().map(|(from, _)| *from).collect();
                let behind = crate::rerun::behind(lake, &entry, &v, at, &froms).await?;
                match v.tables_renamed(&edit, &name_of) {
                    Some(mut r) => {
                        // (its authored text moves with it, kept only where it still reads as the query)
                        r.authored = match crate::authored::Authored::of(&v.authored, v.definition()).and_then(&edit) {
                            Some(text) if proved_as_node(lake, &text, r.definition(), true).await => Some(crate::authored::Authored { text, of: r.definition().to_string() }),
                            _ => None,
                        };
                        if behind {
                            if let Some(rr) = r.rerun.as_mut() {
                                rr.renamed = Some(rr.renamed.map_or(at, |n| n.max(at)));
                                late = true;
                            }
                        }
                        puts.push((key.clone(), json(&r)));
                        carried.insert(key);
                    }
                    None => {
                        refused.insert(key);
                    }
                }
            }
        }
    }
    // (pass 2: the plain views, each with the renames it follows)
    let mut views = vec![];
    for (key, of) in plain {
        let Some(v) = lake.cat.get::<StoredView>(&key).await? else { continue };
        if v.external {
            continue;
        }
        let own = Binding::of(&v.own);
        let mine: Vec<(&str, &str)> = of.into_iter().filter(|(from, _)| follows(own, from)).collect();
        if !mine.is_empty() {
            views.push((key, v, mine));
        }
    }
    let named: Vec<&str> = renames.iter().map(|(f, _)| *f).filter(|f| !crate::sys::hidden(f) && (follows(None, f) || views.iter().any(|(_, _, m)| m.iter().any(|(g, _)| g == f)))).collect();
    let names = named.join(", ");
    // (the four refusals below name every table renamed, a follower that keeps its name too; the labels of the readers they name
    // are shown under the view's name)
    let renamed_names = renames.iter().map(|(f, _)| *f).filter(|f| !crate::sys::hidden(f)).collect::<Vec<_>>().join(", ");
    // (a reader's label under its view's name: an EMIT FINAL view's entry is `{name}$open`, as `views::made_from` names it)
    let named_as = |set: &std::collections::BTreeSet<String>| labels(set).into_iter().map(|l| l.strip_suffix("$open").map_or_else(|| l.clone(), str::to_string)).collect::<Vec<_>>();
    let shown = |set: &std::collections::BTreeSet<String>| named_as(set).join(", ");
    if !stays.is_empty() {
        return Err(crate::codes::coded("2BP01", format!("{renamed_names} is followed by {}, which keep rows derived from it: they can't stay on its name (binding = 'name', or a RENAME inside a transaction): drop them first, or rename WITH (binding = 'object')", shown(&stays))));
    }
    if !fills.is_empty() {
        return Err(crate::codes::coded("55006", format!("{renamed_names} is followed by {}, still being filled from its rows: rename it once they're filled (pondra.flows says when)", shown(&fills))));
    }
    if !reading.is_empty() {
        return Err(crate::codes::coded("55006", format!("{renamed_names} is followed by {}, still reading its newest rows: rename it again in a moment", shown(&reading))));
    }
    if !files.is_empty() {
        return Err(crate::codes::coded("2BP01", format!("{renamed_names} is listed in the upstream of {}, whose text a rename doesn't change: save them with the new name in their upstream (their front matter) first", shown(&files))));
    }
    let mv_labels = named_as(&carried);
    let mut stars: std::collections::BTreeMap<&str, Vec<(String, String)>> = Default::default();
    for (_, _, mine) in &views {
        for &(from, _) in mine {
            if !stars.contains_key(from) {
                stars.insert(from, star_of(lake, from).await?);
            }
        }
    }
    for (key, v, mine) in views {
        let to_of = |w: &str| local(lake, w).and_then(|n| mine.iter().find(|(f, _)| *f == n).map(|(_, t)| t.to_string()));
        let edit = |text: &str| crate::rules::alter::relations_renamed(text, &to_of);
        let over: Vec<(String, Vec<(String, String)>)> = mine.iter().map(|(f, t)| (t.to_string(), stars[f].clone())).collect();
        match rewritten_view(lake, &key, v, &edit, &over, &mv_labels).await? {
            Some(put) => {
                puts.push(put);
                carried.insert(key);
            }
            None => {
                refused.insert(key);
            }
        }
    }
    if !refused.is_empty() {
        return Err(crate::rules::alter::renamed_by_views(&names, &labels(&refused)));
    }
    if late {
        // (a node from before drops the mark that a view works every key out, and runs it by key: `format::RENAMED`)
        crate::format::require(lake, crate::format::RENAMED, "a view carried by a rename with changes still to run").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))?;
    }
    let grants: Vec<(&str, &str)> = renames.iter().copied().filter(|(from, _)| follows(None, from)).collect();
    puts.extend(crate::users::tables_renamed(lake, &grants).await?);
    Ok(Carried { puts, labels: named_as(&carried), producers })
}

/// `name`'s columns as a rename's readers plan them: a table's, or a view's outputs (`answer::type_name`).
async fn star_of(lake: &Lake, name: &str) -> Result<Vec<(String, String)>> {
    if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
        return Ok(m.star_as_read());
    }
    let v = lake.cat.get::<StoredView>(&query_key(name)).await?.ok_or_else(|| anyhow::anyhow!("no table or view {name}"))?;
    Ok(view_outputs(lake, &v.sql).await?.into_iter().map(|(n, t, _)| (n, crate::answer::type_name(&t))).collect())
}

/// A plain view `v`, its entry `key`, with the names `edit` moves rewritten: its query and its authored text, kept only if it
/// plans to the outputs it had over `over` (the columns the renamed names have). None when `edit` gives None or the outputs
/// differ. A query that changes can't be read by a materialized view made from it (`made_from`), but by one of `carried` (labels
/// of the materialized views the same commit carries).
async fn rewritten_view(lake: &Lake, key: &str, v: StoredView, edit: &(dyn Fn(&str) -> Option<String> + Sync), over: &[(String, Vec<(String, String)>)], carried: &[String]) -> Result<Option<(String, Vec<u8>)>> {
    let Some(edited) = edit(&v.sql) else { return Ok(None) };
    let Some(sql) = crate::authored::reprint(&edited) else { return Ok(None) };
    let authored = match crate::authored::Authored::of(&v.authored, &v.sql).and_then(edit) {
        Some(text) if proved_as_node(lake, &text, &sql, false).await => Some(crate::authored::Authored { text, of: sql.clone() }),
        _ => None,
    };
    if sql != v.sql {
        // (but a materialized view made from it that is carried in the same commit reads the renamed tables itself: `carried`)
        made_from(lake, key.strip_prefix("q/").unwrap_or(key), "rename", carried).await?;
    }
    let was = outputs_over(lake, &v.sql, &[]).await.with_context(|| format!("view {}", key.strip_prefix("q/").unwrap_or(key)))?;
    let now = outputs_over(lake, &sql, over).await;
    if !now.is_ok_and(|now| now == was) {
        return Ok(None);
    }
    Ok(Some((key.to_string(), json(&StoredView { sql, authored, ..v }))))
}

/// The views among `readers` (`column_reader_keys`) that a RENAME of `column` to `to` carries, as the puts that rewrite them;
/// they leave `readers`, and the rest stay there and refuse. A plain view is carried when `column_renamed` rewrites its query
/// (kept as written, comments too: `reprint` makes its `sql`) and it plans to the outputs it had, as `m` (renamed) now lists
/// its columns: each one a SELECT of the table reads so. A materialized view made from it refuses, as a new query would.
async fn carried_views(lake: &Lake, name: &str, m: &TableMeta, column: &str, to: &str, readers: &mut std::collections::BTreeSet<String>) -> Result<Vec<(String, Vec<u8>)>> {
    let is = |n: &str| local(lake, n).as_deref() == Some(name);
    let edit = |text: &str| crate::rules::alter::column_renamed(text, &is, column, to);
    let over = vec![(name.to_string(), m.star())];
    let mut puts = vec![];
    for key in readers.clone() {
        let Some(view) = key.strip_prefix("q/") else { continue };
        let Some(v) = lake.cat.get::<StoredView>(&key).await? else { continue };
        if v.external || edit(&v.sql).is_none() {
            continue;
        }
        let Some(put) = rewritten_view(lake, &key, v, &edit, &over, &[]).await? else {
            return Err(crate::codes::coded("0A000", format!("{column} can't be renamed to {to}: {view}'s query would plan to other columns; drop {view}, rename the column, and create {view} again")));
        };
        puts.push(put);
        readers.remove(&key);
    }
    Ok(puts)
}

/// The tables among `readers` (`t/` keys) whose links to `name` key `column`: each takes `to` in them (`rename_link_key`), as the
/// puts that rewrite them. They leave `readers`, as the views `carried_views` carries do.
async fn carried_links(lake: &Lake, name: &str, column: &str, to: &str, readers: &mut std::collections::BTreeSet<String>) -> Result<Vec<(String, Vec<u8>)>> {
    let mut puts = vec![];
    for key in readers.clone() {
        if !key.starts_with("t/") {
            continue;
        }
        let Some(mut m) = lake.cat.get::<TableMeta>(&key).await? else { continue };
        rename_link_key(&mut m, name, column, to);
        puts.push((key.clone(), json(&m)));
        readers.remove(&key);
    }
    Ok(puts)
}

/// A CREATE OR REPLACE of `name` refuses for a column `old` has and `new` hasn't that a link to `name` keys, as a DROP COLUMN
/// does (2BP01). Its other links follow the table by name (`replace`).
pub(crate) async fn links_kept(lake: &Lake, name: &str, old: Option<&TableMeta>, new: &TableMeta) -> Result<()> {
    let Some(old) = old else { return Ok(()) };
    let now: Vec<String> = new.logical_columns().into_iter().map(|(n, _)| n).collect();
    let gone: Vec<String> = old.logical_columns().into_iter().map(|(n, _)| n).filter(|n| !now.contains(n)).collect();
    if gone.is_empty() {
        return Ok(()); // (no column: `labelled` would name every link to `name`)
    }
    let columns: Vec<&str> = gone.iter().map(String::as_str).collect();
    let keys: std::collections::BTreeSet<String> = column_reader_keys(lake, name, &columns).await?.into_iter().filter(|k| k.starts_with("t/")).collect();
    if !keys.is_empty() {
        return Err(crate::rules::alter::used_by(name, &labelled(lake, &[name.to_string()], &columns, &keys).await?, true));
    }
    Ok(())
}

/// The table of table `name`'s replaced rows (`sys::deleted`), if it has one, with `m`'s columns (`follow_columns`): its put,
/// to go in the commit with `m`.
pub(crate) async fn deleted_follows(lake: &Lake, name: &str, m: &TableMeta) -> Result<Option<(String, Vec<u8>)>> {
    let del = crate::sys::deleted(name);
    Ok(lake.cat.get::<TableMeta>(&table_key(&del)).await?.map(|mut d| {
        // (its replaced rows' table follows: the same columns, before its `_old_version`)
        d.follow_columns(m);
        (table_key(&del), json(&d))
    }))
}

/// `ALTER TABLE t ALTER COLUMN c FIRST | AFTER b`: the order SQL lists the columns in changes (`TableMeta::set_order`); the
/// stored order, which every file's field ids are places in, and the files never do. What reads the table's columns by
/// position keeps reading them as it did, in the same commit (`keep_readers`): a move is never refused for it.
async fn place_column(lake: &Lake, name: &str, mut m: TableMeta, column: &str, place: &Place) -> Result<Value> {
    let Some((mut puts, readers)) = column_placed(lake, name, &mut m, column, place).await? else { return Ok(j!({"table": name, "unchanged": true})) };
    puts.push((table_key(name), json(&m)));
    lake.cat.commit(puts, &[]).await?;
    published_after_move(lake, &m, &readers).await?;
    let mut out = j!({"table": name, "altered": {"column": column, "place": place.sql()}});
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(out)
}

/// `ALTER COLUMN c FIRST | AFTER b` made to table `name`'s entry `m`, as `place_column` makes it at once, but not written:
/// the puts of what reads the table's columns by position (`keep_readers`), and those readers. None: it is there already.
/// A transaction keeps it until COMMIT when nothing reads the table by position (step 10, T3b: `txn::kept_ddl`).
pub(crate) async fn column_placed(lake: &Lake, name: &str, m: &mut TableMeta, column: &str, place: &Place) -> Result<Option<(Vec<(String, Vec<u8>)>, Vec<String>)>> {
    ensure!(m.stored(column).is_some(), crate::rules::alter::no_column(name, column));
    if let Place::After(b) = place {
        ensure!(b == column || (m.stored(b).is_some() && b != "_deleted"), crate::rules::alter::no_column(name, b));
    }
    let order: Vec<String> = m.sql_names(); // (SQL's names, SQL's order)
    let new = place.put(&order, column).map_err(|e| crate::codes::coded("42P10", e))?; // (Postgres's invalid column reference)
    if new == order {
        return Ok(None);
    }
    let was = m.star(); // (what `SELECT *` lists)
    let stored: Vec<String> = new.iter().map(|c| m.stored(c).expect("a live column").to_string()).collect();
    m.set_order(stored); // (back as stored: nothing kept)
    // (what reads it by position keeps reading it as it did, in the same commit: `keep_readers`)
    keep_readers(lake, name, column, was, m.star()).await.map(Some)
}

/// Once columns moved: other engines list them in SQL's order too, the table's and its readers' that list them anew.
async fn published_after_move(lake: &Lake, m: &TableMeta, readers: &[String]) -> Result<()> {
    if !m.publish.is_empty() || readers.iter().any(|r| r.contains("new order")) {
        crate::outside::publish_all(lake).await?;
    }
    Ok(())
}

/// A view's query's outputs, as it plans now: (name, type, may be NULL), in its order. Planned as the node's own: a query
/// the lake keeps (or one a column's move rewrote from it), whose shape is the lake's, whoever moves the column.
pub(crate) async fn view_outputs(lake: &Lake, sql: &str) -> Result<Vec<(String, datafusion::arrow::datatypes::DataType, bool)>> {
    let node = &crate::auth::Principal::node().scope;
    let planned = async { plan_of(lake, &crate::routines::expand(lake, sql, node).await?, node).await };
    let (_, df) = Box::pin(crate::set::of_node(planned)).await?;
    Ok(df.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect())
}

/// `expanded`, a query as the front leaves it, planned under `scope` as a node plans one to run it, and the session it is
/// planned in.
pub(crate) async fn plan_of(lake: &Lake, expanded: &str, scope: &crate::rights::Scope) -> Result<(datafusion::prelude::SessionContext, datafusion::prelude::DataFrame)> {
    let planned = crate::sys::planned(expanded)?;
    let ctx = crate::query::session_for(lake, &planned, "", None, scope).await?;
    let df = crate::engine::sql(&ctx, &planned).await?;
    Ok((ctx, df))
}

/// Where each of a view's outputs `was` goes once `column` is put at `place`, as `rules::alter::moved` takes it (the
/// place each now comes from); None when it is there already.
fn view_places(name: &str, was: &[String], column: &str, place: &Place) -> Result<Option<Vec<usize>>> {
    ensure!(was.iter().any(|c| c == column), crate::rules::alter::no_column(name, column));
    if let Place::After(b) = place {
        ensure!(b == column || was.iter().any(|c| c == b), crate::rules::alter::no_column(name, b));
    }
    let twice = was.iter().enumerate().find(|(i, c)| was[..*i].contains(c)).map(|(_, c)| c);
    if let Some(c) = twice {
        return Err(crate::codes::coded("42702", format!("{name} has two columns named {c}: name them apart in its query first")));
    }
    let order = place.put(was, column).map_err(|e| crate::codes::coded("42P10", e))?;
    Ok((order != was).then(|| order.iter().map(|c| was.iter().position(|w| w == c).expect("a column it has")).collect()))
}

/// `ALTER VIEW v ALTER COLUMN c FIRST | AFTER b`: its query with its outputs in the new order (`rules::alter::moved`: each
/// SELECT list, VALUES row and `ORDER BY 2`), kept only once it plans to the very columns it had, in that order. A view
/// keeps no rows, so nothing else changes: its key facts and comments go by name. A view with `*` over it follows; a
/// materialized view made from it with `*` runs the query it was made with, and lists its columns anew (`keep_readers`).
async fn place_view_column(lake: &Lake, name: &str, column: &str, place: &Place) -> Result<Value> {
    let Some(before) = lake.cat.get::<StoredView>(&query_key(name)).await? else {
        let materialized = lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::views::view_key(&crate::once::open(name))).await?.is_some();
        return Err(match (materialized, lake.cat.get::<TableMeta>(&table_key(name)).await?.is_some()) {
            (true, _) => crate::codes::coded("42809", format!("{name} is a materialized view: ALTER MATERIALIZED VIEW {name} ALTER COLUMN {} {}", crate::objects::ident(column), place.sql())),
            (false, true) => crate::codes::coded("42809", format!("{name} is a table: ALTER TABLE {name} ALTER COLUMN {} {}", crate::objects::ident(column), place.sql())),
            _ => crate::codes::coded("42P01", format!("no view {name}")),
        });
    };
    ensure!(!before.external, crate::codes::coded("0A000", format!("{name} is an external table: its columns are its files' own, in their order")));
    let was = view_outputs(lake, &before.sql).await.with_context(|| format!("view {name}"))?;
    let names: Vec<String> = was.iter().map(|(c, ..)| c.clone()).collect();
    let Some(order) = view_places(name, &names, column, place)? else { return Ok(j!({"view": name, "unchanged": true})) };
    if crate::views::shown(&before.sql) != before.sql {
        return Err(crate::rules::alter::cant_move(name, column, "its query is kept rewritten (measures, MATCH_RECOGNIZE)", "VIEW"));
    }
    let sql = crate::rules::alter::moved(&before.sql, &order).map_err(|why| crate::rules::alter::cant_move(name, column, &why, "VIEW"))?;
    let now = view_outputs(lake, &sql).await.map_err(|e| crate::rules::alter::cant_move(name, column, &format!("moved, its query doesn't plan ({e:#})"), "VIEW"))?;
    let want: Vec<_> = order.iter().map(|&i| was[i].clone()).collect();
    ensure!(now == want, crate::rules::alter::cant_move(name, column, "moved, its query plans to other columns", "VIEW"));
    // (what reads it by position is a materialized view reading it with `*`, which holds its query as it was when it was
    // made (`views::written_in`): it runs as it did, its rows kept)
    let (authored, notice) = authored_moved(lake, &before.authored, &before.sql, &order, &sql, false).await;
    lake.cat.commit(vec![(query_key(name), json(&StoredView { sql, authored, ..before }))], &[]).await?;
    // (those that list their columns as it gives them list them in its new order then: `keep_readers`, once it reads so)
    let typed = |c: &[(String, datafusion::arrow::datatypes::DataType, bool)]| c.iter().map(|(c, t, _)| (c.clone(), crate::answer::type_name(t))).collect::<Vec<_>>();
    let (puts, readers) = keep_readers(lake, name, column, typed(&was), typed(&now)).await?;
    if !puts.is_empty() {
        lake.cat.commit(puts, &[]).await?;
        crate::outside::publish_all(lake).await?;
    }
    let mut out = j!({"view": name, "altered": {"column": column, "place": place.sql()}});
    if let Some(n) = notice {
        out["notice"] = n.into();
    }
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(out)
}

/// Whether `text` reads as the view's query `now` (`authored::proved`), as the node's own scope proves it.
async fn proved_as_node(lake: &Lake, text: &str, now: &str, materialized: bool) -> bool {
    Box::pin(crate::set::of_node(crate::authored::proved(lake, text, now, materialized, &crate::auth::Principal::node().scope))).await
}

/// A view's query as written (`authored.rs`) with its columns moved as its query's were, proved again over the moved
/// query `now`; and what to tell when it couldn't be (its query is then shown as it reads).
async fn authored_moved(lake: &Lake, was: &Option<crate::authored::Authored>, query: &str, order: &[usize], now: &str, materialized: bool) -> (Option<crate::authored::Authored>, Option<&'static str>) {
    let Some(text) = crate::authored::Authored::of(was, query) else { return (None, None) };
    match crate::authored::moved(text, order) {
        Some(t) if proved_as_node(lake, &t, now, materialized).await => (Some(crate::authored::Authored { text: t, of: now.to_string() }), None),
        _ => (None, Some(crate::authored::UNMOVED)),
    }
}

/// A materialized view's query as its author wrote it, kept once it is proved to be the query the view keeps (`authored.rs`).
async fn written_as(lake: &Lake, name: &str, text: &str, sql: &str, scope: &crate::rights::Scope) -> Result<bool> {
    let key = crate::views::view_key(name);
    let Some(v) = lake.cat.get::<crate::views::View>(&key).await? else { return Ok(false) };
    if v.definition() != sql || !crate::authored::proved(lake, text, sql, true, scope).await {
        return Ok(false);
    }
    let wrote = lake.cat.amend(&key, |old| {
        let Some(old) = old else { return Ok(None) }; // (gone)
        let mut w: crate::views::View = serde_json::from_slice(old)?;
        if w.definition() != sql {
            return Ok(None); // (its query is another now: the text is not its)
        }
        w.authored = Some(crate::authored::Authored { text: text.to_string(), of: sql.to_string() });
        Ok(Some(json(&w)))
    }).await?;
    crate::views::forget(lake); // (the commit hook's copy of the view goes: it reads this text now)
    Ok(wrote)
}

/// What a finishing SELECT (`finish.rs`) answers over partial rows of schema `partial`: its columns' names and types.
async fn finished_columns(lake: &Lake, partial: &datafusion::arrow::datatypes::SchemaRef, sql: &str) -> Result<Vec<(String, datafusion::arrow::datatypes::DataType)>> {
    let aux = lake.session();
    let none = aux.read_batch(datafusion::arrow::record_batch::RecordBatch::new_empty(partial.clone()))?;
    let t = crate::finish::finished(&aux, none, &crate::finish::Finish { sql: sql.to_string(), ..Default::default() }).await?;
    Ok(t.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect())
}

/// `ALTER MATERIALIZED VIEW v ALTER COLUMN c FIRST | AFTER b`: its rows stay as they are, and so does the query it runs
/// and writes them by. Reads list its columns in the new order: its table's `shown`, as a table's (`place_column`), or,
/// for one whose answers are finished as it is read (avg, HAVING: `finish.rs`), its finishing SELECT moved. SHOW CREATE
/// gives its query so moved (`View::written`, proved to plan to its columns in the new order), which makes it again. Not
/// for a view that keeps its rows in more than its table (EMIT FINAL, sessions, MATCH_RECOGNIZE, history): those name the
/// way round. What reads it by position keeps reading it as it did, as for a table (`keep_readers`).
async fn place_materialized_column(lake: &Lake, name: &str, column: &str, place: &Place) -> Result<Value> {
    if lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_none() {
        if lake.cat.get::<Value>(&crate::views::view_key(&crate::once::open(name))).await?.is_some() {
            return Err(crate::rules::alter::cant_move(name, column, "it keeps each group once (EMIT FINAL), in two tables", MATERIALIZED));
        }
        return Err(match lake.cat.get::<StoredView>(&query_key(name)).await?.is_some() {
            true => crate::codes::coded("42809", format!("{name} is a view: ALTER VIEW {name} ALTER COLUMN {} {}", crate::objects::ident(column), place.sql())),
            false => crate::codes::coded("42P01", format!("no materialized view {name}")),
        });
    }
    let (v, m, was) = movable(lake, name, column).await?;
    let names: Vec<String> = was.iter().map(|(c, ..)| c.clone()).collect();
    let Some(order) = view_places(name, &names, column, place)? else { return Ok(j!({"view": name, "unchanged": true})) };
    let written = crate::rules::alter::moved(v.query(), &order).map_err(|why| crate::rules::alter::cant_move(name, column, &why, MATERIALIZED))?;
    let (notice, readers) = reorder_materialized(lake, name, v, m, &was, &order, written, column, None).await?;
    let mut out = j!({"view": name, "altered": {"column": column, "place": place.sql()}});
    if let Some(n) = notice {
        out["notice"] = n.into();
    }
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(out)
}

const MATERIALIZED: &str = "MATERIALIZED VIEW";

/// Materialized view `name`, if its columns can move with its rows kept: its entry, its table's, and its columns as its
/// query plans them (`column`: the one asked about, for the refusal). Not one that keeps its rows in more than its table
/// (sessions, MATCH_RECOGNIZE's matches, a history view), or whose columns aren't its query's.
async fn movable(lake: &Lake, name: &str, column: &str) -> Result<(crate::views::View, TableMeta, Vec<(String, datafusion::arrow::datatypes::DataType, bool)>)> {
    let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await?.with_context(|| format!("no materialized view {name}"))?;
    let m: TableMeta = lake.cat.get(&table_key(name)).await?.with_context(|| format!("materialized view {name} has no table"))?;
    let other = match () {
        _ if v.sessions.is_some() => Some("it cuts sessions"),
        _ if v.matches.is_some() => Some("it keeps MATCH_RECOGNIZE's matches"),
        _ if m.history.is_some() => Some("it is a history view, whose __start_at and __end_at are worked out as it is read"),
        _ if v.defined.is_some() => Some("it keeps measures by its grain"),
        _ if crate::views::shown(v.query()) != v.query() => Some("its query is kept rewritten (measures, MATCH_RECOGNIZE)"),
        _ if v.fill.as_ref().is_some_and(|f| f.upto.is_none()) => Some("it is still taking in the rows its tables had: move it a moment later"), // (`views::bound` writes its entry once more)
        _ => None,
    };
    if let Some(why) = other {
        return Err(crate::rules::alter::cant_move(name, column, why, MATERIALIZED));
    }
    let was = view_outputs(lake, v.query()).await.with_context(|| format!("materialized view {name}"))?;
    let listed: Vec<String> = m.described().into_columns().into_iter().map(|(c, _)| c).filter(|c| !m.marker(c)).collect();
    ensure!(was.iter().map(|(c, ..)| c).eq(listed.iter()), crate::rules::alter::cant_move(name, column, "its columns aren't its query's as SHOW CREATE gives it", MATERIALIZED));
    Ok((v, m, was))
}

/// Materialized view `name`'s columns (`was`, as `movable` gives them) put in `order` (`rules::alter::moved`'s), its rows
/// and the query it runs and writes them by kept. Reads list them so: its table's `shown`, as a table's (`place_column`),
/// or, for one whose answers are finished as they are read (avg, HAVING: `finish.rs`), its finishing SELECT moved, proved
/// over no rows. `written` (its query with its columns in that order) is what SHOW CREATE gives after (`View::written`),
/// proved to plan to them. What reads it by position keeps reading it as it did (`keep_readers`). Its query as its author
/// wrote it (`authored.rs`) is `text` when it is made again (CREATE OR REPLACE: its statement's, empty when it has none),
/// else its own moved too; the answer's notice says when its comments couldn't be kept.
#[allow(clippy::too_many_arguments)]
async fn reorder_materialized(lake: &Lake, name: &str, mut v: crate::views::View, mut m: TableMeta, was: &[(String, datafusion::arrow::datatypes::DataType, bool)], order: &[usize], written: String, column: &str, text: Option<String>) -> Result<(Option<&'static str>, Vec<String>)> {
    let names: Vec<String> = was.iter().map(|(c, ..)| c.clone()).collect();
    let before = m.clone();
    let now = view_outputs(lake, &written).await.map_err(|e| crate::rules::alter::cant_move(name, column, &format!("moved, its query doesn't plan ({e:#})"), MATERIALIZED))?;
    let want: Vec<_> = order.iter().map(|&i| was[i].clone()).collect();
    ensure!(now == want, crate::rules::alter::cant_move(name, column, "moved, its query plans to other columns", MATERIALIZED));
    let partial = m.sql_schema()?; // (a finished view's partial rows, which its finishing SELECT is planned over)
    match m.finish.as_mut() {
        Some(f) => {
            // (its answers come from its finishing SELECT over the partial rows: moved, and proved over none)
            let sql = crate::rules::alter::moved(&f.sql, order).map_err(|why| crate::rules::alter::cant_move(name, column, &format!("its finishing step: {why}"), MATERIALIZED))?;
            let (old, new) = (finished_columns(lake, &partial, &f.sql).await?, finished_columns(lake, &partial, &sql).await?);
            ensure!(old.len() == order.len() && new == order.iter().map(|&i| old[i].clone()).collect::<Vec<_>>(), crate::rules::alter::cant_move(name, column, "its finishing step plans to other columns", MATERIALIZED));
            ensure!(f.columns.len() == order.len(), crate::rules::alter::cant_move(name, column, "its finishing step lists other columns", MATERIALIZED));
            f.columns = order.iter().map(|&i| f.columns[i].clone()).collect();
            f.sql = sql;
        }
        None => {
            // (its table's columns are its query's, never renamed: SQL's order by their stored names, the rest after)
            let stored: Vec<String> = order.iter().map(|&i| names[i].clone()).collect();
            ensure!(stored.iter().all(|c| m.stored(c) == Some(c.as_str())), crate::rules::alter::cant_move(name, column, "its table's columns aren't its query's", MATERIALIZED));
            m.set_order(stored);
        }
    }
    let star = |m: &TableMeta| -> Vec<(String, String)> { m.described().into_columns().into_iter().filter(|(c, _)| !m.marker(c)).collect() };
    let (was, now) = (star(&before), star(&m));
    let (mut puts, readers) = keep_readers(lake, name, column, was, now).await?; // (what reads it by position reads it as it did)
    let (query, authored) = (v.query().to_string(), v.authored.take());
    let proved_over = (query.clone(), authored.clone()); // (what the authored text is worked out from: the change checks the entry still has it)
    // (its query as written: the statement's own when it is made again (CREATE OR REPLACE), else its columns moved too. Both are
    // proved over `written`, the query the view has once the change below sets its `written` to it)
    let (authored, notice) = match text {
        Some(t) if proved_as_node(lake, &t, &written, true).await => (Some(crate::authored::Authored { text: t, of: written.clone() }), None),
        Some(t) => (None, crate::authored::commented(&t).then_some(crate::authored::UNKEPT)),
        None => authored_moved(lake, &authored, &query, order, &written, true).await,
    };
    // (the view's entry is changed in the write order, its two fields only, as the table's entry is written with it)
    puts.push((table_key(name), json(&m)));
    let change: crate::store::Change<'_> = Box::new(move |old: Option<&[u8]>| -> Result<Option<Vec<u8>>> {
        let Some(old) = old else { return Err(crate::codes::coded("42P01", format!("no materialized view {name}"))) };
        let mut w: crate::views::View = serde_json::from_slice(old)?;
        ensure!(w.query() == proved_over.0 && w.authored == proved_over.1, crate::rules::alter::cant_move(name, column, "its query changed meanwhile", MATERIALIZED));
        w.written = Some(written).filter(|x| *x != w.sql || w.written.is_some());
        w.authored = authored;
        Ok(Some(json(&w)))
    });
    if let Some(done) = lake.cat.write_with(puts, &[], vec![(crate::views::view_key(name), change)]).await? {
        done.await?;
    }
    published_after_move(lake, &m, &readers).await?; // (other engines list its columns in the new order too)
    Ok((notice, readers))
}

/// `CREATE OR REPLACE MATERIALIZED VIEW v AS …` of the very query it has, with its columns in another order, and the same
/// options and key facts: its rows are kept and its columns move (`reorder_materialized`), as with ALTER … ALTER COLUMN.
/// None: anything else differs, or it can't move so (EMIT FINAL, sessions, …), and it is made again from its tables.
async fn reordered_in_place(lake: &Lake, name: &str, sql: &str, options: &std::collections::BTreeMap<String, String>, text: Option<String>, said: &[crate::about::Change]) -> Result<Option<Value>> {
    if lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_none() {
        return Ok(None);
    }
    let Ok((v, m, was)) = movable(lake, name, "a column").await else { return Ok(None) };
    let Ok(now) = view_outputs(lake, sql).await else { return Ok(None) };
    let names: Vec<&String> = was.iter().map(|(c, ..)| c).collect();
    let order: Option<Vec<usize>> = now.iter().map(|(c, ..)| names.iter().position(|w| *w == c)).collect();
    let unique = names.iter().enumerate().all(|(i, c)| !names[..i].contains(c));
    let Some(order) = order.filter(|o| unique && o.len() == names.len() && o.iter().enumerate().any(|(i, &p)| i != p)) else { return Ok(None) };
    let asked = crate::parsed::query(sql).map(|q| crate::text::print(&q));
    let Ok(written) = crate::rules::alter::moved(v.query(), &order) else { return Ok(None) };
    if asked.as_deref() != Ok(written.as_str()) {
        return Ok(None); // (more than its order changes)
    }
    // (its options the same: made again from its own query with these, it is "asked again, the same"; and its key facts)
    let mut options = options.clone();
    let (facts, _) = crate::about::said_apart(&mut options)?;
    let kept: Vec<crate::constraints::Constraint> = m.described().constraints.into_iter().filter(|c| !c.enforced).collect();
    let o = crate::views::options(&options)?;
    let asked = v.rerun.as_ref().is_some_and(|r| r.asked); // (asked for by key or whole before M17: made again, its way is chosen)
    if o.once || o.history.is_some() || o.delete_when.is_some() || o.newest.is_some() || asked || serde_json::to_value(&facts)? != serde_json::to_value(&kept)? {
        return Ok(None);
    }
    if crate::views::create(lake, name, v.query(), o, &crate::auth::Principal::node().scope).await.is_err() { // (its query as the lake keeps it)
        return Ok(None);
    }
    crate::about::said_fits(lake, name, m.clone(), said).await?; // (what its outputs say, asked before its columns move: 12-09 audit H1)
    let first = order.iter().enumerate().find(|(i, &p)| *i != p).map_or(names[0].clone(), |(i, _)| now[i].0.clone());
    let way = crate::explain_view::notice(name, Some(&v)); // (how it is kept, as CREATE says it: its query and steps are the same, M17)
    // (made again, it is its statement's text that is kept, or none: not its old one moved)
    let (notice, readers) = reorder_materialized(lake, name, v, m, &was, &order, written, &first, Some(text.unwrap_or_default())).await?;
    let mut out = j!({"view": name, "materialized": true, "rows": "kept, its columns in the new order"});
    out["notice"] = match notice {
        Some(n) => format!("{way}; {n}"),
        None => way,
    }
    .into();
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(Some(out))
}

/// What reads `name`'s columns by position and keeps what it read, so that moving one would change it, by name: the
/// materialized views whose query says `*` or `COLUMNS(…)`, or joins by NATURAL (`rules::alter::by_position`: its table's
/// columns and rows are its query's as it was made), and the tasks that read it so or write into it (their rows fill the columns in SQL's order).
/// And those whose query no longer reads over the tables as they will be, `over` (`unread`: a column added has a name they say bare).
/// A plain view that says `*` keeps nothing: it lists the columns in their new order, as it lists a column added, so it
/// is no reader itself; what reads that view so is one in turn. They keep reading as they did: `keep_readers`.
async fn position_readers(lake: &Lake, name: &str, over: &[(String, Vec<(String, String)>)]) -> Result<(Vec<String>, Vec<String>)> {
    let (views, plain, tasks) = (crate::views::VIEWS.all(&lake.cat).await?, QUERIES.all(&lake.cat).await?, crate::tasks::STREAMS.all(&lake.cat).await?);
    let (mut out, mut by, mut asked, mut follow): (Vec<String>, Vec<String>, Vec<String>, Vec<String>) = (vec![], vec![], vec![], vec![name.to_string()]);
    while let Some(t) = follow.pop() {
        if asked.contains(&t) {
            continue;
        }
        for (view, v) in &views {
            let asks = (v.source == t || v.from.contains(&t) || reads(lake, &v.sql, &t)) && !out.contains(view);
            if asks && (crate::rules::alter::by_position(&v.sql) || unread(lake, &v.sql, over).await) {
                out.push(view.clone());
            }
        }
        for (name, v) in &plain {
            if reads(lake, &v.sql, &t) && crate::rules::alter::by_position(&v.sql) {
                follow.push(name.clone()); // (it follows the new order: what reads it so is asked too)
            }
        }
        for (name, task) in &tasks {
            if !by.contains(name) && (task.target == t || (task.source == t && (crate::rules::alter::by_position(&task.sql) || unread(lake, &task.sql, over).await))) {
                by.push(name.clone());
            }
        }
        asked.push(t);
    }
    Ok((out, by))
}

/// Whether query `sql` reads now, and no longer once the tables `over` names have the columns it gives: a column added has a
/// name the query says bare, which was one table's alone. (Postgres's views name each column's table when they are made.)
async fn unread(lake: &Lake, sql: &str, over: &[(String, Vec<(String, String)>)]) -> bool { outputs_over(lake, sql, over).await.is_err() && outputs_over(lake, sql, &[]).await.is_ok() }

/// What reads `name`'s columns by position (`position_readers`), kept reading them as it did while they move from `was`
/// to `now` (what `SELECT *` lists: SQL's names and types, in SQL's order), so that a move is never refused for it:
/// - a materialized view runs its query with `name` read as `was` lists it (`rules::alter::frozen`), proved to give its
///   columns as it has them, and keeps its rows. It lists its columns in the order its query as written now gives (its
///   table's `shown`), as a view with `*` does, when it can, and what reads it so is kept in turn; one that can't (EMIT
///   FINAL, sessions, a history view, one finished as it is read) keeps their order, and SHOW CREATE gives the query it
///   runs. One whose matches are MATCH_RECOGNIZE's writes its rows by name: it keeps its order as it is.
/// - a task that writes into `name` has the columns it fills written out (`tasks::Task::columns`), and one that reads it
///   by position reads it as `was` lists it.
///
/// Gives the catalog's writes that do so, for the move's own commit (each takes effect with it), and what each reader
/// does now, for the answer.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn keep_readers<'a>(lake: &'a Lake, name: &'a str, column: &'a str, was: Vec<(String, String)>, now: Vec<(String, String)>) -> futures::future::BoxFuture<'a, Result<(Vec<(String, Vec<u8>)>, Vec<String>)>> {
    Box::pin(keep_readers_body(lake, name, column, was, now))
}

/// `keep_readers`'s body, as its box polls it.
async fn keep_readers_body(lake: &Lake, name: &str, column: &str, was: Vec<(String, String)>, now: Vec<(String, String)>) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    use std::collections::BTreeMap;
    let mut over = vec![(name.to_string(), now)]; // (each table moved, as its columns are listed after: what proves it)
    let mut queue = vec![(name.to_string(), was)];
    let (mut views, mut metas, mut tasks, mut said): (BTreeMap<String, crate::views::View>, BTreeMap<String, TableMeta>, BTreeMap<String, crate::tasks::Task>, Vec<String>) = Default::default();
    let cant = |who: &str, x: &str, why: String| crate::codes::coded("0A000", format!("{column} can't move: {who} reads {x}'s columns by position, and {why}"));
    while let Some((x, was)) = queue.pop() {
        let (readers, writers) = position_readers(lake, &x, &over).await?;
        let listed: Vec<String> = was.iter().map(|(c, _)| c.clone()).collect();
        let is = |n: &str| local(lake, n).as_deref() == Some(x.as_str());
        for r in readers {
            let who = format!("materialized view {r}");
            let mut v = match views.remove(&r) {
                Some(v) => v,
                None => lake.cat.get(&crate::views::view_key(&r)).await?.with_context(|| format!("no materialized view {r}"))?,
            };
            let mut m = match metas.remove(&r) {
                Some(m) => m,
                None => lake.cat.get::<TableMeta>(&table_key(&r)).await?.with_context(|| format!("materialized view {r} has no table"))?,
            };
            if v.matches.is_some() {
                views.insert(r.clone(), v); // (its rows are written by name: `matches.rs`)
                metas.insert(r, m);
                continue;
            }
            ensure!(v.fill.as_ref().is_none_or(|f| f.upto.is_some()), cant(&who, &x, "it is still taking in the rows its tables had: move it a moment later".into())); // (`views::bound` writes its entry once more)
            let has: Vec<(String, String)> = m.described().into_columns().into_iter().filter(|(c, _)| !m.marker(c)).collect();
            let names: Vec<String> = has.iter().map(|(c, _)| c.clone()).collect();
            let written = v.written.is_some();
            if let Some(f) = crate::rules::alter::frozen(&v.sql, &is, &listed) {
                // (proved: read as it was, after the move, its query gives what it gives now, before it, the columns it writes)
                let ran = outputs_over(lake, &v.sql, &[]).await.with_context(|| who.clone())?;
                let out = outputs_over(lake, &f, &over).await.map_err(|e| cant(&who, &x, format!("read as it was, its query doesn't plan ({e:#})")))?;
                ensure!(out == ran, cant(&who, &x, format!("read as it was, its query gives {} where it gives {}", out.join(", "), ran.join(", "))));
                if crate::rules::alter::natural(v.query()) || unread(lake, v.query(), &over).await {
                    v.written = crate::rules::alter::frozen(v.query(), &is, &listed).or(v.written); // (as written, a column added would be joined on, or be a second of its name: SHOW CREATE gives the table read as it was)
                } else if !written {
                    v.written = Some(v.sql.clone()); // (what SHOW CREATE gives stays its query as written)
                }
                v.sql = f;
                if let Some(r) = v.rerun.as_mut() {
                    (r.top, r.counted) = (None, None); // (what CREATE found of its old query)
                }
            }
            let follows = v.sessions.is_none() && v.once.is_none() && m.history.is_none() && m.finish.is_none() && crate::views::shown(v.query()) == v.query();
            let gives = match follows {
                true => outputs_over(lake, v.query(), &over).await.ok(), // (its query as written, once the columns moved)
                false => None,
            };
            let then: Option<Vec<String>> = gives.as_ref().map(|t| t.iter().filter(|c| names.contains(c)).cloned().collect()); // (a column added is none of its own)
            let mut sorted = (then.clone().unwrap_or_default(), names.clone());
            (sorted.0.sort(), sorted.1.sort());
            let mut what = match then {
                Some(then) if then != names && sorted.0 == sorted.1 && names.iter().all(|c| m.stored(c) == Some(c.as_str())) => {
                    // (its columns in the order its query now gives: by their stored names, the rest after, as `reorder_materialized`)
                    m.set_order(then);
                    let now = m.star();
                    over.push((r.clone(), now));
                    queue.push((r.clone(), has));
                    format!("{who} lists its columns in the new order, its rows kept")
                }
                Some(then) if then == names => format!("{who} keeps its rows"),
                _ => {
                    if !written {
                        v.written = None; // (its columns stay in their order: SHOW CREATE gives the query it runs)
                    }
                    format!("{who} keeps its columns' order and its rows")
                }
            };
            // (a column it hasn't, new in what its `*` reads: SHOW CREATE leaves it out by name, so that it makes this view)
            let extra: Vec<String> = gives.iter().flatten().filter(|c| !names.contains(c)).cloned().collect();
            if !extra.is_empty() {
                let own: Vec<String> = m.star().into_iter().map(|(c, _)| c).collect();
                if let Some(w) = crate::rules::alter::excluding(v.query(), &extra) {
                    if outputs_over(lake, &w, &over).await.ok().as_ref() == Some(&own) {
                        what.push_str(&format!("; SHOW CREATE gives its `*` with EXCLUDE ({})", extra.join(", ")));
                        v.written = Some(w);
                    }
                }
            }
            said.push(what);
            views.insert(r.clone(), v);
            metas.insert(r, m);
        }
        for k in writers {
            let who = format!("task {k}");
            let mut task = match tasks.remove(&k) {
                Some(t) => t,
                None => lake.cat.get(&crate::tasks::task_key(&k)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no task {k}")))?,
            };
            let gives = view_outputs(lake, &task.sql).await?; // (as it reads now: before the move)
            if task.target == x && task.columns.is_none() {
                ensure!(gives.len() <= listed.len(), cant(&who, &x, format!("its rows have {} columns, more than {x}'s {}", gives.len(), listed.len())));
                task.columns = Some(listed[..gives.len()].to_vec()); // (the columns its rows filled: from now on, by name)
                said.push(format!("{who} fills the columns it filled: {}", listed[..gives.len()].join(", ")));
            }
            if task.source == x {
                if let Some(f) = crate::rules::alter::frozen(&task.sql, &is, &listed) {
                    let out = outputs_over(lake, &f, &over).await.map_err(|e| cant(&who, &x, format!("read as it was, its query doesn't plan ({e:#})")))?;
                    ensure!(out.iter().eq(gives.iter().map(|(c, ..)| c)), cant(&who, &x, "read as it was, its query gives other columns".into()));
                    task.sql = f;
                    said.push(format!("{who} reads {x}'s columns as it did"));
                }
            }
            tasks.insert(k, task);
        }
    }
    let mut puts: Vec<(String, Vec<u8>)> = views.iter().map(|(k, v)| (crate::views::view_key(k), json(v))).collect();
    puts.extend(metas.iter().map(|(k, m)| (table_key(k), json(m))));
    puts.extend(tasks.iter().map(|(k, t)| (crate::tasks::task_key(k), json(t))));
    Ok((puts, said))
}

/// The names of `sql`'s outputs, planned with each table of `over` listing its columns as given there (an empty table
/// of those columns stands for it): how a query reads once those tables' columns have moved, before they do. As the node's
/// own, as `view_outputs`: the queries of what reads a table, kept by the lake.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn outputs_over<'a>(lake: &'a Lake, sql: &'a str, over: &'a [(String, Vec<(String, String)>)]) -> futures::future::BoxFuture<'a, Result<Vec<String>>> {
    Box::pin(crate::set::of_node(outputs_over_body(lake, sql, over)))
}

/// `outputs_over`'s body, as its box polls it.
async fn outputs_over_body(lake: &Lake, sql: &str, over: &[(String, Vec<(String, String)>)]) -> Result<Vec<String>> {
    let node = &crate::auth::Principal::node().scope;
    let expanded = crate::routines::expand(lake, sql, node).await?;
    let planned = crate::sys::planned(&expanded)?;
    let ctx = crate::query::session_for(lake, &planned, "", None, node).await?;
    for (t, columns) in over {
        let table = crate::query::table_ref(t);
        let _ = ctx.deregister_table(table.clone());
        ctx.register_table(table, Arc::new(datafusion::datasource::MemTable::try_new(crate::answer::schema(columns)?, vec![vec![]])?))?;
    }
    // (a plain view was planned with the session, over the tables as they were: planned again, over these)
    let views = crate::query::stored_views(lake, &planned, false, node).await?.into_iter().filter(|(v, _)| !over.iter().any(|(t, _)| t == v)).collect();
    crate::query::register_views(&ctx, views, &[], vec![], false, false).await?;
    let df = crate::engine::sql(&ctx, &planned).await?;
    Ok(df.schema().fields().iter().map(|f| f.name().clone()).collect())
}

/// Does every value of type `old` read as `new`, exactly? The widenings Iceberg and Delta allow. No struct is one: a struct's
/// fields are known in its files and the formats by their places (`column::field_id`), so a change to one could only ever
/// add a field at its end, never put one in its middle, drop one or reorder them.
pub(crate) fn widens(old: &datafusion::arrow::datatypes::DataType, new: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType::*;
    let int = |t: &datafusion::arrow::datatypes::DataType| match t {
        Int8 => Some(8),
        Int16 => Some(16),
        Int32 => Some(32),
        Int64 => Some(64),
        _ => None,
    };
    match (old, new) {
        (Float16 | Float32, Float64) | (Float16, Float32) => true,
        (Decimal128(p, s), Decimal128(q, t)) => q > p && s == t,
        _ => matches!((int(old), int(new)), (Some(a), Some(b)) if b > a),
    }
}

/// Refused (2BP01) while a materialized view was made from plain view `name`: its query was written into the
/// materialized view's when it was made (`views::written_in`), so a new query, or none, would leave it working out the old
/// one (audit 11-01 M5). `what`: replace or drop.
async fn made_from(lake: &Lake, name: &str, what: &str, but: &[String]) -> Result<()> {
    let made: Vec<String> = crate::views::made_from(lake, name).await?.into_iter().filter(|m| !but.contains(m)).collect();
    ensure!(made.is_empty(), "{name} is read by {}, made from its query as it was: drop them first, then {what} {name}", made.join(", "));
    Ok(())
}

/// Is `name` a materialized view: its entry, EMIT FINAL's, or a topic's feed?
pub(crate) async fn is_materialized(lake: &Lake, name: &str) -> Result<bool> {
    Ok(lake.cat.get::<Value>(&crate::views::view_key(name)).await?.is_some()
        || lake.cat.get::<Value>(&crate::views::view_key(&crate::once::open(name))).await?.is_some()
        || lake.cat.get::<Value>(&crate::views::feed_key(name)).await?.is_some())
}

/// The feed of topic's view `name`, if it is one.
async fn feed_of(lake: &Lake, name: &str) -> Result<Option<crate::views::Feed>> { lake.cat.get(&crate::views::feed_key(name)).await }

/// `ALTER MATERIALIZED VIEW name SUSPEND | RESUME [FROM …]`, whichever keeps it: a topic's feed, or its query run again.
async fn suspend_view(lake: &Lake, name: &str, suspended: bool, from: Option<crate::views::ReadFrom>) -> Result<Value> {
    if let Some(feed) = feed_of(lake, name).await? {
        return crate::views::hold_feed(lake, name, feed, suspended, from).await;
    }
    ensure!(from.is_none(), crate::codes::coded("0A000", format!("{name} reads no topic, so RESUME takes no FROM: it catches up with what its tables hold")));
    crate::rerun::suspend(lake, name, suspended).await
}

/// Is `name` a view of any kind that DROP VIEW takes (`drop_view`)?
pub(crate) async fn view_there(lake: &Lake, name: &str) -> Result<bool> {
    Ok(lake.cat.get::<StoredView>(&query_key(name)).await?.is_some() || feed_of(lake, name).await?.is_some() || materialized_entry(lake, name).await?.is_some())
}

/// A topic's view `name`: its table and feed, as CREATE makes it and a replace's trial (`explain_view::plans`, in a `Draft`).
pub(crate) async fn feed_made(lake: &Lake, name: &str, sql: &str, topic: &str, options: &std::collections::BTreeMap<String, String>) -> Result<()> {
    (crate::views::feeder()?.create)(lake, name, sql, topic, options).await
}

/// The refusal of a view's name where an external table is (a view of files): DROP TABLE says how (42809).
fn external_table_taken(name: &str) -> anyhow::Error {
    crate::codes::coded("42809", format!("{name} is an external table: DROP TABLE {name} first"))
}

/// `CREATE OR REPLACE MATERIALIZED VIEW v` over plain view `v` (`before`, its entry as it is): the view goes, the new one is made
/// under its name, and what the view meant goes on it (`about::carry`), with its key facts unless the statement gives some, so
/// its readers read the new one by name. If the new one isn't made, or its meaning or outputs' say aren't put on it, the view is
/// put back as it was. Refused (0A000) for what a materialized view can't keep: questions, and hidden columns.
async fn view_to_materialized(lake: &Lake, here: &str, before: StoredView, mut then: Box<Ddl>, said: Vec<crate::about::Change>, by: &crate::auth::Principal) -> Result<Value> {
    made_from(lake, here, "replace", &[]).await?;
    if !before.questions.is_empty() {
        return Err(crate::about::only_a_view_keeps(here, "questions", &format!("drop them first (ALTER VIEW {here} DROP QUESTION …)")));
    }
    if !crate::about::hidden(&before.about).is_empty() {
        return Err(crate::about::only_a_view_keeps(here, "hidden columns", &format!("show them first (ALTER VIEW {here} ALTER COLUMN … SET (private = false))")));
    }
    let meant = (crate::about::kept_by(before.own.clone(), crate::about::Part::Table), before.about.iter().map(|(c, a)| (c.clone(), crate::about::kept_by(a.clone(), crate::about::Part::Column))).collect());
    if !before.facts.is_empty() && !matches!(&*then, Ddl::CreateMaterialized { options, .. } if options.contains_key("facts")) {
        crate::facts::keep(&mut then, &before.facts); // (its key facts, as its statement's would be: `facts.rs`)
    }
    drop_view(lake, here, true, Removal::Replaced).await?;
    match made_over(lake, here, *then, Some(meant), said, by).await {
        Ok(made) => Ok(made),
        Err(e) => Err(Before::View(before).back(lake, here, by, e).await),
    }
}

/// Makes `then`, a materialized view, under `here`, where what it replaces no longer stands, and puts on it what that one and its
/// columns `meant` (`about::carry`), then what its own statement says of its outputs. It isn't made if they can't be put on it.
async fn made_over(lake: &Lake, here: &str, then: Ddl, meant: Option<Meant>, said: Vec<crate::about::Change>, by: &crate::auth::Principal) -> Result<Value> {
    let made = apply(lake, then, by).await?;
    let kept = match meant {
        Some(meant) => crate::about::carry(lake, here, meant).await,
        None => Ok(()),
    };
    let kept = match kept {
        Ok(()) => crate::about::said_on(lake, here, said).await,
        Err(e) => Err(e),
    };
    if let Err(e) = kept {
        drop_view(lake, here, true, Removal::Replaced).await?; // (refused: nothing made, so nothing kept)
        return Err(e);
    }
    Ok(made)
}

/// The shares that hand out a materialized view's tables: a replace keeps them (`shares::given_back`).
async fn shared_of(lake: &Lake, name: &str) -> Result<Vec<(String, Vec<crate::shares::Shared>)>> {
    match materialized_entry(lake, name).await? {
        Some((entry, view)) => crate::shares::handing_out(lake, &view_tables(&entry, &view)).await,
        None => Ok(vec![]),
    }
}

/// Views as they were before a `Remade` (`remake`).
#[derive(Default)]
struct Were {
    views: Vec<(String, Option<Before>)>, // (in an order they can be made again in; None: not there)
    beside: Vec<(String, Value)>,         // (their comments, and the indexes on them: `objects::beside`)
    shares: Vec<(String, Vec<crate::shares::Shared>)>,
}

/// `pondra apply` changes views that others follow, which a replace of one alone refuses (2BP01): a materialized view's, or a
/// plain one's that a materialized view was made from. Each of `views`, a CREATE OR REPLACE, is made again as it now says, in
/// the order given, and keeps what it meant, its comments and its shares. They are made beside the old ones and swapped in in one
/// commit (`swapped_together`, invariant 599): until then nothing changed. A set that this doesn't fit (`fits_beside`) is dropped
/// first and made in its place (`remade`): if one can't be, or its first run fails on the rows there, every one of them is put back
/// as it was, and a SELECT, which takes no lock, may miss a view in between. All under the lake's lock but the first runs, which are
/// waited for without it. On the leader, which alone knows that a first run fails; it goes on if its caller goes away (`write::ddl_led`).
pub(crate) async fn remake(lake: &Lake, lock: &crate::lake_lock::LakeLock, views: Vec<Ddl>, by: &crate::auth::Principal) -> Result<Value> {
    let mut names = vec![];
    for d in &views {
        let (Ddl::Replacing { name, .. } | Ddl::CreateView { name, .. }) = d else { bail!("views alone are made again together") };
        names.push(new_name(lake, name).await?);
    }
    if swapped_together(lake, lock, &views, &names, by).await? {
        return Ok(j!({"views": names}));
    }
    let done = remade(lake, lock, views, &names, by).await;
    if done.is_err() {
        // (those put back are filled before the error answers, 12-09 audit H1: for a minute at most)
        let back = async {
            for name in &names {
                if is_materialized(lake, name).await.unwrap_or(false) {
                    let _ = filled(lake, name).await;
                }
            }
        };
        let _ = tokio::time::timeout(std::time::Duration::from_secs(60), back).await;
    }
    done.map(|()| j!({"views": names, "dropped_first": true})) // (what a plan can't always tell: `apply::together`)
}

/// `remake`'s work for a set that is dropped first.
async fn remade(lake: &Lake, lock: &crate::lake_lock::LakeLock, views: Vec<Ddl>, names: &[String], by: &crate::auth::Principal) -> Result<()> {
    let mut _guard = Some(lock.lock().await);
    let tables = remakable(lake, names).await?;
    let mut were = Were { beside: crate::objects::beside(lake, names).await?, ..Default::default() };
    for name in names {
        were.views.push((name.clone(), Before::of(lake, name).await?));
    }
    were.shares = crate::shares::handing_out(lake, &tables).await?;
    for (d, name) in views.iter().zip(names) {
        remakes(lake, d, name, names, by).await.with_context(|| name.clone())?;
    }
    let (mut gone, mut made) = (vec![], 0);
    let mut done = made_together(lake, views.clone(), names, &were, (&mut gone, &mut made), by).await;
    // (the plain ones first, which others may be made from, then those that keep rows, the last to go first)
    were.views.sort_by_key(|(n, _)| gone.iter().rev().position(|g| g == n).map_or(0, |at| at + 1));
    if done.is_ok() {
        _guard = None;
        done = settle(lake, &Ddl::Remade { views }).await;
        if done.as_ref().err().is_none_or(|e| !rows_refuse(e)) {
            return done; // (a lost node, say: the leader's next try fills them)
        }
        _guard = Some(lock.lock().await);
    } else {
        were.views.retain(|(n, _)| gone.contains(n) || names[..made].contains(n));
    }
    let Err(e) = done else { return Ok(()) };
    Err(match put_back(lake, were, by).await {
        Ok(()) => e,
        Err(back) => back.context(format!("{e:#} (and not every one of the views {} is back)", names.join(", "))),
    })
}

/// Whether views `names` may be made again together, in either way: refused by name, with what to do first, where something else
/// follows one, or one's rows couldn't be worked out again as they are. The tables that they keep.
async fn remakable(lake: &Lake, names: &[String]) -> Result<Vec<String>> {
    others_follow(lake, names).await?;
    let mut tables = vec![];
    for name in names {
        // (its rows couldn't be worked out again as they are)
        let again = |why: &str, first: String| crate::codes::coded("0A000", format!("{name} {why}, and what follows a view that changes is made again with it: {first} first"));
        let sql = crate::objects::name_sql(name);
        ensure!(feed_of(lake, name).await?.is_none(), again("reads a topic, which it would read from its start", "drop the views that follow it, or change it alone,".into()));
        ensure!(!lake.cat.get::<StoredView>(&query_key(name)).await?.is_some_and(|v| v.external), external_table_taken(name));
        if let Some((entry, view)) = materialized_entry(lake, name).await? {
            let rerun = view.rerun.as_ref();
            ensure!(!rerun.is_some_and(|r| r.versions.is_some()), again("keeps the only past of its rows, which would start over", format!("ALTER MATERIALIZED VIEW {sql} DETACH (its rows stay, a table), or drop it,")));
            ensure!(!rerun.is_some_and(|r| r.suspended), again("is suspended, and would be left without rows", format!("ALTER MATERIALIZED VIEW {sql} RESUME")));
            tables.extend(view_tables(&entry, &view));
        }
    }
    Ok(tables)
}

/// One view of a set made beside those that stand (`swapped_together`): its statement's query, the same over the set's staged views
/// (`over`: theirs by their staged names, the set's plain views written in), those plain views by name, and its statement's text where
/// that reads as its query (`authored`).
struct Beside {
    name: String,
    d: Ddl,
    sql: String,
    over: String,
    plain: Vec<String>,
    authored: Option<String>,
}

/// The query of a statement that makes a view, plain or materialized.
fn view_query(d: &Ddl) -> Option<&String> {
    match d {
        Ddl::CreateView { sql, .. } => Some(sql),
        Ddl::Replacing { then, .. } => match &**then {
            Ddl::CreateMaterialized { sql, .. } => Some(sql),
            _ => None,
        },
        _ => None,
    }
}

/// `sql` over the staged views of `names` (`sys::next`): each named by its staged name. None where that can't be told
/// (`relations_renamed`: an alias or a CTE of one's name).
fn over_staged(lake: &Lake, sql: &str, names: &[String], job: &str) -> Option<String> {
    crate::rules::alter::relations_renamed(sql, &|w| local(lake, w).filter(|n| names.contains(n)).map(|n| crate::sys::next(&n, job)))
}

/// Whether views `names`, made again as `views` say, are made beside the ones there and swapped in (`swapped_together`), as far as it
/// can be told before any is made. All of them or none: one that a staged make doesn't fit (`staged_fits`), one that takes each row
/// once in runs that append, as it is or as it will be (how far it has read is no commit), one of the other kind now, a view with measures, or one whose query
/// can't be said over the staged ones, and the set is dropped first, as `remade` does. So does a caller whom grants narrow, where one
/// reads another: no grant names a staged view.
pub(crate) async fn fits_beside(lake: &Lake, views: &[Ddl], names: &[String], scope: &crate::rights::Scope) -> Result<bool> {
    for (d, name) in views.iter().zip(names) {
        let Some(sql) = view_query(d) else { return Ok(false) };
        let fits = match d {
            Ddl::Replacing { then, .. } => {
                staged_fits(lake, name, d, true).await?
                    && !matches!(&**then, Ddl::CreateMaterialized { options, .. } if crate::views::appending(options))
                    && !materialized_entry(lake, name).await?.is_some_and(|(_, v)| appends(&v))
            }
            _ => lake.cat.get::<TableMeta>(&table_key(name)).await?.is_none() && !is_materialized(lake, name).await?,
        };
        let over = over_staged(lake, sql, names, "");
        if !fits || sql.contains(crate::measure_views::MARK) || over.is_none_or(|o| o != *sql && !scope.whole()) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `sql` with the plain views of a set that it reads (`plain`: each one's staged name, its name, and its query over the staged views)
/// written in, as a materialized view's query has them (`views::writing_in`), and their names. No entry is made for a staged plain view.
fn plain_written(sql: String, plain: &[(String, String, String)]) -> Result<(String, Vec<String>)> {
    use datafusion::sql::sqlparser::ast::{Ident, TableAlias, TableFactor, VisitorMut};
    use std::ops::ControlFlow;
    struct In<'a>(&'a [(String, String, String)], Vec<String>);
    impl VisitorMut for In<'_> {
        type Break = anyhow::Error;
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
            let TableFactor::Table { name, alias, args: None, .. } = t else { return ControlFlow::Continue(()) };
            let n = crate::text::object(name);
            let Some((staged, here, query)) = self.0.iter().find(|(staged, ..)| *staged == n) else { return ControlFlow::Continue(()) };
            let query = match crate::expander::parse_query(query) {
                Ok(q) => q,
                Err(e) => return ControlFlow::Break(e.context(format!("the view {here}"))),
            };
            self.1.push(here.clone());
            let alias = alias.clone().unwrap_or_else(|| TableAlias { explicit: true, name: Ident::with_quote('"', split(staged).1), columns: vec![], at: None });
            *t = TableFactor::Derived { lateral: false, subquery: Box::new(query), alias: Some(alias), sample: None };
            ControlFlow::Continue(())
        }
    }
    if !plain.iter().any(|(staged, ..)| sql.contains(split(staged).1)) {
        return Ok((sql, vec![]));
    }
    let (mut q, mut to) = (crate::expander::parse_query(&sql)?, In(plain, vec![]));
    if let ControlFlow::Break(e) = crate::walk::visit_mut(&mut q, &mut to) {
        return Err(e);
    }
    Ok((crate::text::print(&q), to.1))
}

/// The entry `staged` of a set's view as it stands once swapped in: every name of the set said as it is, never as it was staged, and
/// its query the one its statement gave (`Beside::sql`), with the text it was written as.
fn unstaged(b: &Beside, names: &[String], job: &str, staged: &crate::views::View) -> Result<crate::views::View> {
    let mut v = staged.clone();
    let said = match v.defined.is_some() {
        true => &mut v.defined,
        false => &mut v.written,
    };
    match said {
        Some(said) => *said = said.replace(&b.over, &b.sql),
        None if !b.plain.is_empty() => v.written = Some(b.sql.clone()), // (what runs has the plain views written in)
        None if v.sql == b.over => v.sql = b.sql.clone(),
        None => {}
    }
    for plain in &b.plain {
        if !v.from.contains(plain) {
            v.from.push(plain.clone());
        }
    }
    // (every other mention: its sources, its query as it runs, how it is kept. A staged name is one no user gives)
    let mut text = serde_json::to_string(&v)?;
    let within = |s: String| serde_json::to_string(&s).map(|q| q[1..q.len() - 1].to_string());
    for name in names {
        let staged = crate::sys::next(name, job);
        text = text.replace(&within(crate::text::quoted(split(&staged).1))?, &within(crate::objects::ident(split(name).1))?);
    }
    let mut v: crate::views::View = serde_json::from_str(&text.replace(&crate::sys::next("", job), ""))?;
    v.authored = b.authored.clone().filter(|_| v.definition() == b.sql).map(|text| crate::authored::Authored { text, of: b.sql.clone() });
    Ok(v)
}

/// Makes each of `views` beside the one there: a materialized view under its staged name, over the staged ones of those before it; a
/// plain one only planned. None: one shows, once made, that the set is dropped first after all (`fits_beside`).
async fn made_beside(lake: &Lake, views: &[Ddl], names: &[String], job: &str, by: &crate::auth::Principal) -> Result<Option<Vec<Beside>>> {
    let (mut set, mut plain): (Vec<Beside>, Vec<(String, String, String)>) = (vec![], vec![]);
    for (d, name) in views.iter().zip(names) {
        let staged = crate::sys::next(name, job);
        let sql = view_query(d).context("a view's statement")?.clone();
        let Some(over) = over_staged(lake, &sql, names, job) else { return Ok(None) };
        let (over, mut read) = plain_written(over, &plain)?;
        read.extend(read.iter().filter_map(|p| set.iter().find(|b| b.name == *p)).flat_map(|b| b.plain.clone()).collect::<Vec<_>>()); // (and those that one reads)
        let mut b = Beside { name: name.clone(), d: d.clone(), sql, over, plain: read, authored: None };
        let Ddl::Replacing { mut then, .. } = d.clone() else {
            let entry = plain_beside(lake, &b, by).await.with_context(|| name.clone())?.entry;
            let query = crate::about::without_hidden(&entry.about, crate::routines::expand_stored(lake, &b.over, &by.scope).await?);
            plain.push((staged, name.clone(), query));
            set.push(b);
            continue;
        };
        let said = said_inline(&mut then)?;
        let Ddl::CreateMaterialized { options, text, .. } = *then else { return Ok(None) };
        ensure!(!reads(lake, &b.sql, name), self_read(name));
        unclaimed(lake, name).await?; // (the swap asks again, `renaming`: told now, before anything is filled)
        if let Some(text) = text {
            b.authored = crate::authored::proved(lake, &text, &b.sql, true, &by.scope).await.then_some(text);
        }
        let meant = crate::about::before_replace(lake, name).await?;
        staged_made(lake, &staged, (b.over.clone(), options, None), meant, said, by).await.with_context(|| name.clone())?;
        // (it must be a view whose progress is a commit; no column may be named after a staged view; and none may read an old view of
        // the set through a plain view outside it, which it would go on reading)
        let fits = lake.cat.get::<crate::views::View>(&crate::views::view_key(&staged)).await?.is_some_and(|v| !appends(&v))
            && lake.cat.get::<TableMeta>(&table_key(&staged)).await?.is_some_and(|m| !m.live().any(|(_, c, _)| c.contains(&crate::sys::next("", job))));
        if !fits {
            return Ok(None);
        }
        for old in names {
            if readers_through(lake, old, &["q/"]).await?.contains(&crate::views::view_key(&staged)) {
                return Ok(None);
            }
        }
        set.push(b);
    }
    Ok(Some(set))
}

/// A set's plain view worked out over the staged ones (`viewed`): what the swap's commit writes of it.
async fn plain_beside(lake: &Lake, b: &Beside, by: &crate::auth::Principal) -> Result<Viewed> {
    let Ddl::CreateView { sql, facts, text, about, .. } = &b.d else { bail!("{} is a plain view", b.name) };
    unclaimed(lake, &b.name).await?;
    let before = lake.cat.get::<StoredView>(&query_key(&b.name)).await?;
    viewed(lake, &b.name, sql.clone(), &b.over, (true, false, false), before, facts.clone(), text.clone(), about.clone(), &by.scope).await
}

/// Views `names` made again as `views` say, beside the ones there, and swapped in in one commit (invariant 599): until it, a reader
/// finds every old view, and after it every new one; an error, or a leader that stops, leaves the old ones as they were (what it made
/// is let go by `replace::drop_stale_staged`). False: the set doesn't fit (`fits_beside`), and nothing was changed.
/// 1. Under the lake's lock, the checks and each new view under its staged name (`made_beside`). 2. Without it, their first runs.
/// 3. Without it, the old ones' runs held, the new ones brought up to date; under it, the swap (`swap_all`), if each new one has read
///    as far as the old one had (`read_as_far`): what a reader saw is never taken back. Else 3 again, a few times, the last with the
///    writes of what they read held from before the new ones' runs (`HELD_MOST`), then refused.
async fn swapped_together(lake: &Lake, lock: &crate::lake_lock::LakeLock, views: &[Ddl], names: &[String], by: &crate::auth::Principal) -> Result<bool> {
    let job = crate::log::new_marks();
    let staged: Vec<String> = names.iter().map(|n| crate::sys::next(n, &job)).collect();
    let made = async {
        let guard = lock.lock().await;
        remakable(lake, names).await?;
        if !fits_beside(lake, views, names, &by.scope).await? {
            return Ok(false);
        }
        let there = there(lake, names).await?;
        let Some(set) = made_beside(lake, views, names, &job, by).await? else { return Ok(false) };
        drop(guard);
        let mats: Vec<(&Beside, &str, &str)> = set.iter().zip(&staged).filter(|(b, _)| matches!(b.d, Ddl::Replacing { .. })).map(|(b, s)| (b, b.name.as_str(), s.as_str())).collect();
        let pairs: Vec<(&str, &str)> = mats.iter().map(|(_, here, staged)| (*here, *staged)).collect();
        for (here, staged) in &pairs {
            staged_filled(lake, staged).await.with_context(|| here.to_string())?;
        }
        for last in [false, false, false, false, true] {
            let mut _runs = vec![];
            for (here, _) in &pairs {
                if let Some((entry, view)) = materialized_entry(lake, here).await?.filter(|(_, v)| v.rerun.is_some()) {
                    _runs.push(crate::rerun::hold_runs(lake, &entry, crate::views::identity(&view)).await?);
                }
            }
            // (a table written all the time is ahead again by the time the lock is taken, so on the last try its writes wait from here. Never
            // for long: the new views' runs need the lock, whose holder may be a writer that waits for this. The runs' own commits, made
            // under the lock, aren't held, and nor is a change of rows made under it: one that comes now refuses the set)
            let caught_up = async {
                let waits = if last { sources_held(lake, &pairs).await? } else { None };
                let since = lake.visible();
                for (here, staged) in &pairs {
                    crate::rerun::refresh_here(lake, staged).await.with_context(|| here.to_string())?;
                }
                Ok::<_, anyhow::Error>((waits, since, lock.lock().await))
            };
            let most = if last { HELD_MOST } else { std::time::Duration::MAX };
            let Ok(caught_up) = tokio::time::timeout(most, caught_up).await else { break };
            let (waits, since, guard) = caught_up?;
            remakable(lake, names).await?;
            let same = self::there(lake, names).await? == there && fits_beside(lake, views, names, &by.scope).await?;
            ensure!(same, crate::codes::coded("40001", format!("one of the views {} was changed while they were made again: run it again", names.join(", "))));
            let Some(_sources) = read_as_far(lake, &pairs, since).await? else {
                drop((guard, waits, _runs));
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            };
            let (mut puts, mut gone) = (vec![], vec![]);
            for b in set.iter().filter(|b| matches!(b.d, Ddl::CreateView { .. })) {
                let v = plain_beside(lake, b, by).await.with_context(|| b.name.clone())?;
                puts.extend(v.puts);
                gone.extend(v.gone);
                puts.push((query_key(&b.name), json(&v.entry)));
            }
            swap_all(lake, &pairs, |i, v| unstaged(mats[i].0, names, &job, v), (puts, gone)).await?;
            // (what is said of a column that went, as after any DDL: `apply`. The set is swapped in by now, so an error here isn't its
            // apply's: the next DDL lets go of what is left)
            for (what, went) in [("comments", crate::objects::follow(lake, &Value::Null).await), ("indexes", crate::index::follow(lake, &Value::Null).await)] {
                went.map_err(|e| eprintln!("letting go of the {what} of columns that went with {}: {e:#}", names.join(", "))).ok();
            }
            return Ok(true);
        }
        let mut sources = std::collections::BTreeSet::new();
        for (here, _) in &pairs {
            sources.extend(read_outside(lake, here, &pairs.iter().map(|(here, _)| *here).collect::<Vec<_>>()).await?);
        }
        let sources = sources.into_iter().collect::<Vec<_>>().join(", ");
        Err(crate::codes::coded("55006", format!("the views {} are as they were: the new ones have yet to read all that those have, as rows come to {sources} faster than they are worked out: run it again when fewer come", names.join(", "))))
    };
    // (on the heap: each step's future holds the ones under it)
    let made: Result<bool> = Box::pin(made).await;
    if !matches!(made, Ok(true)) {
        let _guard = lock.lock().await;
        for s in &staged {
            // (never kept for UNDROP; the sweep lets go of one left, and the error answered is the one that brought us here)
            drop_view(lake, s, true, Removal::Together).await.map_err(|e| eprintln!("letting go of {s}: {e:#}")).ok();
        }
    }
    made.map_err(|e| names.iter().zip(&staged).fold(e, |e, (here, s)| crate::replace::named(e, s, here)))
}

/// The longest that writes wait for a set's new views to catch up (`swapped_together`).
const HELD_MOST: std::time::Duration = std::time::Duration::from_secs(3);

/// Which of `names` are there, and as what: each one's lasting id.
async fn there(lake: &Lake, names: &[String]) -> Result<Vec<Option<String>>> {
    let mut ids = vec![];
    for name in names {
        ids.push(match materialized_entry(lake, name).await? {
            Some((_, v)) => Some(crate::views::identity(&v).to_string()),
            None => lake.cat.get::<StoredView>(&query_key(name)).await?.map(|v| v.sql),
        });
    }
    Ok(ids)
}

/// Has each staged view of `pairs` (`here`, `staged`) read as far as the old one had (`read_to`)? Under the lake's lock, the staged
/// ones brought up to date since commit `since`. Some: they have, and what is held until the swap: a view that ran in each write's
/// commit and now runs after it is behind at the next write, so the writes of the tables it reads wait.
pub(crate) async fn read_as_far(lake: &Lake, pairs: &[(&str, &str)], since: u64) -> Result<Option<Option<crate::log::Hold>>> {
    let (olds, news): (Vec<&str>, Vec<&str>) = pairs.iter().copied().unzip();
    let held = sources_held(lake, pairs).await?;
    let now = lake.visible();
    for (here, staged) in pairs {
        if materialized_entry(lake, here).await?.is_some() && read_to(lake, staged, &news, Some(since), now).await? < read_to(lake, here, &olds, None, now).await? {
            return Ok(None);
        }
    }
    Ok(Some(held))
}

/// The writes held (`Sequencer::hold`) of the tables that the old views of `pairs` (`here`, `staged`) kept in each write's commit read,
/// if a new one runs after it: a write now would show in the old one alone. None: nothing to hold.
async fn sources_held(lake: &Lake, pairs: &[(&str, &str)]) -> Result<Option<crate::log::Hold>> {
    let olds: Vec<&str> = pairs.iter().map(|(here, _)| *here).collect();
    let (mut sources, mut later) = (std::collections::BTreeSet::new(), false);
    for (here, staged) in pairs {
        later |= materialized_entry(lake, staged).await?.is_some_and(|(_, v)| v.rerun.is_some());
        if materialized_entry(lake, here).await?.is_some_and(|(_, v)| v.rerun.is_none()) {
            sources.extend(read_outside(lake, here, &olds).await?);
        }
    }
    match (later && !sources.is_empty(), lake.to.get()) {
        (true, Some(crate::log::To::Local(seq))) => Ok(Some(seq.hold(&sources.into_iter().collect::<Vec<_>>()).await?)),
        _ => Ok(None),
    }
}

/// The tables a materialized view reads: those it follows, and those it looks up as each write arrives.
fn tables_read(v: &crate::views::View) -> Vec<String> { crate::rerun::follows(v).into_iter().chain(v.looks_up.iter().cloned()).collect() }

/// The tables outside the set `among` that view `name` of it reads, itself or through others of the set.
async fn read_outside(lake: &Lake, name: &str, among: &[&str]) -> Result<Vec<String>> {
    let (mut outside, mut walked, mut stack) = (vec![], std::collections::BTreeSet::new(), vec![name.to_string()]);
    while let Some(n) = stack.pop() {
        let Some((_, v)) = materialized_entry(lake, &n).await? else { continue };
        for t in tables_read(&v) {
            match among.contains(&t.as_str()) {
                true if walked.insert(t.clone()) => stack.push(t),
                true => {}
                false => outside.push(t),
            }
        }
    }
    Ok(outside)
}

/// How far view `name` has read the tables outside its set `among`, as a commit, at commit `now`. A view kept in each write's commit
/// has read as far as what it reads; one that runs again, up to its last run's mark (`rerun::producer`), and of a view of the set as
/// far as that had read by then, which nothing keeps. So: for the staged ones (`since`: each has run since that commit, after those it
/// reads) the least it has surely read; for the old ones (None) the most it can have.
fn read_to<'a>(lake: &'a Lake, name: &'a str, among: &'a [&'a str], since: Option<u64>, now: u64) -> futures::future::BoxFuture<'a, Result<u64>> {
    Box::pin(async move {
        let Some((entry, v)) = materialized_entry(lake, name).await? else { return Ok(now) };
        let tables = tables_read(&v);
        let mut reach = vec![];
        for t in &tables {
            reach.push(match among.contains(&t.as_str()) {
                true => read_to(lake, among.iter().find(|n| *n == t).expect("in it"), among, since, now).await?,
                false => now,
            });
        }
        let of_these = match since {
            Some(_) => reach.iter().min(),
            None => reach.iter().max(),
        };
        let of_these = of_these.copied().unwrap_or(now);
        if v.rerun.is_none() {
            return Ok(of_these);
        }
        let done = lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(&entry, &v)))).await?.unwrap_or(0);
        Ok(match since {
            None => done.min(of_these),
            Some(_) if !crate::rerun::moved_since(lake, done, now, &tables).await? => of_these,
            Some(since) if tables.iter().any(|t| among.contains(&t.as_str())) => since,
            Some(since) => done.max(since),
        })
    })
}

/// Refused (2BP01) while something else than `names` follows one of them, as it would be left without rows: a materialized view or
/// a task.
async fn others_follow(lake: &Lake, names: &[String]) -> Result<()> {
    for name in names {
        let mut others = match materialized_entry(lake, name).await? {
            Some((entry, view)) => view_followers(lake, &entry, name, crate::views::kept_table(&entry, &view).as_deref()).await?,
            None => crate::views::made_from(lake, name).await?,
        };
        let known = |r: &str| view_label(r).is_some_and(|(kind, n)| kind == "VIEW" || names.iter().any(|x| x == n.trim_end_matches("$open")));
        others.retain(|r| !known(r));
        ensure!(others.is_empty(), still_used(name, "followed", &others, None));
    }
    Ok(())
}

/// What is wrong with `d`, which makes view `name` again, as far as it can be told while what it replaces still stands: one that
/// reads another of `names` is told once that is made.
async fn remakes(lake: &Lake, d: &Ddl, name: &str, names: &[String], by: &crate::auth::Principal) -> Result<()> {
    let waits = |sql: &str| names.iter().any(|n| n != name && reads(lake, sql, n));
    match d {
        Ddl::Replacing { then, .. } => {
            let mut then = then.clone();
            let said = said_inline(&mut then)?;
            match &*then {
                Ddl::CreateMaterialized { sql, .. } if waits(sql) => {
                    ensure!(!reads(lake, sql, name), self_read(name));
                    Ok(())
                }
                then => replace_checks(lake, name, then, &said, by).await,
            }
        }
        Ddl::CreateView { sql, .. } if !waits(sql) => view_planned(lake, sql, "the view's query", &by.scope).await.map(drop),
        _ => Ok(()),
    }
}

/// `remade`'s work: `names` that keep rows go, then each of `views` is made. `gone`: those gone so far, in order; `made`: how many
/// were begun.
async fn made_together(lake: &Lake, views: Vec<Ddl>, names: &[String], were: &Were, (gone, made): (&mut Vec<String>, &mut usize), by: &crate::auth::Principal) -> Result<()> {
    views_dropped(lake, names, gone).await?;
    for (d, (name, before)) in views.into_iter().zip(&were.views) {
        *made += 1;
        // (`carry_out`, not `apply`: the comments of the ones yet to be made would go as a dropped view's do)
        match (d, before) {
            (Ddl::Replacing { mut then, .. }, Some(Before::Materialized { meant, .. })) => {
                let said = said_inline(&mut then)?;
                made_over(lake, name, *then, meant.clone(), said, by).await
            }
            (d, before) => {
                if let (Ddl::CreateView { sql, .. }, Some(Before::Materialized { meant: Some((own, about)), .. })) = (&d, before) {
                    // (one made plain: its entry with what it meant, which `create_view` keeps as a plain view's it replaces)
                    let v = StoredView { object_id: Default::default(), sql: sql.clone(), external: false, facts: vec![], authored: None, about: about.iter().cloned().collect(), own: own.clone(), questions: vec![] };
                    lake.cat.commit(vec![(query_key(name), json(&v))], &[]).await?;
                }
                carry_out(lake, d, by).await
            }
        }
        .with_context(|| name.clone())?;
    }
    crate::shares::given_back(lake, &were.shares).await?;
    let nothing = Value::Null;
    crate::objects::follow(lake, &nothing).await?; // (what is said of a column that went, as after any DDL: `apply`)
    crate::index::follow(lake, &nothing).await
}

/// Those of `names` that are materialized views dropped, each once none of the others follows it, whatever order they were made
/// in; `gone` says which, in the order they went.
async fn views_dropped(lake: &Lake, names: &[String], gone: &mut Vec<String>) -> Result<()> {
    let mut left = vec![];
    for name in names.iter().rev() {
        if is_materialized(lake, name).await? {
            left.push(name);
        }
    }
    while !left.is_empty() {
        let (mut held, mut why) = (vec![], None);
        for name in &left {
            match drop_view(lake, name, true, Removal::Replaced).await {
                Ok(_) => gone.push(name.to_string()),
                Err(e) => {
                    held.push(*name);
                    why.get_or_insert(e);
                }
            }
        }
        if let Some(e) = why.filter(|_| held.len() == left.len()) {
            return Err(e); // (something else follows it)
        }
        left = held;
    }
    Ok(())
}

/// Views put back as they `were`, whatever stands under their names now, with their comments, indexes and shares. As many as can
/// be: the first error is the answer. None where something made meanwhile follows one of the new ones.
async fn put_back(lake: &Lake, were: Were, by: &crate::auth::Principal) -> Result<()> {
    let names: Vec<String> = were.views.iter().map(|(n, _)| n.clone()).collect();
    others_follow(lake, &names).await?;
    let mut done = views_dropped(lake, &names, &mut vec![]).await;
    for (name, before) in were.views {
        let back = match before {
            Some(before) => before.put(lake, &name, by).await,
            None => drop_view(lake, &name, true, Removal::Replaced).await.map(drop), // (a plain one there wasn't)
        };
        done = done.and(back);
    }
    let beside = async {
        let puts: Vec<(String, Vec<u8>)> = were.beside.iter().map(|(key, v)| (key.clone(), json(v))).collect();
        if !puts.is_empty() {
            lake.cat.commit(puts, &[]).await?;
        }
        crate::shares::given_back(lake, &were.shares).await
    };
    done.and(beside.await)
}

/// What a materialized view's outputs say inline (`expr AS name WITH (…)`), taken out of the statement that makes it.
fn said_inline(then: &mut Ddl) -> Result<Vec<crate::about::Change>> {
    match then {
        Ddl::CreateMaterialized { options, .. } => crate::about::taken(options),
        _ => Ok(vec![]),
    }
}

/// What an object and its columns mean (`about::before_replace`).
type Meant = (crate::store::About, Vec<(String, crate::store::About)>);

/// What a replace takes away under `name`, put back if anything after its drop fails (12-09 audit H1): a view's entry, or
/// the statement that makes a materialized view (a topic's) again, as UNDROP does, and what it meant (`about::carry`).
enum Before {
    View(StoredView),
    Materialized { made: Vec<Ddl>, meant: Option<Meant>, suspended: bool },
}

impl Before {
    /// What a materialized view meant, for the one made in its place.
    fn meant(&self) -> Option<Meant> {
        match self {
            Before::Materialized { meant, .. } => meant.clone(),
            Before::View(_) => None,
        }
    }

    /// `name`'s, before a replace drops it; None for nothing of a view's there.
    async fn of(lake: &Lake, name: &str) -> Result<Option<Before>> {
        if let Some(v) = lake.cat.get::<StoredView>(&query_key(name)).await?.filter(|v| !v.external) {
            return Ok(Some(Before::View(v)));
        }
        let (made, suspended) = match feed_of(lake, name).await? {
            Some(f) => {
                let options = f.latest.then(|| ("start".to_string(), "latest".to_string())).into_iter().collect();
                let mut d = Ddl::CreateMaterialized { name: name.to_string(), sql: f.sql, options, text: None };
                // (its key facts are on its table, not its feed: read as `reordered_in_place` reads them)
                let facts: Vec<crate::constraints::Constraint> = match lake.cat.get::<TableMeta>(&table_key(name)).await? {
                    Some(m) => m.described().constraints.into_iter().filter(|c| !c.enforced).collect(),
                    None => vec![],
                };
                if !facts.is_empty() {
                    crate::facts::keep(&mut d, &facts);
                }
                (vec![d], f.suspended)
            }
            None => {
                let Some((_, view)) = materialized_entry(lake, name).await? else { return Ok(None) };
                let sql = made_again(lake, name, &view).await?;
                // (as its own statement says it, not the one being run: its query as it was written, `authored::candidate`)
                let Some(crate::write::Stmt::Ddl(made)) = crate::authored::sent(&sql, async { crate::write::parse(&sql) }).await else {
                    bail!("{name}'s definition doesn't read back as a statement: {sql}");
                };
                (made, view.rerun.as_ref().is_some_and(|r| r.suspended)) // (SUSPEND isn't in its statement)
            }
        };
        Ok(Some(Before::Materialized { made, meant: crate::about::before_replace(lake, name).await?, suspended }))
    }

    /// Put back after a replace failed with `e`: what it made goes first, then this, made by `by` (as UNDROP's). Returns `e`.
    async fn back(self, lake: &Lake, name: &str, by: &crate::auth::Principal, e: anyhow::Error) -> anyhow::Error {
        match self.put(lake, name, by).await {
            Ok(()) => e,
            Err(restore) => restore.context(format!("{e:#} (and the view {name} isn't back)")),
        }
    }

    async fn put(self, lake: &Lake, name: &str, by: &crate::auth::Principal) -> Result<()> {
        match self {
            Before::View(v) => {
                // (what the replace made goes in the view's own commit: no crash between two leaves neither; L4)
                let mut dropping = view_dropping(lake, name, Removal::Replaced).await?;
                let (mut puts, gone) = match &mut dropping {
                    Some(d) => (std::mem::take(&mut d.puts), std::mem::take(&mut d.gone)),
                    None => (vec![], vec![]),
                };
                puts.push((query_key(name), json(&v)));
                lake.cat.commit(puts, &gone).await?;
                if let Some(d) = dropping {
                    d.dropped(lake).await;
                }
                Ok(())
            }
            Before::Materialized { made, meant, suspended } => {
                drop_view(lake, name, true, Removal::Replaced).await?;
                for d in made {
                    apply(lake, d, by).await?;
                }
                if suspended || feed_of(lake, name).await?.is_some_and(|f| f.suspended) { // (a feed made in a branch is; the one there may have been resumed)
                    suspend_view(lake, name, suspended, None).await?;
                }
                match meant {
                    Some(meant) => crate::about::carry(lake, name, meant).await,
                    None => Ok(()),
                }
            }
        }
    }
}

/// A replace of `name` failing with `e` after its real drop, then `Before::back` (`node::tests`, 12-09 audit H1).
#[cfg(test)]
pub(crate) async fn failed_after_drop(lake: &Lake, name: &str, e: anyhow::Error, by: &crate::auth::Principal) -> Result<anyhow::Error> {
    let before = Before::of(lake, name).await?.context("a view to replace")?;
    drop_view(lake, name, true, Removal::Replaced).await?;
    Ok(before.back(lake, name, by, e).await)
}

/// Why a view, function or table goes. A user's DROP refuses while something still reads it (2BP01, `still_used`); a
/// schema's DROP CASCADE takes its own objects together, so nothing refuses; a replace (`CREATE OR REPLACE`, or a view
/// made and then refused) puts the object back, so it is not kept to be undropped. Only `User` refuses. The two that keep a
/// copy carry who drops it (`Principal::user`), which the copy says.
#[derive(Clone, Copy)]
pub(crate) enum Removal<'a> {
    User(&'a str),
    Schema(&'a str),
    Replaced,
    /// `Replaced`, with all that follow it (a set's: `swap_all`), or a set's staged view, which only the set's others follow.
    Together,
}

impl<'a> Removal<'a> {
    /// Who drops it, which the copy kept to be undropped says; None for a replace, which keeps none.
    pub(crate) fn by(self) -> Option<&'a str> {
        match self {
            Removal::User(by) | Removal::Schema(by) => Some(by),
            Removal::Replaced | Removal::Together => None,
        }
    }

    /// Is it a user's DROP of the object itself, the one that refuses while something reads it?
    pub(crate) fn is_users(self) -> bool { matches!(self, Removal::User(_)) }
}

/// A live materialized view `name`: its entry's name and its `View` (`v/{name}`, or for an EMIT FINAL view `{name}$open`, which
/// its closed groups' table `name` is named after). None for neither.
pub(crate) async fn materialized_entry(lake: &Lake, name: &str) -> Result<Option<(String, crate::views::View)>> {
    for entry in [name.to_string(), crate::once::open(name)] {
        if let Some(view) = lake.cat.get::<crate::views::View>(&crate::views::view_key(&entry)).await? {
            return Ok(Some((entry, view)));
        }
    }
    Ok(None)
}

/// The tables a materialized view keeps under its entry: the entry's table, the table it keeps beside it (`views::kept_table`:
/// `once.into` for EMIT FINAL, `{entry}_final` for a window view, none for any other), and a MATCH_RECOGNIZE's held and resume
/// tables. Each only if it has a `t/` entry. Not its `$deleted` tables: `move_entry` carries a table's `$deleted` itself.
pub(crate) fn view_tables(entry: &str, view: &crate::views::View) -> Vec<String> {
    let mut tables = vec![entry.to_string()];
    tables.extend(crate::views::kept_table(entry, view)); // (what it keeps once)
    tables.extend(view.matches.iter().flat_map(|_| crate::views::Matches::tables(entry)));
    tables
}

/// The followers of a materialized view's entry and of its kept table (`refusing_readers`), as labels: a materialized view
/// reading it or a task, or a plain view. Its own label (`shown` and `entry`) is left out.
async fn view_followers(lake: &Lake, entry: &str, shown: &str, kept: Option<&str>) -> Result<Vec<String>> {
    let mut followers = refusing_readers(lake, entry).await?;
    if let Some(kept) = kept {
        followers.extend(refusing_readers(lake, kept).await?);
    }
    followers.retain(|r| r != &format!("materialized view {entry}") && r != &format!("materialized view {shown}"));
    Ok(followers)
}

/// The statement that makes materialized view `name` (its `view`) again: UNDROP's, and a failed replace's (`Before`).
async fn made_again(lake: &Lake, name: &str, view: &crate::views::View) -> Result<String> {
    Ok(crate::objects::materialized_sql(&crate::objects::name_sql(name), view, lake.cat.get::<TableMeta>(&table_key(name)).await?.as_ref()))
}

/// A materialized view's (or topic's view's) drop up to its commit: `drop_view` commits it, `create_view` with its own (L4).
pub(crate) struct ViewDropping {
    puts: Vec<(String, Vec<u8>)>,
    gone: Vec<String>,
    copies: Vec<Copies>,
    producers: Vec<String>,
    out: Value,
    kind: Option<&'static str>,
    // (`rows_held`, until the sequencer knows that the view is gone: `dropped`)
    _held: Option<crate::log::Hold>,
}

/// `tables`, a view's that is being dropped, held at the sequencer: every flush with rows for one that was sequenced before is in, and none
/// comes later. One on its way would land past where a view or table made next under the name starts (`TableMeta::starts_at`, the last
/// commit seen), and its rows of the old view be read as the new one's, counted twice (12-27: 1 in 10 of DROP then CREATE under writes).
async fn rows_held(lake: &Lake, tables: &[String]) -> Result<Option<crate::log::Hold>> {
    match lake.to.get() {
        Some(crate::log::To::Local(seq)) => Ok(Some(seq.hold(tables).await?)),
        _ => Ok(None),
    }
}

impl ViewDropping {
    /// Its commit is in: its copies' objects go, the log forgets its producers.
    async fn dropped(self, lake: &Lake) -> (Value, Option<&'static str>) {
        for published in &self.copies {
            published.delete(lake).await;
        }
        crate::log::forget_producers(lake, self.producers);
        crate::views::forget(lake);
        (self.out, self.kind)
    }
}

/// `drop_view`'s work for materialized view (or topic's view) `name`, up to its commit; None for neither.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn view_dropping<'a>(lake: &'a Lake, name: &'a str, removal: Removal<'a>) -> futures::future::BoxFuture<'a, Result<Option<ViewDropping>>> {
    Box::pin(view_dropping_body(lake, name, removal))
}

/// `view_dropping`'s body, as its box polls it.
async fn view_dropping_body(lake: &Lake, name: &str, removal: Removal<'_>) -> Result<Option<ViewDropping>> {
    let by = removal.by(); // (None: a replace's, nothing kept)
    if feed_of(lake, name).await?.is_some() {
        if removal.is_users() {
            ensure_unread(lake, name, "read", Some(format!("DROP VIEW {name} CASCADE"))).await?;
        }
        let _held = rows_held(lake, &[name.to_string()]).await?;
        let offsets = feed_offsets(lake, name).await?;
        let gone: Vec<String> = [crate::views::feed_key(name), table_key(name)].into_iter().chain(offsets.iter().cloned()).collect();
        let (unshared, from) = crate::shares::tables_moved(lake, &[(name, None)]).await?;
        let producers = offsets.into_iter().map(|k| k[2..].to_string()).collect(); // (its offsets: made again, it starts over)
        return Ok(Some(ViewDropping { puts: unshared, gone, copies: vec![], producers, out: left_shares(j!({"view": name, "dropped": true}), from), kind: None, _held }));
    }
    let shown = name;
    let Some((entry, view)) = materialized_entry(lake, name).await? else { return Ok(None) }; // (EMIT FINAL's entry is `{name}$open`, with its partial rows)
    let name: &str = &entry;
    let kept = crate::views::kept_table(name, &view); // (what it keeps once, if it keeps anything)
    // (what follows it by name would be left without rows: a flow is dropped from its end. A schema's DROP takes its
    // plain views with it, and a replace leaves them, as they did: only a user's DROP refuses for a plain view)
    if !matches!(removal, Removal::Together) {
        followers_refuse(lake, name, &view, shown, removal).await?;
    }
    let job = crate::views::job_id(name, &view);
    let producers = crate::views::producers(job);
    let mut gone: Vec<String> = [crate::views::view_key(name), crate::views::open_key(job)].into_iter().chain(producers.iter().map(|p| crate::store::producer_key(p))).collect();
    let mut tables: Vec<String> = view_tables(name, &view);
    tables.insert(1 + usize::from(kept.is_some()), crate::sys::deleted(name)); // (its table's old rows: after its kept table, before a MATCH_RECOGNIZE's)
    let _held = rows_held(lake, &tables).await?;
    // (the lasting ids a kept copy keeps for UNDROP: the view's entry's, and its table's, read below)
    let mut ids: Vec<(String, String)> = vec![];
    if by.is_some() {
        if let Some(id) = lake.cat.get::<serde_json::Value>(&crate::views::view_key(name)).await?.as_ref().and_then(|v| v.get(crate::store::OBJECT_ID)).and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            ids.push((crate::views::view_key(name), id.to_string()));
        }
    }
    let mut copies = vec![];
    for table in &tables {
        if let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? {
            if by.is_some() && table.as_str() == name && !meta.object_id.is_empty() {
                ids.push((table_key(table), meta.object_id.0.clone())); // (the view's own table: the first of `tables`)
            }
            let published = Copies::of(lake, table, meta.folder(table), &meta.publish).await?; // (as `drop_table`'s)
            gone.extend(published.keys().chain([table_key(table)]));
            copies.push(published);
        }
    }
    gone.extend(crate::rules::whole::tables_of(&view.expect)); // (its whole-table rules' totals: made again, it works them out again)
    let leaving: Vec<(&str, Option<&str>)> = std::iter::once(name).chain(kept.as_deref()).map(|t| (t, None)).collect(); // (its table and its kept one)
    let (mut unshared, from) = match removal {
        Removal::Together => (vec![], vec![]), // (its swap says which leave their shares, `swap_all`; a staged one is in none)
        _ => crate::shares::tables_moved(lake, &leaving).await?,
    };
    unshared.extend(crate::views::unlooked(lake, name, &view).await?); // (the tables it joins: plain appends again, unless another joins them)
    // (kept as the statement that makes it again: its rows are worked out from its sources, as they are when it comes back)
    if let Some(by) = by {
        let made = made_again(lake, shown, &view).await?;
        unshared.extend(crate::undrop::aside_made(lake, "materialized view", shown, made, ids, by).await?);
    }
    Ok(Some(ViewDropping { puts: unshared, gone, copies, producers, out: left_shares(j!({"view": shown, "dropped": true}), from), kind: by.map(|_| "materialized view"), _held }))
}

/// `DROP VIEW` or `DROP MATERIALIZED VIEW`: a stored view, or a live one with its tables and state
/// (and out of the shares that hand them out). Unless `Replaced`, its definition is kept to be undropped, and the kind it is
/// kept as comes back with what it answers. A topic's view isn't kept: its offsets start over when it is made again.
pub(crate) async fn drop_view(lake: &Lake, name: &str, if_exists: bool, removal: Removal<'_>) -> Result<(Value, Option<&'static str>)> {
    if let Some(v) = lake.cat.get::<StoredView>(&query_key(name)).await? {
        if removal.is_users() {
            ensure_unread(lake, name, "read", Some(format!("DROP VIEW {name} CASCADE"))).await?;
        }
        made_from(lake, name, "drop", &[]).await?;
        let kind = if v.external { "external table" } else { "view" };
        let kept = match removal.by() {
            Some(by) => crate::undrop::aside(lake, kind, name, &[query_key(name)], by).await?,
            None => vec![],
        };
        lake.cat.commit(kept, &[query_key(name)]).await?;
        return Ok((j!({"view": name, "dropped": true}), removal.by().map(|_| kind)));
    }
    let Some(mut d) = view_dropping(lake, name, removal).await? else {
        ensure!(if_exists, "no view {name}");
        return Ok((j!({"view": name, "dropped": false}), None));
    };
    lake.cat.commit(std::mem::take(&mut d.puts), &std::mem::take(&mut d.gone)).await?;
    Ok(d.dropped(lake).await)
}

/// A materialized view made under `name` (a name `new_name` gives, or a staged replace's `sys::next`), as `CREATE MATERIALIZED VIEW`
/// makes it: its query and options, its key facts and its inline say (`about::said_apart`), and what its statement says of its query.
async fn materialized(lake: &Lake, name: &str, sql: String, mut options: std::collections::BTreeMap<String, String>, text: Option<String>, by: &crate::auth::Principal) -> Result<Value> {
    let (facts, said) = crate::about::said_apart(&mut options)?; // (ALTER VIEW's facts in its list, `facts.rs`; what its outputs say inline, V5)
    if let Some(v) = lake.cat.get::<StoredView>(&query_key(&name)).await? {
        return Err(match v.external {
            true => external_table_taken(&name),
            false => crate::codes::coded("42P07", format!("{name} is a view: CREATE OR REPLACE MATERIALIZED VIEW {name} replaces it")),
        });
    }
    if let Some(topic) = crate::views::topic(&sql) {
        feed_made(lake, &name, &sql, &topic, &options).await?; // (a topic's records, as they arrive)
        crate::views::forget(lake);
        let made = match crate::facts::materialized(lake, &name, facts).await {
            Ok(()) => crate::about::said_on(lake, &name, said).await,
            Err(e) => Err(e),
        };
        if let Err(e) = made {
            drop_view(lake, &name, true, Removal::Replaced).await?; // (refused: nothing made, so nothing kept)
            return Err(e);
        }
        let way = crate::explain_view::notice(name, None); // (how it is kept, in EXPLAIN's words for a topic's view, M17)
        let held = feed_of(lake, name).await?.is_some_and(|f| f.suspended);
        let way = match held {
            true => format!("{way}; it is suspended, as nothing in a branch reads from outside on its own: ALTER MATERIALIZED VIEW {} RESUME starts it", crate::objects::name_sql(name)),
            false => way,
        };
        return Ok(j!({"view": name, "feed": true, "notice": way}));
    }
    crate::views::followable(&sql)?;
    crate::facts::measures_checked(lake, &sql).await?; // (a view with measures: its shape, and each join onto a key, as a view's: ADR-065 §3)
    crate::views::create(lake, &name, &sql, crate::views::options(&options)?, &by.scope).await?;
    let unwritten = match text {
        Some(text) => !written_as(lake, &name, &text, &sql, &by.scope).await? && crate::authored::commented(&text), // (its query as written, comments kept: `authored.rs`)
        None => false,
    };
    crate::views::forget(lake); // (the sequencer holds flushes to it from its next commit)
    let made = match crate::facts::materialized(lake, &name, facts).await {
        Ok(()) => crate::about::said_on(lake, &name, said).await, // (what its outputs say inline: V5)
        Err(e) => Err(e),
    };
    if let Err(e) = made {
        drop_view(lake, &name, true, Removal::Replaced).await?; // (refused: nothing made, so nothing kept)
        return Err(e);
    }
    // (how it is kept and why, in EXPLAIN's words, M17; a staged replace's name is said as the statement's, `replace::view_staged`)
    let mut notes: Vec<String> = materialized_entry(lake, name).await?.iter().map(|(_, v)| crate::explain_view::notice(name, Some(v))).collect();
    if let Some(n) = lake.cat.get::<TableMeta>(&table_key(&name)).await?.and_then(|m| crate::outside::left_out(&name, &m)) {
        notes.push(n);
    } else if unwritten {
        notes.push(crate::authored::UNKEPT.into());
    }
    let mut out = j!({"view": name, "materialized": true});
    if !notes.is_empty() {
        out["notice"] = notes.join("; ").into(); // (one notice: `write::told` says it at the door)
    }
    Ok(out)
}

/// The refusal of a replace whose new query reads the view it replaces: that one goes first, as the new one is made from its query.
fn self_read(here: &str) -> String { format!("{here} can't be made again from a query that reads it: the view it replaces goes first") }

/// The checks a replace of materialized view `here` makes while `here` still stands, in the order `Replacing`'s arm and a staged
/// replace's `Make` make them: the new query may not read `here`, and it must be keepable under its options and inline settings
/// (`explain_view::plans`). Refused before anything is dropped or made.
async fn replace_checks(lake: &Lake, here: &str, then: &Ddl, said: &[crate::about::Change], by: &crate::auth::Principal) -> Result<()> {
    if let Ddl::CreateMaterialized { sql, options, .. } = then {
        // (it couldn't be made once the view it replaces is gone: refused before anything is dropped; 12-09 audit H1)
        ensure!(!reads(lake, sql, here), self_read(here));
        crate::explain_view::plans(lake, here, sql, options, said, &by.scope).await?; // (a query that can't be kept, or an inline setting it can't take, is refused while the view it would replace stands)
    }
    Ok(())
}

/// A replace that changes only the order of `here`'s columns (`reordered_in_place`), answered as it is, with what the statement says
/// inline put on `here`. None: the replace goes on.
async fn reorder_only(lake: &Lake, here: &str, then: &Ddl, said: &[crate::about::Change]) -> Result<Option<Value>> {
    let Ddl::CreateMaterialized { sql, options, text, .. } = then else { return Ok(None) };
    let Some(kept) = reordered_in_place(lake, here, sql, options, text.clone(), said).await? else { return Ok(None) };
    crate::about::said_on(lake, here, said.to_vec()).await?;
    Ok(Some(kept))
}

/// What follows materialized view `entry` (`shown`, its name) and so refuses its drop (`view_dropping`, and a staged replace before it
/// makes anything, `make_staged`): a materialized view or a task reading it or its kept table, and for a user's DROP a plain view too.
/// Refused (2BP01) while one does.
async fn followers_refuse(lake: &Lake, entry: &str, view: &crate::views::View, shown: &str, removal: Removal<'_>) -> Result<()> {
    let kept = crate::views::kept_table(entry, view); // (what it keeps once, if it keeps anything)
    let mut followers = view_followers(lake, entry, shown, kept.as_deref()).await?;
    followers.retain(|r| removal.is_users() || !r.starts_with("view "));
    let cascade = removal.is_users().then(|| format!("DROP MATERIALIZED VIEW {shown} CASCADE"));
    ensure!(followers.is_empty(), still_used(shown, "followed", &followers, cascade));
    Ok(())
}

/// A staged replace's step (`Ddl::Staged`, audit 12-10 M1): `Make` makes the statement's new view under `sys::next(here, job)` while
/// `here` stands and answers; `Swap` takes its place in one commit; `Drop` lets the staged view go. The fill is waited for between two
/// steps, outside the lake's lock (`staged_filled`), so no step waits under it.
async fn staged(lake: &Lake, name: &str, job: &str, step: Step, by: &crate::auth::Principal) -> Result<Value> {
    let here = new_name(lake, name).await?;
    let staged = crate::sys::next(&here, job);
    match step {
        Step::Make(d) => {
            ensure!(matches!(&*d, Ddl::Replacing { name: asked, then } if asked.as_str() == name && matches!(**then, Ddl::CreateMaterialized { .. })),
                "{name}: a staged step makes a CREATE OR REPLACE MATERIALIZED VIEW, as the statement sends it");
            make_staged(lake, &here, &staged, *d, by).await
        }
        Step::Swap => {
            ensure!(materialized_entry(lake, &staged).await?.is_some(), "{here}: its new view is gone (its statement failed or expired): run the statement again");
            ensure!(materialized_entry(lake, &here).await?.is_some() || lake.cat.get::<StoredView>(&query_key(&here)).await?.is_some(), "no view {here} to replace");
            swap_in(lake, &[(here.as_str(), staged.as_str())]).await
        }
        Step::Drop => {
            let there = materialized_entry(lake, &staged).await?.is_some();
            if there {
                drop_view(lake, &staged, true, Removal::Replaced).await?; // (never kept for UNDROP)
            }
            Ok(j!({"view": here, "dropped": there.then_some(staged)}))
        }
        Step::Unmake { id, mark } => {
            let there = materialized_entry(lake, &here).await?.is_some_and(|(_, v)| crate::views::identity(&v) == id);
            if let (true, Some(mut d)) = (there, view_dropping(lake, &here, Removal::Replaced).await?) {
                // (its CREATE's mark in the same commit: kept, it would answer the statement sent again as done, with no view there)
                d.gone.extend(mark.iter().map(|m| crate::store::producer_key(m)));
                d.producers.extend(mark);
                lake.cat.commit(std::mem::take(&mut d.puts), &std::mem::take(&mut d.gone)).await?;
                d.dropped(lake).await;
            }
            Ok(j!({"view": here, "dropped": there.then(|| here.clone())}))
        }
    }
}

/// `Make`, step 1 of a staged replace: `d` (the statement's `Ddl::Replacing`, as sent) is made under `staged` while `here` stands and
/// answers. Its checks run first, in the order a replace runs them, before anything is made (`reorder_only`, `replace_checks`, the
/// followers); a failure after that drops only `staged`. Answers the made view with `staged` set. A replace that only moves columns, or
/// one the staged way doesn't fit (`staged_fits`), is answered as a replace answers today, with no `staged` key.
async fn make_staged(lake: &Lake, here: &str, staged: &str, d: Ddl, by: &crate::auth::Principal) -> Result<Value> {
    // (a retry of a statement whose swap went through: `here`'s table keeps the staged name's folder, as the swap moves it)
    if lake.cat.get::<TableMeta>(&table_key(here)).await?.is_some_and(|m| m.folder(here) == staged) {
        return Ok(j!({"view": here, "materialized": true}));
    }
    if !staged_fits(lake, here, &d, false).await? {
        return apply(lake, d, by).await; // (today's path, unchanged)
    }
    let Ddl::Replacing { mut then, .. } = d else { bail!("{here}: a staged step makes a CREATE OR REPLACE MATERIALIZED VIEW") };
    let said = said_inline(&mut then)?; // (as `Replacing`'s arm takes it: V5)
    if let Some(kept) = reorder_only(lake, here, &then, &said).await? {
        return Ok(kept);
    }
    replace_checks(lake, here, &then, &said, by).await?;
    let (entry, view) = materialized_entry(lake, here).await?.with_context(|| format!("no view {here} to replace"))?;
    followers_refuse(lake, &entry, &view, here, Removal::Replaced).await?;
    if materialized_entry(lake, staged).await?.is_some() {
        drop_view(lake, staged, true, Removal::Replaced).await?; // (this job's earlier try, not swapped: let go)
    }
    // (what `here` meant is read here, and put on the staged view before the swap. A label set on `here` while the staged view fills
    // is not carried: the swap leaves `here`'s inline settings as the statement that made them left them)
    let meant = crate::about::before_replace(lake, here).await?;
    let Ddl::CreateMaterialized { sql, options, text, .. } = *then else { bail!("{here}: a staged step makes a CREATE OR REPLACE MATERIALIZED VIEW") };
    let made = async {
        let made = staged_made(lake, staged, (sql, options, text), meant, said, by).await?;
        // (a new query that reads `here` through a view, a plain one over it or a view over that: refused, as a self-read is)
        let through = readers_through(lake, here, &["q/", "v/"]).await?;
        ensure!(!through.contains(&format!("v/{staged}")) && !through.contains(&format!("v/{}", crate::once::open(staged))), self_read(here));
        Ok::<Value, anyhow::Error>(made)
    }
    .await;
    match made {
        Ok(mut made) => {
            made["staged"] = staged.into();
            Ok(made)
        }
        Err(e) => {
            let _ = drop_view(lake, staged, true, Removal::Replaced).await; // (nothing kept: the first error answers)
            Err(crate::replace::named(e, staged, here)) // (said of the view the statement replaces, not its staged name)
        }
    }
}

/// A staged view made of its query, options and text, with what the one there `meant` and what its own statement says on it.
async fn staged_made(lake: &Lake, staged: &str, (sql, options, text): (String, std::collections::BTreeMap<String, String>, Option<String>), meant: Option<Meant>, said: Vec<crate::about::Change>, by: &crate::auth::Principal) -> Result<Value> {
    let made = materialized(lake, staged, sql, options, text, by).await?;
    if let Some(meant) = meant {
        crate::about::carry(lake, staged, meant).await?;
    }
    crate::about::said_on(lake, staged, said).await?;
    Ok(made)
}

/// Whether a staged replace fits (`make_staged`, and `beside`, whose set may make a view that isn't there yet: `new`): `here` is a materialized view with an entry, not a topic's (`feed_of`), and the new
/// query isn't a topic's; no table of `here` publishes copies, and the new view wouldn't (`store::default_publish`: a staged table would
/// publish under its `$next-` name and keep publishing from that folder after the swap); and the lake's format has reached `JOB_IDS`
/// and `NAMED`, which `renaming` requires (with them `RENAMED`, an earlier one). Otherwise the replace stays on today's path (drop, then make): a plain view made materialized
/// (`view_to_materialized`, which handles its questions, hidden columns and `made_from`), a topic's view, a view that publishes.
async fn staged_fits(lake: &Lake, here: &str, d: &Ddl, new: bool) -> Result<bool> {
    let Ddl::Replacing { then, .. } = d else { return Ok(false) };
    let Ddl::CreateMaterialized { sql, .. } = &**then else { return Ok(false) };
    let tables = match materialized_entry(lake, here).await? {
        Some((entry, view)) => view_tables(&entry, &view),
        None if new && !taken(lake, here).await? => vec![],
        None => return Ok(false),
    };
    if feed_of(lake, here).await?.is_some() || crate::views::topic(sql).is_some() || !crate::store::default_publish().is_empty() {
        return Ok(false);
    }
    for table in tables {
        if lake.cat.get::<TableMeta>(&table_key(&table)).await?.is_some_and(|m| !m.publish.is_empty()) {
            return Ok(false);
        }
    }
    // (`reached_now`, not `reached`: this runs under the lake's lock, where a wait for a leader to look is not taken)
    Ok(crate::format::reached_now(lake, crate::format::JOB_IDS).await? && crate::format::reached_now(lake, crate::format::NAMED).await?)
}

/// Every reader key reached from `name` through the views that read it, at any depth (`reader_keys`, followed from each key under
/// one of `follow` to that view's readers): the one walk for who reads through a table or a view. `["q/", "v/"]`, plain and
/// materialized: what a new view over `name` would read through them (`make_staged`). `["q/"]`, plain views alone: what reads a
/// table's columns as they are, which a view of a materialized view doesn't (it reads its table's columns as nullable:
/// `views::sums_nullable`). Each view is asked once, so a loop ends.
pub(crate) async fn readers_through(lake: &Lake, name: &str, follow: &[&str]) -> Result<std::collections::BTreeSet<String>> {
    let (mut keys, mut asked, mut stack) = (std::collections::BTreeSet::new(), std::collections::BTreeSet::new(), vec![name.to_string()]);
    while let Some(n) = stack.pop() {
        for key in reader_keys(lake, &n).await? {
            if let Some(view) = follow.iter().find_map(|p| key.strip_prefix(p)) {
                if asked.insert(view.to_string()) {
                    stack.push(view.to_string());
                }
            }
            keys.insert(key);
        }
    }
    Ok(keys)
}

/// Materialized view `staged` takes `here`'s place in one commit (audit 12-10 M1, the swap that a replace makes once its new view
/// is filled): `here`'s entries go as a replace's drop takes them (`view_dropping`, `Removal::Replaced`), and `staged`'s move to
/// `here` as a rename moves them (`renaming`). Nothing reads `here` missing or half made, and a node that stops before the commit
/// leaves `here` as it was. `here` may be a materialized view or a plain view, whose query the commit deletes.
/// Grants, comments and indexes on `here` are untouched: `view_dropping` takes no `cm/`, `ab/`, `ix/` or `u/` key, and `followers`,
/// `users::tables_renamed` and `moved` match only `staged`, which has none. A share that hands out `here` hands out the
/// new one, if it can (`shares::carries`). `staged`'s id moves with it (J5a: its marks stay under it), and the marks of `here`'s old view
/// go with `view_dropping`'s `gone`. The new view publishes from `staged`'s folder, not `here`'s, so a view that publishes stays on
/// today's replace path (M1b).
///
/// `pairs` (`here`, `staged`) go together, all or none: a statement's replace swaps one, `pondra apply` a set (`beside`).
pub(crate) async fn swap_in(lake: &Lake, pairs: &[(&str, &str)]) -> Result<Value> { swap_all(lake, pairs, |_, v| Ok(v.clone()), (vec![], vec![])).await }

/// `swap_in`, each staged view's entry said as `says` gives it (its place in `pairs`, the entry as it is), with what else the same
/// commit puts and deletes (`beside`: a set's plain views).
async fn swap_all(lake: &Lake, pairs: &[(&str, &str)], says: impl Fn(usize, &crate::views::View) -> Result<crate::views::View>, beside: (Vec<(String, Vec<u8>)>, Vec<String>)) -> Result<Value> {
    let (mut moves, mut freed, mut had) = (vec![], vec![], vec![]);
    let (mut here_runs, mut staged_runs) = (vec![], vec![]);
    others_follow(lake, &pairs.iter().map(|(here, _)| here.to_string()).collect::<Vec<_>>()).await?;
    for (i, (here, staged)) in pairs.iter().enumerate() {
        ensure!(feed_of(lake, here).await?.is_none(), crate::codes::coded("42809", "a topic's view is replaced by dropping it first"));
        ensure!(!lake.cat.get::<StoredView>(&query_key(here)).await?.is_some_and(|v| v.external), external_table_taken(here));
        let (entry, view) = materialized_entry(lake, staged).await?.with_context(|| format!("no staged view {staged}"))?;
        // (what `here` is now: a materialized view's tables, which the commit deletes, and its runs held; or a plain view's query, or
        // nothing, where a set makes a new one)
        let here_view = materialized_entry(lake, here).await?;
        match &here_view {
            Some((old_entry, old_view)) => {
                freed.extend(view_tables(old_entry, old_view));
                here_runs.push(runs_held(lake, here, old_entry, old_view, "replace").await?);
            }
            None => freed.push(here.to_string()),
        }
        had.push(here_view.is_some());
        staged_runs.push(runs_held(lake, staged, &entry, &view, "replace").await?);
        moves.push(Moving { name: staged.to_string(), to: here.to_string(), entry, says: says(i, &view)?, view });
    }
    // (the staged ones' move comes before the drops' read, so the drops read the catalog under the hold `renaming` takes)
    let Renaming { mut puts, mut gone, kept, renames, producers, held, readers } = renaming(lake, &moves, &[], &[], &freed).await?;
    puts.extend(beside.0);
    gone.extend(beside.1);
    // (a table that comes back under its name stays in the shares that hand it out, if they can as it now is: this commit is all there is
    // of the swap, so its recipients never miss it. Each share once, for all of them; and a table two of them joined, or one a view of the
    // set that goes joined, once: what either drop says of it only spares its writes work)
    let mut leaving: Vec<(&str, Option<&str>)> = vec![];
    for t in &freed {
        let back = match renames.iter().find(|(_, to)| to == t) {
            Some((from, _)) => lake.cat.meta(&table_key(from)).await?.is_some_and(|m| crate::shares::carries(t, &m).is_ok()),
            None => false,
        };
        leaving.extend((!back).then_some((t.as_str(), None)));
    }
    puts.extend(crate::shares::tables_moved(lake, &leaving).await?.0);
    let mut put: std::collections::BTreeSet<String> = puts.iter().map(|(k, _)| k.clone()).chain(freed.iter().map(|t| table_key(t))).collect();
    let mut dropping = vec![];
    for ((here, _), had) in pairs.iter().zip(had) {
        match had {
            true => {
                let mut d = view_dropping(lake, here, Removal::Together).await?.with_context(|| format!("no view {here} to replace"))?;
                puts.extend(std::mem::take(&mut d.puts).into_iter().filter(|(k, _)| put.insert(k.clone())));
                gone.extend(std::mem::take(&mut d.gone));
                dropping.push(d);
            }
            false => gone.push(query_key(here)),
        }
    }
    one_commit(&puts, &mut gone)?;
    moved_entry(lake, puts, &gone, kept).await?;
    for d in dropping {
        d.dropped(lake).await;
    }
    let renames: Vec<(&str, &str)> = renames.iter().map(|(f, t)| (f.as_str(), t.as_str())).collect();
    after_moved(lake, &renames, &producers);
    drop((held, here_runs, staged_runs));
    // (never a `renamed` key: M1b's `apply` runs `objects::follow` and `index::follow` on the answer, which act on that key)
    let mut out = j!({"view": pairs[0].0, "replaced": true});
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(out)
}

/// A view's move committed (`rename_view`, `swap_in`): `puts` and `gone`, its old entries checked as read in the write order (`kept`).
async fn moved_entry(lake: &Lake, puts: Vec<(String, Vec<u8>)>, gone: &[String], kept: Vec<(String, crate::store::Change<'static>)>) -> Result<()> {
    if let Some(done) = lake.cat.write_with(puts, gone, kept).await? {
        done.await?;
    }
    Ok(())
}

/// `puts` and `gone` as one commit (`swap_in`; `Before::put` merges the same way): a key put twice is refused, as the catalog keeps
/// one of two puts (`renamed_alone`), and a key the commit deletes and also puts keeps the put, as the new entry takes its place.
fn one_commit(puts: &[(String, Vec<u8>)], gone: &mut Vec<String>) -> Result<()> {
    let mut put = std::collections::BTreeSet::new();
    for (key, _) in puts {
        ensure!(put.insert(key.as_str()), "{key} would be written twice by one commit");
    }
    gone.retain(|key| !put.contains(key.as_str()));
    Ok(())
}

/// The keys of a view's feed offsets (`p/feed:{view}:{p}`), those another feed left too: a clone's copy, or a dropped
/// table's (`drop_view`, `detach_view`, and `feeds::create`, which clears them for a new feed).
pub(crate) async fn feed_offsets(lake: &Lake, view: &str) -> Result<Vec<String>> {
    Ok(lake.cat.scan_raw(&crate::store::producer_key(&format!("feed:{view}:")), &crate::store::producer_key(&format!("feed:{view};"))).await?.into_keys().collect())
}

/// `ALTER MATERIALIZED VIEW v DETACH`: the view is gone and its table stays, a table like any
/// other from now on (a GROUP BY view's: a merge table, its rows combining as they are read). What
/// follows it keeps following its table. A view that keeps windows (its `_final` table) is refused:
/// the windows still open would be left half counted. A view fed by a topic stops reading it.
async fn detach_view(lake: &Lake, name: &str) -> Result<Value> {
    if feed_of(lake, name).await?.is_some() {
        // (its offsets go with the feed: a shard's append in flight, made against them, is refused)
        let offsets = feed_offsets(lake, name).await?;
        let gone: Vec<String> = std::iter::once(crate::views::feed_key(name)).chain(offsets.iter().cloned()).collect();
        lake.cat.commit(vec![], &gone).await?;
        crate::log::forget_producers(lake, offsets.into_iter().map(|k| k[2..].to_string())); // (`p/…`: a feed made again starts over)
        return Ok(j!({"view": name, "detached": true, "table": name}));
    }
    ensure!(lake.cat.get::<crate::views::View>(&crate::views::view_key(&crate::once::open(name))).await?.is_none(), crate::codes::coded("0A000", format!("{name} keeps each group once it's over, and those still open would be left half counted: make a table of what it has (CREATE TABLE t AS SELECT * FROM {name}), then drop it")));
    ensure!(lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await?.is_some(), crate::codes::coded("42809", format!("{name} is not a materialized view")));
    ensure!(lake.cat.get::<TableMeta>(&table_key(name)).await?.is_none_or(|m| m.finish.is_none()), crate::codes::coded("0A000", format!("{name} works its answers out as it is read (avg, HAVING, …), from partial rows only the view keeps: make a table of what it has (CREATE TABLE t AS SELECT * FROM {name}), then drop it")));
    let view = lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await?.ok_or_else(|| crate::codes::coded("42809", "not a materialized view"))?;
    // (a window view's `{name}_final`, `views::kept_table`: a user's table of that name beside a view that keeps none is not its)
    ensure!(crate::views::kept_table(name, &view).is_none(), crate::codes::coded("0A000", format!("{name} keeps windows, and those still open would be left half counted: make a table of what it has (CREATE TABLE t AS SELECT * FROM {name}_final), then drop it")));
    let job = crate::views::job_id(name, &view);
    let producers = crate::views::producers(job);
    let mut gone: Vec<String> = [crate::views::view_key(name), crate::views::open_key(job)].into_iter().chain(producers.iter().map(|p| crate::store::producer_key(p))).collect();
    if view.matches.is_some() {
        gone.extend(crate::views::Matches::tables(name).iter().map(|t| table_key(t))); // (a MATCH_RECOGNIZE's held and resume rows: its table stays)
    }
    gone.extend(crate::rules::whole::tables_of(&view.expect)); // (its checks go with the view: its table keeps none)
    lake.cat.commit(crate::views::unlooked(lake, name, &view).await?, &gone).await?;
    crate::log::forget_producers(lake, producers);
    crate::views::forget(lake);
    Ok(j!({"view": name, "detached": true, "table": name}))
}

/// Does query `sql` read this lake's table `t`? (If it can't be parsed, a word match: cautious, so
/// a drop is refused rather than a view broken.)
fn reads(lake: &Lake, sql: &str, t: &str) -> bool {
    match crate::spmd::tables(sql) {
        Some(names) => names.iter().any(|n| local(lake, n).as_deref() == Some(t)),
        None => mentions(sql, t),
    }
}

#[cfg(test)]
mod tests {
    /// A table's readers leave out an extension's job: its task's text is `EXTENSION JOB`, not SQL, so no table is read by it
    /// (`read_by`, `sql_of`), while an ordinary task's SQL is read as it always was.
    #[test]
    fn a_tables_readers_leave_out_an_extensions_job() {
        let job = serde_json::to_vec(&crate::runs::Task { schedule: "1 hour".into(), sql: "EXTENSION JOB chores.sweep".into(), ..Default::default() }).unwrap();
        assert!(read_by("j/chores_sweep", &job).is_none_or(|r| r.names.is_empty() && r.unparsed.is_empty()), "an extension's job reads no SQL");
        assert!(sql_of("j/chores_sweep", &job).is_none(), "its text is not SQL");
        let plain = serde_json::to_vec(&crate::runs::Task { schedule: "1 hour".into(), sql: "INSERT INTO t SELECT 1".into(), ..Default::default() }).unwrap();
        assert_eq!(sql_of("j/nightly", &plain).as_deref(), Some("INSERT INTO t SELECT 1"), "an ordinary task is read as SQL");
    }

    use super::*;

    #[test]
    fn records_of_kinds_have_their_kinds_prefix() {
        for (kind, prefix) in [
            ("table", crate::store::TABLES.prefix),
            ("view", QUERIES.prefix),
            ("external table", QUERIES.prefix),
            ("materialized view", crate::views::VIEWS.prefix),
            ("user", crate::users::USERS.prefix),
            ("role", crate::users::USERS.prefix),
            ("task", crate::runs::TASKS.prefix),
            ("secret", crate::ext::SECRETS.prefix),
        ] {
            assert_eq!(crate::kinds::kind(kind).unwrap().prefix, prefix, "{kind}");
        }
    }

    /// 12-22 hunt G5: of a clone or a restore that failed, what was half made goes; a lake made there first, and one whose
    /// maker's answer alone was lost, stay whole.
    #[tokio::test]
    async fn a_new_lake_that_failed_goes_unless_it_may_be_whole() {
        let folder = std::env::temp_dir().join(format!("pondra-unmade-{}", uuid::Uuid::new_v4().simple()));
        let dir = folder.to_string_lossy().to_string();
        let made = Lake::open(&dir, true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        made.cat.close().await.unwrap();
        let lost = |producer: &str| crate::log::Refusal { why: "leading it: killed".into(), lost: true }.told(producer).context("restoring");
        for stays in [crate::codes::coded(TAKEN, "a lake is there already"), lost("txn:"), lost("")] {
            let words = format!("{stays:#}");
            let (e, gone) = never_was(&dir, None, stays).await;
            assert!(!gone && has_catalog(&dir, None).await.unwrap(), "{words}");
            assert!(format!("{e:#}").ends_with(&words), "{e:#}");
        }
        let (e, gone) = never_was(&dir, None, crate::codes::coded("08006", "the backup's bucket went away").context("restoring")).await;
        assert!(gone && !folder.exists(), "{e:#}: half made");
    }

    /// 12-09 audit L4: a materialized view made a view again is one commit (its drop and the view's entry together, `create_view`).
    #[tokio::test]
    async fn a_materialized_view_made_a_view_again_is_one_commit() -> Result<()> {
        let lake = Lake::open(&format!("memory://made-view-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["n", "Int64"]]}"#).await?;
        let node = crate::auth::Principal::node();
        let Some(crate::write::Stmt::Ddl(d)) = crate::write::parse("CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t") else { panic!("a statement") };
        apply(&lake, d.into_iter().next().unwrap(), &node).await?;
        let at = lake.cat.committed();
        create_view(&lake, "v", "SELECT id, n FROM t".into(), true, false, None, None, vec![], &node.scope).await?;
        assert_eq!(lake.cat.committed(), at + 1, "one commit");
        assert!(lake.cat.get::<StoredView>(&query_key("v")).await?.is_some(), "the view is there");
        assert!(!is_materialized(&lake, "v").await?, "and not materialized");
        assert!(lake.cat.get::<TableMeta>(&table_key("v")).await?.is_none(), "with no table");
        Ok(())
    }

    /// `readers_follow`: each setting beats the ones after it (the reader's, the statement's, the database's), and with none the
    /// built-in rule holds: a rename follows unless its name stays. Any setting replaces the rule.
    #[test]
    fn readers_follow_takes_the_most_specific_setting() {
        use Binding::{Name as N, Object as O};
        let f = readers_follow;
        assert!(f(None, None, None, false), "the built-in rule: a rename's readers follow");
        assert!(!f(None, None, None, true), "the built-in rule: a name that stays keeps its readers");
        assert!(f(None, None, Some(O), true), "the database's setting replaces the rule");
        assert!(!f(None, None, Some(N), false), "the database's setting replaces the rule");
        assert!(f(None, Some(O), Some(N), false), "the statement beats the database");
        assert!(!f(None, Some(N), Some(O), false), "the statement beats the database");
        assert!(f(None, Some(O), None, true), "the statement replaces the rule");
        assert!(!f(None, Some(N), None, false), "the statement replaces the rule");
        assert!(!f(Some(N), Some(O), Some(O), false), "the reader's own beats the statement and the database");
        assert!(f(Some(O), Some(N), Some(N), true), "the reader's own beats the statement and the database");
        assert!(f(Some(O), None, None, true), "the reader's own replaces the rule");
        assert!(!f(Some(N), None, None, false), "the reader's own replaces the rule");
    }

    /// The RENAME's `WITH (binding = …)`: its setting is kept on the RENAME; a word that isn't one is 22023, and another option, or
    /// the option on another statement, is 42601 naming binding.
    #[test]
    fn a_rename_says_its_binding_in_a_with() {
        let rename = |sql: &str| match crate::write::parse(sql).unwrap() {
            crate::write::Stmt::Ddl(d) => match &d[..] {
                [Ddl::RenameTable { binding, .. }] => Ok(*binding),
                _ => panic!("{sql}: not a rename"),
            },
            crate::write::Stmt::Refused(c, e) => Err((c, e)),
            _ => panic!("{sql}: not a rename or a refusal"),
        };
        assert_eq!(rename("ALTER TABLE t RENAME TO u WITH (binding = 'name');"), Ok(Some(Binding::Name)));
        assert_eq!(rename("ALTER VIEW v RENAME TO w WITH (binding = 'object')"), Ok(Some(Binding::Object)));
        assert_eq!(rename("ALTER MATERIALIZED VIEW m RENAME TO n WITH (binding = 'name')"), Ok(Some(Binding::Name)));
        assert_eq!(rename("ALTER TABLE t RENAME TO u"), Ok(None));
        assert_eq!(rename("ALTER TABLE t RENAME TO u WITH (binding = 'maybe')").unwrap_err().0, "22023");
        let (code, said) = rename("ALTER TABLE x RENAME TO y WITH (other = 1)").unwrap_err();
        assert_eq!((code, said.contains("binding")), ("42601", true));
        assert_eq!(rename("ALTER TABLE x ADD COLUMN c INT WITH (binding = 'name')").unwrap_err().0, "42601");
    }

    /// A setting is the word `object` or `name`; another word is 22023 naming the two, and an about's `binding` key reads so.
    #[test]
    fn a_binding_is_one_of_two_words() {
        assert_eq!(Binding::parse("object").unwrap(), Binding::Object);
        assert_eq!(Binding::parse("name").unwrap(), Binding::Name);
        let e = Binding::parse("maybe").unwrap_err();
        assert_eq!(crate::codes::of(&e), "22023");
        assert_eq!(format!("{e:#}"), "binding is 'object' or 'name', not 'maybe'");
        let about: crate::store::About = [("binding".to_string(), serde_json::json!("name"))].into();
        assert_eq!(Binding::of(&about), Some(Binding::Name));
        assert_eq!(Binding::of(&Default::default()), None);
    }

    /// A `dep/` key splits at its name's end (`folder_part` escapes the `/` in a name, so the first one is the end) and its entry
    /// is the rest, whatever `/`s it holds; a name `folder_part` escapes comes back as it was, `%` and `%fn` and all, and the bare
    /// `%` of `dep/%/` is the SQL that won't parse. `dep/%fn/` and `dep/%task/` name a function and a task, a name escaped
    /// (`%25task`) a relation. A key with no entry of a kind that reads is none.
    #[test]
    fn depends_keys_split_into_their_name_and_entry() {
        let key = |name: &str, entry: &str| format!("{DEPENDS}{}/{entry}", folder_part(name));
        let some = |name: Option<&str>, space: Space, entry: &str| Some((name.map(str::to_string), space, entry.to_string()));
        use Space::*;
        assert_eq!(split_depends_key(&key("t", "q/v"), &READ_KINDS), some(Some("t"), Relation, "q/v"), "a plain name");
        assert_eq!(split_depends_key(&key("s.t", "v/daily"), &READ_KINDS), some(Some("s.t"), Relation, "v/daily"), "a name with its schema");
        assert_eq!(split_depends_key(&key("lake.s.t", "j/nightly"), &READ_KINDS), some(Some("lake.s.t"), Relation, "j/nightly"), "a name in three parts");
        assert_eq!(split_depends_key(&key("a/b", "k/feed"), &READ_KINDS), some(Some("a/b"), Relation, "k/feed"), "a name holding a `/`, escaped");
        assert_eq!(split_depends_key(&key("100%", "q/x"), &READ_KINDS), some(Some("100%"), Relation, "q/x"), "a name holding a `%`");
        assert_eq!(split_depends_key(&key("%fn", "q/x"), &READ_KINDS), some(Some("%fn"), Relation, "q/x"), "a name that spells `%fn`");
        assert_eq!(split_depends_key(&key("%task", "q/x"), &READ_KINDS), some(Some("%task"), Relation, "q/x"), "a table named as a task: escaped, a relation");
        assert_eq!(split_depends_key(&key("a%2Fb", "q/x"), &READ_KINDS), some(Some("a%2Fb"), Relation, "q/x"), "a name holding an escape's own spelling");
        assert_eq!(split_depends_key("dep/%/q/bad", &READ_KINDS), some(None, Relation, "q/bad"), "the SQL that won't parse");
        assert_eq!(split_depends_key(&format!("{CALLS}{}/q/a/b", folder_part("m")), &READ_KINDS), some(Some("m"), Function, "q/a/b"), "a call, its entry holding a `/`");
        assert_eq!(split_depends_key(&format!("{CALLS}{}/r/f", folder_part("a/b")), &READ_KINDS), some(Some("a/b"), Function, "r/f"), "a call of a function named with `/`");
        assert_eq!(split_depends_key(&format!("{AFTER}{}/j/nightly", folder_part("upstream")), &READ_KINDS), some(Some("upstream"), Task, "j/nightly"), "a task an entry runs after");
        assert_eq!(split_depends_key("dep/t/zz/x", &READ_KINDS), None, "an entry of no kind that reads");
        assert_eq!(split_depends_key("dep/t", &READ_KINDS), None, "no entry at all");
        assert_eq!(folder_unpart(&folder_part("x%/y%2F%%25")), "x%/y%2F%%25", "folder_part's inverse");
    }

    /// `depends_records` keys each name a view or task reads (as `stored_name` keeps it), a source and a target as written, and
    /// `dep/%/` for SQL that won't parse; a query that names no relation (`SELECT 1`) has none. A task's `INSERT … SELECT` writes
    /// its target (`writes`) and reads the rest, a procedure's statement the same; a task or materialized view an entry runs
    /// `AFTER` is `dep/%task/`. An entry that won't decode gives none. A lake from before the kinds read has no records of them,
    /// and needs none made: its leader's `keep_records` derives them from its entries at start (the records are the entries'
    /// own, `CatalogHook`).
    #[test]
    fn depends_records_say_who_reads_what() {
        let keys = |entry: &str, v: Value| -> Vec<(String, String)> {
            let mut out: Vec<(String, String)> = depends_records(entry, v.to_string().as_bytes()).into_iter().map(|(k, v)| (k, String::from_utf8(v).unwrap())).collect();
            out.sort();
            out
        };
        let rec = |k: &str, how: &str| (k.to_string(), format!("\"{how}\""));
        assert_eq!(keys("q/shop.v", j!({"sql": "SELECT * FROM orders o JOIN public.users u ON 1 = 1 JOIN lake.s.items i ON 1 = 1"})), [rec("dep/lake.s.items/q/shop.v", "reads"), rec("dep/orders/q/shop.v", "reads"), rec("dep/users/q/shop.v", "reads")]);
        assert_eq!(keys("v/daily", j!({"source": "events", "sql": "SELECT * FROM events JOIN dim ON 1 = 1"})), [rec("dep/dim/v/daily", "reads"), rec("dep/events/v/daily", "source")]);
        assert_eq!(keys("k/feed", j!({"source": "t_in", "target": "feed_out", "sql": "SELECT * FROM t_in"})), [rec("dep/feed_out/k/feed", "target"), rec("dep/t_in/k/feed", "source")]);
        assert_eq!(keys("q/bad", j!({"sql": "SELEC nope FROM"})), [rec("dep/%/q/bad", "unparsed")]);
        assert!(keys("q/one", j!({"sql": "SELECT 1"})).is_empty(), "a query that names no relation reads none");
        assert_eq!(keys("q/twice", j!({"sql": "SELECT * FROM t JOIN t ON 1 = 1"})), [rec("dep/t/q/twice", "reads")]);
        assert_eq!(keys("j/nightly", j!({"schedule": "1 hour", "sql": "SELECT * FROM t_j", "after": ["upstream"], "when": "SELECT * FROM t_w"})), [rec("dep/%task/upstream/j/nightly", "after"), rec("dep/t_j/j/nightly", "reads"), rec("dep/t_w/j/nightly", "reads")]);
        assert_eq!(keys("v/mvx", j!({"source": "t_v", "sql": "SELECT * FROM t_v", "rerun": {"id": "mvx", "keys": [], "reason": "a test", "moves": {"after": ["upstream"]}}})), [rec("dep/%task/upstream/v/mvx", "after"), rec("dep/t_v/v/mvx", "source")], "a materialized view's AFTER");
        assert_eq!(keys("j/etl", j!({"schedule": "1 hour", "sql": "INSERT INTO t_out SELECT * FROM t_in"})), [rec("dep/t_in/j/etl", "reads"), rec("dep/t_out/j/etl", "writes")], "a task's write, and what it reads");
        assert_eq!(keys("j/cp", j!({"schedule": "1 hour", "sql": "COPY t_x TO 'f.parquet'"})), [rec("dep/%/j/cp", "unparsed")], "a COPY names no relation we can read");
        assert_eq!(keys("j/bad", j!({"schedule": "1 hour", "sql": "SELEC nope FROM"})), [rec("dep/%/j/bad", "unparsed")]);
        assert_eq!(keys("r/m", j!({"kind": "macro", "params": [], "body": "(SELECT count(*) FROM t_m)"})), [rec("dep/t_m/r/m", "reads")]);
        assert_eq!(keys("r/tf", j!({"kind": "table", "params": [], "body": "SELECT * FROM t_f", "returns": "TABLE (x BIGINT)"})), [rec("dep/t_f/r/tf", "reads")]);
        assert_eq!(keys("r/p", j!({"kind": "procedure", "params": [], "body": "SELECT * FROM t_p1; SELECT * FROM t_p2"})), [rec("dep/t_p1/r/p", "reads"), rec("dep/t_p2/r/p", "reads")]);
        assert_eq!(keys("r/p2", j!({"kind": "procedure", "params": [], "body": "SELECT * FROM t_p3; SELEC nope"})), [rec("dep/%/r/p2", "unparsed"), rec("dep/t_p3/r/p2", "reads")]);
        assert_eq!(keys("r/pu", j!({"kind": "procedure", "params": [], "body": "UPDATE t_u SET a = 1 WHERE b IN (SELECT b FROM t_s)"})), [rec("dep/t_s/r/pu", "reads"), rec("dep/t_u/r/pu", "writes")], "a statement's written table is one `writes` record");
        assert!(keys("r/py", j!({"kind": "table", "params": [], "language": "python", "body": "def f(): return []"})).is_empty(), "a Python function reads nothing we can see");
        assert_eq!(keys("ix/i", j!({"table": "t_i", "keys": [{"expr": "x"}]})), [rec("dep/t_i/ix/i", "indexes")]);
        assert_eq!(keys("sh/s", j!({"id": "s1", "tables": [{"id": "x", "table": "t_s", "schema": "a", "name": "b"}]})), [rec("dep/t_s/sh/s", "shares")]);
        assert_eq!(keys("q/c", j!({"sql": "SELECT my_fn(x), lower(y) FROM t_c"})), [rec("dep/%fn/my_fn/q/c", "calls"), rec("dep/t_c/q/c", "reads")], "a user function's calls; the engine's (lower) none");
        assert!(keys("t/orders", j!({"folder": "x"})).is_empty(), "a table with no constraint reads nothing");
        let fact = j!({"constraints": [{"name": "o_fk", "kind": "foreign_key", "columns": ["c"], "references": ["customers", ["id"]], "id": "x"}]});
        assert!(keys("t/orders", fact).is_empty(), "a fact (no `on`) reads nothing");
        let own = j!({"constraints": [{"name": "e_fk", "kind": "foreign_key", "columns": ["boss"], "references": ["emp", ["id"]], "on": "keep", "id": "x"}]});
        assert!(keys("t/emp", own).is_empty(), "a self-reference reads nothing");
        let hidden = j!({"constraints": [{"name": "o_fk", "kind": "foreign_key", "columns": ["c"], "references": ["customers", ["id"]], "on": "keep", "id": "x"}]});
        assert!(keys("t/orders$new-1", hidden).is_empty(), "a hidden table reads nothing");
        let links = j!({"constraints": [
            {"name": "o_fk", "kind": "foreign_key", "columns": ["c"], "references": ["customers", ["id"]], "on": "keep", "id": "x"},
            {"name": "o_fk2", "kind": "foreign_key", "columns": ["d"], "references": ["customers", ["id"]], "on": "keep", "id": "y"},
            {"name": "o_s", "kind": "foreign_key", "columns": ["e"], "references": ["s.p", ["id"]], "on": "keep", "id": "z"},
            {"name": "o_wide", "kind": "foreign_key", "columns": ["f"], "references": ["w", ["a", "b"]], "on": "keep", "id": "w"}
        ]});
        assert_eq!(keys("t/orders", links), [rec("dep/customers/t/orders", "references"), rec("dep/s.p/t/orders", "references")], "a table's links name their parents, once each; keys outnumbering columns make none");
        assert!(keys("q/none", j!({"nope": 1})).is_empty(), "an entry that won't decode");
    }

    /// A kind an extension adds that says what its objects read (`Kind::lineage`) is one of lineage's nodes with no code here:
    /// the depends hook reads its entries after the core's, what it says gives its records (what it writes first, so a table
    /// it reads and writes is one `writes` record), and its objects are labelled by its own name. This build adds none.
    #[test]
    fn a_kind_that_says_what_it_reads_is_read_with_no_code_here() {
        use crate::kinds::{Kinds, OnClone};
        fn lineage(v: &Value) -> Vec<Uses> {
            let text = |k: &str| v[k].as_str().unwrap_or_default().to_string();
            vec![Uses::Query(text("query")), Uses::Reads(text("reads")), Uses::Runs(text("runs")), Uses::Writes(text("writes"))]
        }
        const BOARD: Kind = Kind { name: "dashboard", family: "dashboard", verbs: &["CREATE", "DROP"], prefix: "zb/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 0, secret: false, about: "a test's", also: &[], shown: None, lineage: Some(lineage) };
        static BOARDS: crate::registry::BuiltIn = crate::registry::BuiltIn { name: "boards", requires: &["catalog"], register: |r| r.section_mut::<Kinds>().add(&BOARD) };
        let r = Registry::build(&[&crate::kinds::CATALOG, &BOARDS]);
        assert_eq!(read_kinds(&r), [&READ_KINDS[..], &["zb/"]].concat(), "the core's, then the kind's");
        assert_eq!(reader_labels(&r).last(), Some(&("zb/", "dashboard")), "labelled by its own name");
        let v = j!({"query": "SELECT * FROM orders JOIN users ON 1 = 1", "reads": "sales.revenue", "runs": "INSERT INTO totals SELECT * FROM orders", "writes": "orders"});
        let reads = extension_reads(&r, "zb/sales", v.to_string().as_bytes()).expect("a dashboard says what it reads");
        let mut kept = std::collections::BTreeMap::new();
        for (name, how) in reads.names {
            kept.entry(name).or_insert(how); // (as `depends_records` keeps them: the first how a name has)
        }
        let kept: Vec<(&str, &str)> = kept.iter().map(|(n, h)| (n.as_str(), *h)).collect();
        assert_eq!(kept, [("orders", "writes"), ("sales.revenue", "reads"), ("totals", "writes"), ("users", "reads")]);
        assert!(extension_reads(&r, "q/v", br#"{"sql": "SELECT 1"}"#).is_none(), "a core kind's entry is read_by's");
        assert!(extension_reads(&r, "zb/bad", b"not json").is_none(), "a definition that won't decode reads nothing");
        assert_eq!(read_kinds(crate::registry::get()), READ_KINDS, "this build's kinds that read are the core's");
        assert_eq!(reader_labels(crate::registry::get()), READER_LABELS);
    }

    /// A link's label reads back to its constraint and child (`link_of`), and `reader_name` gives the child; `still_used` says links
    /// as `referenced by`, and offers the CASCADE only for views and links.
    #[test]
    fn links_are_named_and_say_what_refuses() {
        let link = link_label("c", "s.o");
        assert_eq!(link_of(&link), Some(("c", "s.o")));
        assert_eq!(reader_name(&link), "s.o");
        assert_eq!(link_of("view v"), None);
        let words = |readers: &[&str], cascade: &str| still_used("t", "read", &readers.iter().map(|r| r.to_string()).collect::<Vec<_>>(), Some(cascade.to_string())).to_string();
        assert_eq!(words(&["view v"], "DROP TABLE t CASCADE"), "t is read by view v: DROP TABLE t CASCADE drops them too, or drop them first");
        assert_eq!(words(&[link.as_str()], "DROP TABLE t CASCADE"), "t is referenced by constraint c on table s.o: DROP TABLE t CASCADE drops them too, or drop them first");
        assert_eq!(words(&["view v", link.as_str()], "DROP TABLE t CASCADE"), "t is read by view v and referenced by constraint c on table s.o: DROP TABLE t CASCADE drops them too, or drop them first");
        let no_cascade = still_used("t", "read", &["task j".to_string(), link.clone()], None).to_string();
        assert_eq!(no_cascade, "t is read by task j and referenced by constraint c on table s.o: drop them first");
    }

    /// `spellings(L, local)` holds exactly the stored names that `local_in` maps back to `local`.
    #[test]
    fn spellings_are_the_stored_names_of_a_local_table() {
        assert_eq!(spellings("L", "t"), ["t", "L.public.t"]);
        assert_eq!(spellings("L", "s.t"), ["s.t", "L.s.t"]);
        for local in ["t", "s.t"] {
            let spelled = spellings("L", local);
            for n in ["t", "public.t", "L.public.t", "s.t", "L.s.t", "other.public.t", "a.b.c.d"] {
                let maps = local_in("L", n).as_deref() == Some(local);
                assert_eq!(maps, stored_name(n).is_some_and(|s| spelled.contains(&s)), "{n} for {local}");
            }
        }
    }

    /// A dropped table's record every release since 0.22 wrote (`store::tests::keep_old_entries`, its `dt/` entries) reads as
    /// one, as it did; the entries it holds read as before in `store::tests::old_entries_read_as_before`.
    #[test]
    fn old_dropped_records_read_as_before() {
        let text = std::fs::read_to_string(crate::store::OLD_ENTRIES).expect("the old entries");
        for line in text.lines() {
            let l: serde_json::Value = serde_json::from_str(line).unwrap();
            let (v, k) = (l["release"].as_str().unwrap(), l["key"].as_str().unwrap());
            if k.starts_with("dt/") {
                let _: Dropped = serde_json::from_value(l["entry"].clone()).unwrap_or_else(|e| panic!("{v} {k}: {e}"));
            }
        }
    }

    /// A failed `CREATE TABLE … AS SELECT` drops only the table its own job made: the leader checks `made_by` under the lake's
    /// lock, so another statement's table under the name stays, and the job's own table goes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_ctas_drops_only_the_table_its_job_made() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-made-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]], "made_by": "job-a"}"#).await?;
        let drop = |made_by: &str| Ddl::DropTable { name: "t".into(), if_exists: true, purge: true, made_by: Some(made_by.into()) };
        let out = apply(&lake, drop("job-b"), &crate::auth::Principal::node()).await?;
        assert_eq!(out["dropped"], false, "{out}");
        assert!(lake.cat.get::<TableMeta>(&table_key("t")).await?.is_some(), "another job's table was dropped");
        apply(&lake, drop("job-a"), &crate::auth::Principal::node()).await?;
        assert!(lake.cat.get::<TableMeta>(&table_key("t")).await?.is_none(), "the job's own table was kept");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A transaction's COMMIT takes comments and indexes along as at once does (`followers`): an index or comment on a dropped
    /// table or column goes, one on a renamed table is on the new name, an index moves once in a swap, and what the commit does
    /// not touch stays out of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commits_drops_and_renames_take_comments_and_indexes_along() -> Result<()> {
        let lake = Lake::open(&format!("memory://follow-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        for (name, spec) in [("t", r#"{"columns": [["a", "Int64"]]}"#), ("r", r#"{"columns": [["a", "Int64"]]}"#), ("d", r#"{"columns": [["a", "Int64"], ["b", "Int64"]]}"#), ("a", r#"{"columns": [["a", "Int64"]]}"#), ("b", r#"{"columns": [["a", "Int64"]]}"#)] {
            crate::write::create_table(&lake, name, spec).await?;
        }
        let index = |name: &str, table: &str, column: &str| crate::index::Change::Create { name: Some(name.into()), table: table.into(), keys: vec![crate::index::Key { expr: column.into(), rest: String::new() }], using: None, include: vec![], predicate: None, with: vec![], if_not_exists: false };
        for (name, table, column) in [("ti", "t", "a"), ("ri", "r", "a"), ("di", "d", "b"), ("ai", "a", "a"), ("bi", "b", "a")] {
            crate::index::apply(&lake, index(name, table, column)).await?;
        }
        lake.cat.commit(vec![(crate::objects::comment_key("relation", "t"), json(&"old t")), (crate::objects::comment_key("relation", "r"), json(&"r"))], &[]).await?;
        // (d's entry as the commit leaves it: its column b dropped on a copy, which writes nothing)
        let mut d = lake.cat.get::<TableMeta>(&table_key("d")).await?.expect("d is made");
        column_changed(&lake, "d", &mut d, "b", Change::Drop { if_exists: false }, false).await?;
        let entries = vec![("d".to_string(), Arc::new(d))];
        let moves: Vec<(&str, Option<&str>)> = vec![("t", None), ("r", Some("r2")), ("a", Some("b")), ("b", Some("a"))];
        let (puts, gone) = followers(&lake, &moves, &entries).await?;
        {
            let mut keys: Vec<&str> = puts.iter().map(|(k, _)| k.as_str()).collect();
            keys.sort();
            assert_eq!(keys, vec!["cm/relation/r2", "ix/ai", "ix/bi", "ix/ri"]);
            let mut dead = gone.clone();
            dead.sort();
            assert_eq!(dead, vec!["cm/relation/r", "cm/relation/t", "ix/di", "ix/ti"]);
        }
        let puts: std::collections::BTreeMap<String, Vec<u8>> = puts.into_iter().collect();
        let table = |k: &str| serde_json::from_slice::<crate::index::Index>(&puts[k]).map(|i| i.table);
        assert_eq!(table("ix/ri")?, "r2");
        assert_eq!(table("ix/ai")?, "b");
        assert_eq!(table("ix/bi")?, "a");
        assert_eq!(serde_json::from_slice::<String>(&puts["cm/relation/r2"])?, "r");
        lake.cat.close().await?;
        Ok(())
    }

    /// A column's move keeps what reads its table reading as it did, planned as the node's own whoever moves it
    /// (`keep_readers`, `outputs_over`): the lake's definitions, the same for every asker. A mover who may read `t` and not
    /// `s` moves `t`'s column under a materialized view of both; the move goes, the view runs its query with `t` read as it
    /// was, and the move's answer names the view and holds no row of either table. The same mover's own new view of `s` plans for them, and is
    /// refused. At a door, a mover granted SELECT only is refused before the move starts (`rights::may_write`, which
    /// `routines::one_of` asks, for every door): an ALTER needs an admin token or a superuser, who sees every table, so
    /// the move below, asked of `apply` itself, is the lake's part for an asker a later grant (an owner's ALTER) may make.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_columns_move_keeps_a_view_its_mover_may_not_read() -> Result<()> {
        use crate::users::{Access, Grant, On};
        let dir = std::env::temp_dir().join(format!("pondra-mover-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let node = &crate::auth::Principal::node();
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"], ["b", "Int64"]]}"#).await?;
        crate::write::create_table(&lake, "s", r#"{"columns": [["c", "Utf8"]]}"#).await?;
        let view = |name: &str, sql: &str| Ddl::CreateView { name: name.into(), sql: sql.into(), replace: false, facts: None, text: None, about: vec![] };
        let materialized = Ddl::CreateMaterialized { name: "v".into(), sql: "SELECT * FROM t WHERE b > (SELECT count(*) FROM s)".into(), options: Default::default(), text: None };
        apply(&lake, materialized, node).await?;
        let made = lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await?.expect("v");
        let fill = made.fill.clone().map(|f| crate::views::Fill { upto: Some(0), ..f }); // (as the sequencer sets it: `views::bound`)
        lake.cat.commit(vec![(crate::views::view_key("v"), json(&crate::views::View { fill, ..made }))], &[]).await?;
        let mover = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: None }])));
        let at_a_door = crate::auth::Principal { name: "mover".into(), role: crate::auth::Role::Read, scope: mover.clone(), door: "test", from: None, client_name: None, operator: false, epoch: 0, until: None, reads: false, provider: None };
        let stmt = crate::write::parse("ALTER TABLE t ALTER COLUMN b FIRST").expect("an ALTER");
        let refused = crate::rights::may_write(&at_a_door, &stmt).expect_err("a SELECT-only mover is refused at a door");
        assert!(refused.to_string().contains("it needs an admin token, or a superuser"), "{refused}");
        let out = apply(&lake, Ddl::AlterColumn { table: "t".into(), column: "b".into(), change: Change::Place(Place::First) }, &at_a_door).await?;
        assert_eq!(out, j!({"table": "t", "altered": {"column": "b", "place": "FIRST"}, "readers": ["materialized view v lists its columns in the new order, its rows kept"]}), "the move goes, names its reader, and answers no row");
        let v = lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await?.expect("v is kept");
        let names: Vec<String> = view_outputs(&lake, &v.sql).await?.into_iter().map(|(c, ..)| c).collect();
        assert_eq!(names, ["a", "b"], "v runs as it did, t read as it was: {}", v.sql);
        let t = lake.cat.get::<TableMeta>(&table_key("t")).await?.expect("t");
        assert_eq!(t.sql_names(), ["b", "a"], "t lists its columns in the new order");
        let refused = format!("{:#}", apply(&lake, view("w", "SELECT * FROM s"), &at_a_door).await.expect_err("the mover's own view of s plans for them"));
        assert!(refused.contains("not found") || refused.contains("no table"), "s isn't there, for the mover: {refused}");
        assert!(lake.cat.get_raw(&query_key("w")).await?.is_none(), "and no view w is made");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A database made before names starting `_` were refused is still listed in its folder, under its name, so it is
    /// attached at start and opened by name as before; a new one with that name is refused (`database_name`). The
    /// server's own folder (`_pondra`) has no catalog, so it is not listed.
    #[tokio::test]
    async fn an_old_underscore_database_is_listed_and_a_new_one_refused() -> Result<()> {
        let folder = std::env::temp_dir().join(format!("pondra-lakes-{}", uuid::Uuid::new_v4()));
        for name in ["_x", "ok", "_pondra"] {
            std::fs::create_dir_all(folder.join(name))?;
        }
        std::fs::create_dir_all(folder.join("_x").join("catalog"))?;
        std::fs::create_dir_all(folder.join("ok").join("catalog"))?;
        let found = lakes_in(folder.to_str().unwrap(), None).await?;
        let names: Vec<&str> = found.iter().map(|(n, _)| n.as_str()).collect();
        std::fs::remove_dir_all(&folder)?;
        assert_eq!(names, vec!["_x", "ok"], "listed as before #183; the server's own folder is not a database");
        assert_eq!(crate::codes::of(&database_name("_x").unwrap_err()), "42602", "a new one is refused");
        Ok(())
    }

    #[test]
    fn a_database_name_is_not_the_servers_own() {
        for name in ["_x", "_pondra", "_"] {
            assert_eq!(crate::codes::of(&database_name(name).unwrap_err()), "42602", "{name}");
        }
        for name in ["x_", "a-b", "lake"] {
            database_name(name).unwrap();
        }
    }

    /// A missing schema says how to make it, except the kept ones, pondra (the system's) and extensions (kept for what
    /// extensions keep): no hint names a statement it refuses.
    #[test]
    fn a_missing_schema_says_how_to_make_it_but_the_kept_ones() {
        assert_eq!(no_schema("sales"), "no schema sales (CREATE SCHEMA sales)");
        assert_eq!(no_schema("Pondra"), "pondra is the system's schema: its tables (pondra.runs, pondra.tasks, …) are read-only");
        assert_eq!(no_schema("PONDRA"), no_schema("pondra"));
        assert!(no_schema("Extensions").starts_with("extensions is kept for what extensions keep"), "{}", no_schema("Extensions"));
        assert!(!no_schema("extensions").contains("CREATE SCHEMA"));
        // (a schema, a database or another engine's catalog called pondra would hide the system's tables; called extensions,
        // the place extensions keep their things)
        for name in ["pondra", "Pondra", "PONDRA", "extensions", "EXTENSIONS"] {
            assert_eq!(crate::codes::of(&not_system(name, "x").unwrap_err()), "42939", "{name}");
            assert!(kept_schema(name), "{name}");
        }
        for name in ["pondras", "extension", "my_extensions"] {
            not_system(name, "x").unwrap();
            assert!(!kept_schema(name), "{name}");
        }
    }

    /// Audit 12-15 M2: a schema or an attached database called extensions made before the name was kept answers `IF NOT EXISTS`
    /// and an identical re-ATTACH as it did; a new one is still refused (42939), and a node says at its start that one is there.
    #[tokio::test]
    async fn a_schema_or_database_called_extensions_made_before_it_was_kept_answers_as_it_did() -> Result<()> {
        let lake = Lake::open(&format!("memory://kept-name-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let node = crate::auth::Principal::node();
        let ddl = |sql: &str| -> Ddl {
            let Some(crate::write::Stmt::Ddl(d)) = crate::write::parse(sql) else { panic!("a statement: {sql}") };
            d.into_iter().next().unwrap()
        };
        // On a fresh lake, the name is refused, for the schema and for the attachment alike.
        assert_eq!(crate::codes::of(&apply(&lake, ddl("CREATE SCHEMA extensions"), &node).await.unwrap_err()), "42939");
        assert_eq!(crate::codes::of(&apply(&lake, ddl("CREATE SCHEMA IF NOT EXISTS extensions"), &node).await.unwrap_err()), "42939");
        let dir = std::env::temp_dir().join(format!("pondra-kept-{}", uuid::Uuid::new_v4().simple())).to_str().unwrap().to_string();
        assert_eq!(crate::codes::of(&apply(&lake, ddl(&format!("ATTACH '{dir}' AS extensions")), &node).await.unwrap_err()), "42939");
        assert!(kept_name_taken(&lake).await.is_none());
        // A schema made before the name was kept: IF NOT EXISTS answers unchanged, and a plain CREATE says it is there.
        lake.cat.commit(vec![(schema_key(EXTENSIONS_SCHEMA), json(&Schema { created_ms: 0, ..Default::default() }))], &[]).await?;
        let out = apply(&lake, ddl("CREATE SCHEMA IF NOT EXISTS extensions"), &node).await?;
        assert_eq!(out["unchanged"], true, "{out}");
        let e = apply(&lake, ddl("CREATE SCHEMA extensions"), &node).await.unwrap_err();
        assert!(e.to_string().contains("already exists"), "{e}");
        let said = kept_name_taken(&lake).await.expect("the schema is there");
        assert!(said.contains("a schema here is called extensions"), "{said}");
        // An attachment made before the name was kept: the identical re-ATTACH answers unchanged.
        let made = full(&dir)?;
        lake.cat.commit(vec![(attachment_key(EXTENSIONS_SCHEMA), json(&Attachment { object_id: Default::default(), dir: made, read_only: false, endpoint: None, at: None, agent: None, waiting: false }))], &[]).await?;
        let out = apply(&lake, ddl(&format!("ATTACH '{dir}' AS extensions")), &node).await?;
        assert_eq!(out["unchanged"], true, "{out}");
        Ok(())
    }
}
