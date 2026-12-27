//! A session's search path (round 34): `USE` and Postgres's `SET search_path`. A session is in one database, the one its
//! client connected to or its last `USE`'s, and its path names schemas of it: no `SET` leaves it, as in Postgres. It says which
//! database and schemas its one-part names mean, and that is worked out where SQL comes in: the
//! session's path is written into the statement's text (`door`), so everything after it (the result
//! cache, spread queries, the leader's writes, a task's stored body, history) sees full names and
//! needs no session. A stored view is written and read apart: one made under `USE crm` keeps
//! `crm.t`, and one made without a path reads `t` as public, whoever reads it (`routines::expand_stored`).
//! Names already full, and this lake's own `public`, come out as they went in.
use crate::ddl::{self, lake_name};
use crate::rights::Scope;
use crate::text::{join, PUBLIC};
use crate::codes::{coded, Places};
use crate::store::{table_key, Lake};
use anyhow::{Context, Result};
use datafusion::sql::sqlparser::ast::{self, CommentObject, CopySource, CreateTableLikeKind, DataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GrantObjects, ObjectName, ObjectNamePart, ObjectType, Query, Statement, TableFactor, TableObject, Value, VisitorMut};
use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser};
use regex::Regex;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// The schemas a session's one-part names are looked for in, in order: (database, schema). A
/// database is this lake (`here`) or an attached one.
#[derive(Clone, Debug, PartialEq)]
pub struct Path {
    pub here: String,
    pub entries: Vec<(String, String)>,
}

impl Path {
    /// This lake's public, as a session with no path has it.
    fn plain(here: &str) -> Path { Path { here: here.into(), entries: vec![(here.into(), PUBLIC.into())] } }
    pub fn database(&self) -> &str { &self.entries[0].0 }
    pub fn schema(&self) -> &str { &self.entries[0].1 }
    /// The parts a name of `e` gets in front: none for this lake's public (the name is as it was),
    /// its schema for another schema here, the database and schema for another lake's. On a path that starts in another
    /// database this lake's are said in full too: `crm.t` is that database's there (`resolve`), and a placed text may be
    /// placed again (the Postgres door's, by the front).
    fn prefix(&self, e: &(String, String)) -> Vec<String> {
        match (e.0 == self.here && self.database() == self.here, e.1 == PUBLIC) {
            (true, true) => vec![],
            (true, false) => vec![e.1.clone()],
            (false, _) => vec![e.0.clone(), e.1.clone()],
        }
    }
}

/// What a name names. Tables, views, sequences and indexes share one namespace, as in Postgres.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Fam {
    Relation,
    Routine,
    Type,
    Task,
}

/// What exists, in each place the path has it: (family, database, name in the lake), and, in another database, which of the
/// schemas its `s.t`s say that database has, or else this lake. Built for the names one statement uses.
#[derive(Default)]
struct World {
    names: HashSet<(Fam, String, String)>,
    schemas: HashSet<(String, String)>,
}

impl World {
    fn holds(&self, fam: Fam, db: &str, name: &str) -> bool { self.names.contains(&(fam, db.to_string(), name.to_string())) }
}

/// The path a `search_path` text says in a session of database `db`: entries split at commas outside quotes, each a schema of
/// `db` or a `database.schema`, quotes taken off and unquoted parts lower-cased. `$user` is left out, and no entry means `db`'s
/// public.
fn parse(here: &str, db: &str, text: &str) -> Path {
    static ENTRY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?:"[^"]*"|[^,"])+"#).expect("a regex"));
    let mut entries: Vec<(String, String)> = ENTRY.find_iter(text).filter_map(|e| match crate::text::parts(e.as_str()).as_slice() {
        [s] if s.as_str() != "$user" => Some((db.to_string(), s.clone())),
        [d, s] => Some((d.clone(), s.clone())),
        _ => None,
    }).collect();
    if entries.is_empty() {
        entries.push((db.to_string(), PUBLIC.to_string()));
    }
    Path { here: here.to_string(), entries }
}

/// The path the current session set, if it is other than this lake's public (else None): its `search_path`'s schemas, in the
/// database it is in (`set::place`), which is where it began (`home`) until a `USE` names another.
pub fn current(lake: &Lake, scope: &Scope) -> Option<Path> {
    // (the lake's name is worked out only where there is a path or a database: a statement asks this about four times, and
    // most sessions have neither)
    let (database, text) = crate::set::place();
    let database = database.or_else(|| home(scope));
    if database.is_none() && text.is_none() {
        return None;
    }
    let here = lake_name(lake);
    let path = parse(&here, database.as_deref().unwrap_or(&here), text.as_deref().unwrap_or_default());
    (path != Path::plain(&here)).then_some(path)
}

/// The database a principal under WRITES TO BRANCH starts in (step 6 piece 6d): its branch, as `USE DATABASE` puts a session
/// there (`agent::ready` makes it as it signs in). Attached or not: one that isn't (it couldn't be made, or it expired unused)
/// is refused by name (`world`), never read as this lake (12-05 audit M2). None: this lake.
fn home(scope: &Scope) -> Option<String> {
    scope.asker().and(scope.branch()).map(str::to_string) // (a scope with no asker has no home: as before, when no principal asked)
}

/// The refusal of a path's database that isn't attached (detached or dropped since the path was set, or a WRITES TO
/// BRANCH principal's branch that isn't here: `home`), 3D000.
fn unattached(db: &str, scope: &Scope) -> anyhow::Error {
    match scope.asker().filter(|_| scope.branch() == Some(db)) {
        Some(name) => coded("3D000", format!("{db}, {name}'s branch (WRITES TO BRANCH), isn't attached here: it couldn't be made as it signed in, or it expired unused; sign in again to make a fresh one")),
        None => coded("3D000", format!("no database {db} (the session's path names it: USE another)")),
    }
}

/// `lake`'s schemas on the current session's path (`public` when none is set): what Postgres's
/// catalog calls visible (`pg_catalog.rs`). `attached`: the name it is attached by here, which the path knows it by. None on one
/// set to nothing, as pg_dump sets it, so that the catalog says every name
/// with its schema (a statement still reads public's tables by a bare name: `parse`).
pub fn schemas_here(lake: &Lake, attached: Option<&str>, scope: &Scope) -> Vec<String> {
    if crate::set::shown("search_path").is_some_and(|text| text.trim().is_empty()) {
        return vec![];
    }
    match current(lake, scope) {
        Some(p) => p.entries.iter().filter(|(d, _)| d == attached.unwrap_or(&p.here)).map(|(_, s)| s.clone()).collect(),
        None => vec![PUBLIC.into()],
    }
}

/// Is `sql` a `USE`? The session's to set (`set.rs` checks for one first).
pub fn is_use(sql: &str) -> bool {
    static USE: crate::text::Look = crate::text::Look::new(&["use"], || Regex::new(r"(?i)^use\s").expect("a regex"));
    USE.is_match(crate::text::first_word(sql))
}

/// `USE crm`, `USE dev`, `USE dev.sales`, `USE DATABASE dev`, `USE CATALOG dev`, `USE SCHEMA sales`
/// and `USE SCHEMA dev.sales`: the database it puts the session in, and the `search_path` text, a schema of it. A name that is
/// neither a database nor a schema here is refused by name, and so is one that is both.
pub async fn use_of(lake: &Lake, sql: &str, scope: &Scope) -> Result<(String, String)> {
    static USE: crate::text::Look = crate::text::Look::new(&["use"], || Regex::new(&format!(r"(?is)^\s*use\s+(?:(database|catalog|schema)\s+)?({NAME})(?:\s*\.\s*({NAME}))?\s*;?\s*$")).expect("a regex"));
    static WAREHOUSE: crate::text::Look = crate::text::Look::new(&["use"], || Regex::new(r"(?i)^\s*use\s+warehouse\s+\S").expect("a regex"));
    if WAREHOUSE.is_match(sql) {
        return Err(crate::codes::coded("0A000", "USE WAREHOUSE is Snowflake's: a Pondra node is its own compute; USE takes a database, a schema or database.schema"));
    }
    let m = USE.captures(sql).ok_or_else(|| crate::codes::coded("42601", "USE takes a database, a schema or database.schema (USE crm; USE DATABASE dev)"))?;
    let kw = m.get(1).map(|k| k.as_str().to_lowercase());
    let first = crate::text::parts(&m[2]).into_iter().next().unwrap_or_default();
    let second = m.get(3).map(|s| crate::text::parts(s.as_str()).into_iter().next().unwrap_or_default());
    let now = current(lake, scope).unwrap_or_else(|| Path::plain(&lake_name(lake)));
    let (database, schema) = match (kw.as_deref(), second) {
        (_, Some(schema)) => {
            schema_in(lake, &first, &schema).await?;
            (first, schema)
        }
        (Some("database" | "catalog"), None) => {
            db_lake(lake, &first).await?;
            (first, PUBLIC.into())
        }
        (Some(_), None) => {
            schema_in(lake, now.database(), &first).await?;
            (now.database().into(), first)
        }
        (None, None) => {
            let is_db = ddl::database(lake, &first).await?.is_some();
            let db = db_lake(lake, now.database()).await?;
            let is_schema = ddl::has_schema(&db, &first).await?;
            match (is_db, is_schema) {
                (true, true) => return Err(coded("42P09", format!("{first} is both a database and a schema: USE DATABASE {first} or USE SCHEMA {first}"))),
                (true, false) => (first, PUBLIC.into()),
                (false, true) => (now.database().into(), first),
                (false, false) => return Err(coded("3F000", format!("no database or schema {first}"))),
            }
        }
    };
    Ok((database, quoted(&schema)))
}

/// `SET SCHEMA 'x'` (Postgres's alias of `SET search_path TO x`, which sqlparser doesn't read): x.
pub fn set_schema(sql: &str) -> Option<String> {
    static SET: crate::text::Look = crate::text::Look::new(&["schema"], || Regex::new(r"(?is)^\s*set\s+schema\s+(?:'((?:[^']|'')*)'|(\S+?))\s*;?\s*$").expect("a regex"));
    let m = SET.captures(sql)?;
    Some(match m.get(1) {
        Some(q) => q.as_str().replace("''", "'"),
        None => m[2].to_string(),
    })
}

/// `sql` as the current session's path reads it: one-part names (and two-part ones in another
/// database) written in full, and `current_database()`, `current_catalog()` and `current_schema()`
/// as their values. `skip` names what is not a table (a client's frames). Text with nothing to
/// change comes back as it came.
pub async fn door(lake: &Lake, sql: &str, skip: &HashSet<String>, scope: &Scope) -> Result<String> {
    Ok(door_placed(lake, sql, skip, scope).await?.0)
}

/// A table's name as a row door is sent it (COPY FROM STDIN's, `/append`'s, a DoPut's, a topic's), placed by the session's
/// path as SQL's names are (`door`): `t`, in an agent's session, is its branch's `bot_agent.public.t` (step 6 piece 6d-2).
/// With no path, or a name in full, it comes back as it came.
pub async fn table(lake: &Lake, name: &str, scope: &Scope) -> Result<String> {
    let Some(path) = current(lake, scope) else { return Ok(name.to_string()) };
    let Some((mut stmts, _)) = parse_text(&format!("INSERT INTO {name} SELECT 1")) else { return Ok(name.to_string()) };
    let skip = HashSet::new();
    let wanted = collect(&path, &skip, &mut stmts, scope);
    let w = world(lake, &path, &wanted, scope).await?;
    apply(&path, &skip, &w, &mut stmts, scope);
    Ok(match stmts.first() {
        Some(Statement::Insert(i)) => i.table.to_string(),
        _ => name.to_string(),
    })
}

/// `door`'s text, and where a place in its parse stands in `sql` (E1, `codes::Places`): `Sent` for `sql` as it came;
/// `Tree` where each change was made on the tree of `sql`'s own parse and the text printed is kept as that tree's
/// (`text::text_kept`), so the front and the engine read the tree, with its places, not a parse of the print; `Lost`
/// where a change was made to the text itself.
pub async fn door_placed(lake: &Lake, input: &str, skip: &HashSet<String>, scope: &Scope) -> Result<(String, Places)> {
    crate::dialect_stmts::hint_refused(input)?; // (MySQL's `/*! … */`: the path prints the text back without it, 11-07 audit M2)
    let sql = &crate::grouping::text(input); // (`doc ->> 'a' = 'x'`, `doc ? 'a'`, `a IS DISTINCT FROM b OR c`: grouped and read as Postgres does)
    let sql = &crate::lists::plainly(sql); // (`"pondra"."tables"`: `pondra.tables`, as each look for one reads it)
    let places = printed(sql, input, Places::Sent);
    if crate::temp::current().is_none() && (is_use(sql) || set_schema(sql).is_some()) {
        return Err(coded("0A000", crate::set::NO_SESSION)); // (Flight SQL and MCP hold no session: refused by name, at once)
    }
    let path = match current(lake, scope) {
        Some(p) => p,
        None if !mentions_current(sql) => return Ok((sql.to_string(), places)),
        None => Path::plain(&lake_name(lake)),
    };
    if path.database() != path.here {
        if let Some((what, kind)) = unplaced_change(sql) {
            return Err(coded("0A000", in_other(what, kind, path.database())));
        }
    }
    if let Some((grant, rows)) = crate::users::rows_of(sql) {
        // (`GRANT … WHERE condition`: the grant's names placed, its filter on rows kept as written, its `current_user`
        // whoever reads, not whoever grants)
        return Ok((format!("{} WHERE {rows}", Box::pin(door(lake, grant, skip, scope)).await?), Places::Lost));
    }
    let inlined = crate::languages::inline(sql)?; // (`spark_sql('…')` first: its text is placed like any SQL's)
    let whole = crate::whole_table::select(&inlined)?; // (and `TABLE t`, whose name the parse gives no walk: it was public's t)
    let places = printed(&whole, sql, places);
    let sql = whole.as_ref();
    if let Some(out) = head(lake, &path, sql, &HEADS, scope).await? {
        return Ok((out, Places::Lost));
    }
    if let Some(out) = create_task(lake, &path, skip, sql, scope).await? {
        return Ok((out, Places::Lost));
    }
    static OR_ALTER: crate::text::Look = crate::text::Look::new(&["create", "alter"], || Regex::new(r"(?is)^\s*create\s+or\s+alter\b(.*)").expect("a regex"));
    if let Some(rest) = OR_ALTER.captures(&crate::text::uncommented(sql)).map(|c| c[1].to_string()) {
        // (placed as the CREATE it says)
        let placed = Box::pin(door(lake, &format!("CREATE{rest}"), skip, scope)).await?;
        return Ok((placed.replacen("CREATE", "CREATE OR ALTER", 1), Places::Lost));
    }
    let Some((mut stmts, read)) = parse_text(sql) else {
        // (DuckDB's `CREATE FUNCTION f(x) AS x + 1`, a macro's other name, with no type for the parse: placed as the macro)
        static FUNCTION: crate::text::Look = crate::text::Look::new(&["create", "function"], || Regex::new(r"(?is)^\s*(create\s+(?:or\s+replace\s+)?)function\b(.*)").expect("a regex"));
        if let Some(c) = FUNCTION.captures(&crate::text::uncommented(sql)) {
            let placed = Box::pin(door(lake, &format!("{}MACRO{}", &c[1], &c[2]), skip, scope)).await?;
            return Ok((placed.replacen("MACRO", "FUNCTION", 1), Places::Lost));
        }
        // (text sqlparser can't read)
        return Ok(match head(lake, &path, sql, &LATE, scope).await? {
            Some(out) => (out, Places::Lost),
            None => (sql.to_string(), places),
        });
    };
    let wanted = collect(&path, skip, &mut stmts, scope);
    let w = world(lake, &path, &wanted, scope).await?;
    if !apply(&path, skip, &w, &mut stmts, scope) {
        return Ok((sql.to_string(), places));
    }
    let text = crate::text::text_kept(stmts); // (kept as its print's parse: the front and the engine read this tree, not a second parse)
    let places = match crate::context::already(&text) {
        Some(_) => places.and(read).and(Places::Tree),
        None => Places::Lost,
    };
    Ok((text, places))
}

/// The places of `text`, printed from the tree of `was` (whose places were `places`), in `was`'s caller's text: the
/// same where it is `was`, still the tree's where it is kept as that tree (`context::already`), else lost.
fn printed(text: &str, was: &str, places: Places) -> Places {
    match text == was {
        true => places,
        false if crate::context::already(text).is_some() => places.and(Places::Tree),
        false => Places::Lost,
    }
}

/// The schemas a session's bare names are looked for in, in order, as Postgres's catalog reads a path: its temporary tables' and
/// `pg_catalog`, which it searches unasked, then the path's own (`schemas_here`). By it alone the catalog shows a name with its
/// schema or without (`hidden`), whatever the name is of: a relation, a sequence in `nextval`, a function, a type.
pub(crate) struct Visible {
    pub(crate) schemas: Vec<String>,
    behind: HashSet<(Fam, String, String)>, // (by schema and name, what an earlier schema has another of the name of)
}

impl Visible {
    /// `all`: what the lake has, each of its family, by schema and name.
    pub(crate) fn new<'a>(schemas: Vec<String>, all: impl Iterator<Item = (Fam, &'a str, &'a str)>) -> Visible {
        let on: Vec<(Fam, &str, &str)> = all.filter(|(_, schema, _)| schemas.iter().any(|s| s == schema)).collect();
        if on.windows(2).all(|two| two[0].1 == two[1].1) {
            return Visible { schemas, behind: HashSet::new() }; // (all in one schema, as most lakes have it: nothing comes before)
        }
        let there: HashSet<(Fam, &str, &str)> = on.iter().copied().collect();
        let hides = |fam: Fam, schema: &str, name: &str| schemas.iter().take_while(|s| *s != schema).any(|s| there.contains(&(fam, s.as_str(), name)));
        let behind = on.iter().filter(|(fam, schema, name)| hides(*fam, schema, name)).map(|(fam, schema, name)| (*fam, schema.to_string(), name.to_string())).collect();
        Visible { schemas, behind }
    }

    /// Does the name alone not read as `schema`'s: that is off the path, or an earlier one has one of the name?
    pub(crate) fn hidden(&self, fam: Fam, schema: &str, name: &str) -> bool {
        self.off(schema) || !self.behind.is_empty() && self.behind.contains(&(fam, schema.to_string(), name.to_string()))
    }

    /// The name as SQL says it: with its schema where it alone doesn't read as it.
    pub(crate) fn said(&self, fam: Fam, schema: &str, name: &str) -> String {
        match self.hidden(fam, schema, name) {
            true => crate::objects::name_sql(&format!("{schema}.{name}")),
            false => crate::objects::ident(name),
        }
    }

    fn off(&self, schema: &str) -> bool { !self.schemas.iter().any(|s| s == schema) }
}

/// Stored texts (a view's query, a DEFAULT, a CHECK, an index's key, a function's RETURN) as Postgres shows them to a session some
/// of public's names are hidden from (`Visible`): what they name of public, which they are stored without, said `public.t` where it is
/// hidden. pg_dump reads them so, and what restores its dump has no path either: so they are in Postgres's words too
/// (`pg_casts::in_postgres`). `routines` and `types`: public's, by which one's name is told from a function of the engine's.
pub(crate) struct Whole<'a> {
    path: Path,
    skip: HashSet<String>,
    world: World,
    visible: &'a Visible,
    scope: &'a Scope,
}

impl<'a> Whole<'a> {
    /// None: every name of public's reads as it alone, so each text is shown as it is stored.
    pub(crate) fn new(lake: &Lake, visible: &'a Visible, routines: impl Iterator<Item = String>, types: impl Iterator<Item = String>, scope: &'a Scope) -> Option<Whole<'a>> {
        if !visible.off(PUBLIC) && !visible.behind.iter().any(|(_, schema, _)| schema == PUBLIC) {
            return None;
        }
        let path = Path::plain(&lake_name(lake));
        let names = routines.map(|n| (Fam::Routine, n)).chain(types.map(|n| (Fam::Type, n))).map(|(fam, n)| (fam, path.here.clone(), n)).collect();
        Some(Whole { skip: HashSet::new(), world: World { names, ..World::default() }, path, visible, scope })
    }

    /// The query `sql` said so; as it is where nothing in it changes, or where it isn't read. `own`: the session's own, which reads
    /// its temporary tables before public's, as no stored one does.
    pub(crate) fn said(&self, sql: &str, own: bool) -> String {
        let Some((mut stmts, _)) = parse_text(sql) else { return sql.to_string() };
        let mut walk = Walk { whole: Some(self.visible), keeping: Keeping(vec![Keeps::All]), ..Walk::new(&self.path, &self.skip, Some(&self.world), self.scope) };
        if !own {
            walk.no_session();
        }
        let mut reworded = false;
        for s in stmts.iter_mut() {
            let _ = crate::walk::visit_mut(s, &mut walk);
            reworded |= crate::pg_casts::in_postgres(s);
        }
        match &stmts[..] {
            [one] if walk.changed || reworded => crate::text::sql(one),
            _ => sql.to_string(),
        }
    }

    /// The expression `e` said so. One with no call, no cast and no subquery names nothing, and isn't read.
    pub(crate) fn expr(&self, e: &str) -> String {
        if !e.contains('(') && !e.contains("::") {
            return e.to_string();
        }
        self.said(&format!("SELECT {e}"), false).strip_prefix("SELECT ").unwrap_or(e).to_string()
    }
}

/// What a stored query names, each once, as it is stored: its relations and its functions, the engine's own among them, but no WITH's
/// name and nothing of this session's. `pg_depend` says by it what a view and a function read (`pg_catalog::depends`).
pub(crate) fn names(sql: &str) -> BTreeSet<(Fam, String)> {
    let Some((mut stmts, _)) = parse_text(sql) else { return BTreeSet::new() };
    let (path, skip, scope) = (Path::plain(""), HashSet::new(), Scope::nothing());
    let mut walk = Walk::new(&path, &skip, None, &scope);
    walk.no_session();
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut walk);
    }
    walk.wanted.into_iter().map(|(fam, parts)| (fam, parts.join("."))).collect()
}

/// Stored SQL (a view's query), or a statement the bodies of its macros are written into, with its `current_*` as the
/// reader's session has them: its path, else this lake's public, and who reads (`pg_catalog::speaker`: at the Postgres port
/// too, whose own rewrite said it in the statement's words, not in a stored text's). Its names stay as they were made, so a
/// view made under `USE crm` reads `crm.t` whoever reads it. Text with no `current_*` is returned at once, unparsed.
pub fn currents(lake: &Lake, sql: &str, scope: &Scope) -> String {
    if !mentions_current(sql) {
        return sql.to_string();
    }
    let path = current(lake, scope).unwrap_or_else(|| Path::plain(&lake_name(lake)));
    currents_of(&path, sql, scope)
}

/// `currents` for a path given: `current_*` written as `path`'s names. Text that doesn't parse, or
/// has none, comes back as it came.
fn currents_of(path: &Path, sql: &str, scope: &Scope) -> String {
    let Some((mut stmts, _)) = parse_text(sql) else { return sql.to_string() };
    let mut walk = Currents { path, scope, changed: false, keeping: Keeping::default() };
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut walk);
    }
    match walk.changed {
        true => crate::text::text_kept(stmts), // (kept, as `door` keeps its own)
        false => sql.to_string(),
    }
}

/// Writes a reader's `current_*` into a stored view's text (`currents_of`); nothing else changes. A statement that
/// stores a body for its readers or callers (a view, a function, a macro, a procedure) keeps its own, as `door` keeps them.
struct Currents<'a> {
    path: &'a Path,
    scope: &'a Scope,
    changed: bool,
    keeping: Keeping,
}

/// Which of the words of `CURRENT` a statement stores as words, for whoever reads, calls or writes later (`keeps`).
#[derive(Clone, Copy, Default, PartialEq)]
pub(crate) enum Keeps {
    /// None: they are of now, and are written in as this session has them.
    #[default]
    None,
    /// Who asks (`WHO`), in a table's DEFAULTs, where they are each row's writer's (`written_by`), and in its CHECKs, which refuse
    /// them by name (`rules::who_asks`): the maker's name written in would be given to every user's rows.
    Who,
    /// All: a view's query (not a materialized or a temporary one's, whose rows are its maker's), a function's, a macro's or a procedure's body.
    All,
}

/// Which `current_*` of `s` stay words in what it stores: the one place that says so for every door (`door`, `currents`,
/// `pg_catalog::rewrite`).
pub(crate) fn keeps(s: &Statement) -> Keeps {
    use ast::{AlterColumnOperation, AlterTableOperation};
    match s {
        Statement::CreateView(v) if !v.materialized && !v.temporary => Keeps::All,
        Statement::AlterView { .. } | Statement::CreateFunction(_) | Statement::CreateMacro { .. } | Statement::CreateProcedure { .. } => Keeps::All,
        Statement::CreateTable(c) if c.query.is_none() && !c.temporary => Keeps::Who,
        // (`ALTER COLUMN c TYPE t USING e` works its value out now)
        Statement::AlterTable(a) if a.operations.iter().any(|o| !matches!(o, AlterTableOperation::AlterColumn { op: AlterColumnOperation::SetDataType { .. }, .. })) => Keeps::Who,
        _ => Keeps::None,
    }
}

/// What the statement a walk is in keeps: its own, or all, in the body of one that keeps all (a procedure's statements).
#[derive(Default)]
pub(crate) struct Keeping(Vec<Keeps>);

impl Keeping {
    pub(crate) fn enter(&mut self, s: &Statement) { self.0.push(if self.now() == Keeps::All { Keeps::All } else { keeps(s) }); }

    pub(crate) fn leave(&mut self) { self.0.pop(); }

    pub(crate) fn now(&self) -> Keeps { self.0.last().copied().unwrap_or_default() }
}

impl VisitorMut for Currents<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
        self.keeping.enter(s);
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _: &mut Statement) -> ControlFlow<()> {
        self.keeping.leave();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
        if self.keeping.now() == Keeps::None {
            named_currents(s, true);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if self.keeping.now() != Keeps::None {
            return ControlFlow::Continue(());
        }
        if let Some(w) = current_word(e, true) {
            *e = current_value(self.path, &w, self.scope);
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

/// Does `sql` read a stored view whose text names `current_*`, or a view that does (read by one that
/// reads it), or calls a macro or a function that does? Such a query answers each session its own way, so it runs where its
/// session is and is never kept. Who asks (`WHO`) is each reader's own always; the place's words are, only while the session
/// has a path. Any error says yes: the caller then neither spreads the query nor keeps its answer.
pub async fn reads_current(lake: &Lake, sql: &str, scope: &Scope) -> bool { stored_current(lake, sql, scope).await.unwrap_or(true) }

/// Is `name` a stored view that reads `current_*` (or reads one that does) as this session alone would (`reads_current`)? Its
/// leader would read it as no session's, so a change sends its rows as this session reads them (`change::for_leader`). An
/// error says no: the leader reads it then.
pub async fn session_view(lake: &Lake, name: &str, scope: &Scope) -> bool { stored_current(lake, name, scope).await.unwrap_or(false) }

/// Which words of `CURRENT` a lake's stored views, macros and functions say at all, the place's and who's, as of the catalog's
/// version they were read at. Most lakes' say none, and every statement asks.
#[derive(Default)]
pub struct Said(crate::lake_state::ByVersion<Arc<Stored>>);

/// What `Said` keeps of a version: which words are said, and, once a statement has to look, the texts by their names.
#[derive(Default)]
struct Stored {
    place: bool,
    who: bool,
    texts: tokio::sync::OnceCell<HashMap<String, Vec<Text>>>, // (by the last part of each one's name, lower-cased, as `text::words_of` gives a statement's)
}

/// A stored text that a query reads by name: a view's record, read as JSON only where a statement names it, or a macro's or a
/// function's body.
enum Text {
    View(bytes::Bytes),
    Body(String),
}

impl Text {
    fn sql(&self) -> Result<std::borrow::Cow<'_, str>> {
        Ok(match self {
            Text::View(raw) => serde_json::from_slice::<ddl::StoredView>(raw)?.sql.into(),
            Text::Body(body) => body.into(),
        })
    }
}

impl crate::lake_state::LakeState for Said {
    const NAME: &'static str = "currents_said";
    const ABOUT: &'static str = "whether its stored views and functions say current_user or another current_* word, and whose texts they are, as of the catalog's version they were read at";
    fn make() -> Self { Said::default() }
}

/// What `lake`'s stored views, macros and functions say, as of now.
async fn said(lake: &Lake) -> Result<Arc<Stored>> {
    let read = || async {
        // (the records as they are kept: none is read as JSON after each commit for a word that most lakes never say)
        let (views, routines) = (crate::query::stored(lake).await?, crate::routines::listed(lake).await?);
        let any = |words: &[&str]| {
            views.values().any(|raw| std::str::from_utf8(raw).map_or(true, |t| crate::text::contains_any_ci(t, words))) || routines.values().any(|r| !r.python() && crate::text::contains_any_ci(&r.body, words))
        };
        // (one that reads Postgres's catalog, `pg_catalog::in_view`, answers what its reader may see)
        let catalog = views.values().any(|raw| std::str::from_utf8(raw).map_or(true, crate::pg_catalog::wanted)) || routines.values().any(|r| !r.python() && crate::pg_catalog::wanted(&r.body));
        Ok(Arc::new(Stored { place: any(&CURRENT[..3]), who: catalog || any(WHO), ..Default::default() }))
    };
    lake.state::<Said>()?.0.get(lake.cat.version(), read).await
}

impl Stored {
    fn says(&self, words: &[&str]) -> bool { self.who || self.place && words.len() > WHO.len() }

    /// The texts a query of `lake` reads by name: its views' queries, and its macros' and functions' bodies.
    async fn texts(&self, lake: &Lake) -> Result<&HashMap<String, Vec<Text>>> {
        self.texts.get_or_try_init(|| async {
            let mut out: HashMap<String, Vec<Text>> = HashMap::new();
            let mut add = |name: &str, text: Text| out.entry(crate::text::split(name).1.to_lowercase()).or_default().push(text);
            crate::query::stored(lake).await?.iter().for_each(|(k, raw)| add(&k[2..], Text::View(raw.clone())));
            crate::routines::listed(lake).await?.iter().filter(|(_, r)| !r.python()).for_each(|(name, r)| add(name, Text::Body(r.body.clone())));
            Ok(out)
        }).await
    }
}

/// `reads_current`, with its errors: the stored views and the macros `sql` names, and those they name, read as
/// they were made (not expanded), an attached lake's too, once its name is met. Each is looked at once.
async fn stored_current(lake: &Lake, sql: &str, scope: &Scope) -> Result<bool> {
    let words = if current(lake, scope).is_some() { &CURRENT[..] } else { WHO };
    let others: Vec<(String, Arc<Lake>)> = lake.attached.read().unwrap().iter().map(|(n, l)| (n.to_lowercase(), l.clone())).collect();
    if others.is_empty() && !said(lake).await?.says(words) {
        return Ok(false);
    }
    let (mut read, mut seen) = (crate::text::words_of(sql), HashSet::new()); // (every word read so far; whose text each lake has given)
    loop {
        let mut more = vec![];
        for (i, (db, l)) in std::iter::once((None, lake)).chain(others.iter().map(|(n, l)| (Some(n), &**l))).enumerate() {
            if db.is_some_and(|db| !read.contains(db)) {
                continue;
            }
            let stored = said(l).await?;
            let kept = stored.texts(l).await?;
            for (name, texts) in read.iter().filter_map(|w| kept.get_key_value(w)) {
                if !seen.insert((i, name.clone())) {
                    continue;
                }
                for text in texts {
                    let text = text.sql()?;
                    if crate::text::contains_any_ci(&text, words) || crate::pg_catalog::in_view(&text) {
                        return Ok(true);
                    }
                    more.push(crate::text::words_of(&text));
                }
            }
        }
        if more.is_empty() {
            return Ok(false);
        }
        more.into_iter().for_each(|w| read.extend(w));
    }
}

/// A name in SQL: its part as it is when it is a plain lower-case word, quoted otherwise.
fn plain(p: &str) -> bool { !p.is_empty() && p.chars().enumerate().all(|(i, c)| c == '_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit())) }

fn quoted(p: &str) -> String { if plain(p) && p != "default" { p.into() } else { crate::text::quoted(p) } } // (a setting's bare `default` is none: `set::shown`)

fn qualified(parts: &[String]) -> String { parts.iter().map(|p| quoted(p)).collect::<Vec<_>>().join(".") }

/// A part of a name the path adds, as a SQL identifier.
fn part(p: &str) -> ObjectNamePart {
    ObjectNamePart::Identifier(if plain(p) { ast::Ident::new(p) } else { ast::Ident::with_quote('"', p) })
}

/// A statement in `sql` that changes something whose name the path doesn't place, by its head, and what that is. A
/// schema's name is never placed (it isn't a table's), and a routine's or a type's is only when the path has it, so under
/// `USE` of another database such a statement named this lake's: `DROP SCHEMA s CASCADE` dropped this lake's `s` and its
/// tables, and `DROP MACRO m` this lake's `m` when that database had none. It is refused there (`in_other`).
fn unplaced_change(sql: &str) -> Option<(&'static str, &'static str)> {
    const START: &str = r"(?:^|;)(?:\s|--[^\n]*(?:\n|$)|/\*.*?\*/)*";
    static HEADS: LazyLock<Vec<(Regex, &'static str, &'static str)>> = LazyLock::new(|| {
        [
            (r"create\s+schema\b", "CREATE SCHEMA", "schemas"),
            (r"drop\s+schema\b", "DROP SCHEMA", "schemas"),
            (r"alter\s+schema\b", "ALTER SCHEMA", "schemas"),
            (r"comment\s+on\s+schema\b", "COMMENT ON SCHEMA", "schemas"),
            (r"(?:grant|revoke)\b[^;]*\b(?:on|in)\s+schema\b", "a grant on a schema", "schemas"),
            (r"drop\s+function\b", "DROP FUNCTION", "functions"),
            (r"drop\s+macro\b", "DROP MACRO", "functions"),
            (r"drop\s+procedure\b", "DROP PROCEDURE", "functions"),
            (r"alter\s+(?:function|procedure)\b", "ALTER FUNCTION", "functions"),
            (r"comment\s+on\s+(?:function|procedure|macro)\b", "COMMENT ON FUNCTION", "functions"),
            (r"drop\s+type\b", "DROP TYPE", "types"),
            (r"alter\s+type\b", "ALTER TYPE", "types"),
            (r"comment\s+on\s+type\b", "COMMENT ON TYPE", "types"),
        ]
        .into_iter()
        .map(|(h, what, kind)| (Regex::new(&format!("(?is){START}{h}")).expect("a regex"), what, kind))
        .collect()
    });
    HEADS.iter().find(|(re, ..)| re.is_match(sql)).map(|(_, what, kind)| (*what, *kind))
}

/// The refusal of `unplaced_change`'s statement under `USE` of the attached lake `db`, as its other changes are refused.
fn in_other(what: &str, kind: &str, db: &str) -> String {
    format!("{what} under USE of {db}: {db} is an attached lake, whose {kind} are changed from a node of that lake (this one's are changed with no USE of another database)")
}

fn mentions_current(sql: &str) -> bool {
    crate::text::contains_any_ci(sql, &CURRENT) // (one read of the text for the six: a bulk INSERT's is long)
}

/// The words a session answers its own way: its schema, its database, and who it is (Postgres's `current_user`,
/// `session_user` and `current_role`; a bare `user` stays a column's name, as DuckDB reads it).
const CURRENT: [&str; 6] = ["current_schema", "current_database", "current_catalog", "current_user", "session_user", "current_role"]; // (the place's, then who's: `WHO`)

/// `CURRENT`'s words that say who asks.
pub(crate) const WHO: &[&str] = &["current_user", "session_user", "current_role"];

/// The database a name is: this lake, or an attached one (or the error that names it).
async fn db_lake(lake: &Lake, name: &str) -> Result<Arc<Lake>> {
    ddl::database(lake, name).await?.ok_or_else(|| coded("3D000", format!("no database {name} (CREATE DATABASE {name})")))
}

/// Fails by name unless `s` is a schema of database `db`.
async fn schema_in(lake: &Lake, db: &str, s: &str) -> Result<()> {
    let found = db_lake(lake, db).await?;
    if ddl::has_schema(&found, s).await? {
        return Ok(());
    }
    // (a kept schema, pondra or extensions, is no one's to make: its words are `ddl::no_schema`'s; any other schema says how to
    // make it, here)
    let why = match ddl::kept_schema(s) {
        true => ddl::no_schema(s),
        false => format!("no schema {s} in {db} (CREATE SCHEMA {s})"),
    };
    Err(coded("3F000", why))
}

/// `sql` read as statements, with the past's and DuckDB's forms first (as `front::expand` reads them).
/// `sql` parsed as the path reads it, after the text pass that writes a form sqlparser can't read (DuckDB's, `friendly::text`;
/// `t AT (…)` is a hook's): with `Sent` where it left it as it came, so the tree's places are `sql`'s, else `Lost`.
fn parse_text(sql: &str) -> Option<(Vec<Statement>, Places)> {
    let mut read = std::borrow::Cow::Borrowed(sql);
    if crate::text::head(sql) == "create" {
        // (as `write::parse` reads one: a logged table's query, an identity's options in the parser's order, a table's layout as
        // its options, so what its columns and its query name is placed too)
        read = crate::write::logged(&read).map_or(read, |s| s.into());
        read = crate::seq::in_order(&read).map_or(read, |s| s.into());
        read = match crate::layout::clauses(&read) {
            Ok(std::borrow::Cow::Owned(s)) => s.into(),
            _ => read,
        };
    }
    let passed = crate::friendly::text(&read).ok()?.into_owned();
    let places = Places::of(&passed, sql);
    crate::parsed::read(&passed).ok().map(|stmts| (stmts, places))
}

/// `name` (dotted, one place or more) with the parts the path puts in front of it, when it goes
/// somewhere else; None when it stays.
fn placed(path: &Path, w: &World, fam: Fam, name: &str, creating: bool) -> Option<String> {
    let parts: Vec<String> = name.split('.').map(str::to_string).collect();
    let prefix = resolve(path, w, fam, &parts, creating).filter(|p| !p.is_empty())?;
    Some(format!("{}.{name}", qualified(&prefix)))
}

/// The parts to put in front of a name of `fam` that is written `parts`. Empty: it stays. None: it
/// is not a name the path places (a routine or a type nothing on the path has stays as written, so
/// `run` and the others are never taken for a function of the session's). In another database `s.t` is its own, where it has the
/// schema and, of a relation, where only this lake does too: it isn't there then, as Postgres says, and never this lake's of the
/// name, which a dump's `CREATE TABLE crm.t` would else make, unless the path names that schema of this lake (`lake.crm`). Any
/// other `s.t` stays: `s` may be a database.
fn resolve(path: &Path, w: &World, fam: Fam, parts: &[String], creating: bool) -> Option<Vec<String>> {
    match parts {
        [n] => pick(path, w, fam, n, creating).map(|e| path.prefix(e)),
        [s, _] if path.database() != path.here => {
            let has = |db: &str| w.schemas.contains(&(db.to_string(), s.clone()));
            let ours = || path.entries.iter().any(|(db, schema)| *db == path.here && schema == s);
            (has(path.database()) || fam == Fam::Relation && has(&path.here) && !ours()).then(|| vec![path.database().to_string()])
        }
        _ => None,
    }
}

/// The first place of the path a one-part name of `fam` is in: the first place for a new name, and
/// the only one when there is one place (a table is there whether or not it is made yet).
fn pick<'a>(path: &'a Path, w: &World, fam: Fam, n: &str, creating: bool) -> Option<&'a (String, String)> {
    let first = &path.entries[0];
    if creating || (path.entries.len() == 1 && matches!(fam, Fam::Relation | Fam::Task)) {
        return Some(first);
    }
    match path.entries.iter().find(|e| w.holds(fam, &e.0, &join(&e.1, n))) {
        Some(e) => Some(e),
        None if matches!(fam, Fam::Routine | Fam::Type) => None,
        None => Some(first),
    }
}

/// Statements sqlparser doesn't read, or that `front::expand` answers before it parses, each by its words: the family of the
/// name at its first `@`, and whether that name is made here. A name at another `@` is a relation that is there.
type Head = (Regex, Fam, bool);

const NAME: &str = r#"(?:"[^"]*"|[^\W\d][\w-]*)"#;

/// `create sequence @` as a regex: any space between its words, an IF [NOT] EXISTS before its first name.
fn heads(list: &[(&str, Fam, bool)]) -> Vec<Head> {
    let name = format!(r"({NAME}(?:\s*\.\s*{NAME})*)");
    let whole = |h: &str| h.replacen(" @", r"(?: if (?:not )?exists)? @", 1).replace(' ', r"\s+").replace('@', &name);
    list.iter().map(|(h, f, c)| (Regex::new(&format!(r"(?is)^\s*{}", whole(h))).expect("a regex"), *f, *c)).collect()
}

/// A sequence's options, up to the table whose column owns it.
const OWNED: &str = r"(?:[^;']*? owned by @\s*\.\s*NAME)?";

static HEADS: LazyLock<Vec<Head>> = LazyLock::new(|| heads(&[
    (r"show create (?:table|view|materialized view|external table|sequence|index) @", Fam::Relation, false),
    (r"show create type @", Fam::Type, false),
    (r"show create (?:function|procedure|macro) @", Fam::Routine, false),
    (r"show create task @", Fam::Task, false),
    (r"summarize @", Fam::Relation, false),
    (r"restore table @", Fam::Relation, false),
    (r"undrop (?:function|procedure|macro|table function) @", Fam::Routine, false), // (before UNDROP TABLE: the first that matches places it)
    (r"undrop (?:table|view|materialized view|external table) @", Fam::Relation, false),
    (r"undrop task @", Fam::Task, false),
    (r"undrop type @", Fam::Type, false),
    (r"alter materialized view @", Fam::Relation, false),
    (&format!("alter sequence @{OWNED}").replace("NAME", NAME), Fam::Relation, false),
    (r"refresh materialized view(?: concurrently)? @", Fam::Relation, false),
    (r"create(?: or replace)? procedure @", Fam::Routine, true),
    (r"drop macro(?: table)? @", Fam::Routine, false),
    (r"(?:alter|drop) task @", Fam::Task, false),
    (r"execute task @", Fam::Task, false),
    (r"copy into @", Fam::Relation, false),
    (r#"alter share [\w"]+ (?:add|remove)(?: table)? @"#, Fam::Relation, false),
]));

/// The heads that count only when sqlparser can't read the statement (its names are then left alone otherwise).
/// (A table's checks that keep or leave out a row are such words, `rules::create::listed`: CREATE TABLE's and ALTER TABLE's.)
static LATE: LazyLock<Vec<Head>> = LazyLock::new(|| heads(&[
    (r"alter view @", Fam::Relation, false),
    (r"insert into @", Fam::Relation, false),
    (r"create(?: or replace)? macro @", Fam::Routine, true),
    (r"comment on task @", Fam::Task, false),
    (r"create(?: or replace)?(?: (?:global|local))?(?: (?:unlogged|transient))? table @(?: shallow clone @)?", Fam::Relation, true),
    (r"create(?: or replace)?(?: unbounded)? external table @", Fam::Relation, true),
    (&format!("create(?: or replace)? sequence @{OWNED}").replace("NAME", NAME), Fam::Relation, true), // (its options in another order than sqlparser's)
    (r"alter table(?: only)? @", Fam::Relation, false),
]));

/// The names of a head, placed as the path says, and the text with only them changed.
async fn head(lake: &Lake, path: &Path, sql: &str, heads: &[Head], scope: &Scope) -> Result<Option<String>> {
    let sql = &*crate::text::uncommented(sql);
    let Some((m, fam, creating)) = heads.iter().find_map(|(re, fam, creating)| Some((re.captures(sql)?, *fam, *creating))) else { return Ok(None) };
    let named: Vec<_> = m.iter().skip(1).flatten().enumerate().map(|(i, g)| (g, if i == 0 { (fam, creating) } else { (Fam::Relation, false) }, crate::text::parts(g.as_str()))).collect();
    if matches!(named.first().map(|(.., parts)| parts.as_slice()), Some([v]) if matches!(v.as_str(), "select" | "from" | "with")) {
        return Ok(Some(sql.to_string())); // (SUMMARIZE SELECT …: a query, not a name)
    }
    let wanted: Vec<_> = named.iter().map(|(_, (fam, _), parts)| (*fam, parts.clone())).collect();
    let w = world(lake, path, &wanted, scope).await?;
    let (mut out, mut at) = (String::with_capacity(sql.len() + 16), 0);
    for (g, (fam, creating), parts) in &named {
        out += &sql[at..g.start()];
        if let Some(prefix) = resolve(path, &w, *fam, parts, *creating).filter(|p| !p.is_empty()) {
            out += &format!("{}.", qualified(&prefix));
        }
        at = g.start();
    }
    Ok(Some(out + &sql[at..]))
}

/// `CREATE [OR REPLACE] [IF NOT EXISTS] TASK`: its name, its AFTER and ON FAILURE names, its WHEN
/// and its body placed as the path says (the body is kept and run later, with no session), and the
/// statement printed again. None: not a task.
async fn create_task(lake: &Lake, path: &Path, skip: &HashSet<String>, sql: &str, scope: &Scope) -> Result<Option<String>> {
    static TASK: crate::text::Look = crate::text::Look::new(&["task"], || Regex::new(r"(?is)^\s*create\s+(?:or\s+replace\s+)?task\b").expect("a regex"));
    if !TASK.is_match(sql) {
        return Ok(None);
    }
    // (the parser is dropped before the first await: it holds a `dyn Dialect`, which is not Send)
    let (replace, quiet, name, mut task) = {
        let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
        let _ = p.parse_keyword(Keyword::CREATE);
        let replace = p.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
        let _ = p.parse_keyword(Keyword::TASK);
        let quiet = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let (name, task) = crate::runs::task(&mut p, sql)?;
        (replace, quiet, name, task)
    };
    let mut wanted = vec![(Fam::Task, name_parts_dotted(&name))];
    wanted.extend(task.after.iter().map(|a| (Fam::Task, name_parts_dotted(a))));
    wanted.extend(task.with.on_failure.iter().map(|f| (Fam::Routine, name_parts_dotted(f))));
    let w = world(lake, path, &wanted, scope).await?;
    let place = |fam, n: &str, creating| placed(path, &w, fam, n, creating).unwrap_or_else(|| n.to_string());
    let full = place(Fam::Task, &name, true);
    task.after = task.after.iter().map(|a| place(Fam::Task, a, false)).collect();
    task.with.on_failure = task.with.on_failure.as_deref().map(|f| place(Fam::Routine, f, false));
    if let Some(when) = task.when.take() {
        task.when = Some(expr(lake, skip, &when, scope).await?);
    }
    task.sql = Box::pin(door(lake, &task.sql, skip, scope)).await?;
    let text = crate::objects::task_sql(&crate::objects::name_sql(&full), &task);
    let rest = text.strip_prefix("CREATE TASK ").context("a task's text")?;
    Ok(Some(format!("CREATE {}TASK {}{rest}", if replace { "OR REPLACE " } else { "" }, if quiet { "IF NOT EXISTS " } else { "" })))
}

fn name_parts_dotted(name: &str) -> Vec<String> { name.split('.').map(str::to_string).collect() }

/// A WHEN condition, placed as a query's expression is (`SELECT <condition>` goes through `door`).
async fn expr(lake: &Lake, skip: &HashSet<String>, e: &str, scope: &Scope) -> Result<String> {
    let q = Box::pin(door(lake, &format!("SELECT {e}"), skip, scope)).await?;
    Ok(q.strip_prefix("SELECT ").map_or_else(|| e.to_string(), str::to_string))
}

/// The names a statement uses, each once in its parts: what `world` must look up.
fn collect(path: &Path, skip: &HashSet<String>, stmts: &mut [Statement], scope: &Scope) -> Vec<(Fam, Vec<String>)> {
    let mut walk = Walk::new(path, skip, None, scope);
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut walk);
    }
    let mut wanted = walk.wanted;
    wanted.sort();
    wanted.dedup();
    wanted
}

/// Writes the path into `stmts`. Whether anything changed.
fn apply(path: &Path, skip: &HashSet<String>, w: &World, stmts: &mut [Statement], scope: &Scope) -> bool {
    let mut walk = Walk::new(path, skip, Some(w), scope);
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut walk);
    }
    walk.changed
}

/// What exists of `wanted`, in each place the path has it. A name in one place is looked up only
/// when there is more than one (a table is that place whether it exists or not). In another database, so are the schemas
/// its two-part names say, each by its key.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn world<'a>(lake: &'a Lake, path: &'a Path, wanted: &'a [(Fam, Vec<String>)], scope: &'a Scope) -> futures::future::BoxFuture<'a, Result<World>> {
    Box::pin(world_body(lake, path, wanted, scope))
}

/// `world`'s body, as its box polls it.
async fn world_body(lake: &Lake, path: &Path, wanted: &[(Fam, Vec<String>)], scope: &Scope) -> Result<World> {
    let mut w = World::default();
    if path.database() != path.here {
        let theirs = ddl::database(lake, path.database()).await?;
        for (fam, parts) in wanted {
            let place = match (parts.as_slice(), &theirs) {
                ([_], Some(_)) => continue,
                ([_], None) => return Err(unattached(path.database(), scope)), // (it would be placed in a database that isn't here)
                ([s, _], Some(db)) if ddl::has_schema(db, s).await? => (path.database().to_string(), s.clone()),
                ([s, _], _) if *fam == Fam::Relation && ddl::has_schema(lake, s).await? => (path.here.clone(), s.clone()),
                _ => continue,
            };
            w.schemas.insert(place);
        }
    }
    let single = path.entries.len() == 1;
    for (db, schema) in &path.entries {
        let Some(l) = ddl::database(lake, db).await? else { continue };
        for (fam, parts) in wanted {
            let [n] = parts.as_slice() else { continue };
            if single && matches!(fam, Fam::Relation | Fam::Task) {
                continue;
            }
            let canon = join(schema, n);
            if exists(&l, *fam, &canon).await? {
                w.names.insert((*fam, db.clone(), canon));
            }
        }
    }
    Ok(w)
}

/// Is a name of `fam` in lake `l` (in its own names: `s.t` for a table of schema `s`)?
async fn exists(l: &Lake, fam: Fam, name: &str) -> Result<bool> {
    let keys = match fam {
        Fam::Relation => vec![table_key(name), ddl::query_key(name), crate::seq::key(name), crate::index::key(name)],
        Fam::Type => vec![crate::types::key(name)],
        Fam::Task => vec![crate::runs::task_key(name)],
        Fam::Routine => return Ok(crate::routines::listed(l).await?.contains_key(name)),
    };
    for k in keys {
        if l.cat.get_raw(&k).await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The visitor over a statement's names. Collecting, it notes the names the path may mean; applying
/// (with the World), it writes the path into them.
struct Walk<'a> {
    path: &'a Path,
    skip: &'a HashSet<String>,
    scope: &'a Scope,
    world: Option<&'a World>, // (None: collecting)
    ctes: Vec<With>,          // the CTEs of the queries around: `WITH t AS …` makes no table `t`
    temp: Vec<String>,        // the session's temporary tables and views, and the tables sent with the request
    temp_routines: Vec<String>, // the session's temporary functions
    wanted: Vec<(Fam, Vec<String>)>, // (each name met, in its parts)
    changed: bool,
    keeping: Keeping,         // (which current_* stay words here: a stored view's all do, worked out as each reader reads it, `currents`)
    whole: Option<&'a Visible>, // this lake's public is written too where it is hidden, which a name is otherwise without (`Whole`)
}

/// A query's WITH, as the walk goes through it: its names, and how many of its queries are behind. A name is a table's still in its own
/// query and those before it (`WITH t AS (SELECT * FROM t)` reads the table t), but not in a WITH RECURSIVE.
struct With {
    names: Vec<String>,
    recursive: bool,
    behind: usize,
}

impl With {
    fn of(q: &Query) -> With {
        let names = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)).collect();
        With { names, recursive: q.with.as_ref().is_some_and(|w| w.recursive), behind: 0 }
    }

    fn has(&self, name: &str) -> bool { self.names.iter().take(if self.recursive { usize::MAX } else { self.behind }).any(|n| n == name) }
}

impl<'a> Walk<'a> {
    fn new(path: &'a Path, skip: &'a HashSet<String>, world: Option<&'a World>, scope: &'a Scope) -> Walk<'a> {
        let (tables, views) = crate::temp::listed();
        let sent = crate::query::SENT.try_with(|t| t.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>()).unwrap_or_default();
        let temp = tables.into_iter().map(|(n, _)| n).chain(views.into_iter().map(|(n, _)| n)).chain(sent).collect();
        Walk { path, skip, scope, world, ctes: vec![], temp, temp_routines: crate::temp::routine_names(), wanted: vec![], changed: false, keeping: Keeping::default(), whole: None }
    }

    /// Is who asks written in here? Not at the Postgres port, whose rewrite says it, nor in what keeps it.
    fn says_who(&self) -> bool { !self.scope.on_postgres() && self.keeping.now() != Keeps::Who }

    /// For what a session didn't write, which reads nothing of the session's own.
    fn no_session(&mut self) {
        self.temp.clear();
        self.temp_routines.clear();
    }

    /// The parts to write in front of a name (`resolve`), if any.
    fn prefix(&self, w: &World, fam: Fam, parts: &[String], creating: bool) -> Option<Vec<String>> {
        let prefix = resolve(self.path, w, fam, parts, creating)?;
        let hidden = |visible: &Visible| parts.last().is_some_and(|n| visible.hidden(fam, PUBLIC, n));
        match prefix.is_empty() {
            true => self.whole.is_some_and(hidden).then(|| vec![PUBLIC.to_string()]),
            false => Some(prefix),
        }
    }

    /// Names a name the path never changes: a CTE, a temporary table, a table sent with the request
    /// or one a view names (for a relation), a temporary function, Postgres's catalog, and a file or
    /// a table as it was (`ext:`, `at:`).
    fn free(&self, parts: &[String], fam: Fam) -> bool {
        let [n] = parts else { return false };
        let shadowed = fam == Fam::Relation && (self.skip.contains(n) || self.temp.contains(n) || self.ctes.iter().any(|c| c.has(n)))
            || fam == Fam::Routine && self.temp_routines.contains(n);
        shadowed || n.starts_with("pg_") || n.contains(['.', '/', ':']) // (a file's or a past's name: `"ext:…"`, `"at:…"`, `"x.parquet"`)
    }

    /// A name in the statement, of `fam` (`creating`: a new one). Its path places are written in
    /// front of it when applying. Whether it was.
    fn name(&mut self, name: &mut ObjectName, fam: Fam, creating: bool) -> bool {
        if name.0.iter().any(|p| p.as_ident().is_some_and(|i| i.quote_style == Some('\''))) {
            return false; // ('data/x.csv': a file, as DuckDB reads it: `ext.rs`)
        }
        let Some(mut parts) = name.0.iter().map(|p| p.as_ident().map(crate::text::ident)).collect::<Option<Vec<String>>>() else { return false };
        if self.free(&parts, fam) {
            return false;
        }
        let Some(w) = self.world else {
            self.wanted.push((fam, parts));
            return false;
        };
        if self.whole.is_some() && parts.len() == 3 && parts[0] == self.path.here {
            // (`lake.public.t`: the lake's own name goes, which no other database has)
            name.0.remove(0);
            parts.remove(0);
            self.changed = true;
        }
        let Some(prefix) = self.prefix(w, fam, &parts, creating) else { return false };
        name.0.splice(0..0, prefix.iter().map(|p| part(p)));
        self.changed = true;
        true
    }

    /// `t.c` (a column's comment, its sequence's owner): the table's part is placed, the column's not.
    fn column_table(&mut self, name: &mut ObjectName) {
        let n = name.0.len();
        if n < 2 {
            return;
        }
        let mut table = ObjectName(name.0[..n - 1].to_vec());
        self.name(&mut table, Fam::Relation, false);
        name.0.splice(..n - 1, table.0);
    }

    fn ty(&mut self, t: &mut DataType) {
        if let DataType::Custom(name, args) = t {
            if args.is_empty() {
                self.name(name, Fam::Type, false);
            }
        }
    }

    /// A column a table is made with, or is given: its type, and the table it REFERENCES.
    fn column(&mut self, col: &mut ast::ColumnDef) {
        match crate::rules::create::like_mut(col) {
            Some(table) => drop(self.name(table, Fam::Relation, false)), // (`LIKE t` names a table, not a type)
            None => self.ty(&mut col.data_type),
        }
        for o in col.options.iter_mut() {
            if let ast::ColumnOption::ForeignKey(f) = &mut o.option {
                self.name(&mut f.foreign_table, Fam::Relation, false); // (the parent is placed as a table's name is)
            }
        }
    }

    /// `GRANT … ON TABLE t` and the sequences, which are relations too.
    fn grants(&mut self, objects: Option<&mut GrantObjects>) {
        if let Some(GrantObjects::Tables(names) | GrantObjects::Sequences(names)) = objects {
            for n in names.iter_mut() {
                self.name(n, Fam::Relation, false);
            }
        }
    }

    /// `pondra_at(t, version => …)` (`past_names::at`'s reading of `t AT (…)`) and `changes(t)`: `t`, a name or a string, is the
    /// first argument.
    fn at(&mut self, a: &mut ast::TableFunctionArgs) {
        let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = a.args.first_mut() else { return };
        let mut name = match e {
            Expr::Identifier(i) => ObjectName::from(i.clone()),
            Expr::CompoundIdentifier(p) => ObjectName::from(p.clone()),
            _ => return self.relation_text(e),
        };
        if self.name(&mut name, Fam::Relation, false) {
            *e = Expr::CompoundIdentifier(name.0.iter().filter_map(|p| p.as_ident().cloned()).collect());
        }
    }

    /// `current_database()`, `current_catalog()` and `current_schema()` (or the bare words): the
    /// session's names, as text. A stored view's stay (a reader's session has its own).
    fn current(&mut self, e: &mut Expr, word: &str) {
        if self.world.is_none() || self.keeping.now() == Keeps::All {
            return;
        }
        *e = current_value(self.path, word, self.scope);
        self.changed = true;
    }

    /// `AS $$ … $$` of a function in SQL: its queries read where it is made, as a macro's, a `RETURN …`'s and a view's are,
    /// whoever calls it. (One the parser doesn't read is left to who runs it.)
    fn body(&mut self, f: &mut ast::CreateFunction) {
        if !f.language.as_ref().is_some_and(|l| l.value.eq_ignore_ascii_case("sql")) {
            return; // (with none, DuckDB's macro of a text)
        }
        let Some(ast::CreateFunctionBody::AsBeforeOptions { body: Expr::Value(v), .. } | ast::CreateFunctionBody::AsAfterOptions(Expr::Value(v))) = &mut f.function_body else { return };
        let (Value::DollarQuotedString(ast::DollarQuotedString { value: text, .. }) | Value::SingleQuotedString(text)) = &mut v.value else { return };
        self.query_text(text);
    }

    /// SQL held as a string, its names placed as the statement's own are.
    fn query_text(&mut self, text: &mut String) {
        let Some((mut stmts, _)) = parse_text(text) else { return };
        let changed = std::mem::replace(&mut self.changed, false);
        for s in stmts.iter_mut() {
            let _ = crate::walk::visit_mut(s, self);
        }
        if self.changed {
            *text = crate::text::text(&stmts);
        }
        self.changed |= changed;
    }

    /// `nextval('s')`, `currval('s')` and `setval('s', …)`: the sequence's name, a string.
    fn sequence_arg(&mut self, f: &mut ast::Function) {
        let FunctionArguments::List(l) = &mut f.args else { return };
        let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = l.args.first_mut() else { return };
        self.relation_text(e);
    }

    /// A relation named by a string, as `nextval` and `changes` take one. An expression that is none stays.
    fn relation_text(&mut self, e: &mut Expr) {
        let Some(s) = name_text(e) else { return };
        let parts = crate::text::parts(s); // (as the call reads it: `"Order_id_seq"` is its own name, `Order_id_seq` lower case)
        if self.free(&parts, Fam::Relation) {
            return;
        }
        match self.world {
            None => self.wanted.push((Fam::Relation, parts)),
            Some(w) => {
                if let Some(prefix) = self.prefix(w, Fam::Relation, &parts, false) {
                    let full = format!("{}.{s}", qualified(&prefix));
                    *s = full;
                    self.changed = true;
                }
            }
        }
    }
}

/// The first SELECT that `q` says, a UNION's leftmost: the one an INTO stands in (`SELECT 1 AS a INTO t UNION ALL SELECT 2`).
pub(crate) fn first_select(q: &mut ast::Query) -> Option<&mut ast::Select> {
    let mut at = &mut *q.body;
    loop {
        at = match at {
            ast::SetExpr::Select(s) => return Some(s),
            ast::SetExpr::Query(q) => &mut *q.body,
            ast::SetExpr::SetOperation { left, .. } => left,
            _ => return None,
        };
    }
}

impl VisitorMut for Walk<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        self.ctes.push(With::of(q));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.ctes.pop();
        if let Some(around) = self.ctes.last_mut() {
            around.behind += 1; // (sqlparser walks a WITH's queries first, in their order: past its last, every name is behind)
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
        if self.world.is_some() && self.keeping.now() != Keeps::All {
            named_currents(s, self.says_who());
        }
        ControlFlow::Continue(())
    }

    /// A table in a FROM (or an UPDATE, DELETE, MERGE's target: the same node).
    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table { name, args, .. } = t {
            match args {
                None => {
                    self.name(name, Fam::Relation, false);
                }
                Some(a) if name.0.len() == 1 && crate::text::object(name) == "pondra_at" => self.at(a),
                Some(a) => {
                    // (`json_populate_recordset(NULL::t, x)`: a table's columns)
                    if let Some((table, _)) = crate::pg_json_sets::row_of(name, &mut a.args) {
                        self.name(table, Fam::Relation, false);
                    }
                    // (`FROM f(3)`: a function of the lake's, where the path has one; else `changes(t)` is the engine's, of the path's `t`)
                    if !self.name(name, Fam::Routine, false) {
                        match crate::text::object(name).as_str() {
                            "changes" => self.at(a),
                            // (`pondra.diff('a', 'b')`: each side a name in a string, or a query, whose names the walk places)
                            "pondra.diff" | "pondra.diff_steps" => {
                                for side in a.args.iter_mut().take(2) {
                                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = side {
                                        self.relation_text(e);
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        // (`json_to_recordset(x) AS r (m mood)`: a column's type)
        if let TableFactor::Table { alias: Some(a), .. } | TableFactor::Function { alias: Some(a), .. } = t {
            a.columns.iter_mut().filter_map(|c| c.data_type.as_mut()).for_each(|t| self.ty(t));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Some(w) = current_word(e, self.says_who()) {
            self.current(e, &w);
            return ControlFlow::Continue(());
        }
        match e {
            Expr::Function(f) if of_a_sequence(&f.name) => self.sequence_arg(f),
            Expr::Function(f) => {
                self.name(&mut f.name, Fam::Routine, false);
            }
            Expr::Cast { data_type, .. } => self.ty(data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
        self.keeping.enter(s);
        match s {
            // (`SELECT … INTO t`: t is made where a CREATE TABLE makes it)
            Statement::Query(q) => {
                if let Some(into) = first_select(q).and_then(|s| s.into.as_mut()).filter(|i| !i.temporary) {
                    self.name(&mut into.name, Fam::Relation, true);
                }
            }
            Statement::Insert(i) => {
                if let TableObject::TableName(n) = &mut i.table {
                    self.name(n, Fam::Relation, false);
                }
            }
            Statement::CreateTable(c) => {
                if !c.temporary {
                    self.name(&mut c.name, Fam::Relation, true);
                }
                c.columns.iter_mut().for_each(|col| self.column(col));
                for k in c.constraints.iter_mut() {
                    if let ast::TableConstraint::ForeignKey(f) = k {
                        self.name(&mut f.foreign_table, Fam::Relation, false);
                    }
                }
                if let Some(CreateTableLikeKind::Parenthesized(l) | CreateTableLikeKind::Plain(l)) = &mut c.like {
                    self.name(&mut l.name, Fam::Relation, false);
                }
                if let Some(src) = &mut c.clone {
                    self.name(src, Fam::Relation, false);
                }
            }
            Statement::CreateView(v) => {
                if !v.temporary {
                    self.name(&mut v.name, Fam::Relation, true);
                }
                crate::view_clauses::placed(v, |what, name| {
                    let mut n = ObjectName(name_parts_dotted(name).iter().map(|p| self::part(p)).collect());
                    self.name(&mut n, match what { crate::view_clauses::Named::Task => Fam::Task, crate::view_clauses::Named::Table => Fam::Relation }, false);
                    crate::text::object(&n)
                });
            }
            // (the index's own name isn't placed by the path: an index is made in its table's schema, `index::made`)
            Statement::CreateIndex(i) => {
                self.name(&mut i.table_name, Fam::Relation, false);
            }
            Statement::Drop { object_type, names, .. } => {
                let fam = match object_type {
                    ObjectType::Type => Fam::Type,
                    ObjectType::Table | ObjectType::View | ObjectType::MaterializedView | ObjectType::Index | ObjectType::Sequence => Fam::Relation,
                    _ => return ControlFlow::Continue(()),
                };
                for n in names.iter_mut() {
                    self.name(n, fam, false);
                }
            }
            Statement::DropFunction(d) => {
                for f in d.func_desc.iter_mut() {
                    self.name(&mut f.name, Fam::Routine, false);
                }
            }
            Statement::DropProcedure { proc_desc, .. } => {
                for f in proc_desc.iter_mut() {
                    self.name(&mut f.name, Fam::Routine, false);
                }
            }
            Statement::AlterTable(a) => {
                self.name(&mut a.name, Fam::Relation, false);
                for op in a.operations.iter_mut() {
                    match op {
                        ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::ForeignKey(f), .. } => {
                            self.name(&mut f.foreign_table, Fam::Relation, false); // (ADD FOREIGN KEY … REFERENCES p: the parent is placed too)
                        }
                        ast::AlterTableOperation::AddColumn { column_def, .. } => self.column(column_def),
                        ast::AlterTableOperation::SwapWith { table_name } => {
                            self.name(table_name, Fam::Relation, false);
                        }
                        ast::AlterTableOperation::AlterColumn { op: ast::AlterColumnOperation::SetDataType { data_type, .. }, .. } => self.ty(data_type),
                        _ => {}
                    }
                }
            }
            Statement::AlterView { name, .. } => {
                self.name(name, Fam::Relation, false);
            }
            Statement::AlterIndex { name, .. } => {
                self.name(name, Fam::Relation, false);
            }
            Statement::ShowColumns { show_options, .. } => {
                if let Some(ast::ShowStatementIn { parent_name: Some(n), .. }) = &mut show_options.show_in {
                    self.name(n, Fam::Relation, false); // (SHOW COLUMNS FROM t: the table is placed)
                }
            }
            Statement::AlterType(a) => {
                self.name(&mut a.name, Fam::Type, false);
            }
            Statement::Truncate(t) => {
                for x in t.table_names.iter_mut() {
                    self.name(&mut x.name, Fam::Relation, false);
                }
            }
            Statement::Lock(l) => {
                for t in l.tables.iter_mut() {
                    self.name(&mut t.name, Fam::Relation, false);
                }
            }
            Statement::Comment { object_type, object_name, .. } => match object_type {
                CommentObject::Column => self.column_table(object_name),
                CommentObject::Table | CommentObject::View | CommentObject::MaterializedView | CommentObject::Sequence | CommentObject::Index => {
                    self.name(object_name, Fam::Relation, false);
                }
                CommentObject::Type => {
                    self.name(object_name, Fam::Type, false);
                }
                CommentObject::Function | CommentObject::Procedure => {
                    self.name(object_name, Fam::Routine, false);
                }
                _ => {}
            },
            Statement::CreateSequence { name, owned_by, .. } => {
                self.name(name, Fam::Relation, true);
                if let Some(o) = owned_by.as_mut().filter(|o| o.0.len() > 1) {
                    self.column_table(o);
                }
            }
            Statement::CreateType { name, .. } => {
                self.name(name, Fam::Type, true);
            }
            Statement::CreateFunction(f) => {
                self.name(&mut f.name, Fam::Routine, true);
                self.body(f);
            }
            Statement::CreateMacro { name, .. } => {
                self.name(name, Fam::Routine, true);
            }
            Statement::Call(f) => {
                self.name(&mut f.name, Fam::Routine, false);
            }
            Statement::Grant(g) => self.grants(g.objects.as_mut()),
            Statement::Revoke(r) => self.grants(r.objects.as_mut()),
            Statement::ExplainTable { table_name, .. } => {
                self.name(table_name, Fam::Relation, false);
            }
            Statement::Copy { source: CopySource::Table { table_name, .. }, .. } => {
                self.name(table_name, Fam::Relation, false);
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _: &mut Statement) -> ControlFlow<()> {
        self.keeping.leave();
        ControlFlow::Continue(())
    }
}

/// A function's name, when it has one part (the lower-case word).
fn one_part(name: &ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [p] => p.as_ident().map(crate::text::ident),
        _ => None,
    }
}

/// Is it `nextval`, `currval` or `setval`, `pg_catalog.` said or not (a dump sets its sequences by `pg_catalog.setval`)?
fn of_a_sequence(name: &ObjectName) -> bool {
    let own = match name.0.as_slice() {
        [own] => own,
        [schema, own] if schema.as_ident().is_some_and(|s| crate::text::ident(s) == "pg_catalog") => own,
        _ => return false,
    };
    own.as_ident().is_some_and(|f| matches!(crate::text::ident(f).as_str(), "nextval" | "currval" | "setval"))
}

/// The text a call names a relation by: `'s'`, or `'s'::regclass`, as Postgres writes a sequence.
fn name_text(e: &mut Expr) -> Option<&mut String> {
    match e {
        Expr::Cast { expr, data_type: DataType::Regclass, .. } => name_text(expr),
        Expr::Value(v) => match &mut v.value {
            Value::SingleQuotedString(s) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

/// The `current_*` word an expression is (`CURRENT`), called with no arguments or written bare (unquoted). None for
/// anything else, and for who asks (`WHO`) unless `who`: a statement's own words on the Postgres port, which says its sign-in's
/// name there (`pg_catalog::rewrite`, as Postgres does, even on a node nobody signs in to).
fn current_word(e: &Expr, who: bool) -> Option<String> {
    let word = match e {
        Expr::Function(f) => one_part(&f.name),
        Expr::Identifier(i) if i.quote_style.is_none() => Some(i.value.to_lowercase()),
        _ => None,
    }?;
    (CURRENT[..3].contains(&word.as_str()) || who && WHO.contains(&word.as_str())).then_some(word)
}

/// A column's DEFAULT for rows `writer` writes: a `current_user` in it is who that is (`pg_catalog::speaker`), as text. Most
/// DEFAULTs say none, and are as they came, unparsed.
pub(crate) fn written_by<'a>(expr: &'a str, writer: &Scope) -> std::borrow::Cow<'a, str> {
    if !crate::text::contains_any_ci(expr, WHO) {
        return expr.into();
    }
    let Ok(mut e) = crate::parsed::expression(expr) else { return expr.into() }; // (one that doesn't parse was refused as it was made)
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if who_word(x).is_some() {
            *x = Expr::Value(Value::SingleQuotedString(crate::pg_catalog::speaker(writer)).into());
        }
        ControlFlow::<()>::Continue(())
    });
    crate::text::print(&e).into()
}

/// The word of who asks (`WHO`) that `e` is, for what keeps a table's expressions (`written_by`, `rules::who_asks`).
pub(crate) fn who_word(e: &Expr) -> Option<String> { current_word(e, true).filter(|w| WHO.contains(&w.as_str())) }

/// What a `current_*` word is in `path`: the schema for `current_schema`, who is asking for `current_user` and its
/// kind (the scope's asker, 12-21 audit M4, by the name it speaks under: `pg_catalog::speaker`), else the database, as text.
fn current_value(path: &Path, word: &str, scope: &Scope) -> Expr {
    let value = match word {
        "current_schema" => path.schema().to_string(),
        w if WHO.contains(&w) => crate::pg_catalog::speaker(scope),
        _ => path.database().to_string(),
    };
    Expr::Value(Value::SingleQuotedString(value).into())
}

/// A select's `current_*` written as a column on its own keeps its word as its name (`SELECT current_user` is a
/// column `current_user`, as in Postgres), once it is a value.
fn named_currents(s: &mut ast::Select, who: bool) {
    for item in s.projection.iter_mut() {
        if let ast::SelectItem::UnnamedExpr(e) = item {
            if let Some(w) = current_word(e, who) {
                *item = ast::SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::new(w) };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn world(names: &[(Fam, &str, &str)], schemas: &[(&str, &str)]) -> World {
        World {
            names: names.iter().map(|(f, d, n)| (*f, d.to_string(), n.to_string())).collect(),
            schemas: schemas.iter().map(|(d, s)| (d.to_string(), s.to_string())).collect(),
        }
    }

    /// The path a session of this lake has: `super::parse`, in the database a session begins in.
    fn parse(here: &str, text: &str) -> Path { super::parse(here, here, text) }

    fn rewrite(path: &Path, w: &World, sql: &str) -> String { rewrite_as(path, w, sql, &Scope::nothing()) }

    /// `rewrite`, as a session whose asker is `scope` (`current_word` asks it which door, `unattached` its branch).
    fn rewrite_as(path: &Path, w: &World, sql: &str, scope: &Scope) -> String {
        let mut stmts = parse_text(sql).expect("the statement parses").0;
        apply(path, &HashSet::new(), w, &mut stmts, scope);
        stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join(";\n")
    }

    /// Under `USE` of another database, a statement on a schema, or one that drops or changes a routine or a type that
    /// database hasn't, would name this lake's (its name isn't placed): it is found by its head wherever it is in the
    /// text, and nothing else is.
    #[test]
    fn an_unplaced_change_is_found_by_its_head() {
        for (sql, what, kind) in [
            ("DROP SCHEMA s CASCADE", "DROP SCHEMA", "schemas"),
            ("drop  schema if exists s", "DROP SCHEMA", "schemas"),
            ("CREATE SCHEMA s", "CREATE SCHEMA", "schemas"),
            ("ALTER SCHEMA s RENAME TO t", "ALTER SCHEMA", "schemas"),
            ("COMMENT ON SCHEMA s IS 'x'", "COMMENT ON SCHEMA", "schemas"),
            ("GRANT USAGE ON SCHEMA s TO r", "a grant on a schema", "schemas"),
            ("REVOKE SELECT ON ALL TABLES IN SCHEMA s FROM r", "a grant on a schema", "schemas"),
            ("SELECT 1; DROP SCHEMA s CASCADE", "DROP SCHEMA", "schemas"),
            ("-- a note\n/* and more */ DROP SCHEMA s", "DROP SCHEMA", "schemas"),
            ("DROP FUNCTION f", "DROP FUNCTION", "functions"),
            ("drop function if exists f(int)", "DROP FUNCTION", "functions"),
            ("DROP MACRO m", "DROP MACRO", "functions"),
            ("DROP MACRO TABLE m", "DROP MACRO", "functions"),
            ("DROP PROCEDURE p", "DROP PROCEDURE", "functions"),
            ("ALTER FUNCTION f RENAME TO g", "ALTER FUNCTION", "functions"),
            ("COMMENT ON MACRO m IS 'x'", "COMMENT ON FUNCTION", "functions"),
            ("DROP TYPE ty", "DROP TYPE", "types"),
            ("ALTER TYPE ty ADD VALUE 'c'", "ALTER TYPE", "types"),
            ("COMMENT ON TYPE ty IS 'x'", "COMMENT ON TYPE", "types"),
            ("SELECT 1; drop type ty", "DROP TYPE", "types"),
        ] {
            assert_eq!(unplaced_change(sql), Some((what, kind)), "{sql}");
        }
        for sql in [
            "SELECT * FROM t", "DROP TABLE s.t", "CREATE TABLE schema_x (a INT)", "SELECT 'drop schema' AS a", "GRANT SELECT ON t TO r",
            "CREATE VIEW v AS SELECT schema_name FROM information_schema.schemata", "ALTER TABLE t ALTER COLUMN a TYPE BIGINT", "SELECT m(1) AS drop_macro",
            "CREATE MACRO m(a) AS a + 1", "CREATE TYPE ty AS ENUM ('a')", "DROP TABLE type_x", "SELECT 'drop function f'",
        ] {
            assert_eq!(unplaced_change(sql), None, "{sql}");
        }
        assert!(in_other("DROP SCHEMA", "schemas", "br").starts_with("DROP SCHEMA under USE of br: br is an attached lake, whose schemas are changed"));
    }

    /// A view's clauses the parser doesn't take leave its statement to the path as any other's: its name and its query's
    /// tables, the tasks it follows and the tables its FOREIGN KEYs refer to (`view_clauses.rs`).
    #[test]
    fn a_view_is_placed_whatever_its_clauses() {
        let (p, w) = (parse("lake", "crm"), World::default());
        let made = |sql: &str| match crate::write::parse(&rewrite(&p, &w, sql)) {
            Some(crate::write::Stmt::Ddl(mut d)) if d.len() == 1 => d.remove(0),
            _ => panic!("{sql}: not one DDL statement"),
        };
        for (clauses, said) in [("", 0), (" SCHEDULE '1 hour'", 1), (" (PRIMARY KEY (id))", 1), (" (CHECK (id > 0) ON VIOLATION DROP ROW) SCHEDULE '1 hour'", 2), (" (PRIMARY KEY (id) NOT ENFORCED)", 1), (" (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at)", 3)] {
            let ddl::Ddl::CreateMaterialized { name, sql, options, .. } = made(&format!("CREATE MATERIALIZED VIEW v{clauses} AS SELECT id FROM t")) else { panic!("{clauses}") };
            assert_eq!((name.as_str(), sql.as_str(), options.len()), ("crm.v", "SELECT id FROM crm.t", said), "{clauses}: {options:?}");
        }
        let ddl::Ddl::CreateMaterialized { name, sql, options, .. } = made("CREATE MATERIALIZED VIEW v AFTER load, etl.prep AS SELECT m, count(*) AS n FROM t GROUP BY m EMIT FINAL") else { panic!("a view") };
        assert_eq!((name.as_str(), sql.as_str()), ("crm.v", "SELECT m, count(*) AS n FROM crm.t GROUP BY m"));
        assert_eq!((options["after"].as_str(), options["emit"].as_str()), ("crm.load, etl.prep", "final"));
        let ddl::Ddl::CreateView { name, facts, .. } = made("CREATE VIEW v (FOREIGN KEY (id) REFERENCES t (id) NOT ENFORCED) AS SELECT id FROM t") else { panic!("a view") };
        assert_eq!((name.as_str(), facts.unwrap()[0].references.clone()), ("crm.v", Some(("crm.t".to_string(), vec!["id".to_string()]))));
    }

    #[test]
    fn parses_search_paths() {
        assert_eq!(parse("lake", r#""$user", public"#), Path::plain("lake"));
        assert_eq!(parse("lake", "").entries, Path::plain("lake").entries);
        assert_eq!(parse("lake", "crm, public").entries, vec![("lake".to_string(), "crm".to_string()), ("lake".to_string(), "public".to_string())]);
        assert_eq!(parse("lake", "dev.sales").entries, vec![("dev".to_string(), "sales".to_string())]);
        assert_eq!(parse("lake", r#""My Crm""#).entries, vec![("lake".to_string(), "My Crm".to_string())]);
        assert_eq!(parse("lake", "CRM").entries, vec![("lake".to_string(), "crm".to_string())]);
    }

    /// In a session of another database, a schema alone is that database's and a path of none its public, as it is Postgres's own
    /// there; a database is left by its name alone.
    #[test]
    fn a_paths_schemas_are_the_sessions_databases() {
        for (text, entries) in [
            ("", "dev.public"),
            (r#""$user""#, "dev.public"),
            ("public", "dev.public"),
            (r#""$user", public"#, "dev.public"),
            ("app", "dev.app"),
            ("app, public", "dev.app dev.public"),
            ("lake.crm, app", "lake.crm dev.app"),
            ("other.sales", "other.sales"),
        ] {
            let path = super::parse("lake", "dev", text);
            assert_eq!(path.entries.iter().map(|(d, s)| format!("{d}.{s}")).collect::<Vec<_>>().join(" "), entries, "{text}");
            assert_eq!(path.here, "lake", "{text}");
        }
        // (a dump sets it to nothing, and names each table with its schema)
        let (none, w) = (super::parse("lake", "dev", ""), world(&[], &[("dev", "public"), ("dev", "app"), ("lake", "public"), ("lake", "crm")]));
        for (sql, said) in [
            ("CREATE TABLE public.t (id INT)", "CREATE TABLE dev.public.t (id INT)"),
            ("CREATE TABLE t (id INT)", "CREATE TABLE dev.public.t (id INT)"),
            ("INSERT INTO app.t SELECT * FROM public.u", "INSERT INTO dev.app.t SELECT * FROM dev.public.u"),
            ("CREATE TABLE crm.t (id INT)", "CREATE TABLE dev.crm.t (id INT)"), // (dev has no schema crm, and says so; this lake's isn't meant)
            ("SELECT current_database(), current_schema()", "SELECT 'dev' AS current_database, 'public' AS current_schema"),
        ] {
            assert_eq!(rewrite(&none, &w, sql), said);
        }
    }

    /// Each name a head marks, in a statement the parser doesn't read: what it makes or changes first, then what else it names.
    #[test]
    fn a_heads_names_are_found_whatever_follows_them() {
        for (list, sql, want) in [
            (&HEADS, "copy into t from 's3://b/x/*.csv'", "t"),
            (&HEADS, "ALTER SEQUENCE IF EXISTS s OWNED BY \"T\" . id", "s,\"T\""),
            (&HEADS, "ALTER SEQUENCE a.s RESTART WITH 5", "a.s"),
            (&HEADS, "ALTER SEQUENCE s OWNED BY NONE", "s"),
            (&HEADS, "ALTER SHARE acme ADD TABLE t PARTITION (c = 'x') AS u.t", "t"),
            (&HEADS, "EXECUTE TASK tk (day => 1)", "tk"),
            (&HEADS, "REFRESH MATERIALIZED VIEW CONCURRENTLY m", "m"),
            (&LATE, "CREATE SEQUENCE s START WITH 100 INCREMENT BY 10", "s"),
            (&LATE, "CREATE OR REPLACE SEQUENCE s START 7 OWNED BY a.t.id CYCLE", "s,a.t"),
            (&LATE, "CREATE EXTERNAL TABLE IF NOT EXISTS e (id INT) STORED AS CSV LOCATION 'x'", "e"),
            (&LATE, "CREATE OR REPLACE UNBOUNDED EXTERNAL TABLE e (id INT) LOCATION 'x'", "e"),
            (&LATE, "CREATE TABLE IF NOT EXISTS c SHALLOW CLONE a.t", "c,a.t"),
            (&LATE, "CREATE TABLE c (t TEXT DEFAULT 'shallow clone x')", "c"),
            (&LATE, "CREATE TEMP TABLE c (id INT) TTL 1", ""), // (the session's: no schema's)
        ] {
            let m = list.iter().find_map(|(re, ..)| re.captures(sql));
            let names = m.map(|m| m.iter().skip(1).flatten().map(|g| g.as_str().to_string()).collect::<Vec<_>>().join(",")).unwrap_or_default();
            assert_eq!(names, want, "{sql}");
        }
    }

    /// On a path of two databases a name is said in full wherever it is found, so a text placed twice (the Postgres door's, by the
    /// front) is as it was placed once, though the session's database has a schema of the name, as a clone of this lake has them all.
    #[test]
    fn a_text_placed_twice_is_as_placed_once() {
        let path = super::parse("lake", "dev", "app, lake.crm, lake.public");
        let has = [(Fam::Relation, "dev", "app.t"), (Fam::Relation, "lake", "crm.u"), (Fam::Relation, "lake", "v"), (Fam::Routine, "lake", "f")];
        for schemas in [&[("dev", "app"), ("lake", "crm")][..], &[("dev", "app"), ("dev", "crm"), ("lake", "crm")]] {
            let w = world(&has, schemas);
            let once = rewrite(&path, &w, "SELECT f(t.id) FROM t, u, v");
            assert_eq!(once, "SELECT lake.public.f(t.id) FROM dev.app.t, lake.crm.u, lake.public.v");
            assert_eq!(rewrite(&path, &w, &once), once);
        }
        // (a schema of this lake's that the path itself names is read by its name, where the session's database has none)
        assert_eq!(rewrite(&path, &world(&has, &[("dev", "app"), ("lake", "crm")]), "SELECT * FROM crm.u"), "SELECT * FROM crm.u");
    }

    #[test]
    fn prefixes() {
        let p = parse("lake", "crm, public");
        assert_eq!(p.prefix(&p.entries[0]), vec!["crm".to_string()]);
        assert!(p.prefix(&p.entries[1]).is_empty());
        assert_eq!(parse("lake", "dev.public").prefix(&("dev".into(), "public".into())), vec!["dev".to_string(), "public".to_string()]);
    }

    #[test]
    fn resolves_names() {
        let single = parse("lake", "crm");
        let none = world(&[], &[]);
        assert_eq!(resolve(&single, &none, Fam::Relation, &["t".to_string()], false), Some(vec!["crm".to_string()]));
        assert_eq!(resolve(&single, &none, Fam::Routine, &["f".to_string()], false), None); // (a routine nothing has stays as written)
        let with_f = world(&[(Fam::Routine, "lake", "crm.f")], &[]);
        assert_eq!(resolve(&single, &with_f, Fam::Routine, &["f".to_string()], false), Some(vec!["crm".to_string()]));

        let two = parse("lake", "crm, public");
        let in_second = world(&[(Fam::Relation, "lake", "t")], &[]);
        assert_eq!(resolve(&two, &in_second, Fam::Relation, &["t".to_string()], false), Some(vec![]), "public's t is the one meant");
        let in_first = world(&[(Fam::Relation, "lake", "t"), (Fam::Relation, "lake", "crm.t")], &[]);
        assert_eq!(resolve(&two, &in_first, Fam::Relation, &["t".to_string()], false), Some(vec!["crm".to_string()]));
        assert_eq!(resolve(&two, &none, Fam::Relation, &["new".to_string()], true), Some(vec!["crm".to_string()]), "a new name goes first");
        assert_eq!(resolve(&two, &none, Fam::Relation, &["gone".to_string()], false), Some(vec!["crm".to_string()]), "a missing table is named in the first place");

        let other = parse("lake", "dev.public");
        let dev = world(&[], &[("dev", "sales")]);
        assert_eq!(resolve(&other, &dev, Fam::Relation, &["sales".to_string(), "u".to_string()], false), Some(vec!["dev".to_string()]));
        assert_eq!(resolve(&other, &dev, Fam::Relation, &["s".to_string(), "u".to_string()], false), None, "not a schema of dev: it may be lake.table");
        let ours = world(&[], &[("dev", "sales"), ("lake", "crm")]);
        assert_eq!(resolve(&other, &ours, Fam::Relation, &["crm".to_string(), "u".to_string()], true), Some(vec!["dev".to_string()]), "dev has no crm: never this lake's");
        assert_eq!(resolve(&other, &ours, Fam::Routine, &["crm".to_string(), "f".to_string()], false), None, "a function is this lake's alone");
        assert_eq!(resolve(&single, &dev, Fam::Relation, &["sales".to_string(), "u".to_string()], false), None, "this lake's own: left as written");
    }

    #[test]
    fn writes_names_into_statements() {
        let crm = parse("lake", "crm");
        let none = world(&[], &[]);
        let joined = rewrite(&crm, &none, "SELECT * FROM t JOIN s.u ON t.a = u.a");
        assert!(joined.contains("FROM crm.t JOIN s.u") && joined.contains("ON t.a = u.a"), "{joined}"); // (s.u is this lake's schema s, not the path's: left as written)
        assert!(rewrite(&crm, &none, "INSERT INTO t SELECT * FROM u").starts_with("INSERT INTO crm.t SELECT * FROM crm.u"));
        assert!(rewrite(&crm, &none, "CREATE TEMP TABLE x AS SELECT * FROM t").contains("CREATE TEMPORARY TABLE x AS SELECT * FROM crm.t"));
        assert!(rewrite(&crm, &none, "WITH t AS (SELECT 1 AS a) SELECT * FROM t").contains("FROM t"), "a CTE is no table");
        let s = rewrite(&crm, &none, "SELECT nextval('s'), current_schema(), current_database()");
        assert!(s.contains("'crm.s'") && s.contains("'crm'") && s.contains("'lake'"), "{s}");
        assert!(rewrite(&crm, &none, "SELECT * FROM pondra_at(t, version => 3)").contains("pondra_at(crm.t"));
        assert!(rewrite(&crm, &none, "SELECT * FROM pg_class").contains("FROM pg_class"));
        assert!(rewrite(&crm, &none, "SELECT * FROM 'data/x.csv' JOIN t USING (a)").contains("FROM 'data/x.csv' JOIN crm.t"), "a file is no table");
        let f = world(&[(Fam::Routine, "lake", "crm.f"), (Fam::Type, "lake", "crm.mood")], &[]);
        let s = rewrite(&crm, &f, "SELECT f(1), upper('x'), 'sad'::mood");
        assert!(s.contains("crm.f(1)") && s.contains("upper('x')") && s.contains("crm.mood"), "{s}");
        let two = parse("lake", "crm, public");
        let in_public = world(&[(Fam::Relation, "lake", "t")], &[]);
        assert_eq!(rewrite(&two, &in_public, "SELECT * FROM t"), "SELECT * FROM t");
        // (an index is made in its table's schema, whatever the path: its own name stays as written)
        assert!(rewrite(&crm, &none, "CREATE INDEX i ON s.t (a)").starts_with("CREATE INDEX i ON s.t"));
        assert!(rewrite(&crm, &none, "CREATE INDEX i ON t (a)").starts_with("CREATE INDEX i ON crm.t"));
    }

    /// A WITH's name is a table's still in its own query and those before it, as in Postgres, which reads the table there; in a
    /// WITH RECURSIVE it is the WITH's throughout.
    #[test]
    fn a_withs_name_is_a_tables_until_its_query_ends() {
        let crm = parse("lake", "crm");
        for (sql, said) in [
            ("WITH t AS (SELECT * FROM t) SELECT * FROM t", "WITH t AS (SELECT * FROM crm.t) SELECT * FROM t"),
            ("WITH a AS (SELECT * FROM b), b AS (SELECT * FROM a) SELECT * FROM a, b", "WITH a AS (SELECT * FROM crm.b), b AS (SELECT * FROM a) SELECT * FROM a, b"),
            ("WITH t AS (SELECT * FROM t WHERE a IN (SELECT a FROM t)) SELECT * FROM t WHERE a IN (SELECT a FROM t)",
                "WITH t AS (SELECT * FROM crm.t WHERE a IN (SELECT a FROM crm.t)) SELECT * FROM t WHERE a IN (SELECT a FROM t)"),
            ("SELECT * FROM t WHERE a IN (WITH t AS (SELECT 1 AS a) SELECT a FROM t)", "SELECT * FROM crm.t WHERE a IN (WITH t AS (SELECT 1 AS a) SELECT a FROM t)"),
            ("WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t, u", "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t, crm.u"),
        ] {
            assert_eq!(rewrite(&crm, &world(&[], &[]), sql), said);
        }
    }

    /// A function of the path's is placed in a FROM as it is in an expression, one nothing on the path has is left as written, a
    /// sequence is placed however its name is written, and so is the table whose changes are read.
    #[test]
    fn a_function_in_a_from_and_a_sequence_by_regclass_are_placed() {
        let crm = parse("lake", "crm");
        let has = world(&[(Fam::Routine, "lake", "crm.bigs")], &[]);
        for (sql, said) in [
            ("SELECT * FROM bigs(3) AS b, others(1, 2)", "SELECT * FROM crm.bigs(3) AS b, others(1, 2)"),
            ("SELECT * FROM t WHERE a IN (SELECT id FROM bigs(3))", "SELECT * FROM crm.t WHERE a IN (SELECT id FROM crm.bigs(3))"),
            ("SELECT nextval('s'::regclass), currval('s')", "SELECT nextval('crm.s'::REGCLASS), currval('crm.s')"),
            ("SELECT pg_catalog.setval('s', 3, true)", "SELECT pg_catalog.setval('crm.s', 3, true)"), // (as a dump says it)
            ("SELECT id FROM changes(t), changes('u'), changes(public.t)", "SELECT id FROM changes(crm.t), changes('crm.u'), changes(public.t)"),
        ] {
            assert_eq!(rewrite(&crm, &has, sql), said);
        }
    }

    /// What a stored text names of public is said in full to a session it is hidden from, and only that: with no path, all of it, and with
    /// crm first, what crm has one of the name of. As Postgres 16 says the same views (which takes `crm.` off too, where crm is first).
    #[test]
    fn a_stored_text_says_in_full_what_the_path_hides() {
        let scope = Scope::nothing();
        let has = [(Fam::Relation, "public", "t"), (Fam::Relation, "crm", "t"), (Fam::Relation, "public", "u"), (Fam::Routine, "public", "twice"), (Fam::Routine, "crm", "twice"),
            (Fam::Routine, "public", "bigs"), (Fam::Type, "public", "t")];
        let said = |schemas: &[&str], sql: &str| {
            let visible = Visible::new(schemas.iter().map(|s| s.to_string()).collect(), has.iter().copied());
            let world = world(&[(Fam::Routine, "lake", "twice"), (Fam::Routine, "lake", "bigs")], &[]);
            Whole { path: Path::plain("lake"), skip: HashSet::new(), world, visible: &visible, scope: &scope }.said(sql, false)
        };
        for (sql, none, crm_first) in [
            ("SELECT twice(id) FROM t", "SELECT public.twice(id) FROM public.t", "SELECT public.twice(id) FROM public.t"),
            ("SELECT id FROM bigs(3), u", "SELECT id FROM public.bigs(3), public.u", "SELECT id FROM bigs(3), u"),
            ("SELECT id FROM u WHERE id IN (SELECT max(id) FROM t)", "SELECT id FROM public.u WHERE id IN (SELECT max(id) FROM public.t)", "SELECT id FROM u WHERE id IN (SELECT max(id) FROM public.t)"),
            ("WITH t AS (SELECT * FROM t) SELECT id FROM t", "WITH t AS (SELECT * FROM public.t) SELECT id FROM t", "WITH t AS (SELECT * FROM public.t) SELECT id FROM t"),
            ("SELECT crm.twice(id) FROM crm.t", "SELECT crm.twice(id) FROM crm.t", "SELECT crm.twice(id) FROM crm.t"),
            ("SELECT id FROM lake.public.u, lake.crm.t", "SELECT id FROM public.u, crm.t", "SELECT id FROM public.u, crm.t"),
            ("SELECT nextval('u')", "SELECT nextval('public.u')", "SELECT nextval('u')"),
            ("SELECT id FROM u WHERE m <> 'sad'::VARCHAR", "SELECT id FROM public.u WHERE m <> 'sad'", "SELECT id FROM u WHERE m <> 'sad'"),
        ] {
            assert_eq!([said(&[], sql), said(&["crm", "public"], sql)], [none, crm_first], "{sql}");
        }
        // (one with no call, no cast and no subquery is an expression that names nothing)
        let visible = Visible::new(vec![], has.iter().copied());
        let whole = Whole { path: Path::plain("lake"), skip: HashSet::new(), world: world(&[(Fam::Routine, "lake", "twice")], &[]), visible: &visible, scope: &scope };
        for (e, said) in [("twice(3) + a", "public.twice(3) + a"), ("'it''s (twice)'", "'it''s (twice)'"), ("a > 0", "a > 0"), ("(SELECT max(a) FROM u)", "(SELECT max(a) FROM public.u)")] {
            assert_eq!(whole.expr(e), said);
        }
    }

    /// A name is its schema's alone unless an earlier schema has one of its own family by the name, and is said quoted where SQL
    /// needs it.
    #[test]
    fn a_name_is_hidden_behind_its_own_familys() {
        let has = [(Fam::Relation, "crm", "mood"), (Fam::Type, "public", "mood"), (Fam::Routine, "crm", "f"), (Fam::Routine, "public", "f"), (Fam::Type, "public", "Feel"), (Fam::Relation, "pg_temp_1", "t"), (Fam::Relation, "public", "t")];
        let visible = |schemas: &[&str]| Visible::new(schemas.iter().map(|s| s.to_string()).collect(), has.iter().copied());
        let (crm_first, none) = (visible(&["pg_temp_1", "crm", "public"]), visible(&["pg_temp_1"]));
        for (fam, schema, name, first, alone) in [
            (Fam::Type, "public", "mood", "mood", "public.mood"),
            (Fam::Routine, "public", "f", "public.f", "public.f"),
            (Fam::Routine, "crm", "f", "f", "crm.f"),
            (Fam::Type, "public", "Feel", "\"Feel\"", "public.\"Feel\""),
            (Fam::Relation, "public", "t", "public.t", "public.t"), // (a session's temporary table comes before every schema's)
            (Fam::Relation, "pg_temp_1", "t", "t", "t"),
        ] {
            assert_eq!([crm_first.said(fam, schema, name), none.said(fam, schema, name)], [first, alone], "{fam:?} {schema}.{name}");
        }
    }

    /// What a stored text names, as `pg_depend` lists it: the tables behind a WITH of their name among them, and functions in a FROM.
    #[test]
    fn a_stored_texts_names_are_its_tables_and_functions() {
        for (sql, named) in [
            ("SELECT twice(id) FROM t JOIN crm.u AS u ON u.id = t.id, bigs(3)", "Relation crm.u, Relation t, Routine bigs, Routine twice"),
            ("WITH t AS (SELECT * FROM t) SELECT id FROM t", "Relation t"),
            ("WITH big AS (SELECT id FROM t) SELECT id FROM big", "Relation t"),
            ("SELECT nextval('s'::regclass) + currval('crm.s')", "Relation crm.s, Relation s"),
            ("SELECT id FROM changes(t)", "Relation t, Routine changes"),
            ("INSERT INTO t SELECT * FROM u; UPDATE v SET a = 1", "Relation t, Relation u, Relation v"),
            ("return x + 1", ""),
        ] {
            assert_eq!(names(sql).iter().map(|(fam, name)| format!("{fam:?} {name}")).collect::<Vec<_>>().join(", "), named, "{sql}");
        }
    }

    #[test]
    fn names_a_statement_puts_by_their_use() {
        let crm = parse("lake", "crm");
        let none = world(&[], &[]);
        assert!(rewrite(&crm, &none, "CALL run('etl/orders.sql')").contains("run("), "run is no routine of the session's");
        assert!(rewrite(&crm, &none, "DROP TABLE t").contains("DROP TABLE crm.t"));
        assert!(rewrite(&crm, &none, "COMMENT ON COLUMN t.a IS 'x'").contains("crm.t.a"));
        assert!(rewrite(&crm, &none, "TRUNCATE TABLE t").contains("TRUNCATE TABLE crm.t"));
        assert_eq!(rewrite(&crm, &none, "LOCK TABLE t, ONLY s.u IN ACCESS SHARE MODE"), "LOCK TABLE crm.t, ONLY s.u IN ACCESS SHARE MODE");
        assert!(rewrite(&crm, &none, "SHOW COLUMNS FROM t").contains("crm.t"), "SHOW COLUMNS names its table");
        // (a FOREIGN KEY's parent is placed as a table's name is: under the path, where the path has it)
        let has = world(&[(Fam::Relation, "lake", "crm.customers")], &[]);
        assert!(rewrite(&crm, &has, "CREATE TABLE orders (c INT REFERENCES customers NOT ENFORCED)").contains("REFERENCES crm.customers"), "a column's parent");
        assert!(rewrite(&crm, &has, "CREATE TABLE orders (c INT, FOREIGN KEY (c) REFERENCES customers (id) NOT ENFORCED)").contains("REFERENCES crm.customers"), "a table's parent");
        assert!(rewrite(&crm, &has, "ALTER TABLE orders ADD FOREIGN KEY (c) REFERENCES customers (id) NOT ENFORCED").contains("REFERENCES crm.customers"), "ALTER's parent");
        assert!(rewrite(&crm, &has, "ALTER TABLE orders ADD COLUMN d INT REFERENCES customers NOT ENFORCED").contains("REFERENCES crm.customers"), "an added column's parent");
        // (and a column's type, made with its table, added to it or changed)
        let has = world(&[(Fam::Type, "lake", "crm.mood")], &[]);
        for sql in ["CREATE TABLE t (m mood)", "ALTER TABLE t ADD COLUMN m mood", "ALTER TABLE t ALTER COLUMN m TYPE mood"] {
            assert_eq!(rewrite(&crm, &has, sql), sql.replace("TABLE t", "TABLE crm.t").replace(" mood", " crm.mood"), "{sql}");
        }
    }

    #[test]
    fn keeps_a_views_current_names_for_its_readers() {
        let crm = parse("lake", "crm");
        let none = world(&[], &[]);
        let v = rewrite(&crm, &none, "CREATE VIEW v AS SELECT current_schema() AS s FROM t");
        assert!(v.contains("CREATE VIEW crm.v") && v.contains("FROM crm.t") && v.contains("current_schema()"), "{v}");
        let m = rewrite(&crm, &none, "CREATE MATERIALIZED VIEW m AS SELECT current_schema() AS s");
        assert!(m.contains("'crm'") && !m.contains("current_schema"), "a materialized view computes its rows now: {m}");
        assert!(rewrite(&crm, &none, "SELECT current_schema() AS s").contains("'crm'"));
        let two = rewrite(&crm, &none, "CREATE VIEW v AS SELECT current_schema() AS s; SELECT current_schema() AS s");
        assert!(two.contains("SELECT 'crm' AS s"), "the view's flag ends with its statement: {two}");
        // (a macro's and a SQL function's body are their callers': current_schema() stays; a macro with no parameters
        // is written back with its `()`, so the text parses again)
        let m = rewrite(&crm, &none, "CREATE MACRO sch() AS current_schema(); SELECT current_schema() AS s");
        assert!(m.contains("sch() AS current_schema()") && m.contains("SELECT 'crm' AS s"), "{m}");
        assert!(parse_text(&m).is_some(), "{m}");
        let f = rewrite(&crm, &none, "CREATE FUNCTION f() RETURNS VARCHAR RETURN current_schema()");
        assert!(f.contains("current_schema()") && !f.contains("'crm'"), "{f}");
    }

    #[test]
    fn reads_a_stored_views_current_names_as_its_reader() {
        let crm = parse("lake", "crm");
        let kept = currents_of(&crm, "CREATE VIEW v AS SELECT current_schema() AS s; CREATE MACRO m() AS current_schema(); SELECT current_schema() AS s", &Scope::nothing());
        assert!(kept.matches("current_schema()").count() == 2 && kept.contains("SELECT 'crm' AS s"), "a view's and a macro's are their readers': {kept}");
        let s = currents_of(&crm, "SELECT current_schema() AS s, current_database() AS d FROM crm.t", &Scope::nothing());
        assert!(s.contains("'crm'") && s.contains("'lake'") && s.contains("crm.t"), "{s}");
        assert_eq!(currents_of(&crm, "SELECT 1 AS one", &Scope::nothing()), "SELECT 1 AS one");
    }

    #[test]
    fn says_who_is_asking_as_postgres_does() {
        let crm = parse("lake", "crm");
        let none = world(&[], &[]);
        // (nobody signed in: `pondra`, as the Postgres port says it; a column on its own is named by its word)
        assert_eq!(rewrite(&crm, &none, "SELECT current_user, session_user AS s, current_role"), "SELECT 'pondra' AS current_user, 'pondra' AS s, 'pondra' AS current_role");
        // (who asks is the scope's asker: 12-21 audit M4)
        let ann = crate::auth::Principal { name: "ann".into(), door: "http", ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
        assert_eq!(rewrite_as(&crm, &none, "SELECT a FROM t WHERE owner = current_user", &ann.scope), "SELECT a FROM crm.t WHERE owner = 'ann'");
        assert_eq!(rewrite(&crm, &none, "SELECT current_schema(), current_database()"), "SELECT 'crm' AS current_schema, 'lake' AS current_database");
        // (a view's is its reader's, as its current_schema() is; a bare `user` is a column's name)
        let v = rewrite(&crm, &none, "CREATE VIEW mine AS SELECT a FROM t WHERE owner = current_user");
        assert!(v.contains("owner = current_user"), "{v}");
        let read = currents_of(&crm, "SELECT a FROM t WHERE owner = current_user", &ann.scope);
        assert!(read.contains("owner = 'ann'"), "{read}");
        assert!(rewrite(&crm, &none, "SELECT user FROM t").contains("SELECT user FROM crm.t"));
        // (on the Postgres door `current_user` is left to Postgres's own, as its catalog says it: `current_word`)
        let port = crate::auth::Principal { door: "postgres", ..crate::auth::Principal::of(crate::auth::Role::Admin) }.asking().scope;
        let kept = rewrite_as(&crm, &none, "SELECT current_user, current_schema()", &port);
        assert_eq!(kept, "SELECT current_user, 'crm' AS current_schema", "the port says its sign-in's name (pg_catalog::rewrite)");
        // (but in a stored text, or a macro's body once it is written in, which that rewrite never sees)
        assert_eq!(currents_of(&crm, "SELECT a FROM t WHERE owner = current_user", &port), "SELECT a FROM t WHERE owner = 'admin'");
    }

    /// What a statement stores for others keeps the words of who asks, and what it works out now has them written in.
    #[test]
    fn what_is_stored_keeps_who_asks() {
        let (crm, none) = (parse("lake", "crm"), world(&[], &[]));
        for sql in ["CREATE TABLE t (id INT, who TEXT DEFAULT current_user)", "CREATE TABLE t (id INT, who TEXT, CHECK (who = session_user))", "ALTER TABLE t ADD COLUMN who TEXT DEFAULT current_role",
            "ALTER TABLE t ALTER COLUMN who SET DEFAULT current_user", "ALTER TABLE t ADD CONSTRAINT c CHECK (who = current_user)", "CREATE MACRO me() AS current_user", "CREATE FUNCTION me() RETURNS TEXT RETURN current_user",
            "CREATE PROCEDURE note AS BEGIN INSERT INTO log VALUES (current_user); DELETE FROM log WHERE who <> current_user; END"] {
            let kept = rewrite(&crm, &none, sql);
            assert!(!kept.contains("'pondra'") && WHO.iter().any(|w| kept.contains(w)), "{kept}");
        }
        for sql in ["CREATE TABLE t AS SELECT current_user AS who", "CREATE TEMP TABLE t (who TEXT DEFAULT current_user)", "ALTER TABLE t ALTER COLUMN who TYPE TEXT USING coalesce(who, current_user)",
            "CREATE MATERIALIZED VIEW m AS SELECT a FROM t WHERE owner = current_user", "INSERT INTO t VALUES (current_user)", "CREATE TABLE t (who TEXT DEFAULT current_user); SELECT current_user"] {
            assert!(rewrite(&crm, &none, sql).contains("'pondra'"), "{sql}");
        }
        // (the place's words are written into a table's DEFAULT, as they were)
        assert!(rewrite(&crm, &none, "CREATE TABLE t (s TEXT DEFAULT current_schema())").contains("DEFAULT 'crm'"));
    }

    #[test]
    fn current_word_depends_on_the_door_the_scope_came_by() {
        let crm = parse("lake", "crm");
        let none = world(&[], &[]);
        let port = crate::auth::Principal { door: "postgres", ..crate::auth::Principal::of(crate::auth::Role::Admin) }.asking().scope;
        let node = crate::auth::Principal { door: "http", ..crate::auth::Principal::of(crate::auth::Role::Admin) }.asking().scope;
        assert!(port.on_postgres() && !node.on_postgres());
        assert_eq!(rewrite_as(&crm, &none, "SELECT current_user", &port), "SELECT current_user", "the port's own");
        assert_eq!(rewrite_as(&crm, &none, "SELECT current_user", &node), "SELECT 'admin' AS current_user", "another door's: the scope's asker");
        assert_eq!(rewrite_as(&crm, &none, "SELECT current_user", &crate::rights::Scope::everything()), "SELECT 'pondra' AS current_user", "no one's: pondra");
        assert_eq!(rewrite_as(&crm, &none, "SELECT current_user", &crate::auth::Principal::node().scope), "SELECT 'pondra' AS current_user", "the node's own: pondra, as its writes are stamped");
        assert_eq!(rewrite_as(&crm, &none, "SELECT current_schema()", &port), "SELECT 'crm' AS current_schema", "the schema is the path's on every door");
    }

    #[test]
    fn shows_the_path() {
        assert_eq!(crate::set::show("show search_path;").as_deref(), Some("SELECT 'public' AS search_path")); // (no session here: public)
        assert_eq!(crate::set::show("SHOW datafusion.execution.batch_size"), None);
        assert_eq!(crate::set::show("SHOW TIMEZONE"), None);
        assert_eq!(crate::set::show("SHOW TABLES"), None);
    }

    #[test]
    fn sets_schemas_with_set_schema() {
        assert_eq!(set_schema("SET SCHEMA 'crm';"), Some("crm".to_string()));
        assert_eq!(set_schema("set schema dev.sales"), Some("dev.sales".to_string()));
        assert_eq!(set_schema("SET search_path TO crm"), None);
        assert!(is_use("  use crm"));
        assert!(!is_use("SELECT 1"));
        assert_eq!((quoted("crm"), quoted("My Crm"), quoted("default")), ("crm".to_string(), r#""My Crm""#.to_string(), r#""default""#.to_string()));
        // (a quote inside a name is doubled, and the text reads back as the same schema)
        assert_eq!(quoted("a\"b"), r#""a""b""#);
        assert_eq!(parse("lake", &quoted("a\"b")).entries, vec![("lake".to_string(), "a\"b".to_string())]);
        assert_eq!(qualified(&["a\"b".to_string(), "t".to_string()]), r#""a""b".t"#);
    }
}
