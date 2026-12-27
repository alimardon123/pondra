//! A database whose names ignore case (`catalog_collation = 'case_insensitive'`, as Azure SQL's CATALOG_COLLATION): `customerid`
//! finds `CustomerID`, and what is made keeps the spelling it was made with. Its value is the database's own, kept with its other
//! defaults (`ddl::FORMAT_DEFAULTS_KEY`); every other database reads its names as Postgres does. Here are the two settings
//! (`collation` is for text's own letters) and the names there are, whatever their case (`here`), which `ddl::resolve` and the
//! front's step (`as_stored`) ask.
use crate::codes::coded;
use crate::store::Lake;
use anyhow::{ensure, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

const NAMES: &str = "catalog_collation";
const TEXT: &str = "collation";

/// Whether `key` is one of the two, a database's alone.
pub(crate) fn is_key(key: &str) -> bool { [NAMES, TEXT].contains(&key) }

/// The two's rows of `pondra.settings`, as the names of the database the session is in were read last (a statement's front reads them first).
pub(crate) fn setting_rows(lake: &dyn std::any::Any) -> Vec<serde_json::Value> {
    let lake = lake.downcast_ref::<Lake>();
    let used = lake.and_then(used);
    let kept = used.as_deref().or(lake).and_then(|l| l.state::<Kept>().ok());
    let ignored = kept.is_some_and(|k| k.0.lock().unwrap().as_ref().is_some_and(|look| look.ignored));
    let row = |name: &str, value: &str, default: &str| {
        serde_json::json!({"name": name, "variable": null, "type": "text", "default_value": default, "value": value,
            "scope": "database", "change": "own", "who": "owner", "session": false})
    };
    vec![row(NAMES, if ignored { "case_insensitive" } else { "postgres" }, "postgres"), row(TEXT, "case_sensitive", "case_sensitive")]
}

/// `key`'s value as it is kept, or refused by name.
pub(crate) fn value(key: &str, value: &str) -> Result<String> {
    let takes: &[&str] = if key == NAMES { &["postgres", "case_insensitive"] } else { &["case_sensitive", "case_insensitive"] };
    let v = value.trim().to_lowercase();
    ensure!(takes.contains(&v.as_str()), coded("22023", format!("invalid value for parameter \"{key}\": \"{value}\": it takes {}", takes.join(" or "))));
    ensure!(
        key == NAMES || v == "case_sensitive",
        coded("0A000", format!("{key} = '{v}': text that ignores case isn't built yet: compare lower(x), or set {NAMES} = 'case_insensitive' for names alone"))
    );
    Ok(v)
}

/// Whether the lake's names ignore case.
async fn ignored(lake: &Lake) -> Result<bool> {
    let kept = lake.cat.get::<BTreeMap<String, String>>(crate::ddl::FORMAT_DEFAULTS_KEY).await?;
    Ok(kept.is_some_and(|kept| kept.get(NAMES).is_some_and(|v| v == "case_insensitive")))
}

/// A lake's schemas, tables and views, by their names in lower case, each with the spellings there are (one, once the setting is on).
#[derive(Default)]
struct Here {
    relations: HashMap<String, Vec<String>>,
    schemas: HashMap<String, Vec<String>>,
}

impl Here {
    fn relation(&self, name: &str) -> Option<&str> { spelt(&self.relations, name) }

    fn schema(&self, name: &str) -> Option<&str> { spelt(&self.schemas, name) }
}

/// The spelling of `name` among `names`: the exact one, or the only one there is.
fn spelt<'a>(names: &'a HashMap<String, Vec<String>>, name: &str) -> Option<&'a str> {
    let all = names.get(&name.to_lowercase())?;
    all.iter().find(|n| *n == name).or(all.first().filter(|_| all.len() == 1)).map(String::as_str)
}

/// A lake's names as the statement that runs sees them: `Here`'s, and those its session's open transaction made, renamed or
/// dropped (`txn::own_tables_in`), which the catalog doesn't tell yet.
pub(crate) struct Seen {
    here: Arc<Here>,
    made: Vec<String>,
    gone: Vec<String>,
}

impl Seen {
    /// `name` (a relation's, inside its lake) as it is stored; None where there is none.
    pub(crate) fn relation(&self, name: &str) -> Option<&str> {
        let made = || self.made.iter().find(|n| n.to_lowercase() == name.to_lowercase()).map(String::as_str);
        made().or_else(|| self.here.relation(name).filter(|n| !self.gone.iter().any(|g| g == n)))
    }

    /// A schema's name as it is stored.
    pub(crate) fn schema(&self, name: &str) -> Option<&str> { self.here.schema(name) }

    /// Every schema, as stored.
    pub(crate) fn schemas(&self) -> Vec<String> { self.here.schemas.values().flatten().cloned().collect() }
}

/// A lake's names at the last look.
struct Look {
    /// The commit they are as of (`Catalog::names`). None: a lake whose reads are of no one commit, whose names are read each time.
    at: Option<u64>,
    /// Whether they ignore case.
    ignored: bool,
    /// None: not asked for yet, where they don't.
    here: Option<Arc<Here>>,
}

#[derive(Default)]
pub(crate) struct Kept(Mutex<Option<Look>>);

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "names in any case";
    const ABOUT: &'static str = "a database's schemas, tables and views by their names in lower case, where its names ignore case";
    fn make() -> Self { Kept::default() }
}

/// The attached lake a statement's session is in (`USE`); None: the one it is run on.
fn used(lake: &Lake) -> Option<Arc<Lake>> {
    let (db, _) = crate::set::place();
    let db = db?;
    lake.attached.read().unwrap().iter().find(|(n, _)| *n == db).map(|(_, other)| other.clone())
}

/// Whether `lake`'s own names ignore case.
pub(crate) async fn ignores(lake: &Lake) -> Result<bool> { Ok(look(lake, false).await?.0) }

/// Whether a statement run on `lake` finds names in any letters, another database's too: as the database its session is in says.
pub(crate) async fn any(lake: &Lake) -> Result<bool> { ignores(used(lake).as_deref().unwrap_or(lake)).await }

/// `lake`'s names, to find each in any letters.
pub(crate) async fn names(lake: &Lake) -> Result<Seen> {
    let (_, here) = look(lake, true).await?;
    let (made, gone) = crate::txn::own_tables_in(lake);
    Ok(Seen { here: here.unwrap_or_default(), made, gone })
}

/// `names`; None where a statement run on `lake` reads them as Postgres does.
pub(crate) async fn here(lake: &Lake) -> Result<Option<Seen>> { Ok(if any(lake).await? { Some(names(lake).await?) } else { None }) }

/// `name`, a table's as a door is sent it, as the relation it finds is stored; as it is, where names are read as Postgres reads them.
pub(crate) async fn as_stored(lake: &Lake, name: String) -> Result<String> {
    if !any(lake).await? {
        return Ok(name);
    }
    if let Some(own) = crate::temp::in_any_letters(&name) {
        return Ok(own); // (the session's own, which hides the lake's of its name)
    }
    Ok(match crate::ddl::resolve(lake, &name).await {
        Ok((None, local)) => local,
        Ok((Some(_), local)) => format!("{}.{local}", name.split('.').next().unwrap_or_default()),
        Err(_) => name,
    })
}

/// The table or view of `lake` whose name is `name` in other letters, where its names ignore case; not one of `freed`, whose
/// names the statement gives up.
pub(crate) async fn alike_there(lake: &Lake, name: &str, freed: &[&str]) -> Result<Option<String>> {
    let seen = if ignores(lake).await? { names(lake).await? } else { return Ok(None) };
    Ok(seen.relation(name).filter(|there| *there != name && !freed.contains(there)).map(str::to_string))
}

/// The schema of `lake` whose name is `name` in other letters, where its names ignore case.
pub(crate) async fn schema_alike_there(lake: &Lake, name: &str) -> Result<Option<String>> {
    let seen = if ignores(lake).await? { names(lake).await? } else { return Ok(None) };
    Ok(seen.schema(name).filter(|there| *there != name).map(str::to_string))
}

/// `here`, of the database the statement's session is in.
pub(crate) async fn in_use(lake: &Lake) -> Result<Option<Seen>> {
    let used = used(lake);
    Ok(if any(lake).await? { Some(names(used.as_deref().unwrap_or(lake)).await?) } else { None })
}

/// `name`, which an UNDROP brings back, as the relation there is spells it, or else what is kept under `prefix` of a dropped one
/// (`<prefix><name>/<when>`), the exact spelling first, then the one dropped last; as it is, where there is neither, or where names
/// are read as Postgres reads them.
pub(crate) async fn undropped_as(lake: &Lake, prefix: &str, name: &str) -> Result<String> {
    let Some(here) = here(lake).await? else { return Ok(name.to_string()) };
    if let Some(there) = here.relation(name) {
        return Ok(there.to_string());
    }
    let kept = lake.cat.scan_raw(prefix, &crate::records::end(prefix)).await?;
    let dropped = || kept.keys().filter_map(|k| k[prefix.len()..].rsplit_once('/'));
    let last = || dropped().filter(|(n, _)| crate::as_stored::same(n, name)).max_by_key(|(_, when)| *when);
    Ok(dropped().find(|(n, _)| *n == name).or_else(last).map_or(name, |(n, _)| n).to_string())
}

/// Whether the lake's names ignore case, and the names its catalog tells: where they do, or are `asked` for all the same.
async fn look(lake: &Lake, asked: bool) -> Result<(bool, Option<Arc<Here>>)> {
    let kept = lake.state::<Kept>()?;
    // (read before the names are: a commit in between makes them older than they are, never newer)
    let at = lake.cat.version().map(|_| lake.cat.names());
    if let Some(last) = kept.0.lock().unwrap().as_ref().filter(|last| at.is_some() && last.at == at && (last.here.is_some() || !(last.ignored || asked))) {
        return Ok((last.ignored, last.here.clone()));
    }
    let ignored = ignored(lake).await?;
    let here = if ignored || asked { Some(Arc::new(read(lake).await?)) } else { None };
    *kept.0.lock().unwrap() = Some(Look { at, ignored, here: here.clone().filter(|_| at.is_some()) });
    Ok((ignored, here))
}

async fn read(lake: &Lake) -> Result<Here> {
    let mut here = Here::default();
    let put = |to: &mut HashMap<String, Vec<String>>, name: &str| to.entry(name.to_lowercase()).or_default().push(name.to_string());
    put(&mut here.schemas, crate::text::PUBLIC);
    for prefix in ["ns/", "t/", "q/"] {
        for key in lake.cat.scan_raw(prefix, &crate::records::end(prefix)).await?.keys() {
            let name = &key[prefix.len()..];
            match prefix {
                "ns/" => put(&mut here.schemas, name),
                _ if name.contains('$') => {} // (kept beside a table, and named by no statement)
                _ => put(&mut here.relations, name),
            }
        }
    }
    Ok(here)
}

/// Every table's name with its columns'.
async fn columns(lake: &Lake, here: &Here) -> Result<Vec<(String, Vec<String>)>> {
    let mut out = vec![];
    for table in here.relations.values().flatten() {
        if let Some(meta) = lake.cat.meta(&crate::store::table_key(table)).await? {
            out.push((table.clone(), meta.cols().sql().map(|c| c.name.clone()).collect()));
        }
    }
    Ok(out)
}

/// What stands in the way of names that ignore case: each pair of schemas, of tables and views, and of a table's columns that
/// differ by case alone.
async fn alike(lake: &Lake) -> Result<Vec<String>> {
    let here = read(lake).await?;
    let mut out = vec![];
    for (what, names) in [("schemas", &here.schemas), ("tables", &here.relations)] {
        out.extend(names.values().filter(|n| n.len() > 1).map(|n| format!("{what} {}", n.join(" and "))));
    }
    for (table, names) in columns(lake, &here).await? {
        let mut columns: BTreeMap<String, Vec<String>> = BTreeMap::new();
        names.into_iter().for_each(|n| columns.entry(n.to_lowercase()).or_default().push(n));
        out.extend(columns.values().filter(|n| n.len() > 1).map(|n| format!("columns {} of {table}", n.join(" and "))));
    }
    out.sort();
    Ok(out)
}

/// What to tell where the setting is taken off (`now`, the database's defaults from here on): the names that need their quotes again.
pub(crate) async fn taken_off(lake: &Lake, now: &BTreeMap<String, String>) -> Result<Option<String>> {
    if now.get(NAMES).is_some_and(|v| v == "case_insensitive") || !ignored(lake).await? {
        return Ok(None);
    }
    let here = read(lake).await?;
    let capital = |n: &str| n != n.to_lowercase();
    let mut names: Vec<String> = here.schemas.values().chain(here.relations.values()).flatten().filter(|n| capital(n)).cloned().collect();
    for (table, columns) in columns(lake, &here).await? {
        names.extend(columns.iter().filter(|c| capital(c)).map(|c| format!("{table}.{c}")));
    }
    names.sort();
    let (n, some) = (names.len(), names.iter().take(5).cloned().collect::<Vec<_>>().join(", "));
    Ok((n > 0).then(|| format!("names are read as Postgres reads them from now on, and {n} with capitals need double quotes: {some}{}", if n > 5 { ", …" } else { "" })))
}

/// Refuses the setting where two names there would be one (55000), naming them, and moves the lake to the format it needs.
pub(crate) async fn settable(lake: &Lake, set: &BTreeMap<String, String>) -> Result<()> {
    if set.get(NAMES).is_none_or(|v| v != "case_insensitive") {
        return Ok(());
    }
    let alike = alike(lake).await?;
    ensure!(alike.is_empty(), coded("55000", format!("{NAMES} = 'case_insensitive': these differ by case alone, so rename one of each first: {}", alike.join("; "))));
    crate::format::require(lake, crate::format::ANY_CASE, "a database whose names ignore case").await.map_err(|e| coded("0A000", format!("{e:#}")))
}
