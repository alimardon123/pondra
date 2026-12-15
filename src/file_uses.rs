//! What a workspace file says it uses (step 12, A3): a skill, a prompt or a notebook lists the tables, views and measures it
//! depends on as its `upstream`, so `pondra.lineage` shows it downstream of them, and a DROP or a rename of one names the
//! file as a view's would. No new object: the file is the workspace's own (ADR-033), and the names are in its text. The key
//! is `upstream`, the word the governance design's lineage keys use (`upstream`/`downstream`, after the redesign).
//!
//! - A Markdown file says it in its front matter, a YAML block between `---` lines at its very top: `upstream:
//!   [sales.revenue, sales.orders]`, or `upstream: sales.revenue, sales.orders`. An Agent Skill's `SKILL.md` takes only the
//!   spec's keys there, so it says it in the spec's `metadata` map instead, whose values are text: `metadata: {upstream:
//!   "sales.revenue, sales.orders"}`.
//! - A notebook says it in its own metadata: `{"metadata": {"pondra": {"upstream": ["sales.revenue"]}}}`.
//!
//! Each name is a table or a view (`orders`, `sales.orders`), or a view's measure (`sales.revenue`: the measure `revenue` of
//! view `sales`). The longest start of a name that is a table or view of the lake is the object, and one more part is a
//! measure of it; a part is folded to lower case unless it is quoted (`"Sales"`), as SQL reads a name.
//!
//! What a file says is kept as the catalog's entry `wu/{path}` (`Declared`), written by the leader under the lake's lock
//! (`Ddl::Uses`) after the file itself, by every save of it (`files::keep`) and deleted with it (`files::remove`). The
//! depends hook reads the entry as it reads a view's (`ddl::read_by`), so `pondra.depends`, `pondra.lineage` and the readers a
//! DROP or a rename refuses for name the file with no walk of their own. A file written straight into the bucket says
//! nothing until it is saved through Pondra, as its versions aren't kept either.
use crate::store::Lake;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value as J;
use serde_yaml::Value as Y;

/// The entries' prefix: `wu/files/skills/revenue/SKILL.md`.
pub(crate) const USES: &str = "wu/";

/// The entries, each a file's path to what it says it uses (`Declared`).
pub(crate) const RECORDS: crate::records::Of<Declared> = crate::records::Of::new(USES);

/// The prefix, as the registry lists it (`pondra.prefixes`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: USES, owner: "file_uses", holds: "what a workspace file says it uses (wu/files/…): its tables, views and measures, and the version that says it" }];

/// What a file says it uses, as its entry keeps it: each name, and the file's version the save wrote (`carry_out` writes it only
/// while that version is the file's).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub(crate) struct Declared {
    pub uses: Vec<Used>,
    pub version: String,
}

/// One name a file uses: the table or view (`name`, as the catalog keeps names: `orders`, `sales.orders`), the measure of it,
/// and the name as the file wrote it. A name the lake has no object of is kept as written: a table made later under it is
/// the file's too.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Used {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measure: Option<String>,
    pub written: String,
}

/// Whether `path` is of a kind that can say what it uses: a Markdown file (`.md`, `.markdown`) or a notebook (`.ipynb`).
fn can_say(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".md") || lower.ends_with(".markdown") || lower.ends_with(".ipynb")
}

/// The names `path`'s text says it uses, as written, in order, each once: none for a file that says none, or that isn't a
/// Markdown file (`.md`, `.markdown`) or a notebook (`.ipynb`).
pub(crate) fn declared(path: &str, text: &str) -> Vec<String> {
    let lower = path.to_ascii_lowercase();
    let found = if lower.ends_with(".md") || lower.ends_with(".markdown") {
        front_matter(text).map_or(vec![], |y| from_yaml(&y))
    } else if lower.ends_with(".ipynb") {
        serde_json::from_str::<J>(text).ok().map_or(vec![], |j| j.get("metadata").and_then(|m| m.get("pondra")).and_then(|p| p.get(KEY)).map_or(vec![], from_json))
    } else {
        vec![]
    };
    let mut seen = std::collections::HashSet::new();
    found.into_iter().map(|n| n.trim().to_string()).filter(|n| !n.is_empty() && seen.insert(n.clone())).collect()
}

/// A Markdown file's front matter: the YAML between a first line of `---` and the next line of `---` (or `...`).
fn front_matter(text: &str) -> Option<Y> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text); // (a byte-order mark before it)
    let mut lines = text.split_inclusive('\n');
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let mut yaml = String::new();
    for line in lines {
        if matches!(line.trim_end(), "---" | "...") {
            return serde_yaml::from_str(&yaml).ok();
        }
        yaml.push_str(line);
    }
    None // (never closed: not front matter)
}

/// The file's key: what it lists upstream of it.
const KEY: &str = "upstream";

/// `upstream` of a front matter's mapping, else its `metadata`'s.
fn from_yaml(y: &Y) -> Vec<String> {
    let uses = y.get(KEY).or_else(|| y.get("metadata").and_then(|m| m.get(KEY)));
    match uses {
        Some(Y::String(s)) => s.split(',').map(str::to_string).collect(),
        Some(Y::Sequence(items)) => items.iter().filter_map(|i| i.as_str().map(str::to_string)).collect(),
        _ => vec![],
    }
}

/// A notebook's `upstream`: a list of names, or one text of them separated by commas.
fn from_json(j: &J) -> Vec<String> {
    match j {
        J::String(s) => s.split(',').map(str::to_string).collect(),
        J::Array(items) => items.iter().filter_map(|i| i.as_str().map(str::to_string)).collect(),
        _ => vec![],
    }
}

/// A name's parts as SQL reads them: split at the dots outside quotes, each folded to lower case unless quoted.
fn parts(name: &str) -> Option<Vec<String>> {
    let (mut out, mut part, mut quoted, mut was_quoted) = (vec![], String::new(), false, false);
    let mut chars = name.trim().chars().peekable();
    while let Some(c) = chars.next() {
        match (c, quoted) {
            ('"', true) if chars.peek() == Some(&'"') => {
                chars.next();
                part.push('"');
            }
            ('"', _) => {
                quoted = !quoted;
                was_quoted = true;
            }
            ('.', false) => out.push(std::mem::take(&mut part)),
            (c, true) => part.push(c),
            (c, false) => part.extend(c.to_lowercase()),
        }
    }
    out.push(part);
    (!quoted && out.iter().all(|p| !p.is_empty()) && (was_quoted || out.iter().all(|p| !p.contains(char::is_whitespace)))).then_some(out)
}

/// What a declared name is in the lake: a table or view (`object`, of `kind`), or a measure of a view.
#[derive(Debug, PartialEq)]
pub(crate) struct Use {
    pub object: String,
    pub kind: &'static str,
    pub measure: Option<String>,
}

/// `name` as the lake has it (`Use`), or None when it names no table, view or measure of this lake.
pub(crate) async fn resolve(lake: &Lake, name: &str) -> Result<Option<Use>> {
    let Some(parts) = parts(name) else { return Ok(None) };
    let joined = |n: usize| crate::ddl::local(lake, &parts[..n].join("."));
    if let Some(object) = joined(parts.len()) {
        if let Some(kind) = crate::ddl::relation_kind(lake, &object).await? {
            return Ok(Some(Use { object, kind, measure: None }));
        }
    }
    if parts.len() < 2 {
        return Ok(None);
    }
    let (Some(view), measure) = (joined(parts.len() - 1), &parts[parts.len() - 1]) else { return Ok(None) };
    let views = crate::host::own_measure_views(lake).await?;
    let Some(d) = views.get(&view) else { return Ok(None) };
    if !d.measures.iter().any(|(m, _)| m == measure) || d.private.iter().any(|p| p == measure) {
        return Ok(None);
    }
    let kind = crate::ddl::relation_kind(lake, &view).await?.unwrap_or("view");
    Ok(Some(Use { object: view, kind, measure: Some(measure.clone()) }))
}

/// A save of `path` (the file's bytes, just written as `version`): what it says it uses sent to the leader (`Ddl::Uses`), which
/// makes, replaces or deletes its entry when that changed (`carry_out`, which alone reads the entry: under the lake's lock, so
/// no save is passed over for a copy of the catalog that hasn't seen the save before it yet). The names that are no table, view
/// or measure of the lake, which the save's answer says. What it keeps is what the saver's `scope` knows of: a name it may not
/// know of is answered as one that isn't there, and holds nothing.
pub(crate) async fn saved(lake: &Lake, path: &str, bytes: &[u8], version: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    if !can_say(path) {
        return Ok(vec![]); // (the most of saves: a file of a kind that says nothing, so it has no entry)
    }
    let names = std::str::from_utf8(bytes).map_or(vec![], |text| declared(path, text));
    let (mut uses, mut unknown) = (vec![], vec![]);
    for written in names {
        let resolved = match resolve(lake, &written).await? {
            Some(u) if scope.knows_named(&u.object) => Some(u),
            _ => None, // (a name the saver may not know of is answered as one that isn't there, and holds nothing)
        };
        match resolved {
            Some(u) => uses.push(Used { name: u.object, measure: u.measure, written }),
            None => {
                if let Some(name) = parts(&written).and_then(|p| crate::ddl::local(lake, &p.join("."))).filter(|n| scope.knows_named(n)) {
                    uses.push(Used { name, measure: None, written: written.clone() });
                }
                unknown.push(written);
            }
        }
    }
    send(lake, path, uses, version).await?;
    Ok(unknown)
}

/// `saved`, where its answer goes nowhere (a restore, an undrop, a git pull): a save whose uses can't be kept is said, not
/// failed, as a version that can't be kept is.
pub(crate) async fn saved_quietly(lake: &Lake, path: &str, bytes: &[u8], version: &str, scope: &crate::rights::Scope) {
    if let Err(e) = saved(lake, path, bytes, version, scope).await {
        eprintln!("{path}: saved, but what it says it uses not kept: {e:#}");
    }
}

/// A delete of `path`: its entry gone with it.
pub(crate) async fn removed(lake: &Lake, path: &str) {
    let gone = async {
        if can_say(path) {
            send(lake, path, vec![], "").await?; // (no version: the file's delete)
        }
        anyhow::Ok(())
    };
    if let Err(e) = gone.await {
        eprintln!("{path}: deleted, but what it said it uses still kept: {e:#}"); // (a DROP of one of them is refused naming it, until it is saved again)
    }
}

/// `Ddl::Uses` to the lake's leader: carried out here when this node leads (under the lock its statements take: a lake in
/// memory, a page's, has no leader to send it to), else sent to it.
async fn send(lake: &Lake, path: &str, uses: Vec<Used>, version: &str) -> Result<()> {
    if let (Some(crate::log::To::Local(_)), Some(lock)) = (lake.to.get(), crate::constraints::lock_of(lake)) {
        let _held = lock.lock().await; // (as `write::apply_once` takes it for a `Ddl::Uses` sent here)
        return carry_out(lake, path, uses, version.to_string()).await.map(|_| ());
    }
    let d = crate::ddl::Ddl::Uses { path: path.to_string(), uses, version: version.to_string() };
    Box::pin(crate::write::send(&lake.url, crate::write::Request::Ddl(d, None), &lake.node)).await.map(|_| ()) // (boxed: `send` leads back to `ddl`)
}

/// `Ddl::Uses` as the leader carries it out, under the lake's lock: the entry written, or deleted (no uses), for the file as the
/// save left it (`version`; none: its delete), when that changes it. Against the file's version now, with no clock: a file
/// saved again since has its own save's uses coming, so this one writes nothing; a file gone since takes its entry with it, so
/// a save older than a delete brings back no uses.
pub(crate) async fn carry_out(lake: &Lake, path: &str, uses: Vec<Used>, version: String) -> Result<J> {
    let now = match lake.version(path).await {
        Ok(now) => Some(now),
        Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::NotFound { .. })) => None,
        Err(e) => return Err(e),
    };
    if now.as_ref().is_some_and(|now| *now != version) {
        return Ok(serde_json::json!({"file": path, "kept": false})); // (saved again since)
    }
    let uses = if now.is_some() { uses } else { vec![] }; // (no file now: no uses)
    match (RECORDS.get(&lake.cat, path).await?, uses.is_empty()) {
        (Some(had), false) if had.uses == uses => {} // (the same uses: nothing to write)
        (None, true) => {}
        (_, true) => lake.cat.commit(vec![], &[RECORDS.key(path)]).await?,
        (_, false) => lake.cat.commit(vec![RECORDS.put(path, &Declared { uses, version })], &[]).await?,
    }
    Ok(serde_json::json!({"file": path, "kept": true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_markdown_file_says_what_it_uses_in_its_front_matter() {
        let skill = "---\nname: revenue-report\ndescription: Explain revenue.\nupstream: [sales.revenue, sales.orders]\n---\n# Revenue\n";
        assert_eq!(declared("files/skills/revenue/SKILL.md", skill), ["sales.revenue", "sales.orders"]);
        let listed = "---\nupstream: sales.revenue,  orders , sales.revenue\n---\n";
        assert_eq!(declared("files/prompts/weekly.md", listed), ["sales.revenue", "orders"]);
        let spec = "---\nname: revenue-report\ndescription: Explain revenue.\nmetadata:\n  upstream: \"sales.revenue, orders\"\n---\n";
        assert_eq!(declared("files/skills/revenue/SKILL.md", spec), ["sales.revenue", "orders"]);
        let bom = "\u{feff}---\r\nupstream: [orders]\r\n...\r\ntext";
        assert_eq!(declared("files/p.markdown", bom), ["orders"]);
        // (none: no front matter, one never closed, one past the first line, YAML that won't parse, another kind of file)
        for (path, text) in [
            ("files/a.md", "# Revenue\nupstream: [orders]\n"),
            ("files/a.md", "---\nupstream: [orders]\n"),
            ("files/a.md", "\n---\nupstream: [orders]\n---\n"),
            ("files/a.md", "---\nupstream: [orders\n---\n"),
            ("files/a.sql", "---\nupstream: [orders]\n---\n"),
            ("files/a.md", "---\nuses: [orders]\n---\n"), // (the key before it was `upstream`: nothing)
        ] {
            assert!(declared(path, text).is_empty(), "{path}: {text:?}");
        }
    }

    #[test]
    fn a_notebook_says_what_it_uses_in_its_metadata() {
        let nb = r#"{"cells": [], "metadata": {"pondra": {"upstream": ["sales.revenue", "orders"]}, "kernelspec": {}}, "nbformat": 4}"#;
        assert_eq!(declared("files/notebooks/weekly.ipynb", nb), ["sales.revenue", "orders"]);
        assert_eq!(declared("files/n.IPYNB", r#"{"metadata": {"pondra": {"upstream": "orders, sales.revenue"}}}"#), ["orders", "sales.revenue"]);
        assert!(declared("files/n.ipynb", r#"{"metadata": {"upstream": ["orders"]}}"#).is_empty()); // (Pondra's key is under its own name)
        assert!(declared("files/n.ipynb", r#"{"metadata": {"pondra": {"uses": ["orders"]}}}"#).is_empty(), "the old key reads nothing");
        assert!(declared("files/n.ipynb", "not json").is_empty());
    }

    #[test]
    fn a_names_parts_are_read_as_sql_reads_them() {
        assert_eq!(parts("Sales.Revenue"), Some(vec!["sales".to_string(), "revenue".to_string()]));
        assert_eq!(parts(r#""Sales"."Net ""x"" rev""#), Some(vec!["Sales".to_string(), r#"Net "x" rev"#.to_string()]));
        assert_eq!(parts(r#""a.b".c"#), Some(vec!["a.b".to_string(), "c".to_string()]));
        for bad in ["", "a..b", "a.", r#""a"#, "net revenue"] {
            assert_eq!(parts(bad), None, "{bad:?}");
        }
    }

    #[tokio::test]
    async fn a_file_holds_only_what_its_saver_may_know_of() {
        crate::auth::as_node(async {
            // (a lake led here, as `node::lake_app` makes one for its tests: the save's `Ddl::Uses` carried out by this node)
            let url = format!("memory://file-holds-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native(true);
            let (alone, marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = Lake::open(&url, true, false, node.clone()).await.unwrap();
            let app = crate::node::start_app(lake, alone, None, &crate::node::Start::default()).await.unwrap();
            let lake = app.lake.clone();
            let run = |sql: &'static str| {
                let app = app.clone();
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &crate::auth::Principal::node()).await
                }
            };
            run("CREATE TABLE a (x BIGINT)").await.unwrap();
            run("CREATE TABLE b (x BIGINT)").await.unwrap();
            let path = "files/skills/r/SKILL.md";
            let text = bytes::Bytes::from("---\nname: r\ndescription: Explain.\nupstream: [a, b, c]\n---\n# R\n");
            lake.put(path, text.clone()).await.unwrap();
            let version = lake.version(path).await.unwrap();
            let held = || async {
                let declared = RECORDS.get(&lake.cat, path).await.unwrap();
                declared.map(|d| d.uses.into_iter().map(|u| u.name).collect::<Vec<_>>()).unwrap_or_default()
            };
            // (a scope that reads `a` only: `b` and `c` are answered as names that aren't there, and only `a` is held)
            let reads_a = crate::rights::Scope::granted(std::sync::Arc::new(crate::users::Access::granted(vec![crate::users::Grant { privilege: "select".into(), on: crate::users::On::Table("a".into()), columns: vec![], rows: None }])));
            let unknown = saved(&lake, path, &text, &version, &reads_a).await.unwrap();
            assert_eq!(unknown, ["b", "c"], "the names the saver may not know of, said as not there");
            assert_eq!(held().await, ["a"], "the file holds what its saver knows of");
            // (the whole scope: `b` is held as before, and the unresolved `c` too, said unknown)
            let unknown = saved(&lake, path, &text, &version, &crate::rights::Scope::everything()).await.unwrap();
            assert_eq!(unknown, ["c"], "only the unresolved one is unknown");
            assert_eq!(held().await, ["a", "b", "c"], "held as the whole lake's names");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }
}
