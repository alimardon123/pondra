//! Shares and recipients (ADR-046): what another company may read of the lake, and who. A share
//! names tables (or an append table's partitions) under the names a recipient sees them by,
//! `schema.table`; a recipient is a token another company holds, kept as its SHA-256 as users'
//! tokens are, which signs in only at the sharing door (`sharing.rs`). `GRANT SELECT ON SHARE s TO
//! RECIPIENT r` lets it read the share. Kept in the catalog: `sh/<share>`, `sr/<recipient>`
//! (invariant 104); their comments where every object's are (`cm/share/…`, `cm/recipient/…`:
//! `objects.rs`). Databricks' words; Snowflake's `GRANT SELECT ON TABLE t TO SHARE s` too. As in
//! Snowflake, a share follows its table through a rename and loses it with a drop (`tables_moved`),
//! so a new table under a dropped one's name is shared only once it is granted.
//!
//! The door hands out a shared table as Delta: straight from its record, made as a recipient asks with nothing written
//! (`read_delta::served`), a share WITH HISTORY its past versions too, from the record's stamps (`stamps.rs`); a keyed
//! table from the Delta log it publishes (`delta.rs`), as one shared WITH HISTORY before the lake stamped. Either way a
//! recipient sees what Delta's readers see (deletion vectors, renamed columns) and nothing that isn't durable yet
//! (invariant 16).
use crate::store::{json, table_key, Lake, TableMeta};
use crate::words::{Words, W};
use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64U, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::sync::Arc;

pub fn share_key(n: &str) -> String { format!("sh/{n}") }
pub fn recipient_key(n: &str) -> String { format!("sr/{n}") }

/// How long a link to a shared file lasts: `PONDRA_SHARE_URL_SECS` (900, at most a week: S3's limit).
pub fn link_secs() -> u64 { crate::env::secs("PONDRA_SHARE_URL_SECS").as_secs().clamp(1, 7 * 86400) } // (a link's time is whole seconds)

/// Recipients as readers of a lake with a share (`pins`): a link reads its file until it ends, so a file let go of stays as
/// long, and a minute more, since the version a recipient is given can be that old (12-22 hunt C6: the files went after the
/// lake's grace, a minute, under links that promised fifteen). A link names what the catalog lists: newest 0.
pub fn readers() -> crate::pins::Pin {
    crate::pins::Pin { name: "share links", held: |l| Box::pin(held(l)), lapse: None, sweep: None, floor: None }
}

async fn held(lake: &Lake) -> Result<Option<(u64, u64)>> {
    let (shares, _) = lake.cat.scan_page("sh/", "sh0", 1, |_| true).await?;
    Ok((!shares.is_empty()).then(|| (crate::log::now_ms().saturating_sub((link_secs() + 60) * 1000), 0)))
}

/// Where recipients reach a lake's door, as its node said (invariant 301): `sharing::set_endpoint`.
#[derive(Default)]
pub struct Endpoint(pub(crate) std::sync::OnceLock<String>);

impl crate::lake_state::LakeState for Endpoint {
    const NAME: &'static str = "sharing_endpoint";
    const ABOUT: &'static str = "where recipients reach its Delta Sharing door, as its node said";
    fn make() -> Self {
        Endpoint::default()
    }
}

/// Where recipients reach the lake's door (a profile's `endpoint`): `PONDRA_SHARING_URL` (a cluster's
/// address that outlives its nodes), or its node's (`sharing::set_endpoint`).
pub fn endpoint(lake: &Lake) -> String {
    match crate::env::get("PONDRA_SHARING_URL") {
        Some(u) => u.trim_end_matches('/').to_string(),
        None => lake.state::<Endpoint>().ok().and_then(|at| at.0.get().cloned()).unwrap_or_else(|| "http://127.0.0.1:8080/delta-sharing".into()),
    }
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Share {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub id: String,
    #[serde(default)]
    pub tables: Vec<Shared>,
    #[serde(default)]
    pub recipients: Vec<String>,
    #[serde(default)]
    pub created_ms: u64,
}

/// A table in a share: the lake's table, the name the recipient sees, and what of it.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Shared {
    pub id: String,
    pub table: String,  // as the catalog names it
    pub schema: String, // as the recipient sees it
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partitions: Vec<String>, // only the files of these values of its `partition_by` column (none: all)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history: bool, // older versions too (`WITH HISTORY`)
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Recipient {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub id: String,
    pub hash: String, // its token's SHA-256 (hex): the token is shown once, in its profile
    pub created_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<u64>,
}

/// What a statement about shares changes: the leader carries it out (`ddl::Ddl::Shares`).
#[derive(Serialize, Deserialize, Clone)]
#[serde(remote = "Self", rename_all = "snake_case")]
pub enum Change {
    CreateShare { name: String, comment: Option<String>, if_not_exists: bool },
    DropShare { name: String, if_exists: bool },
    AddTable { share: String, table: String, as_name: Option<String>, partitions: Vec<(String, String)>, history: bool },
    RemoveTable { share: String, table: String },
    CreateRecipient { name: String, comment: Option<String>, expires_secs: Option<u64>, if_not_exists: bool, endpoint: String },
    RotateToken { name: String, expires_secs: Option<u64>, endpoint: String },
    DropRecipient { name: String, if_exists: bool },
    Grant { share: String, recipients: Vec<String> },
    Revoke { share: String, recipients: Vec<String> },
}
pondra_base::kind_inside!(Change, "do");

impl Change {
    /// Does it drop a share or a recipient (what a comment on it may have been on)?
    pub fn drops(&self) -> bool { matches!(self, Change::DropShare { .. } | Change::DropRecipient { .. }) }
}

// ---------------------------------------------------------------- statements

/// `GRANT | REVOKE SELECT ON SHARE s TO | FROM RECIPIENT r`, `GRANT | REVOKE SELECT ON TABLE t TO | FROM SHARE s`; None
/// for anything else (before `users.rs`, which takes every other GRANT until step 6 reads GRANT once). CREATE, ALTER and
/// DROP SHARE and RECIPIENT are the sharing extension's entries (`ENTRIES`).
pub fn statement(sql: &str) -> Option<crate::write::Stmt> {
    let mut w = Words::of(sql)?;
    let words: Vec<String> = w.0.iter().rev().map(W::word).collect();
    let ours = matches!(words.first()?.as_str(), "grant" | "revoke") && words.windows(2).any(|p| matches!(p[0].as_str(), "on" | "to" | "from") && p[1] == "share");
    ours.then(|| said(&mut w))
}

fn said(w: &mut Words) -> crate::write::Stmt {
    match parse(w) {
        Ok(change) => crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Shares(change)]),
        Err(e) => crate::write::Stmt::Invalid(e.to_string()),
    }
}

/// The sharing extension's statements in the registry's statements section, by their words (step 8, PR 8b). The core
/// carries them out (`Ddl::Shares`), so they stand in for their run and right until the extension has its own.
pub(crate) static ENTRIES: &[crate::statements::Statement] = &[
    entry(&["CREATE", "SHARE"], "a share: tables a recipient reads by Delta Sharing (ADR-045)").example(&["CREATE SHARE s_{n} COMMENT 'sales tables'", "SELECT count(*) AS n FROM pondra.shares WHERE share = 's_{n}'"]),
    entry(&["CREATE", "RECIPIENT"], "a recipient of shares, and its token").example(&["CREATE RECIPIENT r_{n} COMMENT 'a partner'", "SELECT count(*) AS n FROM pondra.recipients WHERE name = 'r_{n}'"]),
    entry(&["ALTER", "SHARE"], "a share's tables: ADD TABLE, REMOVE TABLE").example(&["CREATE TABLE t_{n} (a BIGINT)", "CREATE SHARE s_{n}", "ALTER SHARE s_{n} ADD TABLE t_{n}", "SELECT count(*) AS n FROM pondra.shares WHERE share = 's_{n}' AND shared_as IS NOT NULL"]),
    entry(&["ALTER", "RECIPIENT"], "a recipient's token, rotated").example(&["CREATE RECIPIENT r_{n}", "CREATE RECIPIENT b_{n}", "ALTER RECIPIENT r_{n} ROTATE TOKEN", "SELECT count(*) AS n FROM pondra.recipients WHERE name = 'r_{n}' AND created > (SELECT created FROM pondra.recipients WHERE name = 'b_{n}')"]),
    entry(&["DROP", "SHARE"], "drops a share").example(&["CREATE SHARE s_{n}", "DROP SHARE s_{n}", "SELECT count(*) AS n FROM pondra.shares WHERE share = 's_{n}'"]),
    entry(&["DROP", "RECIPIENT"], "drops a recipient").example(&["CREATE RECIPIENT r_{n}", "DROP RECIPIENT r_{n}", "SELECT count(*) AS n FROM pondra.recipients WHERE name = 'r_{n}'"]),
];

/// Replacing a share would drop its tables and grants, and replacing a recipient would end its token (invariant 192):
/// refused by their words, as the core's `CREATE OR REPLACE SCHEMA` is.
pub(crate) static REFUSED: &[crate::refusals::Refused] = &[
    crate::core_statements::refused(&["CREATE", "OR", "REPLACE", "SHARE"], "{}: replacing one would drop its tables and grants; CREATE SHARE IF NOT EXISTS leaves one that is there as it is"),
    crate::core_statements::refused(&["CREATE", "OR", "REPLACE", "RECIPIENT"], "{}: replacing one would drop its token and the shares granted to it; CREATE RECIPIENT IF NOT EXISTS leaves one that is there as it is"),
];

const fn entry(words: &'static [&'static str], about: &'static str) -> crate::statements::Statement {
    use crate::statements::{Read, Right, Run};
    crate::statements::Statement { words, read: Read::Core(read), run: Run::Stmt, right: Right::FromStmt, needs: &[], about, example: &[], extension: "sharing" }
}

fn read(w: &mut Words) -> Result<crate::write::Stmt> {
    Ok(said(w))
}

fn parse(w: &mut Words) -> Result<Change> {
    let verb = w.next().map(|x| x.word()).unwrap_or_default();
    if verb == "grant" || verb == "revoke" {
        return grant(w, verb == "grant");
    }
    let kind = w.next().map(|x| x.word()).unwrap_or_default();
    Ok(match (verb.as_str(), kind.as_str()) {
        ("create", _) => {
            let if_not_exists = w.is("if") && { w.expect("not")?; w.expect("exists")?; true };
            let name = plain(&w.name()?)?;
            let (mut comment, mut expires_secs) = (None, None);
            while !w.0.is_empty() {
                if w.is("comment") {
                    w.sym('=');
                    comment = Some(w.string()?);
                } else if kind == "recipient" && w.is("expires") {
                    w.expect("in")?;
                    expires_secs = Some(span(&w.string()?)?);
                } else {
                    bail!("expected COMMENT '…'{} {}", if kind == "recipient" { " or EXPIRES IN '90 days'" } else { "" }, w.near());
                }
            }
            match kind.as_str() {
                "share" => Change::CreateShare { name, comment, if_not_exists },
                _ => Change::CreateRecipient { name, comment, expires_secs, if_not_exists, endpoint: String::new() }, // (the leader's: `apply`)
            }
        }
        ("drop", _) => {
            let if_exists = w.is("if") && { w.expect("exists")?; true };
            let name = plain(&w.name()?)?;
            w.done()?;
            match kind.as_str() {
                "share" => Change::DropShare { name, if_exists },
                _ => Change::DropRecipient { name, if_exists },
            }
        }
        ("alter", "share") => {
            let share = plain(&w.name()?)?;
            if w.is("remove") {
                w.is("table");
                let table = w.name()?;
                w.done()?;
                return Ok(Change::RemoveTable { share, table });
            }
            ensure!(w.is("add"), "ALTER SHARE {share} ADD TABLE t [PARTITION (col = 'value'), …] [AS schema.table] [WITH HISTORY], or REMOVE TABLE t");
            w.is("table");
            let table = w.name()?;
            let (mut partitions, mut as_name, mut history) = (vec![], None, false);
            while !w.0.is_empty() {
                if w.is("partition") {
                    loop {
                        ensure!(w.sym('('), "PARTITION (col = 'value'), (col = 'other') {}", w.near());
                        let column = w.name()?;
                        ensure!(w.sym('='), "PARTITION (col = 'value'): a value of the table's partition_by column {}", w.near());
                        let value = match w.next() {
                            Some(W::Str(s) | W::Num(s)) => s,
                            _ => bail!("PARTITION ({column} = 'value'): the value is a string or a number"),
                        };
                        ensure!(w.sym(')'), "PARTITION ({column} = 'value'): one column a partition {}", w.near());
                        partitions.push((column, value));
                        if !w.sym(',') {
                            break;
                        }
                    }
                } else if w.is("as") {
                    as_name = Some(w.name()?);
                } else if w.is("with") {
                    w.expect("history")?;
                    history = true;
                } else if w.is("without") {
                    w.expect("history")?;
                    history = false;
                } else {
                    bail!("expected PARTITION (…), AS schema.table or WITH HISTORY {}", w.near());
                }
            }
            Change::AddTable { share, table, as_name, partitions, history }
        }
        ("alter", "recipient") => {
            let name = plain(&w.name()?)?;
            w.expect("rotate")?;
            w.expect("token")?;
            let expires_secs = if w.is("expires") { w.expect("in")?; Some(span(&w.string()?)?) } else { None };
            w.done()?;
            Change::RotateToken { name, expires_secs, endpoint: String::new() } // (the leader's: `apply`)
        }
        _ => bail!("not a statement about shares"),
    })
}

/// `GRANT SELECT ON SHARE s TO RECIPIENT r, …` (and REVOKE … FROM), or Snowflake's `GRANT SELECT
/// ON TABLE t TO SHARE s`, which adds the table (and REVOKE … FROM SHARE, which removes it).
fn grant(w: &mut Words, grant: bool) -> Result<Change> {
    let (to, usage) = (if grant { "to" } else { "from" }, "GRANT SELECT ON SHARE s TO RECIPIENT r, or GRANT SELECT ON TABLE t TO SHARE s");
    ensure!(w.is("select"), "a share is read: {usage}");
    w.expect("on")?;
    if w.is("share") {
        let share = plain(&w.name()?)?;
        w.expect(to)?;
        ensure!(w.is("recipient"), "a share is granted to recipients: {usage}");
        let recipients = w.names()?.iter().map(|n| plain(n)).collect::<Result<Vec<_>>>()?;
        w.done()?;
        return Ok(if grant { Change::Grant { share, recipients } } else { Change::Revoke { share, recipients } });
    }
    w.is("table");
    let table = w.name()?;
    w.expect(to)?;
    w.expect("share")?;
    let share = plain(&w.name()?)?;
    w.done()?;
    Ok(match grant {
        true => Change::AddTable { share, table, as_name: None, partitions: vec![], history: false },
        false => Change::RemoveTable { share, table },
    })
}

/// A share's or recipient's name: letters, digits and _, as Delta Sharing's paths carry it.
fn plain(name: &str) -> Result<String> {
    ensure!(!name.is_empty() && name.len() <= 63 && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && !name.starts_with(|c: char| c.is_ascii_digit()), crate::codes::coded("42602", format!("{name}: a share's or recipient's name is letters, digits and _, at most 63")));
    Ok(name.to_string())
}

fn span(text: &str) -> Result<u64> {
    match crate::runs::every(text) {
        Ok(crate::runs::Every::Seconds(s)) if s > 0 => Ok(s),
        _ => bail!("EXPIRES IN '90 days' (or hours, minutes)"),
    }
}

// ---------------------------------------------------------------- the leader carries them out

pub async fn share(lake: &Lake, name: &str) -> Result<Option<Share>> { lake.cat.get::<Share>(&share_key(name)).await }

pub async fn shares(lake: &Lake) -> Result<Vec<(String, Share)>> {
    Ok(lake.cat.scan::<Share>("sh/", "sh0").await?.into_iter().map(|(k, s)| (k[3..].to_string(), s)).collect())
}

pub async fn recipients(lake: &Lake) -> Result<Vec<(String, Recipient)>> {
    Ok(lake.cat.scan::<Recipient>("sr/", "sr0").await?.into_iter().map(|(k, r)| (k[3..].to_string(), r)).collect())
}

fn id() -> String { uuid::Uuid::new_v4().to_string() }

/// A new share's or recipient's comment, kept where `COMMENT ON` keeps it (`cm/{kind}/{name}`); none
/// takes away one a dropped namesake may have left.
fn noted(kind: &str, name: &str, comment: Option<String>) -> (Vec<(String, Vec<u8>)>, Vec<String>) {
    let key = format!("cm/{kind}/{name}");
    match comment {
        Some(c) => (vec![(key, json(&c))], vec![]),
        None => (vec![], vec![key]),
    }
}

/// Each share's or recipient's comment (`cm/{kind}/…`), by its name.
async fn notes(lake: &Lake, kind: &str) -> Result<std::collections::HashMap<String, String>> {
    let from = format!("cm/{kind}/");
    Ok(lake.cat.scan::<String>(&from, &format!("cm/{kind}0")).await?.into_iter().map(|(k, v)| (k[from.len()..].to_string(), v)).collect())
}

/// Tables renamed (to a new name) or dropped (None): the shares that hand them out, changed to
/// follow them or to leave them out, for the statement's own commit, and those shares' names.
pub async fn tables_moved(lake: &Lake, moved: &[(&str, Option<&str>)]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let mut puts = vec![];
    let mut names = vec![];
    for (n, mut s) in shares(lake).await? {
        let before = s.tables.len();
        let mut changed = false;
        s.tables.retain_mut(|x| match moved.iter().find(|(t, _)| *t == x.table) {
            Some((_, Some(to))) => {
                x.table = to.to_string(); // (the name it is shared as stays)
                changed = true;
                true
            }
            Some((_, None)) => false,
            None => true,
        });
        if changed || s.tables.len() < before {
            puts.push((share_key(&n), json(&s)));
            names.push(n);
        }
    }
    Ok((puts, names))
}

/// What the shares hand out of `tables`, by share.
pub(crate) async fn handing_out(lake: &Lake, tables: &[String]) -> Result<Vec<(String, Vec<Shared>)>> {
    let of = |s: Share| -> Vec<Shared> { s.tables.into_iter().filter(|t| tables.contains(&t.table)).collect() };
    Ok(shares(lake).await?.into_iter().map(|(n, s)| (n, of(s))).filter(|(_, t)| !t.is_empty()).collect())
}

/// Tables that went and were made again under their names, handed out as they were (`handing_out`): each share still there, of
/// each table that can be shared as it now is.
pub(crate) async fn given_back(lake: &Lake, were: &[(String, Vec<Shared>)]) -> Result<()> {
    let mut puts = vec![];
    for (name, tables) in were {
        let Some(mut now) = share(lake, name).await? else { continue };
        let before = now.tables.len();
        for t in tables {
            if !now.tables.iter().any(|n| n.id == t.id) && shareable(lake, &t.table).await.is_ok() {
                now.tables.push(t.clone());
            }
        }
        if now.tables.len() > before {
            puts.push((share_key(name), json(&now)));
        }
    }
    match puts.is_empty() {
        true => Ok(()),
        false => lake.cat.commit(puts, &[]).await,
    }
}

/// Leader: carry out a change (under the lake's lock). A recipient's profile names where it reaches the door: the
/// leader's, whichever node the statement came to (`endpoint`), unless the change says.
pub async fn apply(lake: &Lake, mut c: Change) -> Result<Value> {
    if let Change::CreateRecipient { endpoint, .. } | Change::RotateToken { endpoint, .. } = &mut c {
        if endpoint.is_empty() {
            *endpoint = self::endpoint(lake);
        }
    }
    let must = |name: &str, s: Option<Share>| s.ok_or_else(|| crate::codes::coded("42704", format!("no share {name} (CREATE SHARE {name})")));
    let put = |name: &str, s: &Share| (share_key(name), json(s));
    Ok(match c {
        Change::CreateShare { name, comment, if_not_exists } => {
            if share(lake, &name).await?.is_some() {
                ensure!(if_not_exists, "share {name} already exists");
                return Ok(j!({"share": name, "unchanged": true}));
            }
            let (note, gone) = noted("share", &name, comment);
            lake.cat.commit([vec![put(&name, &Share { id: id(), created_ms: crate::log::now_ms(), ..Default::default() })], note].concat(), &gone).await?;
            j!({"share": name})
        }
        Change::DropShare { name, if_exists } => {
            if share(lake, &name).await?.is_none() {
                ensure!(if_exists, crate::codes::coded("42704", format!("no share {name}")));
                return Ok(j!({"share": name, "dropped": false}));
            }
            lake.cat.commit(vec![], &[share_key(&name)]).await?;
            j!({"share": name, "dropped": true})
        }
        Change::AddTable { share: name, table, as_name, partitions, history } => {
            let mut s = must(&name, share(lake, &name).await?)?;
            let (t, mut meta) = shareable(lake, &table).await?;
            let (schema, as_table) = match &as_name {
                Some(a) => a.split_once('.').map(|(s, t)| (s.to_string(), t.to_string())).filter(|(_, t)| !t.contains('.')).with_context(|| format!("AS {a}: the name a recipient sees is schema.table"))?,
                None => { let (s, n) = crate::text::split(&t); (s.to_string(), n.to_string()) }
            };
            crate::ddl::check(&schema)?;
            crate::ddl::check(&as_table)?;
            ensure!(!s.tables.iter().any(|x| x.schema == schema && x.name == as_table), crate::codes::coded("42710", format!("share {name} already has a table {schema}.{as_table} (ALTER SHARE {name} REMOVE TABLE {schema}.{as_table})")));
            let partitions = partitions_of(&t, &meta, partitions)?;
            let mut puts = vec![];
            // (the door serves a table from its record, as a recipient asks, with nothing written, its past versions from
            // the record's stamps (lake format 17); a keyed one, whose merged versions only a log holds, or one shared WITH
            // HISTORY before the lake stamps, publishes Delta, and the door hands out a version of that log)
            let stamps = crate::format::of(&lake.cat).await?.format >= crate::format::STAMPS;
            let publish = (!meta.key.is_empty() || history && !stamps) && !meta.publish.iter().any(|f| f == "delta");
            if publish {
                meta.publish.push("delta".into());
                puts.push((table_key(&t), json(&meta)));
            }
            s.tables.push(Shared { id: id(), table: t.clone(), schema: schema.clone(), name: as_table.clone(), partitions, history });
            puts.push(put(&name, &s));
            lake.cat.commit(puts, &[]).await?;
            if publish {
                crate::outside::publish_all(lake).await?; // (there for the recipient at once)
            }
            j!({"share": name, "table": format!("{schema}.{as_table}"), "of": t})
        }
        Change::RemoveTable { share: name, table } => {
            let mut s = must(&name, share(lake, &name).await?)?;
            // (by the name it is shared as; else, as Snowflake's REVOKE … FROM SHARE names it, every
            // entry of that table)
            let shown = if table.contains('.') { table.clone() } else { format!("public.{table}") };
            let named = |x: &Shared| format!("{}.{}", x.schema, x.name) == shown;
            let before = s.tables.len();
            match s.tables.iter().any(named) {
                true => s.tables.retain(|x| !named(x)),
                false => {
                    let local = crate::ddl::local(lake, &table);
                    s.tables.retain(|x| Some(&x.table) != local.as_ref());
                }
            }
            ensure!(s.tables.len() < before, "share {name} has no table {table}");
            lake.cat.commit(vec![put(&name, &s)], &[]).await?;
            j!({"share": name, "removed": table})
        }
        Change::CreateRecipient { name, comment, expires_secs, if_not_exists, endpoint } => {
            if lake.cat.get::<Recipient>(&recipient_key(&name)).await?.is_some() {
                ensure!(if_not_exists, "recipient {name} already exists (ALTER RECIPIENT {name} ROTATE TOKEN gives it a new profile)");
                return Ok(j!({"recipient": name, "unchanged": true}));
            }
            let now = crate::log::now_ms();
            let (token, hash) = token()?;
            let r = Recipient { object_id: Default::default(), id: id(), hash, created_ms: now, expires_ms: expires_secs.map(|s| now + s * 1000) };
            let (note, gone) = noted("recipient", &name, comment);
            lake.cat.commit([vec![(recipient_key(&name), json(&r))], note].concat(), &gone).await?;
            j!({"recipient": name, "profile": profile(&endpoint, &token, r.expires_ms)}) // (shown this once: only its hash is kept)
        }
        Change::RotateToken { name, expires_secs, endpoint } => {
            let mut r = lake.cat.get::<Recipient>(&recipient_key(&name)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no recipient {name}")))?;
            let now = crate::log::now_ms();
            let life = expires_secs.map(|s| s * 1000).or(r.expires_ms.map(|e| e.saturating_sub(r.created_ms))); // (as long as the last, unless said)
            let (token, hash) = token()?;
            (r.hash, r.created_ms, r.expires_ms) = (hash, now, life.map(|l| now + l));
            lake.cat.commit(vec![(recipient_key(&name), json(&r))], &[]).await?;
            j!({"recipient": name, "profile": profile(&endpoint, &token, r.expires_ms)})
        }
        Change::DropRecipient { name, if_exists } => {
            if lake.cat.get::<Recipient>(&recipient_key(&name)).await?.is_none() {
                ensure!(if_exists, crate::codes::coded("42704", format!("no recipient {name}")));
                return Ok(j!({"recipient": name, "dropped": false}));
            }
            let mut puts = vec![];
            for (n, mut s) in shares(lake).await? {
                if s.recipients.contains(&name) {
                    s.recipients.retain(|r| *r != name);
                    puts.push(put(&n, &s));
                }
            }
            lake.cat.commit(puts, &[recipient_key(&name)]).await?;
            j!({"recipient": name, "dropped": true})
        }
        Change::Grant { share: name, recipients } => {
            let mut s = must(&name, share(lake, &name).await?)?;
            for r in &recipients {
                ensure!(lake.cat.get::<Recipient>(&recipient_key(r)).await?.is_some(), crate::codes::coded("42704", format!("no recipient {r} (CREATE RECIPIENT {r})")));
                if !s.recipients.contains(r) {
                    s.recipients.push(r.clone());
                }
            }
            lake.cat.commit(vec![put(&name, &s)], &[]).await?;
            j!({"granted": name, "to": recipients})
        }
        Change::Revoke { share: name, recipients } => {
            let mut s = must(&name, share(lake, &name).await?)?;
            s.recipients.retain(|r| !recipients.contains(r));
            lake.cat.commit(vec![put(&name, &s)], &[]).await?;
            j!({"revoked": name, "from": recipients})
        }
    })
}

/// A table a share can hand out: one of this lake's, which Delta carries as whole files.
async fn shareable(lake: &Lake, table: &str) -> Result<(String, TableMeta)> {
    let t = crate::ddl::local(lake, table).with_context(|| format!("{table}: a table of this lake (an attached lake's tables are shared by that lake)"))?;
    ensure!(!crate::sys::hidden(&t), crate::codes::coded("42809", format!("{table} is Pondra's own")));
    let Some(meta) = lake.cat.meta(&table_key(&t)).await? else {
        bail!("no table {table} (a share hands out files: a view is shared as a materialized view of it, CREATE MATERIALIZED VIEW … AS …)");
    };
    carries(table, &meta)?;
    Ok((t, Arc::unwrap_or_clone(meta)))
}

/// Can a share hand out `table`, as its entry `meta` has it? Refused by name where Delta's whole files can't carry it.
pub(crate) fn carries(table: &str, meta: &TableMeta) -> Result<()> {
    if let Some(f) = meta.kept_by() {
        return Err(TableMeta::kept_elsewhere(table, f, "Delta Sharing shares Pondra's own tables"));
    }
    ensure!(meta.ext.is_none() && meta.shares.is_empty(), crate::codes::coded("0A000", format!("{table} is a clone, whose files are partly another table's: share the table it was cloned from, or a copy (CREATE TABLE … AS SELECT * FROM {table})")));
    if let Some(why) = crate::outside::refused(meta, "delta") {
        bail!(crate::codes::coded("0A000", format!("{table} can't be shared: a share hands it out as Delta, and {why}"))); // (one check: `outside::refused`)
    }
    ensure!(meta.merge.is_empty() && meta.order.is_none(), crate::codes::coded("0A000", format!("{table}'s rows combine as they are read (merge, order_by), which files can't carry: share a materialized view of it")));
    Ok(())
}

/// `PARTITION (col = 'v'), …`: values of the table's own `partition_by` column, whose files each
/// hold one (invariant 26), so a partition is whole files.
fn partitions_of(table: &str, meta: &TableMeta, asked: Vec<(String, String)>) -> Result<Vec<String>> {
    if asked.is_empty() {
        return Ok(vec![]);
    }
    let partition = meta.sql_partition();
    let spec = partition.as_deref().ok_or_else(|| crate::codes::coded("0A000", format!("{table} has no partition_by: share it whole, or create a materialized view of the rows and share that")))?;
    let column = column_of(spec);
    ensure!(column.is_some(), crate::codes::coded("42809", format!("{table} is partitioned by {spec}: a share takes partitions of a table partitioned by a column; a materialized view takes any rows")));
    ensure!(meta.key.is_empty(), crate::codes::coded("0A000", format!("{table} is keyed, and its rows move between partitions: share it whole, or a materialized view of the rows")));
    ensure!(meta.specs.is_empty(), crate::codes::coded("0A000", format!("{table}'s partition_by changed, so its older files aren't split by {spec}: share it whole, or a materialized view of the rows")));
    asked.into_iter().map(|(c, v)| { ensure!(Some(&c) == column.as_ref(), crate::codes::coded("42703", format!("{table} is partitioned by {spec}, not {c}"))); Ok(v) }).collect()
}

/// The column `spec` (a table's `partition_by`) splits by, if it is one column as it is: what a share's partitions are of.
fn column_of(spec: &str) -> Option<String> {
    match crate::partition::Spec::parse(spec).ok()?.fields {
        f if f.len() != 1 => None,
        mut f => f.pop().filter(|f| f.transform == crate::partition::Transform::Identity).map(|f| f.column),
    }
}

/// Every file of the table whose entry is `meta` (current, and replaced but kept), by key, with its value of the column a
/// share's partitions are of (`partitions_of`): the sharing door hands out a shared partition's files alone (`sharing::files`).
#[cfg(feature = "doors")]
pub async fn file_partitions(lake: &Lake, meta: &TableMeta) -> Result<std::collections::HashMap<String, String>> {
    let mut all: Vec<crate::store::DataFile> = meta.files.iter().chain(&meta.replaced).cloned().collect();
    for m in crate::manifest::list(lake, &meta).await? {
        all.extend(crate::manifest::files(lake, &m).await?);
    }
    // (a share takes partitions of a table partitioned by one column, before any ALTER of its partition_by: `partitions_of`,
    // so spec 0's; a file split by a later spec is in them by that column's value under its own, and left out if it has none)
    let first = if meta.spec == 0 { meta.partition.clone() } else { meta.specs.get(&0).cloned() };
    let column = first.and_then(|p| column_of(&p));
    Ok(all.into_iter().filter_map(|f| {
        let spec = crate::partition::Spec::parse(meta.spec_of(&f)?).ok()?;
        let i = spec.fields.iter().position(|s| s.transform == crate::partition::Transform::Identity && Some(&s.column) == column.as_ref())?;
        let value = crate::partition::values(&f.part, spec.fields.len()).into_iter().nth(i)??; // (a NULL's is no value a share can name)
        Some((f.path, value))
    }).collect())
}

/// A recipient's token (`pds_…`), and its hash, which is all that is kept.
fn token() -> Result<(String, String)> {
    let mut secret = [0u8; 32];
    crate::crypto::random(&mut secret)?;
    let token = format!("pds_{}", B64U.encode(secret));
    let hash = crate::users::sha256(&token);
    Ok((token, hash))
}

/// Delta Sharing's profile: what a recipient's client reads (a `.share` file).
fn profile(endpoint: &str, token: &str, expires_ms: Option<u64>) -> Value {
    let mut p = j!({"shareCredentialsVersion": 1, "endpoint": endpoint, "bearerToken": token});
    if let Some(d) = expires_ms.and_then(|ms| chrono::DateTime::from_timestamp_millis(ms as i64)) {
        p["expirationTime"] = j!(d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    }
    p
}

/// The recipient a token is, if it is one and hasn't expired.
pub async fn recipient_of(lake: &Lake, token: &str) -> Result<Option<(String, Recipient)>> {
    let hash = crate::users::sha256(token);
    let now = crate::log::now_ms();
    Ok(recipients(lake).await?.into_iter().find(|(_, r)| r.hash == hash && r.expires_ms.is_none_or(|e| e > now)))
}

/// A recipient's request at the sharing door (`sharing.rs`), as the audit log keeps every one, refusals too
/// (`audit::shared`): `work` run, then its line, `what` it asked and how it ended: ok, with what it was handed
/// (`note`, none when empty), else refused (`told`'s true: the recipient asked for what it can't have) or failed, with
/// the words it was told.
#[cfg(feature = "doors")]
pub async fn audited<T, E>(app: &crate::app::App, recipient: &str, from: Option<std::net::SocketAddr>, what: &str, note: impl FnOnce(&T) -> String, told: impl FnOnce(&E) -> (bool, String), work: impl std::future::Future<Output = Result<T, E>>) -> Result<T, E> {
    let out = work.await;
    match &out {
        Ok(v) => crate::audit::shared(app, recipient, from, what, "ok", Some(note(v)).filter(|n| !n.is_empty())),
        Err(e) => {
            let (refused, words) = told(e);
            crate::audit::shared(app, recipient, from, what, if refused { "refused" } else { "failed" }, Some(words));
        }
    }
    out
}

// ---------------------------------------------------------------- as tables

/// `pondra.shares` (a row a table shared; a share with none, one with no table) and
/// `pondra.recipients`: an admin's (a user's grants show none).
pub async fn tables(lake: &Lake, scope: &crate::rights::Scope) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampMicrosecondArray};
    let mine = scope.sees(crate::rights::Object::Lake);
    let all = if mine { shares(lake).await? } else { vec![] };
    let (said, told) = if mine { (notes(lake, "share").await?, notes(lake, "recipient").await?) } else { Default::default() };
    let rows: Vec<(&String, &Share, Option<&Shared>)> = all.iter().flat_map(|(n, s)| {
        let t: Vec<Option<&Shared>> = if s.tables.is_empty() { vec![None] } else { s.tables.iter().map(Some).collect() };
        t.into_iter().map(move |t| (n, s, t))
    }).collect();
    let s = |f: &dyn Fn(&String, &Share, Option<&Shared>) -> Option<String>| Arc::new(rows.iter().map(|(n, s, t)| f(n, s, *t)).collect::<StringArray>()) as ArrayRef;
    let at = |ms: &dyn Fn(usize) -> Option<u64>, n: usize| Arc::new((0..n).map(|i| ms(i).map(|m| m as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    let shares = RecordBatch::try_from_iter(vec![
        ("share", s(&|n, _, _| Some(n.clone()))),
        ("comment", s(&|n, _, _| said.get(n).cloned())),
        ("shared_as", s(&|_, _, t| t.map(|t| format!("{}.{}", t.schema, t.name)))),
        ("table", s(&|_, _, t| t.map(|t| t.table.clone()))),
        ("partitions", s(&|_, _, t| t.map(|t| t.partitions.join(", ")).filter(|p| !p.is_empty()))),
        ("history", Arc::new(rows.iter().map(|(_, _, t)| t.map(|t| t.history)).collect::<BooleanArray>()) as ArrayRef),
        ("recipients", s(&|_, s, _| Some(s.recipients.join(", ")).filter(|r| !r.is_empty()))),
        ("created", at(&|i| Some(rows[i].1.created_ms), rows.len())),
    ])?;
    let people = if mine { recipients(lake).await? } else { vec![] };
    let of = |name: &str| all.iter().filter(|(_, s)| s.recipients.iter().any(|r| r == name)).map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
    let r = |f: &dyn Fn(&String, &Recipient) -> Option<String>| Arc::new(people.iter().map(|(n, r)| f(n, r)).collect::<StringArray>()) as ArrayRef;
    let recipients = RecordBatch::try_from_iter(vec![
        ("name", r(&|n, _| Some(n.clone()))),
        ("comment", r(&|n, _| told.get(n).cloned())),
        ("shares", r(&|n, _| Some(of(n)).filter(|s| !s.is_empty()))),
        ("created", at(&|i| Some(people[i].1.created_ms), people.len())),
        ("expires", at(&|i| people[i].1.expires_ms, people.len())),
    ])?;
    let mem = |b: RecordBatch| -> Result<Arc<dyn datafusion::catalog::TableProvider>> { Ok(Arc::new(datafusion::datasource::MemTable::try_new(b.schema(), vec![vec![b]])?)) };
    Ok(vec![("shares", mem(shares)?), ("recipients", mem(recipients)?)])
}

// ---------------------------------------------------------------- listing

/// The shares of this lake, each with the statements that make it (`share_sql`): registered by `SHARING`.
pub(crate) const SHARES: crate::objects::Lister = crate::objects::Lister { family: "share", list: list_shares };

/// The recipients of this lake: registered by `SHARING`.
pub(crate) const RECIPIENTS: crate::objects::Lister = crate::objects::Lister { family: "recipient", list: list_recipients };

fn list_shares<'a>(lake: &'a Lake, scope: &'a crate::rights::Scope, _form: crate::objects::Form) -> futures::future::BoxFuture<'a, Result<Vec<crate::objects::Object>>> {
    Box::pin(async move {
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]); // (an admin's, as pondra.shares is)
        }
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (n, s) in shares(lake).await? {
            all.push(crate::objects::Object::new("share", &here, &n, Some(share_sql(lake, &n, &s).await?)));
        }
        Ok(all)
    })
}

fn list_recipients<'a>(lake: &'a Lake, scope: &'a crate::rights::Scope, _form: crate::objects::Form) -> futures::future::BoxFuture<'a, Result<Vec<crate::objects::Object>>> {
    Box::pin(async move {
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]);
        }
        let here = crate::naming::lake_name(lake);
        Ok(recipients(lake).await?.into_iter().map(|(n, _)| crate::objects::Object::new("recipient", &here, &n, None)).collect()) // (its token was shown once)
    })
}

/// `CREATE SHARE`, the tables it hands out (their partitions, the names they are shared as, their
/// history) and the recipients it is granted to.
async fn share_sql(lake: &Lake, name: &str, s: &crate::shares::Share) -> Result<String> {
    let mut script = vec![format!("CREATE SHARE {}", crate::objects::ident(name))];
    for t in &s.tables {
        let mut add = format!("ALTER SHARE {} ADD TABLE {}", crate::objects::ident(name), crate::objects::name_sql(&t.table));
        if !t.partitions.is_empty() {
            let column = lake.cat.meta(&crate::store::table_key(&t.table)).await?.and_then(|m| column_of(&m.sql_partition()?)).unwrap_or_default();
            add += &format!(" PARTITION {}", t.partitions.iter().map(|v| format!("({} = {})", crate::objects::ident(&column), crate::objects::literal(v))).collect::<Vec<_>>().join(", "));
        }
        if (t.schema.as_str(), t.name.as_str()) != crate::text::split(&t.table) {
            add += &format!(" AS {}.{}", crate::objects::ident(&t.schema), crate::objects::ident(&t.name));
        }
        if t.history {
            add += " WITH HISTORY";
        }
        script.push(add);
    }
    if !s.recipients.is_empty() {
        script.push(format!("GRANT SELECT ON SHARE {} TO RECIPIENT {}", crate::objects::ident(name), crate::objects::list_sql(&s.recipients)));
    }
    Ok(script.join(";\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sql`'s change, read as the front reads it (`write::parse`): CREATE, ALTER and DROP by the section's entries, GRANT
    /// and REVOKE on SHARE by `statement`.
    fn change(sql: &str) -> Change {
        match crate::write::parse(sql) {
            Some(crate::write::Stmt::Ddl(mut d)) => match d.remove(0) {
                crate::ddl::Ddl::Shares(c) => c,
                _ => panic!("not a share's"),
            },
            Some(crate::write::Stmt::Invalid(e)) => panic!("{sql}: {e}"),
            _ => panic!("{sql}: not taken"),
        }
    }

    /// A share takes partitions of a table partitioned by one column, whatever its name holds.
    #[test]
    fn a_shares_partitions_are_of_one_column() {
        assert_eq!(column_of(r#""Reg,ion (EU)""#).as_deref(), Some("Reg,ion (EU)"));
        assert_eq!(column_of("region").as_deref(), Some("region"));
        assert_eq!((column_of("day(ts)"), column_of("a, b"), column_of("")), (None, None, None));
    }

    #[test]
    fn statements() {
        assert!(matches!(change("CREATE SHARE acme COMMENT 'Orders for Acme'"), Change::CreateShare { name, comment: Some(_), if_not_exists: false } if name == "acme"));
        match change("ALTER SHARE acme ADD TABLE sales.orders PARTITION (region = 'EU'), (region = 'UK') AS sales.orders_eu WITH HISTORY") {
            Change::AddTable { share, table, as_name, partitions, history } => {
                assert_eq!((share.as_str(), table.as_str(), as_name.as_deref(), history), ("acme", "sales.orders", Some("sales.orders_eu"), true));
                assert_eq!(partitions, vec![("region".to_string(), "EU".to_string()), ("region".to_string(), "UK".to_string())]);
            }
            _ => panic!(),
        }
        assert!(matches!(change("alter share acme remove table sales.orders_eu"), Change::RemoveTable { .. }));
        assert!(matches!(change("CREATE RECIPIENT acme_corp EXPIRES IN '90 days'"), Change::CreateRecipient { expires_secs: Some(7_776_000), .. }));
        assert!(matches!(change("GRANT SELECT ON SHARE acme TO RECIPIENT acme_corp, other"), Change::Grant { recipients, .. } if recipients.len() == 2));
        assert!(matches!(change("REVOKE SELECT ON SHARE acme FROM RECIPIENT acme_corp"), Change::Revoke { .. }));
        assert!(matches!(change("GRANT SELECT ON TABLE t TO SHARE acme"), Change::AddTable { table, .. } if table == "t"));
        assert!(matches!(change("ALTER RECIPIENT acme_corp ROTATE TOKEN"), Change::RotateToken { .. }));
        assert!(matches!(change("DROP RECIPIENT IF EXISTS acme_corp"), Change::DropRecipient { if_exists: true, .. }));
        // (users' grants stay users')
        assert!(statement("GRANT SELECT ON sales.orders TO bob").is_none());
        assert!(statement("GRANT SELECT ON share_log TO bob").is_none());
        assert!(matches!(statement("GRANT INSERT ON SHARE acme TO RECIPIENT r"), Some(crate::write::Stmt::Invalid(_))));
        // (OR REPLACE would drop a share's tables and grants, or end a recipient's token: refused, invariant 192)
        for sql in ["CREATE OR REPLACE SHARE acme", "create or replace recipient acme_corp"] {
            assert!(matches!(crate::write::parse(sql), Some(crate::write::Stmt::Refused("0A000", e)) if e.contains("replacing one would drop")), "{sql}");
        }
    }
}
