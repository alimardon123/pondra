//! Branches (ADR-047): `CREATE DATABASE dev CLONE prod` makes a database that is prod as it was at
//! that moment, copying none of its files. The branch lists prod's files where they are, under
//! `_base/<id>/` (a prefix naming prod, so a file is named with its lake wherever it is read or
//! cached: `Lake::full`, `Lake::object`), and copies only prod's log tail into its first commit.
//! Its own writes go under its own prefix, and it never deletes outside it (`Lake::delete`).
//! prod keeps every file that was live when the branch was made, for as long as its pin is there
//! (`pn/`: `tier::expire`, the orphan sweep); a branch of a branch pins every lake it reads.
use crate::ddl::Ddl;
use crate::objects::{all_kinds, OnClone};
use crate::store::{json, table_key, Lake, TableMeta};
use crate::views::View;
use crate::write::Request;
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;

mod withheld; // (the tables that come without rows, as the branch's maker may not read them: ADR-162)
pub use withheld::{Maker, Reads};

/// The database's identity (`Identity`): bound by its first apply, never changed; a clone never copies it (`make`); `applies::bind` binds it.
pub(crate) const IDENTITY: &str = "z/identity";
/// The environment every branch sends (`project::section`; `applies::bind`): a branch's own database takes `[branch]`.
pub(crate) const BRANCH_ENV: &str = "branch";

/// Which environment a database is, and the ones it may never be. Its id is random and made with the record.
#[derive(Serialize, Deserialize, Clone, Default)]
pub(crate) struct Identity {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) env: Option<String>,
    #[serde(default)]
    pub(crate) not: Vec<String>,
    /// The first project that applied to it: several may share a database, so this names none out (`applies::bind`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) project: Option<String>,
    pub(crate) at_ms: u64,
    pub(crate) by: String,
}

impl Identity {
    /// A clone's identity: a new id and no environment yet; it is never its base's environment or the base's name, except `branch`.
    pub(crate) fn of_clone(base: Option<Identity>, base_name: &str, by: &str, now: u64) -> Identity {
        let mut not = base.as_ref().map(|b| b.not.clone()).unwrap_or_default();
        let base_env = base.as_ref().and_then(|b| b.env.clone());
        for name in base_env.into_iter().chain(std::iter::once(base_name.to_string())) {
            if !name.eq_ignore_ascii_case(BRANCH_ENV) && !not.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
                not.push(name);
            }
        }
        Identity { id: uuid::Uuid::new_v4().simple().to_string(), env: None, not, project: None, at_ms: now, by: by.into() }
    }
}

/// The catalog key of a branch's bases (`Bases`).
pub const BASES: &str = "bs";

/// A branch's records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "pn/", owner: "branch", holds: "a branch's pin: the base's files it still reads (pin_key)" },
    crate::records::Prefix { prefix: BASES, owner: "branch", holds: "the lakes a branch is made from" },
];
/// A pin is taken this long before its base's leader commits it: garbage is stamped by whichever
/// leader made it, and a leader since may run a little behind on its clock.
const MARGIN_MS: u64 = 60_000;

/// What a branch reads besides itself: its base, and its base's bases (each by its id).
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Bases {
    pub base: String,  // the lake it was made from
    pub at_ms: u64,    // when
    pub me: String,    // its own place, as its bases' pins name it
    pub lakes: BTreeMap<String, Base>,
    // (what it was made with: `SHOW CREATE DATABASE` gives it, and REFRESH brings no schema it
    // left out; none: all)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<String>,
    #[serde(default = "yes")]
    pub data: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>, // (who made it: it or an admin drops it, `door`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<Agent>, // (whose WRITES TO BRANCH branch it is, and when it expires: `agent::mine`, `agent::expire`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made: Option<MadeWith>, // (what it was made with: `own_writes`; none for a branch made by an older release)
    /// The base's schemas a clone limited to some did not take (`make`): what a pull request's own apply may not use
    /// (`apply::schemas_named`, refused). Empty: all taken.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<String>,
    /// The base's tables that are here without its rows, as the branch's maker may not read them whole there (ADR-162).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub withheld: Vec<String>,
}

impl Bases {
    /// The base it was made from, as its record keeps it: its id (which its files are named by, `_base/<id>/…`) and
    /// its `Base`, found by its url, never worked out from the url again, so a base moved or re-keyed is this one
    /// record changed (N4, after the redesign).
    pub fn own(&self) -> Option<(&str, &Base)> { self.lakes.iter().find(|(_, b)| b.url == self.base).map(|(id, b)| (id.as_str(), b)) }
}

/// What a branch was made with: the log's next segment number (`n`) it was made at, and the digest of its definitions
/// then (`definitions`). A branch that writes moves `n`; a definition changed or made or dropped moves the digest.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct MadeWith {
    pub n: u64,
    pub defs: u64,
}

/// A branch made for a principal under WRITES TO BRANCH (step 6 piece 6d, `agent.rs`): whose it is, and when it goes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Agent {
    pub user: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Base {
    pub url: String,
    pub ms: u64, // its pin: every file live then is kept
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>, // its key there, in the clear (no master key every node shares, or kept before): its pin renewed and let go with it (`keyed`, ADR-058)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<Sealed>, // (its key there, sealed by the master key: `Base::key`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>, // (a base on another server: its URL, where its leader is asked for pins)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool, // (a base on another server, read with a read-only key: ADR-058)
}

/// A branch's key sealed as the lake's own keys are (`users::Kept`): a data key of its own, wrapped.
#[derive(Serialize, Deserialize, Clone)]
pub struct Sealed {
    sealed: String,
    key: String,
}

impl Base {
    /// Its key there, opened when it is kept sealed.
    pub fn key(&self) -> Result<Option<String>> {
        let Some(s) = &self.sealed else { return Ok(self.key.clone()) };
        let plain = crate::ext::unseal(&s.sealed, &s.key).map_err(|e| anyhow::anyhow!("this branch's key in {} is sealed by a master key this node doesn't have ({e:#}): every node needs the same PONDRA_SECRET_KEY (or PONDRA_KMS_COMMAND)", self.url))?;
        Ok(Some(String::from_utf8(plain)?))
    }

    /// Its key sealed by the master key when every node shares one (`ext::shared_master`; never this
    /// machine's own, which another node couldn't open), or wrapped again after the master key
    /// changed. Whether it changed.
    fn seal(&mut self) -> Result<bool> {
        if let Some(s) = &mut self.sealed {
            let Some(key) = crate::ext::rewrapped(&s.key)? else { return Ok(false) };
            s.key = key;
            return Ok(true);
        }
        match self.key.take() {
            Some(k) if crate::ext::shared_master() => {
                let (sealed, key) = crate::ext::seal(k.as_bytes())?;
                self.sealed = Some(Sealed { sealed, key });
                Ok(true)
            }
            k => {
                self.key = k;
                Ok(false)
            }
        }
    }

    /// On another server (ADR-058): read with a read-only key, its leader at an endpoint.
    pub fn away(&self) -> bool { self.read_only || self.endpoint.is_some() }
}

/// A base's promise to a branch: every file live at `ms` stays until this goes.
#[derive(Serialize, Deserialize, Clone)]
pub struct Pin {
    pub lake: String,
    pub ms: u64,
    pub at_ms: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lease: bool, // (a branch on another server's: it renews it, and it goes when it isn't renewed: `lapse`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>, // (the limited user who made it, a CLONE grant's: it renews only its own pins; none for the cluster's, an admin's, a superuser's)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<String>, // (the release the server holding it said it runs at its last pin or renewal: a base names who an older release would leave behind before it raises its format, N1; none: this server's own, or a pin from before)
    /// When its branch last listed this lake (CLONE, REFRESH), once a renewal has moved `at_ms` on (`newest`). None: at `at_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed_ms: Option<u64>,
    /// Whose rights here its rows are held to, now and at each REFRESH (ADR-162). None: a pin from before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker: Option<Maker>,
}

impl Pin {
    /// When its branch last listed what is here. Its `ms` is before that: a branch made or refreshed lists what is there then,
    /// not what was at `ms`, and the sweep took a file it listed that this lake had let go of unlisted, a purged table's
    /// (12-22 hunt C1).
    fn newest(&self) -> u64 { self.listed_ms.unwrap_or(self.at_ms).max(self.ms) }
}

/// `CLONE a [WITH (schemas = (x, y))] [WITH NO DATA]`.
#[derive(Serialize, Deserialize, Clone)]
pub struct CloneOf {
    pub from: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<String>,
    #[serde(default = "yes")]
    pub data: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>, // (who makes it, stamped where the statement comes in: `door`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<Agent>, // (the node's own making of an agent branch, `agent::ready`; `stamp` clears it from any other)
    #[serde(default, skip_serializing_if = "Reads::none")]
    pub reads: Reads, // (the tables of `from` its maker reads whole, stamped by `door`: the others come without rows)
}

/// What the new lake's leader is asked to make of itself.
#[derive(Serialize, Deserialize, Clone)]
pub struct Make {
    pub base: String,
    pub me: String,
    pub lakes: BTreeMap<String, Base>,
    #[serde(default)]
    pub schemas: Vec<String>,
    pub data: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<(String, crate::ext::Secret)>, // (the bucket keys its bases on other servers are read with: kept in its own catalog)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<crate::users::User>, // (its maker, as the database making it has it: a superuser in the branch)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<Agent>, // (its mark, carried from the statement's `CloneOf` by `create`)
    #[serde(default, skip_serializing_if = "Reads::none")]
    pub reads: Reads, // (the base's tables that come with their rows: missing, none do)
}

fn yes() -> bool { true }

/// A lake's id in its branches' paths: stable across processes and builds (FNV-1a).
pub fn id_of(url: &str) -> String {
    let h = url.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
    format!("{:012x}", h & 0xffff_ffff_ffff)
}

pub(crate) fn pin_key(branch: &str) -> String { format!("pn/{}", id_of(branch)) }

/// Is `name` (a table or view, `schema.t` or `t`) in the schemas a clone took (none: all)?
fn took(schemas: &[String], name: &str) -> bool {
    schemas.is_empty() || schemas.iter().any(|s| s == name.split_once('.').map_or(crate::text::PUBLIC, |(s, _)| s))
}

/// What a clone limited to some schemas takes of a registered prefix (`limited`). `BySchema`: each record by its object's
/// schema (`takes_key`). `Whole`: as it is, as today. `Filtered`: a part of it cut where `make` reads it (`dp`, `u`, `ld`).
/// `Out`: nothing (the logs, which are folded into the branch's own files instead; sign-ins; attachments; pins; files).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Share { BySchema, Whole, Filtered, Out }

/// What a clone limited to schemas takes of prefix `p`. A prefix nobody classes stays out (`classed`, and its test).
pub(crate) fn limited(p: &str) -> Share { classed(p).unwrap_or(Share::Out) }

/// The class of each prefix the registry holds (`records::prefixes`), or None for one not classed here. A unit test walks the
/// registry and fails on one that is missing, so a new prefix is decided on when it is added.
fn classed(p: &str) -> Option<Share> {
    use Share::*;
    Some(match p {
        // (a comment or a fact (`cm`, `ab`) is its object's: `object_taken`)
        "ns/" | "t/" | "q/" | "v/" | "sq/" | "ix/" | "ty/" | "r/" | "j/" | "k/" | "fd/" | "cm/" | "ab/" => BySchema,
        // (what a pull request needs to run the migrations it has run: `dm`, `df`; the producers' and views' marks, and the
        // database's settings, installed extensions (their functions are the database's, no schema's) and the lake's format: none
        // holds a row or a project's code)
        "dm/" | "df/" | "p/" | "g/" | "w/" | "tg/" | "xt/" | "format" | "binding" | "defaults" | "c" | "n" | "b" => Whole,
        // (a user's record: its roles and their grants on what came, no sign-in; a project's applies: its objects and shapes of
        // the schemas taken; the loads of the tables taken, `ld`)
        "u/" | "dp/" | "ld/" => Filtered,
        // (the logs (`s/`, `d/`): their rows are every schema's, so the rows not yet in files are folded instead; sign-ins, keys,
        // secrets, shares, attachments, pins, plans waiting, locks, dropped definitions, workspace-bound records, replicas)
        "s/" | "d/" | "jt/" | "pn/" | "pa/" | "dl" | "bs" | "a/" | "cn/" | "o/" | "xo/" | "ex/" | "e/" | "sh/" | "sr/" | "ip/"
        | "zb/" | "x/" | "i/" | "f/" | "wu/" | "dt/" | "dk/" | "rf/" | "fu/" | "dep/" | "z/auth" | "z/protect" | "z/signed"
        | "z/identity" | "bk" | "quiet" | "m" | "mt" => Out,
        _ => return None,
    })
}

/// Whether a clone limited to `schemas` takes the record `key`: nothing of a prefix that is `Out`, a record of another schema
/// out, and the `Whole` and `Filtered` ones taken (`make` cuts the `Filtered` ones where it reads them).
pub(crate) fn takes_key(key: &str, schemas: &[String]) -> bool {
    let Some(p) = crate::records::prefix_of(key) else { return false };
    let name = &key[p.len().min(key.len())..];
    match limited(p) {
        Share::Out => false,
        Share::Whole | Share::Filtered => true,
        Share::BySchema => match p {
            "ns/" => schemas.iter().any(|s| s == name),
            "cm/" | "ab/" => object_taken(name, schemas),
            _ => took(schemas, name),
        },
    }
}

/// Whether a comment or fact about `rest` (`family/name`, as `cm/` and `ab/` key it) is of an object a clone takes: a column's
/// by its table, a kind's by its name when every kind of its family is one `BySchema` keeps (`cm/relation/sales.t`).
fn object_taken(rest: &str, schemas: &[String]) -> bool {
    let Some((family, name)) = rest.split_once('/') else { return false };
    match family {
        "column" => took(schemas, name.split('/').next().unwrap_or_default()),
        "schema" => schemas.iter().any(|s| s == name),
        _ => {
            let kinds: Vec<&'static str> = all_kinds().filter(|k| k.family == family).map(|k| k.prefix).collect();
            !kinds.is_empty() && kinds.iter().all(|p| limited(p) == Share::BySchema) && took(schemas, name)
        }
    }
}

/// A user's record as a clone limited to `schemas` takes it (`u/`): none for a user who signs in (the maker's is written by
/// `make` itself), and a role without its sign-in (no verifier, no tokens) with the grants on what came only (a grant of the
/// lake, a secret, a database or an extension's object is none of a branch's).
fn limited_user(v: &[u8], schemas: &[String]) -> Option<Vec<u8>> {
    use crate::users::{On, User};
    let mut u: User = serde_json::from_slice(v).ok()?;
    if u.login {
        return None;
    }
    u.verifier = None;
    u.tokens.clear();
    u.grants.retain(|g| match &g.on {
        On::Table(t) => took(schemas, t),
        On::Schema(s) => schemas.iter().any(|x| x == s),
        On::Object { kind, name } => kind == crate::pg_roles::SEQUENCE && schemas.iter().any(|x| x == crate::pg_roles::schema_of(name)), // (`s.*`, its schema's, too)
        On::Lake | On::Secret(_) | On::Database(_) => false,
    });
    Some(json(&u))
}

/// An apply record as a clone limited to `schemas` takes it (`dp/`): its objects and shapes of those schemas, and no steps,
/// tests or error (what a project did to the schemas it doesn't take is none of the branch's).
fn limited_record(v: &[u8], schemas: &[String]) -> Option<Vec<u8>> {
    let mut r: crate::applies::Record = serde_json::from_slice(v).ok()?;
    r.objects.retain(|k, _| k.split_once(' ').is_some_and(|(_, n)| took(schemas, n)));
    r.shapes.retain(|n, _| took(schemas, n));
    r.steps.clear();
    r.tests.clear();
    r.error = None;
    Some(json(&r))
}

/// `_base/<id>/rest` as (id, rest): the lake reads such a path in the base (`store::base_path`).
pub use crate::store::base_path as split;

use crate::store::{rebase, rebase_file};

/// Whether `lake` was made by CLONE (it has bases): a clone keeps only what signs in as itself, so it never holds the
/// server's own cloud identity (`ext::not_in_clone`), and an apply in one plans as a branch's (`apply`).
pub async fn is_clone(lake: &Lake) -> Result<bool> { Ok(lake.cat.get_raw(BASES).await?.is_some()) }

/// Lake::open: the bases a branch reads, so its paths resolve (`Lake::full`, `Lake::object`). A base
/// on another server is read with the bucket key its branch keeps (ADR-058), as the node's own work: the branch's maker
/// was asked for it when the branch was made (`make`), and the lake is opened once for whoever asks next.
pub async fn load(lake: &Lake) -> Result<()> {
    if let Some(b) = lake.cat.get::<Bases>(BASES).await? {
        // (a backup keeps its bases' files as its own, under `data/_bases` (`backup::place`): one whose catalog names a base
        // was written so, and its bases are not opened, since a read of one reads whatever path or node its catalog names)
        if !b.lakes.is_empty() && crate::backup::frozen(lake) {
            bail!(crate::codes::coded("0A000", format!("{} is a backup, whose base files are its own (data/_bases): its catalog names bases, so it isn't opened: make the backup again", lake.url)));
        }
        for base in b.lakes.values() {
            ensure!(same_kind(&lake.url, &base.url), crate::codes::coded("0A000", format!("{} can't be a base of {}: a branch lives where its base does, so make it there", base.url, lake.url)));
        }
        let secrets = match b.lakes.values().any(|b| b.read_only) {
            true => crate::ext::list(lake).await?,
            false => vec![],
        };
        for (id, base) in b.lakes {
            if base.read_only {
                crate::ext::reach_base(&lake.node.reaches, &secrets, &base.url, base.endpoint.as_deref(), &crate::auth::Principal::node().scope)?;
            }
            lake.add_base(&id, &base.url)?;
        }
    }
    Ok(())
}

/// Whether a branch at `lake` may have `base`: it lives where its base does, a folder's on this machine, a bucket's in a
/// bucket, a lake in memory's in memory (`store::place`), and a node's lake (`pondra://`) is a base only of that same lake.
/// A catalog's bases are opened with this node's own credentials, so one named anywhere else is never opened (pass 3, S1).
fn same_kind(lake: &str, base: &str) -> bool {
    use crate::store::{place, Place};
    match (place(lake), place(base)) {
        (Ok(Place::Served), Ok(Place::Served)) => base.trim_end_matches('/') == lake.trim_end_matches('/'),
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// `CREATE DATABASE name CLONE from` (this lake's leader, under its lock), asked by `asker`, whose base's pin it makes.
pub async fn create(lake: &Lake, name: &str, if_not_exists: bool, dir: Option<String>, of: CloneOf, asker: &crate::auth::Principal) -> Result<Value> {
    crate::ddl::database_name(name)?;
    crate::ddl::not_system(name, "give the branch another name")?; // (before anything is copied)
    let (base, inherited) = base(lake, &of.from).await?;
    let away = lake.node.reaches.of(&base); // (a base on another server: its key and its leader's URL, ADR-058)
    let dir = crate::ddl::full(&dir.unwrap_or_else(|| crate::ddl::beside(&lake.url, name)))?;
    ensure!(same_kind(&dir, &base), crate::codes::coded("0A000", format!("a branch lives where its base does, so give a LOCATION there: {base} is {}", if crate::store::served(&base) { "a node's lake" } else if base.contains("://") { "in a bucket" } else { "a folder on this machine" })));
    let gone = crate::ddl::let_go(&dir, name, Some(&lake.node.reaches)).await?; // (a dropped one there, kept to be undropped: this one takes its place)
    if crate::ddl::has_catalog(&dir, Some(&lake.node.reaches)).await? {
        ensure!(if_not_exists, crate::codes::coded("42P04", format!("a lake is at {dir} already: ATTACH '{dir}' AS {name} (or CREATE DATABASE IF NOT EXISTS {name} CLONE {})", of.from)));
        let attached = attach(lake, name, dir).await?;
        if let Some(a) = &of.agent {
            crate::agent::keep(lake, name, a).await?; // (the node's own, at a sign-in: an agent's branch kept for its EXPIRING again, `agent::ready`)
        }
        return Ok(attached);
    }
    // The maker's record, as this lake has it, which the branch makes a superuser (`make`): a user
    // of this database's, or, for someone an identity provider vouches for with no user here
    // (`USERS 'any'`), a login of that name. A token's name is stamped on none (`stamp`): no owner.
    let owner = match &of.owner {
        Some(n) => Some(lake.cat.get::<crate::users::User>(&crate::users::user_key(n)).await?.unwrap_or(crate::users::User { login: true, ..Default::default() })),
        None => None,
    };
    let owner_name = of.owner.clone();
    // (whom the base asks again at a REFRESH: a server elsewhere's is whoever signs in there, which `pin` finds itself)
    let maker = match &of.owner {
        Some(n) if base == lake.url => Maker::User(n.clone()),
        _ if away.is_some() || of.reads == Reads::All => Maker::Whole,
        _ => Maker::Nobody,
    };
    let mut who = of.owner.clone();
    // Pins first, then the branch's first commit, which reads its base at a version that holds
    // its pin: every file it lists is then kept.
    let mut lakes = inherited.lakes.clone();
    let mut pinned = vec![];
    let made = async {
        let pinning = pin_in(lake, &base, &dir, None, None, away.is_some(), Some(asker), Some(maker)).await;
        let p = match base == lake.url {
            true => pinning?,
            false => pinning.with_context(|| match &away {
                Some(r) => format!("pinning it in {}: its leader{} is asked with the TYPE pondra secret's token, whose user needs GRANT CLONE there", of.from, r.endpoint.as_ref().map(|e| format!(" at {e}")).unwrap_or_default()),
                None => format!("pinning it in {}: a database that signs in on its own is cloned on its own node (CREATE DATABASE … CLONE … there), or by nodes that share its admin token", of.from),
            })?,
        };
        pinned.push((base.clone(), p.key.clone()));
        // (a server elsewhere's rows go by what its own answer says: one from before says nothing, so none come)
        let reads = match p.reads {
            Some(there) => of.reads.clone().and(there),
            None if away.is_some() => Reads::default(),
            None => of.reads.clone(),
        };
        if away.is_some() {
            who = p.who.or(Some("the token this server signs in there with".into()));
        }
        let schemas = schemas_taken(&of, p.schemas)?; // (refused here, after the pin: the error path lets it go)
        for (id, b) in inherited.lakes.iter() {
            // (the key their pins give this branch, not the one its base gave it)
            let key = pin_in(lake, &b.url, &dir, Some(b.ms), None, b.away(), Some(asker), Some(Maker::Nobody)).await?.key; // (never refreshed from: the branch's own base is)
            if let Some(e) = lakes.get_mut(id) {
                e.key = key.clone();
                e.sealed = None; // (the inherited sealed key is the base branch's, never ours)
            }
            pinned.push((b.url.clone(), key));
        }
        let (endpoint, read_only) = (away.as_ref().and_then(|r| r.endpoint.clone()), away.as_ref().is_some_and(|r| r.read_only));
        lakes.insert(id_of(&base), Base { url: base.clone(), ms: p.ms, key: p.key, sealed: None, endpoint, read_only });
        for b in lakes.values_mut() {
            b.seal()?; // (sealed before they leave this node: the request to the branch's leader carries them so)
        }
        // (the bucket keys of the bases on other servers, which the branch reads with)
        let urls: Vec<String> = lakes.values().filter(|b| b.read_only).map(|b| b.url.clone()).collect();
        let secrets = crate::ext::lent(lake, &urls).await?;
        let make = Make { base: base.clone(), me: dir.clone(), lakes, schemas, data: of.data, secrets, owner, owner_name, agent: of.agent.clone(), reads };
        Box::pin(crate::write::send(&dir, Request::Ddl(Ddl::Branch(make), None, None), &lake.node)).await
    }.await;
    let made = match made {
        Ok(v) => v,
        Err(e) => {
            // (nothing half made stays, neither the lake nor its pins; of one that may stand, both do)
            let (e, gone) = crate::ddl::never_was(&dir, Some(&lake.node.reaches), e).await;
            for (b, key) in pinned.into_iter().filter(|_| gone) {
                let _ = unpin_in(lake, &b, &dir, key.as_deref()).await;
            }
            return Err(e.context(format!("cloning {}", of.from)));
        }
    };
    let attached = attach(lake, name, dir).await?;
    let mut out = j!({"database": name, "cloned": of.from, "tables": made["tables"], "dir": attached["dir"]});
    let names = |k: &str| made[k].as_array().map(|a| a.iter().filter_map(|t| t.as_str().map(String::from)).collect::<Vec<String>>()).unwrap_or_default();
    let withheld = withheld::notice(&names("withheld"), &names("withheld_views"), who.as_deref().unwrap_or("its maker"), &of.from);
    let notes: Vec<&str> = gone.as_deref().into_iter().chain(made["notice"].as_str()).chain(withheld.as_deref()).collect();
    if !notes.is_empty() {
        out["notice"] = notes.join("; ").into();
    }
    Ok(out)
}

/// The schemas a clone takes: the ones it names, within what its base's pin lets this caller clone (a
/// user granted CLONE on some schemas only; none: all of them, and none named: the ones allowed).
fn schemas_taken(of: &CloneOf, allowed: Option<Vec<String>>) -> Result<Vec<String>> {
    let Some(allowed) = allowed else { return Ok(of.schemas.clone()) };
    ensure!(!allowed.is_empty(), "{} lets this server clone no schema (GRANT CLONE ON SCHEMA … there)", of.from);
    if of.schemas.is_empty() {
        return Ok(allowed);
    }
    ensure!(of.schemas.iter().all(|s| allowed.contains(s)), crate::codes::coded("42501", format!("{} lets this server clone {} only (GRANT CLONE ON SCHEMA … there)", of.from, allowed.join(", "))));
    Ok(of.schemas.clone())
}

/// What a user granted CLONE may ask over `/cluster/ddl`: a pin of a branch, and nothing else (ADR-058).
pub fn cloning(d: &Ddl) -> Result<()> {
    ensure!(matches!(d, Ddl::Pin { .. }), "permission denied: CLONE pins a branch, and does nothing else");
    Ok(())
}

/// Where a pin's call comes in (`/cluster/ddl`): the release its server said it runs (`format::said`), unless the
/// statement already carries one (a follower's forward to its leader keeps the asking server's). N1.
pub fn said_release(d: &mut Ddl, said: String) {
    if let Ddl::Pin { release: r @ None, .. } = d {
        *r = Some(said).filter(|s| !s.is_empty());
    }
}

/// The lake a clone is of (this one, or one attached here), and its own bases.
async fn base(lake: &Lake, from: &str) -> Result<(String, Bases)> {
    let from = crate::text::database(from);
    if from == crate::ddl::lake_name(lake) {
        return Ok((lake.url.clone(), lake.cat.get(BASES).await?.unwrap_or_default()));
    }
    let other = lake.attached.read().unwrap().iter().find(|(n, _)| *n == from).map(|(_, l)| l.clone());
    let Some(other) = other else { bail!(crate::codes::coded("3D000", format!("no database {from} here: a clone is of this database or one attached to it"))) };
    let bases = other.cat.get(BASES).await?.unwrap_or_default();
    Ok((other.url.clone(), bases))
}

/// The lake at `dir`, a branch made or found there, attached here as `name`. (By the node: an ATTACH plans nothing.)
async fn attach(lake: &Lake, name: &str, dir: String) -> Result<Value> {
    crate::ddl::apply(lake, Ddl::Attach { name: name.into(), dir, read_only: false, endpoint: None }, &crate::auth::Principal::node()).await
}

/// What a pin answers: its time, and when it was written (by that leader's clock), the key its pin
/// gives the branch, and the schemas its user may clone (None: all of them).
struct Pinned {
    ms: u64,
    at_ms: u64,
    key: Option<String>,
    schemas: Option<Vec<String>>,
    reads: Option<Reads>, // (the tables there the branch's maker reads whole now; None: a base from before, or a pin that doesn't say whose it is)
    who: Option<String>,  // (the maker, as that lake names it)
}

/// Pin `branch` in the lake at `at`: here, or through its own leader (invariant 20), with `key` when
/// it has one (a branch's renewal, `keyed`). `lease`: the branch is on another server (`pin`). `asker`: who asks for it
/// (None: the node's own renewal, `renew`, which lists nothing). `maker`: whose branch it is, as it is made (`pin`).
#[allow(clippy::too_many_arguments)]
async fn pin_in(lake: &Lake, at: &str, branch: &str, ms: Option<u64>, key: Option<&str>, lease: bool, asker: Option<&crate::auth::Principal>, maker: Option<Maker>) -> Result<Pinned> {
    let renewed = asker.is_none();
    let v = match at == lake.url {
        true => pin(lake, branch, ms, lease, None, renewed, asker, maker).await?,
        false => Box::pin(crate::write::send_as(at, Request::Ddl(Ddl::Pin { lake: branch.into(), ms, lease, release: None, renewed, maker }, None, None), key, &lake.node)).await?, // (the receiver stamps its release)
    };
    Ok(Pinned {
        ms: v["ms"].as_u64().context("a pin's time")?,
        at_ms: v["at_ms"].as_u64().unwrap_or(0),
        key: v["key"].as_str().map(String::from),
        schemas: v["schemas"].as_array().map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect()),
        reads: serde_json::from_value(v["reads"].clone()).ok(),
        who: v["maker"].as_str().map(String::from),
    })
}

async fn unpin_in(lake: &Lake, at: &str, branch: &str, key: Option<&str>) -> Result<()> {
    match at == lake.url {
        true => drop(unpin(lake, branch).await?),
        false => drop(Box::pin(crate::write::send_as(at, Request::Ddl(Ddl::Unpin { lake: branch.into() }, None, None), key, &lake.node)).await?),
    }
    Ok(())
}

/// A base's leader: keep every file live at `ms` (now, less a margin, unless a branch of a branch
/// carries its own base's on) while `branch` is there. A lease (a branch on another server) goes when
/// it isn't renewed (`lapse`). `release`: what the asking server said it runs (`said_release`), None for this server's own.
/// `renewed`: the pin is kept on, by a branch that lists nothing now (`Pin::listed_ms`; an older server's renewal doesn't say
/// so, and holds more). `asker`: who asks for it (None: the node's own renewal, `renew`). `maker`: whose branch it is, said as
/// it is made, and taken from a node alone; none said, a branch listing this lake again (REFRESH), whose maker the pin keeps.
#[allow(clippy::too_many_arguments)]
pub async fn pin(lake: &Lake, branch: &str, ms: Option<u64>, lease: bool, release: Option<String>, renewed: bool, asker: Option<&crate::auth::Principal>, maker: Option<Maker>) -> Result<Value> {
    let (key, now) = (pin_key(branch), crate::log::now_ms());
    let mut release = release;
    let mut ms = ms.unwrap_or(now.saturating_sub(MARGIN_MS));
    // (a user who may only clone is a server elsewhere's: its pin is a lease, and once one, always)
    let mut lease = lease || asker.is_some_and(|a| a.scope.clones().is_some());
    // (a user who may only clone makes the pins it makes its own: it renews those alone, so it is never given
    // another branch's key, nor makes another's pin a lease)
    let limited = asker.is_some_and(|a| !a.scope.whole());
    let me = match limited {
        true => asker.map(|a| a.name.clone()).filter(|n| !n.is_empty()),
        false => None,
    };
    let mut by = me.clone();
    let mut listed_ms = None;
    let made = maker.is_some();
    // (whoever signs in here is the maker, whatever the statement says; a node, or its token, says whose it is)
    let mut maker = maker.map(|said| match asker.and_then(person) {
        Some(n) => Maker::User(n),
        None if limited => Maker::Nobody,
        None => said,
    });
    if let Some(p) = lake.cat.get::<Pin>(&key).await? {
        listed_ms = renewed.then(|| p.listed_ms.unwrap_or(p.at_ms));
        ensure!(!limited || p.by == me, crate::codes::coded("42501", format!("permission denied: {branch} is pinned by another; a CLONE grant renews only the pins it made")));
        ms = ms.min(p.ms);
        lease |= p.lease;
        maker = maker.or(p.maker).or(p.by.clone().map(Maker::User)); // (one from before says who may only clone alone)
        release = release.or(p.release); // (a renewal that says nothing keeps what the last one said)
        if !limited {
            by = p.by; // (a cluster's or an admin's renewal keeps who made the pin)
        }
    }
    lake.cat.commit(vec![(key, json(&Pin { lake: branch.into(), ms, at_ms: now, lease, by, release, listed_ms, maker: maker.clone() }))], &[]).await?;
    let mut out = j!({"pinned": branch, "ms": ms, "at_ms": now, "key": key_for(lake, branch).await?});
    // (a user granted CLONE on some schemas only: the branch takes only those, and says so here)
    if let Some(s) = asker.and_then(|a| a.scope.clones()).filter(|s| !s.is_empty()) {
        out["schemas"] = j!(s);
    }
    // (what its maker reads whole now: as it signed in, when it makes the branch, since a provider's token may give it roles its
    // record hasn't; by its record, when the branch lists this lake again. A renewal lists nothing, and is told nothing)
    let reads = match (&maker, asker) {
        _ if renewed => None,
        (Some(_), Some(a)) if made => Some(Reads::here(lake, &a.scope).await?),
        (Some(m), _) => Some(m.reads(lake).await?),
        (None, _) => None,
    };
    if let Some(r) = reads {
        out["reads"] = serde_json::to_value(r)?;
    }
    if let Some(Maker::User(n)) = &maker {
        out["maker"] = j!(n);
    }
    Ok(out)
}

pub async fn unpin(lake: &Lake, branch: &str) -> Result<Value> {
    lake.cat.commit(vec![], &[pin_key(branch)]).await?;
    Ok(j!({"unpinned": branch}))
}

/// A branch's key in this lake: its pin renewed and let go with it, nothing else (`keyed`).
/// Derived from the lake's own key, so asked again (a retried CLONE) it is the same, until the
/// lake's keys are made new as they are sealed (`users::seal_keys`).
pub async fn key_for(lake: &Lake, branch: &str) -> Result<String> {
    Ok(format!("pb_{}", crate::users::sign_for(lake, "branch-key", branch.as_bytes()).await?))
}

/// `/cluster/ddl` with a branch's key: a renewal or an unpin of that branch's pin, while there is
/// one (a key makes no pin, nor an older one: a branch keeps no more of its base than it was given).
pub async fn keyed(lake: &Lake, d: &Ddl, key: &str) -> Result<()> {
    let branch = match d {
        Ddl::Pin { lake: b, ms: None, .. } | Ddl::Unpin { lake: b } => b,
        _ => bail!("permission denied: a branch's key renews or lets go of its own pin, and does nothing else"),
    };
    let want = key_for(lake, branch).await?;
    if !crate::crypto::same(want.as_bytes(), key.as_bytes()) {
        // (a key given before the lake's keys were sealed, signed with the sessions' key that was kept in the clear:
        // whoever copied that from the bucket can make any branch's. It renews its pin, so a branch made then keeps
        // reading its base; it never lets one go, which would have the base's retention delete what a branch reads
        // (11-01 audit L12). Such a branch's pin, its lease no longer renewed once the branch is dropped, lapses.)
        let old = crate::users::signed_before_sealing(lake, "branch-key", branch.as_bytes()).await?.map(|s| format!("pb_{s}"));
        ensure!(old.is_some_and(|o| crate::crypto::same(o.as_bytes(), key.as_bytes())), "permission denied: not {branch}'s key");
        ensure!(
            !matches!(d, Ddl::Unpin { .. }),
            "permission denied: {branch}'s key was given before {}'s keys were sealed, so it renews its pin and doesn't let it go: the pin lapses once it isn't renewed (PONDRA_PIN_LEASE_SECS)",
            lake.url
        );
    }
    ensure!(matches!(d, Ddl::Unpin { .. }) || lake.cat.get::<Pin>(&pin_key(branch)).await?.is_some(), "permission denied: {branch} has no pin in {}: a branch's key renews its pin, it never makes one", lake.url);
    Ok(())
}

/// May the request being served (its `scope`) clone from, or refresh, another database attached here?
/// (`users::across`: one that signs in on its own is cloned through its own sign-in, on its own
/// node, or with the nodes' tokens.) Checked where the statement comes in: the leader it goes
/// to runs it as the node. A branch's own REFRESH goes by its key (`keyed`).
pub async fn may(lake: &Lake, d: &Ddl, scope: &crate::rights::Scope) -> Result<()> {
    let name = match d {
        Ddl::CreateDatabase { clone: Some(of), .. } => crate::text::database(&of.from),
        Ddl::Refresh { database: Some(db), .. } => db.clone(),
        _ => return Ok(()),
    };
    let other = lake.attached.read().unwrap().iter().find(|(n, _)| *n == name).map(|(_, l)| l.clone());
    match other {
        Some(o) if name != crate::ddl::lake_name(lake) => crate::users::across(lake, &o, &name, scope).await,
        _ => Ok(()),
    }
}

/// Where a statement comes in (`write::on_node_listed`, instead of `may`): what a user who isn't a
/// superuser may branch or drop, and who makes a branch, its owner (ADR-058). CLONE is enough to make
/// one; a branch is dropped by its owner and by nobody else. Admins and superusers are checked as
/// before (`may`). `asker`: who sends it, as its door signed it in.
pub async fn door(lake: &Lake, d: &mut Ddl, asker: &crate::auth::Principal) -> Result<()> {
    if let Ddl::CreateDatabase { name, .. } | Ddl::Attach { name, .. } | Ddl::AttachAt { name, .. } | Ddl::AttachOutside { name, .. } | Ddl::RestoreDatabase { name, .. } | Ddl::CreateSchema { name, .. } = &*d {
        crate::agent::reserved(lake, name).await?; // (an agent branch's name is the node's to make)
    }
    places(lake, d, &asker.scope).await?;
    match asker.scope.whole() {
        true => may(lake, d, &asker.scope).await?,
        false => user_door(lake, d, asker).await?,
    }
    stamp(d, asker);
    if let Ddl::CreateDatabase { clone: Some(of), .. } = d {
        of.reads = Reads::of_clone(lake, &of.from, &asker.scope).await?; // (here, where the asker's grants are: the leader and the base are asked as the node)
    }
    Ok(())
}

/// A node's lake (`pondra://host:port`) is opened with this node's admin token, so ATTACH and CREATE DATABASE name one only
/// for the node's owner (`ext::owners_only`); in a database made by CLONE, a bucket only with a secret of its own keys
/// (`ext::not_lent`). A folder is not decided here.
async fn places(lake: &Lake, d: &Ddl, scope: &crate::rights::Scope) -> Result<()> {
    let dir = match d {
        Ddl::Attach { dir, .. } | Ddl::CreateDatabase { dir: Some(dir), .. } => dir,
        _ => return Ok(()),
    };
    if matches!(crate::store::place(dir), Ok(crate::store::Place::Served)) {
        crate::ext::owners_only(dir, format!("ATTACH/CREATE DATABASE … '{dir}': a node's lake (pondra://) is opened with this node's admin token, so only the node's owner names it (the shell, `pondra sql`, connect())"))?;
    }
    let covered = crate::ext::covering(&crate::ext::list(lake).await?, dir, scope).is_some();
    crate::ext::not_lent(lake, dir, covered).await
}

/// A user who isn't a superuser: its grants decide a branch, a drop or a REFRESH (`rights::may_write` lets nothing else of its
/// through: a REFRESH only by APPLY, and `refresh_as` says which).
async fn user_door(lake: &Lake, d: &mut Ddl, asker: &crate::auth::Principal) -> Result<()> {
    if let Ddl::CreateDatabase { clone: Some(of), dir, .. } = d {
        // (a branch's files go beside its base's, on its base's server: a folder or a URL named here would be opened with this node's own credentials)
        ensure!(dir.is_none(), crate::codes::coded("42501", "permission denied: a branch made with CLONE lives beside the database it is made on; LOCATION is a superuser's choice"));
        return clone_as(lake, of, &asker.scope, &asker.name);
    }
    if let Ddl::DropDatabase { name, if_exists, .. } = d {
        return drop_as(lake, name.as_str(), *if_exists, &asker.name).await;
    }
    if let Ddl::Refresh { database, .. } = d {
        return refresh_as(lake, database.as_deref()).await;
    }
    may(lake, d, &asker.scope).await
}

/// A REFRESH by a user with APPLY (E5): of this database alone, and only one that is protected. Whoever may apply to a protected
/// database may refresh it, and a REFRESH brings rows and no definition (`refresh_body`). A full clone copies its base's grants, so
/// a developer's branch holds prod's CI user's APPLY too: that user must not throw the developer's rows away there.
async fn refresh_as(lake: &Lake, database: Option<&str>) -> Result<()> {
    let here = crate::ddl::lake_name(lake);
    if let Some(db) = database.filter(|d| *d != here) {
        bail!(crate::codes::coded("42501", format!("permission denied: {db} is refreshed on {db} itself, by whoever may apply there")));
    }
    ensure!(crate::protect::protected(lake).await?, crate::codes::coded("42501", format!("permission denied: {here} isn't protected, so its owner or an admin refreshes it")));
    Ok(())
}

/// A branch of a database, made by a user with CLONE: on this database, as its grants let it (every
/// schema, or those granted, and only those it names); on a database attached here, by its own grant.
/// Prod still decides what the attachment's token may pin (`pin`), so `may` isn't asked there.
fn clone_as(lake: &Lake, of: &mut CloneOf, a: &crate::rights::Scope, me: &str) -> Result<()> {
    let from = crate::text::database(&of.from);
    let here = crate::ddl::lake_name(lake);
    if from != here {
        ensure!(a.clones_of(&from), "permission denied: a branch of {from} here needs CLONE on it (GRANT CLONE ON DATABASE {from} TO {me}, run on {here})");
        return Ok(());
    }
    let Some(schemas) = a.clones() else { bail!("permission denied: a branch of {here} needs CLONE (GRANT CLONE ON DATABASE {here} TO {me})") };
    if schemas.is_empty() {
        return Ok(()); // (CLONE ON DATABASE: every schema)
    }
    if of.schemas.is_empty() {
        of.schemas = schemas;
    } else {
        ensure!(of.schemas.iter().all(|s| schemas.contains(s)), "permission denied: {me} may clone {} of {here} only (GRANT CLONE ON SCHEMA … TO {me})", schemas.join(", "));
    }
    Ok(())
}

/// A branch dropped by a user who isn't a superuser: by its owner alone (an admin drops any). A
/// shared one (test, a pull request's) is CI's, so a developer who may clone prod can't drop it. A
/// database that isn't there is nothing to drop with IF EXISTS.
async fn drop_as(lake: &Lake, name: &str, if_exists: bool, me: &str) -> Result<()> {
    // (attached here, or beside this lake on its server, not yet attached to this node)
    let attached = lake.attached.read().unwrap().iter().find(|(n, _)| *n == name).map(|(_, l)| l.url.clone());
    let url = attached.unwrap_or_else(|| crate::ddl::beside(&lake.url, name));
    if !crate::ddl::has_catalog(&url, Some(&lake.node.reaches)).await? || crate::undrop::lake_kept(&url, Some(&lake.node.reaches)).await?.is_some() {
        ensure!(if_exists, crate::codes::coded("3D000", format!("no database {name}")));
        return Ok(());
    }
    let bases = Lake::open(&url, false, false, lake.node.clone()).await?.cat.get::<Bases>(BASES).await?;
    match bases.and_then(|b| b.owner) {
        Some(owner) if owner == me => Ok(()),
        Some(owner) => bail!("permission denied: {name} is {owner}'s branch: {owner} or an admin drops it"),
        None => bail!("permission denied: DROP DATABASE {name} needs an admin (a user drops only the branches it made)"),
    }
}

/// Who makes a branch is stamped on the statement where it comes in (`asker`, its sender): a person, a
/// user of this database or someone an identity provider vouches for with no user here (`USERS 'any'`),
/// whose name it is. A token's (`admin`, `writer`, `reader`, the operator's) is no one's, so its branch has
/// no owner. `create` reads the maker's record, and `make` makes it the branch's superuser.
fn stamp(d: &mut Ddl, asker: &crate::auth::Principal) {
    let Ddl::CreateDatabase { clone: Some(of), .. } = d else { return };
    of.agent = None; // (a person's clone never carries the mark, even from a raw request)
    of.owner = person(asker).or(of.owner.take());
}

/// The person `asker` is: none for a token's, whoever runs the nodes, or no one.
fn person(asker: &crate::auth::Principal) -> Option<String> { Some(&asker.name).filter(|n| !n.is_empty() && !asker.operator && !crate::users::BUILT_IN.contains(&n.as_str())).cloned() }

/// Branches as readers of the lake they are made from (`pins`): their pins hold its files, a pin on lease lapses
/// (`lapse`), and a pin whose branch is gone goes (`sweep`).
pub fn readers() -> crate::pins::Pin {
    crate::pins::Pin { name: "branches", held: |l| Box::pin(pins(l)), lapse: Some(|l| Box::pin(lapse(l))), sweep: Some(|l| Box::pin(sweep(l))), floor: None }
}

/// The pins clean-up keeps files for: the oldest, and when a branch last listed what is here (`Pin::newest`; None: no
/// branch reads this lake).
pub async fn pins(lake: &Lake) -> Result<Option<(u64, u64)>> {
    let all = lake.cat.scan::<Pin>("pn/", "pn0").await?;
    Ok(all.iter().map(|(_, p)| p.ms).min().zip(all.iter().map(|(_, p)| p.newest()).max()))
}

/// Hourly, on a base's leader: a pin whose branch is gone (its lake deleted without a DROP
/// DATABASE here) goes too. An hour's grace: a pin is taken just before its branch is made. These are
/// the pins of branches on this lake's own storage, the only ones it can look at; a pin on lease (a
/// branch on another server) goes by `lapse`. A branch dropped and kept to be undropped
/// (`undrop::LAKE_MARK`) keeps its pin, so the files it reads, until its time is up: then it is deleted, and its pin goes.
pub async fn sweep(lake: &Lake) -> Result<()> {
    let now = crate::log::now_ms();
    for (key, p) in lake.cat.scan::<Pin>("pn/", "pn0").await? {
        if let Err(e) = crate::undrop::let_go_if_due(&p.lake, now, Some(&lake.node.reaches)).await {
            eprintln!("letting dropped branch {} go: {e:#}", p.lake);
            continue;
        }
        if p.at_ms + 3_600_000 < now && !crate::ddl::has_catalog(&p.lake, Some(&lake.node.reaches)).await.unwrap_or(true) {
            lake.cat.commit(vec![], &[key]).await?;
        }
    }
    Ok(())
}

/// How long a base keeps a pin on lease that isn't renewed (`PONDRA_PIN_LEASE_SECS`, 14 days).
fn lease_ms() -> u64 { crate::env::secs("PONDRA_PIN_LEASE_SECS").as_millis() as u64 }

/// How often a branch renews its pins on lease (`PONDRA_PIN_RENEW_SECS`, an hour).
pub fn renew_every() -> std::time::Duration { crate::env::secs("PONDRA_PIN_RENEW_SECS") }

/// A base's leader, each retention round: a pin on lease that wasn't renewed within
/// `PONDRA_PIN_LEASE_SECS` goes. Its branch is on another server, which this lake can't look at
/// (`sweep`), so a branch nobody uses there any more stops holding this lake's files.
pub async fn lapse(lake: &Lake) -> Result<()> {
    let now = crate::log::now_ms();
    let lapsed: Vec<(String, Pin)> = lake.cat.scan::<Pin>("pn/", "pn0").await?.into_iter().filter(|(_, p)| p.lease && p.at_ms + lease_ms() < now).collect();
    if lapsed.is_empty() {
        return Ok(());
    }
    for (_, p) in &lapsed {
        eprintln!("{}'s pin let go: not renewed for {} s (PONDRA_PIN_LEASE_SECS)", p.lake, lease_ms() / 1000);
    }
    lake.cat.commit(vec![], &lapsed.into_iter().map(|(k, _)| k).collect::<Vec<_>>()).await?;
    Ok(())
}

/// Leader, every `renew_every()`: the pins on lease this lake holds as a branch, and those of the
/// branches attached here (a branch nobody leads is renewed by whoever uses it), renewed with each
/// branch's own key, so their bases keep their files (`lapse`). Only bases on other servers, and
/// only with the key: a renewal never makes a pin that was let go.
pub async fn renew(lake: &Lake) {
    let mut lakes = vec![lake.arc()];
    lakes.extend(lake.attached.read().unwrap().iter().map(|(_, l)| l.clone()));
    for l in lakes {
        let Ok(Some(b)) = l.cat.get::<Bases>(BASES).await else { continue };
        for base in b.lakes.values().filter(|b| b.away()) {
            let renewed = async {
                let Some(key) = base.key()? else { return Ok(()) };
                pin_in(&l, &base.url, &b.me, None, Some(&key), true, None, None).await.map(|_| ()) // (the node's own renewal)
            };
            if let Err(e) = renewed.await {
                eprintln!("renewing {}'s pin in {}: {e:#} (a pin let go isn't made again: what the branch reads of it may be gone; DROP DATABASE it and CLONE again)", b.me, base.url);
            }
        }
    }
}

/// Leader: this branch's keys in its bases sealed by the master key once every node shares one, and
/// wrapped again after it changed, as the lake's own keys are (`users::seal_keys`).
pub async fn seal_keys(lake: &Lake) -> Result<()> {
    let Some(mut b) = lake.cat.get::<Bases>(BASES).await? else { return Ok(()) };
    let mut changed = false;
    for base in b.lakes.values_mut() {
        changed |= base.seal()?;
    }
    if changed {
        crate::format::require(lake, crate::users::SEALED, "a branch's keys, sealed").await?;
        lake.cat.commit(vec![(BASES.into(), json(&b))], &[]).await?;
        eprintln!("this branch's keys in its bases are sealed by its master key now");
    }
    Ok(())
}

/// What a use of `name` is refused with while it waits (`copied`), `bind` saying what binds it here (55000).
fn waits(name: &str, bind: &str) -> anyhow::Error { crate::codes::coded("55000", format!("{name} waits in this branch, as it was its base's: bind it here ({bind})")) }

/// `waits` of a connection, of an attachment, of a function.
pub fn connection_waits(name: &str) -> anyhow::Error { waits(name, &format!("CREATE OR REPLACE CONNECTION {name} …")) }
pub fn attachment_waits(name: &str) -> anyhow::Error { waits(name, &format!("[branch] attach.{name} in pondra.toml, or ATTACH … AS {name}")) }
pub fn function_waits(name: &str) -> anyhow::Error { waits(name, &format!("POST /functions/{name}")) }

/// The copy `make` writes of an outside entry (`cn/`, `a/`, `o/`, `f/`), and whether it waits. A branch's own copy of its
/// base's entry waits, so nothing reaches outside through it until this branch binds it. Not marked: an agent's branch (made
/// for its user: `marks` is false), an attachment at a moment (it has no lake of its own), and an attachment over a
/// connection, which waits with the connection (`ext::read_attached`). Read as JSON: the four kinds' types are their own
/// modules', which a branch doesn't depend on.
pub(crate) fn copied(key: &str, v: &[u8], marks: bool) -> Result<(Vec<u8>, bool)> {
    let mut e: Value = serde_json::from_slice(v)?;
    let held = |field: &str| e.get(field).is_some_and(|x| !x.is_null());
    let marked = marks && match key.split('/').next().unwrap_or_default() {
        "cn" | "f" => true,
        "a" => !held("at"),
        "o" => !held("connection"),
        _ => false,
    };
    if !marked {
        return Ok((v.to_vec(), false));
    }
    e["waiting"] = true.into();
    Ok((json(&e), true))
}

/// The new lake's leader: make this lake its base as it is now. One commit holds it all: every
/// entry but what is the base's alone (secrets, its keys, its publishing and members, the pins of
/// its own branches), the base's files listed where they are, its log tail copied, and the
/// counters (commits, segments, row ids) carried on, so rows keep their `_row_id` and `_version`
/// and what the branch writes numbers after them. A table its maker may not read whole comes with no rows, and nothing of
/// them is in what is copied (ADR-162).
pub async fn make(lake: &Lake, m: Make, scope: &crate::rights::Scope) -> Result<Value> {
    if let Some(b) = lake.cat.get::<Bases>(BASES).await? {
        if b.base != m.base {
            return Err(crate::codes::coded(crate::ddl::TAKEN, format!("{} is a branch of {} already", lake.url, b.base)));
        }
        return Ok(j!({"branch": lake.url, "of": m.base, "unchanged": true})); // (asked again: done)
    }
    if !lake.cat.scan_raw("t/", "t0").await?.is_empty() {
        return Err(crate::codes::coded(crate::ddl::TAKEN, format!("{} holds tables: a branch is made into a new database", lake.url)));
    }
    for b in m.lakes.values().filter(|b| b.read_only) {
        crate::ext::reach_base(&lake.node.reaches, &m.secrets, &b.url, b.endpoint.as_deref(), scope)?; // (its key and its leader, before it is read)
    }
    let base = Lake::open(&m.base, false, false, lake.node.clone()).await.with_context(|| format!("opening {}", m.base))?;
    let id = id_of(&m.base);
    let pin = pin_key(&m.me);
    let snap = snapshot(&base, &pin, 0).await?;
    let number = |k: &str| snap.get(k).and_then(|v| serde_json::from_slice::<u64>(v).ok()).unwrap_or(0);
    let (commit, next, block) = (number("c"), number("n").max(1), number("b"));
    let end = next - 1;
    let wanted = |name: &str| took(&m.schemas, name);
    // (a clone limited to schemas takes no log: its rows are every schema's, and the rows not yet in files are folded into the
    // branch's own files as REFRESH does, `fold_into` below; each record is taken by `takes_key`)
    let limit = !m.schemas.is_empty();
    // (nor does one whose maker doesn't read everything: the log holds the rows of every table, dropped ones too)
    let fold = limit || m.reads != Reads::All;
    let rows = withheld::Rows::of(&snap, &m.reads);
    let empty = |name: &str| !m.data || rows.withholds(name);
    // (what a branch never takes: the kinds the registry marks `Leave` (a secret, a share and a
    // recipient, with their comments: a branch hands nothing to another company), and the catalog's
    // own keys, which no kind has)
    let mut deny: Vec<String> = ["z/", "x/", "i/", "dt/", "dk/", "jt/", "pn/", "pa/", "s/", "d/"].iter().map(|p| p.to_string()).collect(); // (`pa/`: a plan waiting for an approval is the database's own)
    for k in all_kinds().filter(|k| k.on_clone == OnClone::Leave) {
        deny.push(k.prefix.to_string());
        deny.push(format!("cm/{}/", k.family));
    }
    let mut puts: Vec<(String, Vec<u8>)> = m.secrets.iter().map(|(name, secret)| (crate::ext::secret_key(name), json(secret))).collect(); // (the base's own `e/` stays denied)
    // (a base on another server: its users and grants sign in there; the branch is this server's,
    // signed in to as this server's databases are: ADR-058)
    let away = m.lakes.get(&id).is_some_and(|b| b.read_only);
    // (a clone with rows keeps the loads of the folders it takes: `copy.rs`, a file loaded once a version)
    let loads: Vec<String> = snap.iter().filter_map(|(k, v)| {
        let name = k.strip_prefix("t/")?;
        if !wanted(name) || name.starts_with("pondra$") || empty(name) {
            return None;
        }
        let meta: TableMeta = serde_json::from_slice(v).ok()?;
        Some(format!("ld/{}/", meta.folder(name)))
    }).collect();
    // (the running totals of the whole-table rules of the tables and views it takes: hidden tables that come with theirs)
    let totals: std::collections::BTreeSet<String> = snap.iter().filter_map(|(k, v)| {
        let rules = match k.split_once('/') {
            Some(("t", name)) if wanted(name) && !name.starts_with("pondra$") => serde_json::from_slice::<TableMeta>(v).ok()?.expect,
            Some(("v", name)) if wanted(name) => serde_json::from_slice::<View>(v).ok()?.expect,
            _ => return None,
        };
        Some(crate::rules::whole::tables_of(&rules)) // (one that won't read fails below)
    }).flatten().collect();
    let (mut tables, mut tiered, mut marks, mut loose, mut waiting, mut held) = (0, end, BTreeMap::new(), vec![], vec![], vec![]);
    for (k, v) in &snap {
        let (prefix, name) = k.split_once('/').map_or((k.as_str(), ""), |(p, n)| (p, n));
        match prefix {
            _ if deny.iter().any(|d| k.starts_with(d)) => {}
            _ if limit && !takes_key(k, &m.schemas) => {}
            "u" if away => {}
            "u" if limit => {
                if let Some(v) = limited_user(v, &m.schemas) {
                    puts.push((k.clone(), v));
                }
            }
            "dp" if fold => { // (a failed test's words, or an error's, may hold rows)
                if let Some(v) = limited_record(v, &m.schemas) {
                    puts.push((k.clone(), v));
                }
            }
            "ld" if !m.data || !loads.iter().any(|p| k.starts_with(p.as_str())) => {}
            "c" | "n" | "b" | "m" | "mt" | BASES | "format" | crate::store::QUIET | crate::backup::KEY => {} // (a clone of a backup is a database of its own)
            "t" if !totals.contains(k) && (name.starts_with("pondra$") || !wanted(name)) => {} // (the run log, audit, history: the branch's own)
            "cn" | "a" | "o" | "f" => {
                let (bytes, marked) = copied(k, v, m.agent.is_none())?;
                if marked {
                    waiting.push(name.to_string());
                }
                puts.push((k.clone(), bytes));
            }
            "t" => {
                let mut meta: TableMeta = serde_json::from_slice(v).with_context(|| k.clone())?;
                if let Some(f) = meta.kept_by() {
                    return Err(TableMeta::kept_elsewhere(name, f, "a branch of its database comes in a later piece")); // (a branch reads no table's files another format keeps)
                }
                // (the rows not yet in files of a clone that takes no log, folded into the branch's own as REFRESH folds them: `refresh_body`)
                let tail = match fold && !empty(name) && meta.tiered < end {
                    true => Some(crate::tier::fold_into(&base, lake, name, &meta, meta.tiered, end, scope).await?),
                    false => None,
                };
                match empty(name) {
                    false => listed(&mut meta, &id),
                    true => withheld::emptied(&mut meta, end),
                }
                loose.extend(loosened(name, &mut meta, wanted, |t| m.data && rows.withholds(t)));
                // (what the base deletes, publishes and shares is the base's: never the branch's)
                (meta.garbage, meta.garbage_deletes, meta.replaced, meta.shares, meta.publish) = Default::default();
                if let Some(tail) = tail {
                    meta.files.extend(tail);
                    meta.tiered = end;
                }
                tiered = tiered.min(meta.tiered);
                marks.insert(name, meta.tiered);
                tables += usize::from(!totals.contains(k));
                puts.push((k.clone(), json(&meta)));
            }
            "v" | "q" | "w" | "k" | "ix" | "ty" if !wanted(name) => {} // (an index and an enum type are their schema's too)
            "ns" if !m.schemas.is_empty() && !m.schemas.iter().any(|s| s == name) => {}
            "w" if rows.withholds_bound(k) => {}
            // (nor the place in its topic of a view that comes without its rows: resumed, it starts where it was made to start)
            "p" if name.strip_prefix("feed:").and_then(|f| f.rsplit_once(':')).is_some_and(|(view, _)| rows.withholds(view)) => {}
            "p" | "g" | "w" if !m.data => {} // (`g/`: the expiries of `p/`'s marks, and the old marks' cursor)
            "j" => {
                // (nothing in a branch reaches the outside on its own: ALTER TASK … RESUME)
                let mut task: crate::runs::Task = serde_json::from_slice(v).with_context(|| k.clone())?;
                task.suspended = true;
                if limit {
                    task.after.retain(|a| took(&m.schemas, a)); // (an `after` link to a task left out goes)
                }
                puts.push((k.clone(), json(&task)));
            }
            "fd" => {
                // (nor does it read from there: ALTER MATERIALIZED VIEW … RESUME, which goes on from the base's place in the topic, `p/`)
                puts.push((k.clone(), crate::views::held(v).with_context(|| k.clone())?.unwrap_or_else(|| v.to_vec())));
                held.push(name.to_string());
            }
            _ => puts.push((k.clone(), v.to_vec())),
        }
    }
    if !waiting.is_empty() {
        loose.push(format!("waiting in this branch, as they were its base's (bind each here, or it refuses): {}", waiting.join(", ")));
    }
    if !held.is_empty() {
        crate::views::feeds_may_hold(lake).await?;
        loose.push(format!("views of topics suspended in this branch (ALTER MATERIALIZED VIEW name RESUME, once it should read them): {}", held.join(", ")));
    }
    // The maker owns what it made: a superuser there, whatever it may do in the database it was made
    // from. (Whether the base's users were copied above or not, `"u" if away`, its record is this one.)
    if let (Some(record), Some(name)) = (&m.owner, &m.owner_name) {
        let key = crate::users::user_key(name);
        puts.retain(|(k, _)| *k != key);
        puts.push((key, json(&crate::users::User { superuser: true, ..record.clone() })));
    }
    // The base's log after the oldest table's files, copied with its segment numbers: rows not
    // yet in any file (seconds of them), with their ids and versions. First: a pin doesn't keep the log, which lets a segment
    // go once its rows are in files. One with none of these tables' rows left (`log::holds_rows`) may be gone already: then
    // the branch's log starts after it. (One before it that does hold some was put in files as this ran, and goes next: kept
    // alone, it would leave a hole that whoever reads the log from there passes over without a word.)
    let (mut segments, mut log) = (vec![], vec![]);
    if m.data && !fold {
        for (k, v) in snap.range(crate::store::seg_key(tiered + 1)..crate::store::seg_key(next)) {
            let mut seg: crate::store::Segment = serde_json::from_slice(v).with_context(|| k.clone())?;
            let n: u64 = k[2..].parse()?;
            let needed = crate::log::holds_rows(&seg, n, |t| marks.get(t).copied());
            seg.files.values_mut().for_each(|f| f.added.iter_mut().chain(f.removed.iter_mut()).chain(f.deleted.iter_mut().map(|(d, _)| d)).for_each(|d| rebase_file(d, &id)));
            match seg.path.is_empty() {
                true => {
                    // (inline rows in the catalog; a file commit has none)
                    let data = crate::store::data_key(n);
                    match snap.get(&data) {
                        Some(v) => segments.push((n, needed, data, v.to_vec())),
                        None => ensure!(seg.parts.is_empty(), "{data} of {} is missing", m.base),
                    }
                }
                false => log.push((seg.path.clone(), n, needed)),
            }
            segments.push((n, needed, k.clone(), json(&seg)));
        }
    }
    use futures::{StreamExt, TryStreamExt};
    // (each object with its segment, if it is one's, and whether the branch can do without it)
    let copy_all = |objects: Vec<(String, u64, bool)>| {
        let base = &base;
        futures::stream::iter(objects).map(move |(path, n, needed)| async move {
            let there = copy(base, lake, &path).await?;
            ensure!(there || !needed, "{path} of {} went as it was copied: make the branch again", base.url);
            Ok::<_, anyhow::Error>(if there { 0 } else { n })
        }).buffer_unordered(16).try_fold(0, |gone: u64, n| async move { Ok(gone.max(n)) })
    };
    let from = copy_all(log).await?;
    ensure!(!segments.iter().any(|(n, needed, _, _)| *needed && *n <= from), "log segment {from} of {} went as its log was copied: make the branch again", base.url);
    puts.extend(segments.into_iter().filter(|(n, _, _, _)| *n > from).map(|(_, _, k, v)| (k, v)));
    // The workspace's files (their current versions): a project's code, as the base has it. One deleted since is left out.
    // A clone limited to schemas takes none of them: they are every project's.
    let files = if limit { vec![] } else { workspace(&base).await? };
    let files = files.into_iter().map(|p| (p, 0, false));
    copy_all(files.chain(crate::extension::files(&snap).into_iter().map(|p| (p, 0, true))).collect()).await?; // (and each installed extension's file, as its record names it)
    let n = next.max(lake.cat.get::<u64>("n").await?.unwrap_or(0));
    puts.push(("n".into(), json(&n)));
    puts.push(("b".into(), json(&block.max(lake.cat.get::<u64>("b").await?.unwrap_or(0)))));
    let defs = definitions(puts.iter().map(|(k, v)| (k.as_str(), v.as_slice())));
    let left_out: Vec<String> = match limit {
        true => snap.range("ns/".to_string().."ns0".to_string()).map(|(k, _)| k[3..].to_string()).filter(|n| !m.schemas.contains(n)).collect(),
        false => vec![],
    };
    let (withheld, withheld_views) = match m.data {
        true => withheld::named(&snap, &rows, wanted),
        false => Default::default(), // (it has no rows of any)
    };
    let me = Bases { base: m.base.clone(), at_ms: crate::log::now_ms(), me: m.me.clone(), lakes: m.lakes.clone(), schemas: m.schemas.clone(), data: m.data, owner: m.owner_name.clone(), agent: m.agent.clone(), made: Some(MadeWith { n, defs }), left_out, withheld: withheld.clone() };
    puts.push((BASES.into(), json(&me)));
    // (the base's entries are written for its format: the branch starts there, or is refused while a node from before runs, 12-13 audit L11)
    let at = snap.get("format").and_then(|v| serde_json::from_slice::<crate::format::Stamp>(v).ok()).map_or(0, |s| s.format);
    if at > crate::format::of(&lake.cat).await?.format {
        crate::format::require(lake, at, &format!("a branch of a database at format {at}")).await?;
    }
    if m.lakes.values().any(|b| b.sealed.is_some()) || m.secrets.iter().any(|(_, s)| s.lent) {
        // (a release before it finds no key in a base, and can't renew its pin; and would let a statement use a lent key)
        crate::format::require(lake, crate::users::SEALED, "a branch's keys, sealed and lent").await?;
    }
    // (the clone's own identity: its base's environment is one it may never be, and `z/` is never copied: `deny`)
    let had: Option<Identity> = snap.get(IDENTITY).and_then(|v| serde_json::from_slice(v).ok());
    puts.push((IDENTITY.into(), json(&Identity::of_clone(had, &crate::ddl::lake_name(&base), m.owner_name.as_deref().unwrap_or_default(), crate::log::now_ms()))));
    lake.cat.start_after(commit).await;
    lake.cat.commit(puts, &[]).await?;
    load(lake).await?;
    let mut out = j!({"branch": lake.url, "of": m.base, "tables": tables});
    if !loose.is_empty() {
        out["notice"] = loose.join("; ").into();
    }
    if !withheld.is_empty() {
        (out["withheld"], out["withheld_views"]) = (withheld.into(), withheld_views.into());
    }
    Ok(out)
}

/// The prefixes of the records that hold what a user defined: each kind's, a comment's, and a topic's view's (its feed), once each.
fn defining() -> std::collections::BTreeSet<&'static str> {
    all_kinds().map(|k| k.prefix).chain(crate::objects::PREFIXES.iter().map(|p| p.prefix)).chain([crate::views::FEEDS.prefix]).collect()
}

/// A digest of the records that hold what a user defined (`defining`), as `make` takes them and `own_writes` reads them back. A table counts as its key and its columns
/// (`logical_columns`: a file, a tiering or a compaction moves none of them, ALTER TABLE does); a table whose name holds `$`
/// (the run log, the audit, the history, a staged or a deleted table) is left out, and one whose value doesn't parse counts
/// as its bytes. Each other record counts as its key and value. A key given twice counts once, its last value (as a commit
/// does), and the digest is over the keys in order.
pub(crate) fn definitions<'a>(records: impl Iterator<Item = (&'a str, &'a [u8])>) -> u64 {
    let kinds = defining();
    let mut defs: BTreeMap<&str, Vec<u8>> = BTreeMap::new();
    for (key, value) in records.filter(|(k, _)| kinds.iter().any(|p| k.starts_with(p))) {
        match key.strip_prefix("t/") {
            Some(name) if name.contains('$') => {}
            Some(_) => {
                let columns = match serde_json::from_slice::<TableMeta>(value) {
                    Ok(meta) => json(&meta.logical_columns()),
                    Err(_) => value.to_vec(),
                };
                defs.insert(key, columns);
            }
            None => {
                defs.insert(key, value.to_vec());
            }
        }
    }
    let mut bytes = vec![];
    for (key, value) in &defs {
        bytes.extend((key.len() as u64).to_le_bytes());
        bytes.extend(key.as_bytes());
        bytes.extend((value.len() as u64).to_le_bytes());
        bytes.extend(value);
    }
    crate::text::fnv(&bytes)
}

/// Does the branch `branch` (attached, as its lake is now) hold writes of its own? `agent::expire` drops one that holds
/// none with its files, and keeps one that does for UNDROP DATABASE. It does when its segment number has moved since it
/// was made (rows were written), or its definitions differ from then (a table, view, function or comment made, dropped or
/// altered). One made by an older release can't be told: it holds writes (`worked`).
pub async fn own_writes(branch: &Lake) -> Result<bool> {
    let made = branch.cat.get::<Bases>(BASES).await?.and_then(|b| b.made);
    let n = branch.cat.get::<u64>("n").await?.unwrap_or(0);
    let mut records = vec![];
    for p in defining() {
        records.extend(branch.cat.scan_raw(p, &format!("{}0", p.trim_end_matches('/'))).await?);
    }
    let defs = definitions(records.iter().map(|(k, v)| (k.as_str(), &v[..])));
    Ok(worked(made.as_ref(), n, defs))
}

/// `own_writes`'s decision: from what the branch was made with (`made`), its segment number now (`n`) and its digest now.
fn worked(made: Option<&MadeWith>, n: u64, defs: u64) -> bool {
    match made {
        None => true,
        Some(m) => n > m.n || defs != m.defs,
    }
}

/// The base's catalog at a version that holds `pin`, written at `at_ms` or later.
pub(crate) async fn snapshot(base: &Lake, pin: &str, at_ms: u64) -> Result<BTreeMap<String, bytes::Bytes>> {
    let started = crate::clock::Instant::now();
    loop {
        let all = base.cat.scan_raw("", "\x7f").await?;
        if all.get(pin).and_then(|v| serde_json::from_slice::<Pin>(v).ok()).is_some_and(|p| p.at_ms >= at_ms) {
            return Ok(all);
        }
        ensure!(started.elapsed().as_secs() < 60, "{} didn't show its pin for this branch within a minute", base.url);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// A base's table as a branch lists it: its files where they are, and nothing the base alone does
/// with them (deletes, publishes, shares).
fn listed(meta: &mut TableMeta, id: &str) {
    meta.files.iter_mut().chain(&mut meta.versions).for_each(|f| rebase_file(f, id)); // (a keyed table's past with it: 12-22 hunt C4)
    if let Some(s) = &mut meta.sealed {
        s.list = rebase(&s.list, id);
    }
    (meta.garbage, meta.garbage_deletes, meta.replaced, meta.shares, meta.publish) = Default::default();
}

/// The base's workspace files (not their kept versions, nor the notes of deleted ones, whose versions aren't copied), to copy.
async fn workspace(base: &Lake) -> Result<Vec<String>> {
    use futures::TryStreamExt;
    let all: Vec<_> = base.store.list(Some(&object_store::path::Path::from("files"))).try_collect().await?;
    // (a kept plan's files are the database's: its approval waits on them, and a branch takes none of them)
    Ok(all.into_iter().map(|o| o.location.to_string()).filter(|p| ![crate::files::VERSIONS, crate::files::DELETED, crate::applies::plan_file_prefix()].iter().any(|d| p.starts_with(d))).collect())
}

/// `from`'s object at `path`, put at the same path of `to`. False: there is none.
async fn copy(from: &Lake, to: &Lake, path: &str) -> Result<bool> {
    let at = object_store::path::Path::parse(path)?; // (a name the listing gave: already the store's spelling)
    let bytes = match from.store.get(&at).await {
        Ok(got) => got.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(false),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("reading {path}"))),
    };
    to.store.put(&at, bytes.into()).await.with_context(|| format!("copying {path}"))?;
    Ok(true)
}

/// `DROP DATABASE` of a branch: its pins in its bases go once its lake has.
pub async fn release(lake: &Lake, bases: &Bases) {
    for b in bases.lakes.values() {
        let key = match b.url == lake.url {
            true => None, // (a base on this node lets go without a key)
            false => b.key().unwrap_or_else(|e| {
                eprintln!("{e:#}");
                None
            }),
        };
        if let Err(e) = unpin_in(lake, &b.url, &bases.me, key.as_deref()).await {
            eprintln!("releasing {}'s pin in {}: {e:#} (the base lets it go by itself: its hourly sweep, or the lease running out)", bases.me, b.url);
        }
    }
}

/// `pondra.databases`: this database and the ones attached here, with what each was branched from.
pub async fn databases(lake: &Lake, scope: &crate::rights::Scope) -> Result<datafusion::arrow::record_batch::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, StringArray, TimestampMicrosecondArray};
    use std::sync::Arc;
    let mut all = vec![(crate::ddl::lake_name(lake), lake.arc())];
    all.extend(lake.attached.read().unwrap().iter().cloned());
    let named = |url: &str| all.iter().find(|(_, l)| l.url == url).map_or(url.to_string(), |(n, _)| n.clone());
    let mut rows = vec![];
    let mut lifts = vec![]; // (protected, lifted_at in µs, lifted_by), per row: a lifted protection shows until it is set again
    let mut bindings = vec![]; // (the database's default setting for a rename's readers, if it has one)
    let mut approvals = vec![]; // (whether its plans wait for an approval: `approval`)
    let mut without = vec![]; // (the tables a branch's maker may not read, which came with no rows: `without_rows`)
    let mut waits = vec![]; // (a branch's attachment not yet bound here: `waiting`, listed with the folder it names)
    // (why this lake's last move out of memory failed, as it stayed in memory; NULL otherwise)
    let failed = lake.node.move_failed.get().cloned();
    for (name, l) in &all {
        let b = l.cat.get::<Bases>(BASES).await.ok().flatten();
        let branches = l.cat.scan::<Pin>("pn/", "pn0").await.map(|p| p.len()).unwrap_or(0);
        let owner = b.as_ref().and_then(|b| b.owner.clone());
        without.push(b.as_ref().filter(|b| !b.withheld.is_empty()).map(|b| b.withheld.join(", ")));
        rows.push((name.clone(), l.url.clone(), b.as_ref().map(|b| named(&b.base)), b.map(|b| b.at_ms as i64 * 1000), branches as i64, owner));
        bindings.push(l.cat.get::<crate::ddl::Binding>(crate::ddl::DEFAULT_KEY).await.ok().flatten().map(|b| b.word()));
        // (a lifted protection is one `ALTER … SET (protected = false)` stamped; an approval has its own stamp, so it never reads as lifted)
        lifts.push(match crate::protect::of(l).await.ok().flatten() {
            Some(p) if p.protected || p.approval => (true, None, None),
            Some(p) if p.at_ms > 0 => (false, Some(p.at_ms as i64 * 1000), Some(p.by)),
            _ => (false, None, None),
        });
        approvals.push(crate::protect::approval(l).await.unwrap_or(false));
        waits.push(false);
    }
    for (name, a) in crate::ddl::ATTACHMENTS.all(&lake.cat).await?.into_iter().filter(|(_, a)| a.waiting) {
        rows.push((name, a.dir, None, None, 0, None));
        bindings.push(None);
        without.push(None);
        lifts.push((false, None, None));
        approvals.push(false);
        waits.push(true);
    }
    let s = |f: &dyn Fn(&(String, String, Option<String>, Option<i64>, i64, Option<String>)) -> Option<String>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    Ok(datafusion::arrow::record_batch::RecordBatch::try_from_iter(vec![
        ("name", s(&|r| Some(r.0.clone()))),
        ("location", s(&|r| scope.shows_code().then(|| r.1.clone()))), // (the server's folder is the operator's: a caller who may see code only)
        ("base", s(&|r| r.2.clone())),
        ("owner", s(&|r| r.5.clone())), // (the user who made a branch; none for an admin's branch and for a database that isn't one)
        ("branched_at", Arc::new(rows.iter().map(|r| r.3).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef),
        ("branches", Arc::new(rows.iter().map(|r| Some(r.4)).collect::<Int64Array>()) as ArrayRef),
        ("protected", Arc::new(lifts.iter().map(|l| Some(l.0)).collect::<BooleanArray>()) as ArrayRef),
        ("approval", Arc::new(approvals.into_iter().map(Some).collect::<BooleanArray>()) as ArrayRef),
        ("lifted_at", Arc::new(lifts.iter().map(|l| l.1).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef),
        ("lifted_by", Arc::new(lifts.iter().map(|l| l.2.clone()).collect::<StringArray>()) as ArrayRef),
        ("binding", Arc::new(bindings.into_iter().collect::<StringArray>()) as ArrayRef),
        ("waiting", Arc::new(waits.into_iter().map(Some).collect::<BooleanArray>()) as ArrayRef), // (a branch's copy not yet bound here)
        ("without_rows", Arc::new(without.into_iter().collect::<StringArray>()) as ArrayRef),
        // (row 0 is this lake, the only one a move out of memory is about)
        ("move_failed", Arc::new(std::iter::once(failed).chain(std::iter::repeat(None)).take(rows.len()).collect::<StringArray>()) as ArrayRef),
    ])?)
}

/// `ALTER DATABASE b REFRESH [t, …]` (b's leader): each table named (a view stands for the tables
/// it reads; none named, every table b took from its base that the base still has), and every view
/// that follows them, as the base has them now. Their files are listed where they are and their rows still in the base's
/// log are written into b's own files, with their ids and versions; b's own rows of them go. b's
/// counters first move past the base's, so what b writes next numbers after what it took (a newer
/// keyed file's `ord` is greater: invariant 5). A view of them that b defines otherwise than its
/// base, or one keeping state of its own (a window, sessions, a stream join), is refused by name. What b's maker may not read
/// whole in the base now is refused where it is named, else left as b has it, and a view of the rest comes with no rows
/// (ADR-162). A protected database is refreshed by whoever may apply to it, and brings rows and no definition (E5, `redefined`);
/// a branch keeps its own publishing. `ask`: what `Ddl::Refresh` says. `asker`: who asks.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn refresh<'a>(lake: &'a Lake, seq: &'a crate::log::Sequencer, lock: &'a crate::lake_lock::LakeLock, ask: (Option<String>, Vec<String>, Option<u64>, Option<Reads>), asker: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(refresh_body(lake, seq, lock, ask, asker))
}

/// What a table that goes leaves to delete after the retention period: its garbage, and its own files from now (its bases' are
/// theirs).
fn let_go(old: TableMeta, now_ms: u64) -> Vec<(String, u64)> {
    old.garbage.into_iter().chain(old.files.into_iter().filter(|f| split(&f.path).is_none()).map(|f| (f.path, now_ms))).collect()
}

/// A FOREIGN KEY of `meta` (table `name`) whose parent isn't `taken`, or is `empty` here as its rows are withheld, is a fact, which no
/// write is held to: checked, it would find none of its keys, and refuse every row that names one. Returns the notices.
fn loosened(name: &str, meta: &mut TableMeta, taken: impl Fn(&str) -> bool, empty: impl Fn(&str) -> bool) -> Vec<String> {
    let mut said = vec![];
    for c in meta.constraints.iter_mut().filter(|c| c.is_link()) {
        let why = match &c.references {
            Some((parent, _)) if !taken(parent) => "doesn't take the table it references",
            Some((parent, _)) if parent != name && empty(parent) => "has no rows of the table it references",
            _ => continue,
        };
        (c.enforced, c.on, c.held) = Default::default();
        said.push(format!("{name}'s constraint {} is NOT ENFORCED in the branch, which {why}", c.name));
    }
    said
}

/// Whether a REFRESH would change `name`'s definition here, in a protected database (E5): true where the table isn't here, or where
/// `replace::definition` differs (its CREATE TABLE and properties; `publish` is this branch's, already kept), or where an enum column's
/// labels differ (`table_sql` prints a type's name alone, and each table keeps its own copy of the labels). A name with a `$` is
/// Pondra's own, which follows its table, so it is never refused. A materialized view's table is one of these (its key facts are in
/// its entry). Invariant 686: a REFRESH of a protected database changes no definition.
pub(crate) fn redefined(name: &str, own: Option<&TableMeta>, theirs: &TableMeta) -> bool {
    if name.contains('$') {
        return false;
    }
    let Some(own) = own else { return true };
    let labels = |m: &TableMeta| -> Vec<Vec<String>> { m.logical_ref().star_cols().filter_map(|c| c.labels.as_ref().map(|e| e.labels.clone())).collect() };
    crate::replace::definition(name, own) != crate::replace::definition(name, theirs) || labels(own) != labels(theirs)
}

/// `refresh`'s body, as its box polls it.
async fn refresh_body(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, (database, tables, pinned, reads): (Option<String>, Vec<String>, Option<u64>, Option<Reads>), asker: &crate::auth::Principal) -> Result<Value> {
    if let Some(db) = database.filter(|d| *d != crate::ddl::lake_name(lake)) {
        // (another database's: its own leader does it, and this lake's lock isn't held meanwhile)
        let other = lake.attached.read().unwrap().iter().find(|(n, _)| *n == db).map(|(_, l)| l.clone());
        let other = other.ok_or_else(|| crate::codes::coded("3D000", format!("no database {db} here")))?;
        // (its base is this lake: pinned here before it is asked, as `create` does, by the node, as that leader would ask it: `may` was
        // asked of the user. A `pondra sql` leads this lake with no address: the branch's leader would wait for it to end, and it for
        // that leader's answer)
        let (pinned, reads) = match other.cat.get::<Bases>(BASES).await? {
            Some(b) if b.base == lake.url => {
                let away = b.own().is_some_and(|(_, b)| b.away());
                let p = pin_in(lake, &b.base, &b.me, None, None, away, Some(&crate::auth::Principal::node()), None).await?;
                lake.cat.wait_durable(lake.cat.committed()).await; // (that leader reads the bucket)
                (Some(p.at_ms), p.reads)
            }
            _ => (None, None),
        };
        return Box::pin(crate::write::send(&other.url, Request::Ddl(Ddl::Refresh { database: None, tables, pinned, reads }, None, None), &lake.node)).await;
    }
    let me: Bases = lake.cat.get(BASES).await?.ok_or_else(|| crate::codes::coded("42809", format!("{} isn't a branch: REFRESH brings a branch's tables up to its base's", crate::ddl::lake_name(lake))))?;
    // A version of the base from after this statement: the pin written again (its time kept: the
    // files it lists now are newer) shows in it.
    let key = me.own().map(|(_, b)| b.key()).transpose()?.flatten();
    let away = me.own().is_some_and(|(_, b)| b.away());
    let (at, reads, who) = match pinned {
        Some(at) => (at, reads, None),
        None => {
            let p = pin_in(lake, &me.base, &me.me, None, key.as_deref(), away, Some(asker), None).await?;
            (p.at_ms, p.reads, p.who)
        }
    };
    let who = who.or(me.owner.clone()).unwrap_or("its maker".into());
    // (a pin from before says no maker: a branch nobody owns was made by a token here, and any other is told to be made again)
    let unknown = reads.is_none();
    let reads = reads.unwrap_or(if me.owner.is_none() && !away { Reads::All } else { Reads::default() });
    let base = Lake::open(&me.base, false, false, lake.node.clone()).await.with_context(|| format!("opening {}", me.base))?;
    let snap = snapshot(&base, &pin_key(&me.me), at).await?;
    let number = |k: &str| snap.get(k).and_then(|v| serde_json::from_slice::<u64>(v).ok()).unwrap_or(0);
    let (next, block) = (number("n").max(1), number("b"));
    let end = next - 1;
    let rows = withheld::Rows::of(&snap, &reads);
    let from = crate::ddl::lake_name(&base);
    let refused = |n: &str| crate::codes::coded("42501", format!("permission denied: {who} may not read {n} whole in {from}{}", if unknown { ": whose branch this is was not kept when it was made, so make it again (CREATE DATABASE … CLONE)" } else { " (GRANT SELECT ON it there)" }));
    // The tables named, then whatever follows them, there or here: views, views of those, …
    let mut theirs: BTreeMap<String, View> = snap.range("v/".to_string().."v0".to_string()).map(|(k, v)| Ok((k[2..].to_string(), serde_json::from_slice(v)?))).collect::<Result<_>>()?;
    theirs.retain(|n, _| took(&me.schemas, n)); // (the base's views outside the schemas taken are never brought)
    let ours: BTreeMap<String, View> = crate::views::VIEWS.all(&lake.cat).await?.into_iter().collect();
    let view = |n: &str| theirs.get(n).or_else(|| ours.get(n));
    let (mut set, mut skipped): (Vec<String>, Vec<String>) = (vec![], vec![]);
    if tables.is_empty() {
        // Every table this branch took from its base that the base still has; views (and a
        // window's `_final`) come with the tables they read, hidden tables with theirs.
        let here = lake.cat.scan::<serde_json::Value>("t/", "t0").await?;
        let made = |n: &str| view(n).is_some() || n.strip_suffix("_final").is_some_and(|v| view(v).and_then(|w| crate::views::kept_table(v, w)).as_deref() == Some(n));
        let taken = here.into_iter().map(|(k, _)| k[2..].to_string()).filter(|n| !n.contains('$') && !made(n) && snap.contains_key(&table_key(n)) && took(&me.schemas, n));
        (skipped, set) = taken.partition(|n| rows.withholds(n));
    }
    for t in &tables {
        let name = crate::ddl::local(lake, t).with_context(|| format!("{t}: a table of this database"))?;
        ensure!(!theirs.contains_key(&name) || !rows.withholds(&name), refused(&name));
        // A view stands for the tables it reads (its rows are theirs, worked out), back to the first.
        let mut todo = vec![name];
        while let Some(n) = todo.pop() {
            match view(&n) {
                Some(v) => todo.extend(std::iter::once(v.source.clone()).chain(v.join.iter().flat_map(|j| j.tables.clone()))),
                None if set.contains(&n) => {}
                None => {
                    ensure!(took(&me.schemas, &n), "{n}: {} took only {} of {}", crate::ddl::lake_name(lake), me.schemas.join(", "), me.base);
                    ensure!(snap.contains_key(&table_key(&n)), crate::codes::coded("42P01", format!("{n} isn't a table of {}", me.base)));
                    ensure!(!rows.withholds(&n), refused(&n));
                    set.push(n);
                }
            }
        }
    }
    let follows = |v: &View, set: &[String]| set.iter().any(|t| v.follows(t));
    loop {
        let more: std::collections::BTreeSet<String> = theirs.iter().chain(&ours).filter(|(n, v)| !set.contains(n) && follows(v, &set)).map(|(n, _)| n.clone()).collect();
        if more.is_empty() {
            break;
        }
        set.extend(more);
    }
    let views: Vec<&String> = set.iter().filter(|n| theirs.contains_key(*n) || ours.contains_key(*n)).collect();
    for v in &views {
        let Some(t) = theirs.get(*v) else { bail!(crate::codes::coded("55000", format!("{v} follows what REFRESH brings, and {} has no such view: drop it, REFRESH, then make it again", me.base))) };
        ensure!(ours.get(*v).is_none_or(|o| crate::objects::materialized_sql(v, o, None) == crate::objects::materialized_sql(v, t, None)), crate::codes::coded("55000", format!("{v} is defined here otherwise than in {}: drop it, REFRESH, then make it again", me.base)));
        ensure!(t.emit.is_none() && t.sessions.is_none() && t.join.is_none(), crate::codes::coded("55000", format!("{v} keeps state of its own (a window, sessions or a stream join): drop it, REFRESH, then make it again")));
    }
    // (a topic's view: its rows and its place in the topic are of the topic and query it had there)
    for t in &set {
        if let Some(own) = crate::views::FEEDS.get(&lake.cat, t).await? {
            let base: Option<crate::views::Feed> = snap.get(&crate::views::feed_key(t)).map(|v| serde_json::from_slice(v)).transpose()?;
            ensure!(base.is_some_and(|b| (b.topic, b.sql) == (own.topic, own.sql)), crate::codes::coded("55000", format!("{t} is defined here otherwise than in {}: drop it, REFRESH, then make it again", me.base)));
        }
    }
    // (each with its `$deleted` and the running totals of its whole-table rules, as the base has them)
    let totals = |t: &String| -> Vec<String> {
        let rules = match theirs.get(t) {
            Some(v) => v.expect.clone(), // (a view's rules are its own, not its table's)
            None => snap.get(&table_key(t)).and_then(|v| serde_json::from_slice::<TableMeta>(v).ok()).map(|m| m.expect).unwrap_or_default(),
        };
        crate::rules::whole::tables_of(&rules).into_iter().filter_map(|k| k.strip_prefix("t/").map(str::to_string)).collect()
    };
    let all: Vec<String> = set.iter().flat_map(|t| [t.clone(), crate::sys::deleted(t)].into_iter().chain(totals(t))).filter(|t| snap.contains_key(&table_key(t))).collect();
    // (a base that never changed a row of one has no `$deleted`, and the branch's own would go on hiding rows by their ids, which
    // are the base's rows: it goes with the rows it was about, invariant 50)
    let hiding = |t: &String| Some(crate::sys::deleted(t)).filter(|d| !snap.contains_key(&table_key(d)));
    if !all.is_empty() {
        crate::ddl::names_kept(lake).await?; // (a REFRESH takes each table's name again: format::NAMED)
    }
    // Each table as the base has it, its rows not yet in files written into files of this lake.
    let id = me.own().map_or_else(|| id_of(&me.base), |(id, _)| id.to_string()); // (a branch from before keeps it as id_of)
    let (mut metas, mut loose) = (vec![], vec![]);
    for t in &all {
        let mut meta: TableMeta = serde_json::from_slice(&snap[&table_key(t)]).with_context(|| t.clone())?;
        if let Some(f) = meta.kept_by() {
            return Err(TableMeta::kept_elsewhere(t, f, "a branch of its database comes in a later piece"));
        }
        // (a view that follows a table brought, which the branch's maker may not read)
        if rows.withholds(t) {
            withheld::emptied(&mut meta, end);
        }
        let tail = match meta.tiered < end {
            true => crate::tier::fold_into(&base, lake, t, &meta, meta.tiered, end, &asker.scope).await?,
            false => vec![],
        };
        listed(&mut meta, &id);
        loose.extend(loosened(t, &mut meta, |p| took(&me.schemas, p), |p| rows.withholds(p)));
        meta.files.extend(tail);
        metas.push((t.clone(), meta));
    }
    let _guard = lock.lock().await;
    let _gate = crate::locks::close(lake, &all.iter().cloned().chain(all.iter().filter_map(hiding)).collect::<Vec<_>>()).await?; // (the tables it brings: no autocommitted write lands in them meanwhile, ADR-067 §7)
    // (its rows would change whole, and nothing looks at the rows that name them, or that they name). A branch keeps its own
    // publishing, which `listed` cleared with the base's: each table's copy is the base's, its publishing is this branch's own.
    // A published keyed table keeps no past, as `SET (publish = …)` makes it (write.rs): its merges would let versions go unkept.
    let protected = crate::protect::protected(lake).await?; // (read under the lock: a protection set meanwhile counts)
    let mut differ = vec![];
    for (t, theirs) in metas.iter_mut() {
        let here = lake.cat.get::<TableMeta>(&table_key(t)).await?;
        if let Some(old) = &here {
            theirs.publish = old.publish.clone();
            if !theirs.publish.is_empty() && crate::tier::upsert(theirs) {
                theirs.past_from = None;
            }
        }
        for m in here.iter().chain([&*theirs]) {
            crate::links::in_no_key(lake, t, m, "refreshed").await?;
        }
        if protected && redefined(t, here.as_ref(), theirs) {
            differ.push(t.clone());
        }
    }
    // (a protected database takes rows and no definition: a table whose definition differs here is refused by name, before any row
    // moves. A refusal here leaves the files the folds wrote to the sweep of orphans, as any refusal after them does. A table's
    // comments and tags (`about`) come with its rows, so they are not checked.)
    if !differ.is_empty() {
        differ.sort();
        let is = if differ.len() == 1 { "is" } else { "are" };
        bail!(crate::codes::coded("55000", format!("{} {is} defined here otherwise than in {from}, and {} is protected, so a REFRESH brings rows and no definition: apply the same project to both, then REFRESH, or name the other tables (REFRESH t, …)", differ.join(", "), crate::ddl::lake_name(lake))));
    }
    // (a view an apply changed since `ours` read it is not the one this REFRESH was made against: REFRESH again. A plain view has no
    // record, so it is none of these, and a REFRESH leaves it)
    for v in &views {
        let now: Option<View> = lake.cat.get(&crate::views::view_key(v)).await?;
        ensure!(serde_json::to_value(&now)? == serde_json::to_value(ours.get(*v))?, crate::codes::coded("40001", format!("an apply changed {v} meanwhile: REFRESH again")));
    }
    // This lake's counters past the base's, then a number of its own: every table here starts
    // after it (invariant 50), and its own rows of these tables before it are left behind.
    let now = seq.number().await?;
    let skip = crate::log::Flush { reserve: next.saturating_sub(now.version + 1), blocks: block.saturating_sub(now.block), ..Default::default() };
    if skip.reserve > 0 || skip.blocks > 0 {
        seq.submit(skip).await?;
    }
    let mark = seq.number().await?.version;
    // The loads of these tables' folders as the base has them (`copy.rs`): a file it loaded since the
    // clone is among the rows this brings, so it isn't loaded here again.
    let loads: Vec<String> = metas.iter().filter(|(t, _)| !rows.withholds(t)).map(|(t, m)| format!("ld/{}/", m.folder(t))).collect();
    let (mut puts, mut gone, now_ms) = (vec![], vec![], crate::log::now_ms());
    for (t, mut meta) in metas {
        meta.takes_name(mark);
        if let Some(old) = lake.cat.get::<TableMeta>(&table_key(&t)).await? {
            gone.extend(crate::rules::whole::gone(&old.expect, &meta.expect)); // (the totals of its own rules the base hasn't)
            meta.garbage = let_go(old, now_ms);
        }
        if let Some(d) = hiding(&t) {
            if let Some(own) = lake.cat.get::<TableMeta>(&table_key(&d)).await? {
                meta.garbage.extend(let_go(own, now_ms));
                gone.push(table_key(&d)); // (the next change here makes one anew: `change::companion`)
            }
        }
        puts.push((table_key(&t), json(&meta)));
    }
    puts.extend(snap.iter().filter(|(k, _)| loads.iter().any(|p| k.starts_with(p.as_str()))).map(|(k, v)| (k.clone(), v.to_vec())));
    let mut fills = vec![];
    for v in views {
        puts.push((crate::views::view_key(v), snap[&crate::views::view_key(v)].to_vec()));
        let view: crate::views::View = serde_json::from_slice(&snap[&crate::views::view_key(v)])?;
        let fill = format!("fill:{}", crate::views::job_id(v, &view));
        let key = crate::store::producer_key(&fill);
        if let Some(p) = snap.get(&key) {
            puts.push((key, p.to_vec()));
            fills.push(fill);
        }
    }
    // (a topic's view: its place in the topic is that of the rows it has, or RESUME would read some of them again)
    for t in &all {
        if lake.cat.get::<serde_json::Value>(&crate::views::feed_key(t)).await?.is_some() {
            let own = crate::ddl::feed_offsets(lake, t).await?;
            let under = crate::store::producer_key(&format!("feed:{t}:"));
            let theirs: Vec<_> = snap.iter().filter(|(k, _)| k.starts_with(&under) && !rows.withholds(t)).map(|(k, v)| (k.clone(), v.to_vec())).collect();
            gone.extend(own.iter().filter(|k| !theirs.iter().any(|(o, _)| o == *k)).cloned());
            fills.extend(own.into_iter().chain(theirs.iter().map(|(k, _)| k.clone())).map(|k| k[2..].to_string()));
            puts.extend(theirs);
        }
    }
    // (what is here without its base's rows from now on: what came with them isn't, and a view emptied is)
    let visible = |t: &&String| !t.contains('$');
    let (emptied, whole): (Vec<String>, Vec<String>) = all.iter().filter(visible).cloned().partition(|t| rows.withholds(t));
    let mut bases: Bases = lake.cat.get(BASES).await?.unwrap_or_default(); // (as it is now, under the lock)
    let before = bases.withheld.clone();
    bases.withheld.retain(|t| !whole.contains(t));
    bases.withheld.extend(emptied.iter().filter(|t| !before.contains(t)).cloned());
    if bases.withheld != before {
        puts.push((BASES.into(), json(&bases)));
    }
    lake.cat.commit(puts, &gone).await?;
    crate::views::forget(lake); // (the sequencer's views as they are now: invariant 77)
    crate::log::forget_producers(lake, fills);
    // (its commit: the node that was asked reads up to it before it answers, and takes it out, `write::reads_refresh`)
    let mut out = j!({"refreshed": all, "from": me.base, "commit": lake.cat.committed()});
    let mut notes = loose;
    if !skipped.is_empty() {
        notes.push(format!("not refreshed, as {who} may not read them whole in {from}: {} (GRANT SELECT ON … TO {who})", withheld::said_names(&skipped)));
    }
    notes.extend(withheld::notice(&emptied, &emptied, &who, &from));
    if !notes.is_empty() {
        out["notice"] = notes.join("; ").into();
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pin_with_no_maker_has_no_by_key_and_old_pins_read_back() {
        let p = Pin { lake: "_base/x".into(), ms: 1, at_ms: 2, lease: false, by: None, release: None, listed_ms: None, maker: None };
        let v = serde_json::to_value(&p).unwrap();
        assert!(v.get("by").is_none(), "{v}");
        let old: Pin = serde_json::from_str(r#"{"lake":"_base/x","ms":1,"at_ms":2}"#).unwrap();
        assert!(old.by.is_none());
        assert!(!old.lease);
        let made = Pin { by: Some("ann".into()), ..p };
        let back: Pin = serde_json::from_value(serde_json::to_value(&made).unwrap()).unwrap();
        assert_eq!(back.by.as_deref(), Some("ann"));
    }

    #[test]
    fn the_agent_mark_reads_back_and_an_old_record_has_none() {
        let old: Bases = serde_json::from_str(r#"{"base":"/a","at_ms":1,"me":"/b","lakes":{}}"#).unwrap();
        assert!(old.agent.is_none(), "an old record reads with no mark");
        let v = serde_json::to_value(&old).unwrap();
        assert!(v.get("agent").is_none(), "{v}");
        let mark = Agent { user: "bot".into(), expires_ms: Some(9) };
        let marked = Bases { agent: Some(mark.clone()), ..old };
        let back: Bases = serde_json::from_value(serde_json::to_value(&marked).unwrap()).unwrap();
        assert_eq!(back.agent, Some(mark));
        let c: CloneOf = serde_json::from_str(r#"{"from":"prod"}"#).unwrap();
        assert!(c.agent.is_none());
        let of = CloneOf { agent: Some(Agent { user: "bot".into(), expires_ms: None }), ..c };
        let back: CloneOf = serde_json::from_value(serde_json::to_value(&of).unwrap()).unwrap();
        assert_eq!(back.agent.as_ref().map(|a| a.user.as_str()), Some("bot"));
    }

    #[test]
    fn what_a_branch_was_made_with_reads_back_and_an_old_record_has_none() {
        let old: Bases = serde_json::from_str(r#"{"base":"/a","at_ms":1,"me":"/b","lakes":{}}"#).unwrap();
        assert!(old.made.is_none(), "an old record reads with none");
        assert!(serde_json::to_value(&old).unwrap().get("made").is_none());
        let made = Bases { made: Some(MadeWith { n: 7, defs: 9 }), ..old };
        let back: Bases = serde_json::from_value(serde_json::to_value(&made).unwrap()).unwrap();
        assert_eq!(back.made, Some(MadeWith { n: 7, defs: 9 }));
    }

    #[test]
    fn said_release_fills_only_a_pin_with_none() {
        let pin = |release: Option<String>| Ddl::Pin { lake: "b".into(), ms: None, lease: true, release, renewed: false, maker: None };
        let fill = |mut d: Ddl, s: &str| {
            said_release(&mut d, s.into());
            d
        };
        let got = |d: &Ddl| match d {
            Ddl::Pin { release, .. } => release.clone(),
            _ => None,
        };
        assert_eq!(got(&fill(pin(None), "0.41.0")).as_deref(), Some("0.41.0"));
        assert_eq!(got(&fill(pin(Some("x".into())), "0.41.0")).as_deref(), Some("x"), "a statement's own is kept");
        assert_eq!(got(&fill(pin(None), "")), None, "an empty one says nothing");
        let mut u = Ddl::Unpin { lake: "b".into() };
        said_release(&mut u, "0.41.0".into());
        assert!(matches!(u, Ddl::Unpin { ref lake } if lake == "b"));
    }

    #[test]
    fn a_base_is_found_by_its_record_not_its_url() {
        let base = |url: &str, key: Option<&str>| Base { url: url.into(), ms: 1, key: key.map(String::from), sealed: None, endpoint: None, read_only: false };
        let mut me = Bases { base: "s3://a/prod".into(), at_ms: 0, me: "s3://a/dev".into(), ..Default::default() };
        me.lakes.insert(id_of("s3://a/prod"), base("s3://a/prod", Some("k")));
        me.lakes.insert(id_of("s3://a/root"), base("s3://a/root", None));
        let id = id_of("s3://a/prod");
        assert_eq!(me.own().map(|(i, _)| i), Some(id.as_str()));
        // (moved: its url and the statement's base change, its record and key stay)
        me.base = "s3://b/prod".into();
        me.lakes.get_mut(&id).unwrap().url = "s3://b/prod".into();
        let (got, b) = me.own().unwrap();
        assert_eq!(got, id);
        assert_ne!(got, id_of("s3://b/prod"), "the id is the record's, not the new url's");
        assert_eq!(b.key.as_deref(), Some("k"));
    }

    #[tokio::test]
    async fn a_pin_keeps_the_release_its_server_said() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-branch-pin-{}", uuid::Uuid::new_v4().simple()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let said = |p: Option<Pin>| p.and_then(|p| p.release);
        pin(&lake, "b", None, true, Some("0.40.0".into()), false, None, None).await?;
        assert_eq!(said(lake.cat.get::<Pin>(&pin_key("b")).await?).as_deref(), Some("0.40.0"));
        pin(&lake, "b", None, true, None, true, None, None).await?;
        assert_eq!(said(lake.cat.get::<Pin>(&pin_key("b")).await?).as_deref(), Some("0.40.0"), "a renewal that says nothing keeps it");
        pin(&lake, "b", None, true, Some("0.41.0".into()), true, None, None).await?;
        assert_eq!(said(lake.cat.get::<Pin>(&pin_key("b")).await?).as_deref(), Some("0.41.0"), "a renewal that says more makes it so");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// The digest of `records`, as `definitions` takes them.
    fn digest(records: &[(&str, &[u8])]) -> u64 { definitions(records.iter().copied()) }

    #[test]
    fn definitions_are_the_same_in_any_order() {
        let (a, b): (&[u8], &[u8]) = (b"1", b"2");
        assert_eq!(digest(&[("v/a", a), ("ty/b", b)]), digest(&[("ty/b", b), ("v/a", a)]));
        assert_ne!(digest(&[("v/a", a)]), digest(&[("v/a", b)]), "a value counts");
    }

    /// The table `name` as the catalog holds it, read back from `lake`: its record's bytes.
    async fn table_bytes(lake: &Lake, name: &str) -> Vec<u8> { lake.cat.scan_raw(&crate::store::table_key(name), &format!("t/{name}0")).await.unwrap().into_values().next().expect("table").to_vec() }

    #[tokio::test]
    async fn a_table_counts_by_its_key_and_columns_not_its_files() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-branch-defs-{}", uuid::Uuid::new_v4().simple()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await?;
        let (key, run_log) = (table_key("t"), table_key("pondra$history"));
        let raw = table_bytes(&lake, "t").await;
        let mut meta: TableMeta = serde_json::from_slice(&raw)?;
        meta.tiered += 1;
        meta.files.clear();
        let moved = json(&meta);
        let base = digest(&[(&key, &raw)]);
        assert_eq!(base, digest(&[(&key, &moved)]), "files and tiering don't count");
        meta.add_column("b", "Int64", None, None);
        assert_ne!(base, digest(&[(&key, &json(&meta))]), "a new column does");
        assert_ne!(base, digest(&[(&key, &raw), ("t/u", &raw)]), "a new table does");
        assert_eq!(base, digest(&[(&key, &raw), (&run_log, &raw)]), "a table of the system's doesn't");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn definitions_count_kinds_and_comments_and_no_other_record() {
        let (v, cm, rest): (&[u8], &[u8], &[u8]) = (b"v", b"c", b"x");
        let base = digest(&[("v/q", v)]);
        assert_ne!(base, digest(&[("v/q", rest)]), "a view's value");
        assert_ne!(base, digest(&[("v/q", v), ("cm/materialized view/q", cm)]), "a comment");
        for other in ["s/000000000001", "n", "c", "bs"] {
            assert_eq!(base, digest(&[("v/q", v), (other, rest)]), "{other} isn't a definition");
        }
    }

    #[test]
    fn worked_is_judged_from_what_the_branch_was_made_with() {
        let made = MadeWith { n: 5, defs: 8 };
        assert!(worked(None, 5, 8), "made by an older release: can't tell");
        assert!(!worked(Some(&made), 5, 8), "same segment and definitions");
        assert!(worked(Some(&made), 6, 8), "rows written");
        assert!(worked(Some(&made), 5, 9), "a definition changed");
    }
}

#[cfg(test)]
mod share_tests {
    use super::*;

    /// Every prefix the registry holds is classed here: a new one is decided on when it is added, not left to `Out` by default.
    #[test]
    fn every_registered_prefix_is_classed() {
        let missing: Vec<&str> = crate::records::prefixes().into_iter().filter(|p| classed(p).is_none()).collect();
        assert!(missing.is_empty(), "not classed for a clone limited to schemas (branch.rs `classed`): {missing:?}");
    }

    #[test]
    fn a_prefix_nobody_registers_stays_out() {
        assert_eq!(limited("zz/"), Share::Out);
    }

    #[test]
    fn a_record_is_taken_by_its_objects_schema() {
        let s = vec!["sales".to_string(), "public".to_string()];
        assert!(takes_key("t/sales.orders", &s));
        assert!(takes_key("t/orders", &s), "a name with no schema is public's");
        assert!(!takes_key("t/hr.pay", &s));
        assert!(!takes_key("ns/hr", &s));
        assert!(takes_key("ns/sales", &s));
        assert!(!takes_key("cm/relation/hr.pay", &s));
        assert!(takes_key("cm/relation/sales.orders", &s));
        assert!(!takes_key("cm/column/hr.pay/id", &s));
        assert!(takes_key("cm/column/sales.orders/id", &s));
        assert!(!takes_key("cm/user/ali", &s), "a user's comment is none of a schema's");
    }

    /// The logs, sign-ins, keys, attachments, pins and files are none of a limited clone's: no record of them is taken.
    #[test]
    fn logs_sign_ins_and_attachments_are_out() {
        let s = vec!["sales".to_string()];
        for k in ["s/000000000001", "d/000000000001", "a/lake", "z/auth", "pn/x", "bs", "x/t/1", "i/t/1", "xo/ext/r/f", "sh/share", "e/key", "dl"] {
            assert!(!takes_key(k, &s), "{k} must stay out of a clone limited to schemas");
        }
    }

    #[test]
    fn a_copy_of_an_outside_entry_waits_unless_it_is_held_or_an_agents() {
        // (what `make` copies: a base's own entries wait; an attachment at a moment, one over a connection, and an agent's
        // branch's copies don't; the mark is read back as the entry's field, and the rest of the record is kept)
        let mark = |k: &str, v: &str, marks: bool| copied(k, v.as_bytes(), marks).unwrap();
        for (k, v) in [("cn/crm", r#"{"type":"s3","options":{}}"#), ("f/fx", r#"{"flight":"http://h:1","args":[],"returns":"Utf8"}"#), ("a/lake", r#"{"dir":"/x","read_only":false}"#), ("o/shop", r#"{"kind":"iceberg","url":"u"}"#)] {
            let (bytes, marked) = mark(k, v, true);
            assert!(marked, "{k} waits in a clone");
            let back: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(back["waiting"], true, "{k}: the mark reads back");
            assert_eq!(back.as_object().unwrap().len(), serde_json::from_str::<Value>(v).unwrap().as_object().unwrap().len() + 1, "{k}: nothing else changes");
        }
        assert!(!mark("a/at", r#"{"dir":"","read_only":true,"at":{"ms":1}}"#, true).1, "an attachment at a moment has no lake of its own");
        assert!(!mark("o/shop", r#"{"kind":"postgres","url":"u","connection":"crm"}"#, true).1, "an attachment over a connection waits with the connection");
        assert!(!mark("a/lake", r#"{"dir":"/x","read_only":false}"#, false).1, "an agent's branch keeps today's copies");
        assert!(!mark("s/orders", r#"{"sql":"x"}"#, true).1, "a kind that isn't outside is not marked");
    }

    /// `redefined` (E5): a protected database's REFRESH changes no definition, so a table is refused where its definition differs
    /// here (a column more, an enum's label more, a table that isn't here). Equal tables pass, and Pondra's own `$` tables with them.
    #[test]
    fn redefined_is_a_definition_that_differs() {
        let plain = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        assert!(!redefined("t", Some(&plain), &plain.clone()), "equal tables");
        let more = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Int64".into())]);
        assert!(redefined("t", Some(&plain), &more), "a column more");
        let enum_of = |labels: &[&str]| {
            let mut m = TableMeta::default();
            m.add_column("m", "Utf8", None, Some(crate::types::Enum { of: None, labels: labels.iter().map(|l| l.to_string()).collect() }));
            m
        };
        let (mood, mood_more) = (enum_of(&["sad", "ok"]), enum_of(&["sad", "ok", "glad"]));
        assert!(!redefined("t", Some(&mood), &mood.clone()), "the same labels");
        assert!(redefined("t", Some(&mood), &mood_more), "an enum label more");
        assert!(redefined("t", None, &plain), "a table not here");
        assert!(!redefined("t$deleted", None, &plain), "Pondra's own follows its table");
    }
}
