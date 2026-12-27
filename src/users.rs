//! Users, roles and what each may do (ADR-035 §2): `CREATE USER`, `CREATE ROLE`, `GRANT`,
//! `REVOKE`, `CREATE TOKEN`, kept in the catalog under `u/<name>` (a role is a user who can't sign
//! in). A password is kept only as a SCRAM-SHA-256 verifier, as Postgres keeps it (salt, stored key,
//! server key): any node checks a password by hashing what it is given, and Postgres clients sign
//! in with SCRAM, so no door ever needs the password itself. A token is kept as its SHA-256. A
//! signed-in session is a short-lived token signed with the lake's key, which every node checks.
//!
//! What a user may do is its grants, its roles' and `public`'s (every user's): SELECT, INSERT,
//! UPDATE, DELETE on a table (SELECT on some of its columns), on every table of a schema or of
//! the lake; USAGE on a secret. A superuser may do everything, as the admin token does. The three
//! tokens stay, as the first admin and for scripts (`auth.rs`).
use crate::auth::{Principal, Role};
use crate::rights::Privilege;
use crate::words::{Words, W};
use crate::store::{json, Lake};
use crate::records::Of;
use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD as B64, engine::general_purpose::URL_SAFE_NO_PAD as B64U, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// A user or a role (`User`), by name: who signs in, and the grants they hold.
pub const USERS: Of<User> = Of::new("u/");
pub fn user_key(name: &str) -> String { USERS.key(name) }
pub const KEYS: &str = crate::records::LAKE_KEYS; // (the lake's own keys: sessions' signing key, and the nodes' key; `k/` is streaming tasks')
/// Set once a lake has been served with tokens (S26, invariant 379): a node started by hand without them is not open.
const SIGNED: &str = "z/signed";

/// The users' own records beside their kinds' (`records`): the lake's keys.
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: KEYS, owner: "users", holds: "the lake's own keys: sessions' signing key, and the nodes' key" },
    crate::records::Prefix { prefix: SIGNED, owner: "users", holds: "set once the lake has been served with tokens" },
];
/// Those that say who may do what (both): a commit writing one moves the catalog's rights version (`records::Rights`).
pub const RIGHTS: &[&str] = &[KEYS, SIGNED];
/// The names the three tokens sign in as over Postgres and Kafka: no user may take them.
pub const BUILT_IN: [&str; 3] = ["admin", "writer", "reader"];

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct User {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    #[serde(default)]
    pub login: bool, // a user (true) or a role
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verifier: Option<Verifier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tokens: Vec<Token>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>, // what it is a member of
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub superuser: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default)]
    pub created_ms: u64,
    #[serde(default, flatten)]
    pub limits: Limits,
}

/// A role's options, its guardrails (step 6 piece 6: an agent's are a role's): its quota on each node, at most
/// `max_queries` of its statements at once (the rest wait their turn, 30 s at most), each at most `timeout_secs`
/// (`MAX_QUERIES 4`, `STATEMENT_TIMEOUT '5 minutes'`; 0 is none), and `read_only` (`READ ONLY`: it reads, and writes
/// nothing to the lake, whatever it is granted), `max_rows` (`MAX_ROWS 1000`: an answer it is sent has at most that
/// many rows, cut and said so: `App::run_query`), and `max_memory` (`MAX_MEMORY '2 GB'`, in bytes: what its running
/// statements on a node hold together, at most; past it a spilling operator spills and anything else is refused naming
/// it: `memory`), and `to_branch` (`WRITES TO BRANCH [EXPIRING '1 day']`: its writes go to a branch of its own, which
/// is made at sign-in and kept `branch_expiring` seconds from its last use: `agent.rs`), and `measure_checks` (`MEASURE_CHECKS ERROR | NOTICE | OFF`: how a query that likely counts wrong is told, a `Checks`: see `measure_checks()`). Without its own: `PONDRA_USER_QUERIES`, `PONDRA_USER_STATEMENT_TIMEOUT`
/// (as `statement_timeout` is written).
/// A principal is held to the tightest of its own, its roles' and public's (`tightest`); a superuser to none. None is
/// unset, so a user with none sees no change.
#[derive(Serialize, Deserialize, Clone, Copy, Default, PartialEq, Debug)]
pub struct Limits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_branch: Option<bool>, // (WRITES TO BRANCH: Some(true); NO WRITES TO BRANCH: Some(false))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_expiring: Option<u64>, // (EXPIRING, in seconds; 0 or None: never)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measure_checks: Option<Checks>, // (MEASURE_CHECKS ERROR | NOTICE | OFF: its own; `measure_checks()` is what applies)
}

impl Limits {
    /// These and `other` together, the tightest of each: the smaller number, and READ ONLY if either is. A role's numbers
    /// bind each member on its own: MAX_QUERIES counts a member's statements, never its role's together.
    pub fn tightest(self, other: &Limits) -> Limits {
        fn least<T: Ord + Copy + Default>(a: Option<T>, b: Option<T>) -> Option<T> { a.into_iter().chain(b).filter(|n| *n != T::default()).min() } // (0: none)
        Limits {
            max_queries: least(self.max_queries, other.max_queries),
            timeout_secs: least(self.timeout_secs, other.timeout_secs),
            read_only: (self.read_only == Some(true) || other.read_only == Some(true)).then_some(true),
            max_rows: least(self.max_rows, other.max_rows),
            max_memory: least(self.max_memory, other.max_memory),
            to_branch: (self.to_branch == Some(true) || other.to_branch == Some(true)).then_some(true),
            branch_expiring: least(self.branch_expiring, other.branch_expiring),
            // (each side's own level, else its agent's ERROR: the strictest, so another role's OFF never undoes an agent's default,
            // while an OFF written beside WRITES TO BRANCH is kept; None < Some)
            measure_checks: self.measure_checks().max(other.measure_checks()),
        }
    }

    /// Is it READ ONLY?
    pub fn read_only(&self) -> bool { self.read_only == Some(true) }

    /// Does its writes go to a branch of its own? READ ONLY wins: it writes nowhere, so it needs no branch.
    pub fn writes_to_branch(&self) -> bool { self.to_branch == Some(true) && !self.read_only() }

    /// The level its checks on a query are at (`MEASURE_CHECKS`): its own, else ERROR when its writes go to a branch (an
    /// agent's errors by default, semantic plan §9.2), else None. An explicit OFF is kept, so a role can say no to that default.
    pub fn measure_checks(&self) -> Option<Checks> { self.measure_checks.or(self.writes_to_branch().then_some(Checks::Error)) }
}

/// How a query that likely counts wrong is told (`MEASURE_CHECKS`, semantic S3-7): as a warning (`Notice`), as an error that
/// refuses it (`Error`), or not at all (`Off`). Derived in that order, least strict first, so the strictest of a role's,
/// a user's and a session's levels is their `max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Checks {
    Off,
    Notice,
    Error,
}

impl Checks {
    /// The level a word names (`off`, `notice` or `error`, in any case), or None.
    pub fn of(word: &str) -> Option<Checks> {
        match word.to_ascii_lowercase().as_str() {
            "off" => Some(Checks::Off),
            "notice" => Some(Checks::Notice),
            "error" => Some(Checks::Error),
            _ => None,
        }
    }

    /// The word it is, as `MEASURE_CHECKS` and the session's `measure_checks` setting take it.
    pub fn word(self) -> &'static str {
        match self {
            Checks::Off => "off",
            Checks::Notice => "notice",
            Checks::Error => "error",
        }
    }
}

/// A password as SCRAM-SHA-256 keeps it (RFC 5802, 7677): what checks it, never what makes it.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Verifier {
    pub salt: String, // (base64, as SCRAM sends them)
    pub iterations: u32,
    pub stored_key: String,
    pub server_key: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Token {
    pub name: String,
    pub hash: String, // (SHA-256, hex)
    pub created_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Grant {
    pub privilege: Privilege, // (kept as its word: select, insert, update, delete, usage, clone, apply, a kind's own)
    pub on: On,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>, // (SELECT on these only)
    /// Its rows only: those where this condition holds (SQL over the table's columns, `row_filter::check`ed when it is set).
    /// None, every row. Set with `GRANT SELECT ON t TO r WHERE condition`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<String>,
}

impl Grant {
    /// CLONE and APPLY are the database's own (`ON DATABASE`, ADR-058), not every table's.
    pub fn of_database(&self) -> bool { matches!(self.privilege, Privilege::Clone | Privilege::Apply | Privilege::Approve) }

    /// The columns `gone` leave this grant's list (SELECT on some columns; a grant of the whole table has none, so not
    /// this). False when no column is left: the grant goes.
    pub(crate) fn without_columns(&mut self, gone: &[String]) -> bool {
        self.columns.retain(|c| !gone.contains(c));
        !self.columns.is_empty()
    }
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
#[serde(tag = "kind", content = "name", rename_all = "snake_case")]
pub enum On {
    Table(String),  // as the catalog names it: `t`, `s.t`
    Schema(String), // every table of it, now and later
    Lake,           // every table of the lake
    Secret(String),
    Database(String), // another database attached here: CLONE through its attachment (ADR-058)
    Object { kind: String, name: String }, // an object of a kind an extension adds (`objects::Kind::shown`): its own privileges
}

/// The kind an extension adds that `word` names, when its objects take grants (`GRANT READ ON CONNECTION shop`): the core's
/// kinds have their own arms above.
fn granted_kind(word: &str) -> Option<&'static crate::objects::Kind> {
    crate::objects::all_kinds().find(|k| k.shown.is_some() && !k.privileges.is_empty() && k.name == word)
}

/// What a statement about users changes: the leader carries it out (`ddl::Ddl::Users`). A password
/// is turned into its verifier where the statement arrives: it goes no further.
#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Change {
    Create { name: String, login: bool, if_not_exists: bool, verifier: Option<Verifier>, superuser: bool, #[serde(default)] limits: Limits },
    Alter { name: String, verifier: Option<Verifier>, superuser: Option<bool>, #[serde(default)] limits: Limits, #[serde(default)] login: Option<bool> },
    Drop { name: String, if_exists: bool },
    // (`rows`: `… WHERE condition`, a filter on the rows, as `row_filter::kept` prints it)
    Grant { privileges: Vec<Privilege>, on: On, columns: Vec<String>, to: Vec<String>, #[serde(default, skip_serializing_if = "Option::is_none")] database: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] rows: Option<String> },
    Revoke { privileges: Vec<Privilege>, on: On, columns: Vec<String>, from: Vec<String>, #[serde(default, skip_serializing_if = "Option::is_none")] database: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] rows: Option<String> },
    GrantRole { roles: Vec<String>, to: Vec<String> },
    RevokeRole { roles: Vec<String>, from: Vec<String> },
    // (`hash`: a token made by whoever asked, `pondra token`, which sends only its hash: the token
    // itself never leaves that process)
    CreateToken { name: String, user: String, expires_secs: Option<u64>, #[serde(default, skip_serializing_if = "Option::is_none")] hash: Option<String> },
    DropToken { name: String, user: String },
    // (single sign-on, ADR-074: `sso.rs`)
    CreateProvider { name: String, provider: Provider, replace: bool, if_not_exists: bool },
    DropProvider { name: String, if_exists: bool },
    // (Postgres's words for what is so here already: `pg_roles.rs`)
    Stands(crate::pg_roles::Standing),
}


// ---------------------------------------------------------------- identity providers (ADR-074)

/// A provider's key in the catalog: `ip/<name>`.
pub fn provider_key(name: &str) -> String { format!("ip/{name}") }

/// An identity provider, as `CREATE IDENTITY PROVIDER` made it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Provider {
    pub issuer: String,
    pub client_id: String, // (the console's app at the provider: its ID tokens' audience)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub audience: Vec<String>, // (other audiences its tokens may carry: drivers', services')
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>, // (a secret's name: the client's secret the console's sign-in sends, ADR-074 §5)
    pub user_claim: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roles_claim: Option<String>,
    #[serde(default)]
    pub any: bool, // (USERS 'any': anyone it vouches for; else only users made here)
    pub scopes: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub postgres_oauth: bool, // (POSTGRES 'oauth': the Postgres port asks its users for OAUTHBEARER, psql 18's, not a password)
}

impl Provider {
    /// The statement that makes it: what `pondra.objects` and `SHOW CREATE` show.
    pub fn sql(&self, name: &str) -> String {
        let q = |s: &str| format!("'{}'", s.replace('\'', "''"));
        let mut o = vec![format!("ISSUER {}", q(&self.issuer)), format!("CLIENT_ID {}", q(&self.client_id))];
        if !self.audience.is_empty() {
            o.push(format!("AUDIENCE ({})", self.audience.iter().map(|a| q(a)).collect::<Vec<_>>().join(", ")));
        }
        o.extend(self.secret.as_deref().map(|s| format!("SECRET {}", q(s))));
        o.push(format!("USER_CLAIM {}", q(&self.user_claim)));
        o.extend(self.roles_claim.as_deref().map(|r| format!("ROLES_CLAIM {}", q(r))));
        o.push(format!("USERS {}", q(if self.any { "any" } else { "listed" })));
        o.push(format!("SCOPES {}", q(&self.scopes)));
        o.extend(self.label.as_deref().map(|l| format!("LABEL {}", q(l))));
        o.extend(self.postgres_oauth.then(|| "POSTGRES 'oauth'".to_string()));
        format!("CREATE IDENTITY PROVIDER {name} ({})", o.join(", "))
    }
}

async fn drop_provider(lake: &Lake, name: &str, if_exists: bool) -> Result<Value> {
    if lake.cat.get::<Value>(&provider_key(name)).await?.is_none() {
        ensure!(if_exists, crate::codes::coded("42704", format!("no identity provider {name}")));
        return Ok(j!({"identity_provider": name, "dropped": false}));
    }
    lake.cat.commit(vec![], &[provider_key(name)]).await?;
    forget_providers(lake);
    Ok(j!({"identity_provider": name, "dropped": true}))
}

/// What this node worked out from the providers goes at once (elsewhere, within `users::fresh`'s second).
pub(crate) fn forget_providers(lake: &Lake) {
    if let Ok(p) = lake.state::<Providers>() {
        *p.0.lock().unwrap() = None;
    }
    forget(lake);
}

/// The lake's identity providers as of a catalog version (`users::fresh`): every sign-in by token reads them.
#[derive(Default)]
pub struct Providers(Mutex<Option<(Stamp, crate::clock::Instant, Arc<Vec<(String, Provider)>>)>>);
impl crate::lake_state::LakeState for Providers { const NAME: &'static str = "sso"; const ABOUT: &'static str = "its identity providers, as of a catalog version"; fn make() -> Self { Providers::default() } }

/// The lake's providers, by name.
pub async fn providers(lake: &Lake) -> Result<Arc<Vec<(String, Provider)>>> {
    let version = stamp(lake);
    let providers = lake.state::<Providers>().ok(); // (none: no cache, the providers are read each time)
    if let Some(c) = providers.as_ref().and_then(|p| p.0.lock().unwrap().clone()).filter(|c| fresh(lake, version, c.0, c.1)) {
        return Ok(c.2);
    }
    let found: Vec<(String, Provider)> = crate::records::Of::<Provider>::new("ip/").all(&lake.cat).await?;
    let found = Arc::new(found);
    if let Some(p) = &providers {
        *p.0.lock().unwrap() = Some((version, crate::clock::Instant::now(), found.clone()));
    }
    Ok(found)
}

/// Does a provider sign in people with no user here (`USERS 'any'`)? The Postgres port then asks anyone
/// for a password, which may be such a token.
#[cfg(feature = "doors")]
pub async fn anyone(lake: &Lake) -> bool { providers(lake).await.is_ok_and(|a| a.iter().any(|(_, p)| p.any)) }

/// The provider the Postgres port asks a name with no password to sign in through with OAUTHBEARER: the
/// first, by name, that says `POSTGRES 'oauth'`; for a name no user has, one that takes `USERS 'any'` first,
/// since only that one would sign it in. A name no user has is asked the way a user with no password is, so
/// what the port offers never says whether a user of that name is here (its token is refused after).
/// Its issuer and scopes, as psql 18 is told them (RFC 7628's error).
#[cfg(feature = "doors")]
pub async fn oauth_for(lake: &Lake, listed: bool) -> Option<(String, String)> {
    let all = providers(lake).await.ok()?;
    let oauth = || all.iter().filter(|(_, p)| p.postgres_oauth);
    let (_, p) = oauth().find(|(_, p)| listed || p.any).or_else(|| oauth().next())?;
    Some((p.issuer.trim_end_matches('/').to_string(), p.scopes.clone()))
}

/// The longest token taken: an ID token with many groups is a few KB.
const TOKEN_MAX: usize = 16 << 10;

/// Is `s` shaped like a JWT (three base64url parts, the first a JSON object's)? Only those go to the
/// providers: a password or a Pondra token never does.
pub fn shaped(s: &str) -> bool {
    s.len() <= TOKEN_MAX && s.starts_with("eyJ") && s.bytes().filter(|&b| b == b'.').count() == 2 && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Whom a provider's token names.
#[derive(Debug, Clone, PartialEq)]
pub struct Claimed {
    pub user: String,       // (its user claim, lowercased: a user's name here)
    pub roles: Vec<String>, // (its roles claim's values)
    pub provider: String,
    pub any: bool, // (its provider signs in anyone, not only users made here)
    pub expires_ms: u64, // (when it stops signing in: its `exp` and the clocks' leeway; 0: never asked)
}

/// Single sign-on, as its extension adds it (`sso::SSO`): making an identity provider (it asks the issuer for its keys)
/// and checking a token one signed. A build without it refuses both by name.
pub struct Sso {
    /// `CREATE [OR REPLACE] IDENTITY PROVIDER` (`sso::create`).
    pub create: for<'a> fn(&'a Lake, String, Provider, bool, bool) -> futures::future::BoxFuture<'a, Result<Value>>,
    /// Whom a token names, if it is a provider's (`sso::check`): None when it isn't one.
    pub check: for<'a> fn(&'a Lake, &'a str) -> futures::future::BoxFuture<'a, Option<Result<Claimed>>>,
}

/// The registry's single sign-on: one, or none.
#[derive(Default)]
pub struct Ssos(Option<&'static Sso>);

impl crate::registry::Section for Ssos {
    const NAME: &'static str = "single sign-on";
}

impl Ssos {
    pub fn set(&mut self, s: &'static Sso) { self.0 = Some(s) }

    /// This build's single sign-on, if it has it.
    pub fn get() -> Option<&'static Sso> { crate::registry::get().find::<Ssos>().and_then(|s| s.0) }
}

/// The words a build without single sign-on refuses with (`registry::left_out`).
fn no_sso(what: &str) -> anyhow::Error { crate::registry::left_out(&format!("{what} needs single sign-on")) }

/// Whom a token names, if it is an identity provider's (`sso::check`). A build without single sign-on takes no token for
/// a provider's while the lake has none, and refuses one shaped like a provider's token when it has.
async fn provider_token(lake: &Lake, token: &str) -> Option<Result<Claimed>> {
    match Ssos::get() {
        Some(s) => (s.check)(lake, token).await,
        None if shaped(token) => match providers(lake).await {
            Ok(p) if p.is_empty() => None,
            Ok(_) => Some(Err(no_sso("an identity provider's token"))),
            Err(e) => Some(Err(e)), // (as `sso::check` says when the providers can't be read)
        },
        None => None,
    }
}

// ---------------------------------------------------------------- statements

/// `REVOKE … WHERE c` of a user or role that holds one of these privileges on `on` by other filters only: refused, naming
/// them, since the rows they give would still be read after an answer that says "revoked". A privilege that isn't held is
/// answered as without a WHERE: nothing changes.
fn filter_held(u: &User, who: &str, privileges: &[Privilege], on: &On, rows: &str) -> Result<()> {
    let held = |p: &Privilege| u.grants.iter().filter(|x| x.privilege == *p && x.on == *on).collect::<Vec<&Grant>>();
    let others: Vec<&Grant> = privileges.iter().map(held).filter(|held| !held.iter().any(|x| crate::row_filter::same(x.rows.as_deref(), Some(rows)))).flatten().collect();
    if others.is_empty() {
        return Ok(());
    }
    let grants: Vec<String> = others.iter().map(|x| format!("{} {}", x.privilege.word().to_uppercase(), x.rows.as_ref().map_or("of every row".into(), |c| format!("WHERE {c}")))).collect();
    Err(crate::codes::coded("42704", format!("{who} has no such grant WHERE {rows}, but {}: name that one's condition, or leave WHERE out to take back every one", grants.join(", "))))
}

/// `GRANT` and `REVOKE`, as a write the leader carries out; None for anything else. (CREATE, ALTER and DROP USER, ROLE
/// and TOKEN are the statements section's entries, `read`; GRANT is read here until step 6 reads it once.)
pub fn statement(sql: &str) -> Option<crate::write::Stmt> {
    let words = Words::of(sql)?;
    if !matches!(words.peek_word()?.as_str(), "grant" | "revoke") {
        return None;
    }
    // (`… WHERE condition`: a grant's filter on its rows. The words before it are the grant's)
    let (words, rows) = match rows_of(sql) {
        Some((head, rows)) => (Words::of(head)?, Some(rows)),
        None => (words, None),
    };
    Some(said(words, rows))
}

/// CREATE, ALTER and DROP USER, ROLE and TOKEN, by their words: the statements section's entries' reader.
pub(crate) fn read(w: &mut Words) -> Result<crate::write::Stmt> { Ok(said(std::mem::take(w), None)) }

fn said(words: Words, rows: Option<&str>) -> crate::write::Stmt { answered(parse(words, rows)) }

/// A statement about users as it was read: its changes (several, `GRANT SELECT ON a, b TO r`, are one of the leader's work), or its refusal, with the code it gives (`0LP01` for a privilege its kind lacks), or
/// a syntax error's. (By its words alone, the list of options, READ ONLY among them, was a read-only transaction's, 25006.)
pub(crate) fn answered(changes: Result<Vec<Change>>) -> crate::write::Stmt {
    use crate::ddl::Ddl;
    use crate::write::Stmt;
    match changes {
        Ok(mut all) => Stmt::Ddl(vec![if all.len() == 1 { Ddl::Users(all.remove(0)) } else { Ddl::UsersEach(all) }]),
        Err(e) => match Stmt::of_error(&e, e.to_string()) {
            Stmt::Invalid(why) => Stmt::Refused("42601", why),
            coded => coded,
        },
    }
}

/// A GRANT's or a REVOKE's `WHERE condition`: the text before it, and the condition (to the end, without a `;` or a
/// comment after it). The first `WHERE` unquoted is it: the grant's own words have none. None for any other statement.
pub(crate) fn rows_of(sql: &str) -> Option<(&str, &str)> {
    use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
    let tokens = crate::text::tokens(sql)?;
    let solid = tokens.solid();
    let head = |s: &crate::text::Solid| matches!(s.token, Token::Word(w) if matches!(w.keyword, Keyword::GRANT | Keyword::REVOKE) && w.quote_style.is_none());
    if !solid.first().is_some_and(head) {
        return None;
    }
    let at = solid.iter().position(|s| matches!(s.token, Token::Word(w) if w.keyword == Keyword::WHERE && w.quote_style.is_none()))?;
    let end = solid.iter().rev().find(|s| !matches!(s.token, Token::SemiColon)).map_or(sql.len(), |s| s.end);
    Some((&sql[..solid[at].start], sql.get(solid[at].end..end).unwrap_or_default().trim()))
}

fn parse(mut w: Words, rows: Option<&str>) -> Result<Vec<Change>> {
    let verb = w.next().map(|x| x.word()).unwrap_or_default();
    if verb != "grant" && verb != "revoke" && w.is("token") {
        return Ok(vec![token(&mut w, verb == "create")?]);
    }
    match verb.as_str() {
        "create" | "alter" => {
            let login = match w.next().map(|x| x.word()).as_deref() {
                Some("user") => true,
                _ => false, // (role: checked by `statement`)
            };
            let if_not_exists = verb == "create" && w.is("if") && { w.expect("not")?; w.expect("exists")?; true };
            let name = plain(&w.name()?)?;
            w.is("with");
            let (mut verifier, mut superuser, mut login2, mut limits) = (None, None, None, Limits::default());
            let (mut roles, mut so) = (vec![], false); // (`IN ROLE r`; whether a word that says what is so here anyway was read)
            let mut said: Vec<&str> = vec![]; // (each option once: a second is a mistake, not a change of mind)
            while !w.0.is_empty() {
                let no_branch = w.peek_word().as_deref() == Some("no") && w.0.iter().rev().nth(1).is_some_and(|x| x.word() == "writes"); // (NO WRITES TO BRANCH: `no` is this only before `writes`)
                let option = if no_branch || w.peek_word().as_deref() == Some("writes") { Some("writes to branch") } else { ["password", "superuser", "nosuperuser", "login", "nologin", "max_queries", "statement_timeout", "read", "max_rows", "max_memory", "measure_checks"].into_iter().find(|o| w.peek_word().as_deref() == Some(*o)) };
                if let Some(o) = option {
                    let same = |x: &str| x == o || [("superuser", "nosuperuser"), ("login", "nologin")].iter().any(|(a, b)| (x == *a && o == *b) || (x == *b && o == *a));
                    if said.iter().any(|x| same(x)) {
                        return Err(crate::codes::coded("42601", format!("{} is given twice: each option once", o.to_uppercase())));
                    }
                    said.push(o);
                }
                if w.is("password") {
                    let p = w.string()?;
                    ensure!(p.chars().count() >= 8, crate::codes::coded("22023", "a password has at least 8 characters"));
                    ensure!(!shaped(&p), crate::codes::coded("22023", "a password shaped like a JSON Web Token (eyJ…, three parts) is taken for an identity provider's token, so it would never sign in: choose another"));
                    // (a token as the password signs in the token's principal whatever the name, `sign_in`: a password in a
                    // token's form would be taken for one, so the forms are the tokens' alone)
                    if let Some(t) = TOKEN_PREFIXES.iter().find(|t| p.starts_with(*t)) {
                        bail!(crate::codes::coded("22023", format!("a password can't begin {t}, the form of Pondra's tokens: choose another")));
                    }
                    verifier = Some(match Verifier::kept(&p)? {
                        Some(v) => v,
                        None => Verifier::of(&p),
                    });
                } else if w.is("superuser") {
                    superuser = Some(true);
                } else if w.is("nosuperuser") {
                    superuser = Some(false);
                } else if w.is("login") {
                    login2 = Some(true);
                } else if w.is("nologin") {
                    login2 = Some(false);
                } else if w.is("max_queries") {
                    w.sym('=');
                    limits.max_queries = Some(match w.next() {
                        Some(W::Num(n)) => n.parse().map_err(|_| anyhow!("MAX_QUERIES is a whole number: 4 (0: no limit)"))?,
                        _ => bail!("MAX_QUERIES is a whole number: 4 (0: no limit)"),
                    });
                } else if w.is("max_rows") {
                    w.sym('=');
                    limits.max_rows = Some(match w.next() {
                        Some(W::Num(n)) => n.parse().map_err(|_| crate::codes::coded("22023", "MAX_ROWS is a whole number: 1000 (0: no limit)"))?,
                        _ => return Err(crate::codes::coded("22023", "MAX_ROWS is a whole number: 1000 (0: no limit)")),
                    });
                } else if w.is("max_memory") {
                    w.sym('=');
                    let form = || crate::codes::coded("22023", "MAX_MEMORY is a size: '2 GB' (or KB, MB, TB; 0: no limit)");
                    limits.max_memory = Some(match w.next() {
                        Some(W::Num(n)) if n == "0" => 0,
                        Some(W::Str(s)) => crate::ledger::size_of(&s).ok_or_else(form)?,
                        _ => return Err(form()),
                    });
                } else if w.is("measure_checks") {
                    w.sym('=');
                    let level = match w.next() {
                        Some(W::Word(c, false)) | Some(W::Str(c)) => Checks::of(&c),
                        _ => None,
                    };
                    limits.measure_checks = Some(level.ok_or_else(|| crate::codes::coded("22023", "MEASURE_CHECKS is ERROR, NOTICE or OFF"))?);
                } else if w.is("read") {
                    limits.read_only = Some(if w.is("only") {
                        true
                    } else if w.is("write") {
                        false
                    } else {
                        bail!("READ ONLY (it reads, and writes nothing to the lake, whatever it is granted) or READ WRITE {}", w.near())
                    });
                } else if no_branch {
                    w.expect_all(&["no", "writes", "to", "branch"])?;
                    limits.to_branch = Some(false);
                    limits.branch_expiring = None;
                } else if w.is("writes") {
                    w.expect_all(&["to", "branch"])?;
                    let expiring = || crate::codes::coded("22023", "EXPIRING is a span: '1 day' (or hours, minutes)");
                    limits.to_branch = Some(true);
                    limits.branch_expiring = Some(if w.is("expiring") {
                        match w.next() {
                            Some(W::Str(s)) => match crate::runs::every(&s) {
                                Ok(crate::runs::Every::Seconds(s)) if s > 0 => s,
                                _ => return Err(expiring()),
                            },
                            _ => return Err(expiring()),
                        }
                    } else {
                        0 // (no EXPIRING: none, so an ALTER without it clears an earlier one)
                    });
                } else if w.is("max_model_calls") {
                    return Err(crate::codes::coded("0A000", "MAX_MODEL_CALLS comes with ai_agent, in 1.1: a role's model calls aren't counted yet; until then, leave MAX_MODEL_CALLS out"));
                } else if w.is("statement_timeout") {
                    w.sym('=');
                    limits.timeout_secs = Some(match w.next() {
                        Some(W::Num(n)) if n == "0" => 0,
                        Some(W::Str(s)) => match crate::runs::every(&s) {
                            Ok(crate::runs::Every::Seconds(s)) => s,
                            _ => bail!("STATEMENT_TIMEOUT '5 minutes' (or seconds, hours; 0: none)"),
                        },
                        _ => bail!("STATEMENT_TIMEOUT '5 minutes' (or seconds, hours; 0: none)"),
                    });
                } else if verb == "create" && w.is("in") {
                    ensure!(w.is("role") || w.is("group"), "expected ROLE {}", w.near());
                    roles = w.names()?.iter().map(|r| plain(r)).collect::<Result<_>>()?;
                } else if crate::pg_roles::attribute(&mut w)? {
                    so = true;
                } else {
                    bail!("expected PASSWORD '…', SUPERUSER, NOSUPERUSER, LOGIN, NOLOGIN, MAX_QUERIES n, STATEMENT_TIMEOUT '…', MAX_ROWS n, MAX_MEMORY '…', MEASURE_CHECKS ERROR|NOTICE|OFF, READ ONLY, READ WRITE, WRITES TO BRANCH [EXPIRING '…'] or NO WRITES TO BRANCH {}", w.near());
                }
            }
            Ok(match verb.as_str() {
                "create" => {
                    let made = Change::Create { name: name.clone(), login: login2.unwrap_or(login), if_not_exists, verifier, superuser: superuser.unwrap_or(false), limits };
                    match roles.is_empty() {
                        true => vec![made],
                        false => vec![made, Change::GrantRole { roles, to: vec![name] }],
                    }
                }
                _ => {
                    // (a usage error, 42601, as Postgres's syntax errors are: 11-08 audit M12)
                    if verifier.is_none() && superuser.is_none() && login2.is_none() && limits == Limits::default() && !so {
                        return Err(crate::codes::coded("42601", format!("ALTER USER {name} PASSWORD '…' | SUPERUSER | NOSUPERUSER | LOGIN | NOLOGIN | MAX_QUERIES n | STATEMENT_TIMEOUT '…' | MAX_ROWS n | MAX_MEMORY '…' | MEASURE_CHECKS ERROR|NOTICE|OFF | READ ONLY | READ WRITE | WRITES TO BRANCH [EXPIRING '…'] | NO WRITES TO BRANCH")));
                    }
                    vec![Change::Alter { name, verifier, superuser, limits, login: login2 }]
                }
            })
        }
        "drop" => {
            w.next(); // (USER or ROLE)
            let if_exists = w.is("if") && { w.expect("exists")?; true };
            let mut names = w.names()?;
            w.done()?;
            let mut seen = std::collections::HashSet::new();
            names.retain(|n| seen.insert(n.clone())); // (`DROP ROLE a, a` drops one, as Postgres does)
            names.iter().map(|n| Ok(Change::Drop { name: plain(n)?, if_exists })).collect()
        }
        "grant" | "revoke" => grant(&mut w, verb == "grant", rows),
        _ => bail!("not a statement about users"),
    }
}

/// `CREATE TOKEN name FOR [USER] u [EXPIRES IN '30 days']`, `DROP TOKEN name FOR [USER] u`.
fn token(w: &mut Words, create: bool) -> Result<Change> {
    let name = plain(&w.name()?)?;
    w.expect("for")?;
    w.is("user");
    let user = plain(&w.name()?)?;
    if !create {
        w.done()?;
        return Ok(Change::DropToken { name, user });
    }
    let expires_secs = if w.is("expires") {
        w.expect("in")?;
        match crate::runs::every(&w.string()?) {
            Ok(crate::runs::Every::Seconds(s)) => Some(s),
            _ => bail!("EXPIRES IN '30 days' (or hours, minutes)"),
        }
    } else {
        None
    };
    w.done()?;
    Ok(Change::CreateToken { name, user, expires_secs, hash: None })
}

/// The privileges on tables a GRANT names: `ALL`, or some of its four.
pub(crate) fn of_tables(list: &[String]) -> Result<Vec<Privilege>> {
    let mut all = vec![];
    for p in list {
        match p.as_str() {
            "all" => all.extend(Privilege::TABLE),
            p if Privilege::of(p).of_tables() => all.push(Privilege::of(p)),
            p => bail!("{p}: a table's privileges are SELECT, INSERT, UPDATE, DELETE and ALL"),
        }
    }
    Ok(all)
}

/// `GRANT privileges [(columns)] ON [TABLE] t | SCHEMA s | ALL TABLES IN SCHEMA s | ALL TABLES |
/// SECRET s TO grantees [WHERE condition]`, `GRANT roles TO users`, and REVOKE's of each, `FROM`. `rows`: the condition
/// after `WHERE` (`filter`), a filter on a table's rows, SELECT's (step 6 piece 5: the writes' come with piece 5c).
fn grant(w: &mut Words, grant: bool, rows: Option<&str>) -> Result<Vec<Change>> {
    let a_tables = || crate::codes::coded("0A000", "a filter on rows is a table's: GRANT SELECT ON t TO r WHERE …");
    let rows = rows.map(crate::row_filter::kept).transpose()?;
    let mut privileges = vec![];
    let mut columns = vec![];
    let mut database = None; // (ON DATABASE: CLONE's alone, and the statement's own database)
    let mut of_a_schema = false; // (GRANT ALL ON SCHEMA s)
    // (a list of privileges, or of roles: told apart by ON)
    let mut list = vec![];
    loop {
        let x = w.name()?;
        if w.sym('(') {
            columns = w.names()?;
            ensure!(w.sym(')'), "expected ) after the columns");
        }
        list.push(x);
        if w.is("privileges") {
            // (ALL PRIVILEGES)
        }
        if !w.sym(',') {
            break;
        }
    }
    if !w.is("on") {
        let users = crate::pg_roles::grantees(w, grant)?;
        let roles = list.iter().map(|n| plain(n)).collect::<Result<Vec<_>>>()?;
        if rows.is_some() {
            return Err(a_tables());
        }
        return Ok(vec![if grant { Change::GrantRole { roles, to: users } } else { Change::RevokeRole { roles, from: users } }]);
    }
    if let Some((privileges, sequences)) = crate::pg_roles::on_sequences(w, &list)? {
        let who = crate::pg_roles::grantees(w, grant)?;
        ensure!(columns.is_empty(), "columns are named for SELECT on a table: GRANT SELECT (a, b) ON t TO r");
        if rows.is_some() {
            return Err(a_tables());
        }
        let on = |name: String| On::Object { kind: crate::pg_roles::SEQUENCE.into(), name };
        let change = |name: String| match grant {
            true => Change::Grant { privileges: privileges.clone(), on: on(name), columns: vec![], to: who.clone(), database: None, rows: None },
            false => Change::Revoke { privileges: privileges.clone(), on: on(name), columns: vec![], from: who.clone(), database: None, rows: None },
        };
        return Ok(sequences.into_iter().map(change).collect());
    }
    if let Some(standing) = crate::pg_roles::standing(w, &list, grant)? {
        if rows.is_some() {
            return Err(a_tables());
        }
        // (a REVOKE of ALL on a database takes back the rights on it that are kept, too)
        let kept = (!grant && standing.database.is_some() && list.iter().any(|p| p == "all")).then(|| Change::Revoke {
            privileges: vec![Privilege::Clone, Privilege::Apply, Privilege::Approve], on: On::Lake, columns: vec![], from: standing.who.clone(), database: standing.database.clone(), rows: None,
        });
        return Ok([Change::Stands(standing)].into_iter().chain(kept).collect());
    }
    let kind = w.peek_word().and_then(|k| granted_kind(&k)); // (`ON CONNECTION shop`: its kind's privileges, below)
    let list = if kind.is_none() { crate::pg_roles::of_a_table(list, grant)? } else { list };
    for p in list {
        match p.as_str() {
            "all" if kind.is_some() => privileges.extend(kind.iter().flat_map(|k| k.privileges.iter().map(|p| Privilege::of(p)))),
            p if kind.is_some() => privileges.push(Privilege::of(p)),
            "all" => privileges.extend(Privilege::TABLE),
            p if !matches!(Privilege::of(p), Privilege::Of(_)) => privileges.push(Privilege::of(p)), // (CLONE: a database's or a schema's, ADR-058; APPLY: a database's)
            p => bail!("{p}: the privileges are SELECT, INSERT, UPDATE, DELETE, ALL (on tables), USAGE (on secrets), CLONE (on a database or a schema) and APPLY (on a database)"),
        }
    }
    let ons: Vec<On> = if let Some(k) = kind {
        w.next(); // (its kind's word)
        let name = w.name()?;
        let given: Vec<Privilege> = k.privileges.iter().map(|p| Privilege::of(p)).collect();
        if let Some(p) = privileges.iter().find(|p| !given.contains(p)) {
            return Err(crate::codes::coded("0LP01", format!("{p}: a {}'s privileges are {}", k.name, k.privileges.join(" and "))));
        }
        ensure!(columns.is_empty(), "columns are named for SELECT on a table: GRANT SELECT (a, b) ON t TO r");
        let who = crate::pg_roles::grantees(w, grant)?;
        let on = On::Object { kind: k.name.to_string(), name };
        if rows.is_some() {
            return Err(a_tables());
        }
        return Ok(vec![if grant { Change::Grant { privileges, on, columns, to: who, database, rows } } else { Change::Revoke { privileges, on, columns, from: who, database, rows } }]);
    } else if w.is("schema") {
        of_a_schema = grant && privileges == Privilege::TABLE;
        w.names()?.into_iter().map(On::Schema).collect()
    } else if w.is("secret") {
        vec![On::Secret(w.name()?)]
    } else if w.is("database") {
        database = Some(crate::text::database(&w.name()?)); // (checked to be this one where it runs: `apply`)
        vec![On::Lake]
    } else if w.is("all") {
        w.expect("tables")?;
        if w.is("in") {
            w.expect("schema")?;
            w.names()?.into_iter().map(On::Schema).collect()
        } else {
            vec![On::Lake]
        }
    } else {
        w.is("table");
        w.names()?.into_iter().map(On::Table).collect()
    };
    let on = &ons[0]; // (all of one kind)
    ensure!(columns.is_empty() || privileges == [Privilege::Select] && matches!(on, On::Table(_)), "columns are named for SELECT on a table: GRANT SELECT (a, b) ON t TO r");
    let usage = matches!(on, On::Secret(_));
    ensure!(privileges.iter().all(|p| (*p == Privilege::Usage) == usage), "{}", if usage { "a secret's privilege is USAGE" } else { "USAGE is a secret's" });
    ensure!(!privileges.contains(&Privilege::Clone) || database.is_some() || matches!(on, On::Schema(_)), "CLONE is a database's or a schema's: GRANT CLONE ON DATABASE prod | SCHEMA sales TO r");
    ensure!(!privileges.contains(&Privilege::Apply) || database.is_some(), "APPLY is a database's: GRANT APPLY ON DATABASE prod TO ci");
    ensure!(!privileges.contains(&Privilege::Approve) || database.is_some(), "APPROVE is a database's: GRANT APPROVE ON DATABASE prod TO leads");
    ensure!(database.is_none() || privileges.iter().all(|p| matches!(p, Privilege::Clone | Privilege::Apply | Privilege::Approve)), "ON DATABASE is for CLONE, APPLY and APPROVE alone: a database's tables are ON ALL TABLES");
    let who = crate::pg_roles::grantees(w, grant)?;
    if rows.is_some() {
        if ons.len() > 1 {
            return Err(crate::codes::coded("0A000", "a filter on rows is one table's: give each table its own GRANT … WHERE"));
        }
        if database.is_some() || !matches!(on, On::Table(_)) {
            return Err(a_tables());
        }
        // (SELECT's reads, UPDATE's and DELETE's writes read through theirs, and INSERT's rows are checked by it: `change::rows_of`,
        // `write::rows_of`. ALL is the four)
        if privileges.iter().any(|p| !p.of_tables()) {
            return Err(crate::codes::coded("0A000", "a filter on rows is a table's privileges', SELECT, INSERT, UPDATE and DELETE: GRANT INSERT ON t TO r WHERE …"));
        }
    }
    let change = |on: On| {
        let (privileges, columns, who, database, rows) = (privileges.clone(), columns.clone(), who.clone(), database.clone(), rows.clone());
        if grant { Change::Grant { privileges, on, columns, to: who, database, rows } } else { Change::Revoke { privileges, on, columns, from: who, database, rows } }
    };
    let told = of_a_schema.then(|| Change::Stands(crate::pg_roles::all_of_a_schema(&who)));
    Ok(told.into_iter().chain(ons.into_iter().map(change)).collect())
}

/// What a grant's `ON DATABASE d` is on. This database's own (as it always was), or CLONE on a
/// database attached here: a user may branch it through its attachment (ADR-058). Anything else is
/// run on the database it names.
fn on_database(lake: &Lake, on: On, database: Option<&str>, privileges: &[Privilege]) -> Result<On> {
    let here = crate::ddl::lake_name(lake);
    let Some(d) = database else { return Ok(on) };
    if d == here {
        return Ok(On::Lake);
    }
    let attached = lake.attached.read().unwrap().iter().any(|(n, _)| n == d);
    ensure!(attached && privileges.iter().all(|p| *p == Privilege::Clone), crate::codes::coded("0A000", format!("this is the database {here}: GRANT … ON DATABASE {d} is run on {d} (CLONE also on a database attached here)")));
    Ok(On::Database(d.to_string()))
}

/// A user's or role's name: a plain one, or an address quoted (`"ana@acme.com"`, as an identity provider
/// names its users: ADR-074); not the tokens' (`admin`, `writer`, `reader`).
pub(crate) fn plain(name: &str) -> Result<String> {
    let word = name.len() <= 63 && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && !name.starts_with(|c: char| c.is_ascii_digit());
    let address = name.len() <= 128 && name.chars().all(|c| c.is_ascii_alphanumeric() || "_.@+-|".contains(c)) && name.starts_with(|c: char| c.is_ascii_alphanumeric());
    ensure!(!name.is_empty() && (word || address), crate::codes::coded("42602", format!("{name}: a user's or role's name is letters, digits and _ (at most 63), or an address quoted (\"ana@acme.com\", at most 128)")));
    ensure!(word || !name.chars().any(|c| c.is_ascii_uppercase()), crate::codes::coded("42602", format!("\"{name}\": an address is written in lower case (\"{}\"), as an identity provider's names are compared", name.to_lowercase())));
    ensure!(!BUILT_IN.contains(&name), crate::codes::coded("42939", format!("{name} is the {name} token's name (`pondra serve --{}-token`): pick another", if name == "reader" { "read" } else if name == "writer" { "write" } else { "admin" })));
    Ok(name.to_string())
}

// ---------------------------------------------------------------- the leader carries them out

/// Leader: carry out one statement's changes (`ddl::Ddl::UsersEach`), every name in them looked up before the first.
pub async fn apply_each(lake: &Lake, all: Vec<Change>) -> Result<Value> {
    for c in &all {
        named(lake, c).await?;
    }
    let mut out = j!({});
    for c in all {
        if out["unchanged"] == true {
            break; // (CREATE USER IF NOT EXISTS … IN ROLE r, of a user who is there: left as they are)
        }
        let mut next = apply(lake, c).await?;
        match (out["notice"].as_str(), next["notice"].as_str()) {
            (Some(first), None) => next["notice"] = first.into(),
            (Some(first), Some(then)) if first != then => next["notice"] = format!("{first}; {then}").into(),
            _ => {}
        }
        out = next;
    }
    Ok(out)
}

/// Leader: carry out a change (under the lake's lock).
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    // (a password or a token made now opens the lake to whoever can read its keys in the clear)
    let gives_access = match &c {
        Change::Create { login, verifier, .. } => *login && verifier.is_some(),
        Change::Alter { verifier, .. } => verifier.is_some(),
        Change::CreateToken { .. } | Change::CreateProvider { .. } => true,
        _ => false,
    };
    let get = |n: &str| { let k = user_key(n); async move { lake.cat.get::<User>(&k).await } };
    let put = |n: &str, u: &User| (user_key(n), json(u));
    let must = |n: &str, u: Option<User>| u.ok_or_else(|| none(n));
    let mut out = match c {
        Change::Create { name, login, if_not_exists, verifier, superuser, limits } => {
            if get(&name).await?.is_some() {
                ensure!(if_not_exists, "{} {name} already exists", if login { "user" } else { "role" });
                return Ok(j!({"user": name, "unchanged": true}));
            }
            ensure!(name != "public", "public is every user: GRANT … TO public");
            let branch = limits.to_branch.filter(|b| *b);
            let limits = Limits { read_only: limits.read_only.filter(|r| *r), max_rows: limits.max_rows.filter(|n| *n > 0), max_memory: limits.max_memory.filter(|n| *n > 0), to_branch: branch, branch_expiring: limits.branch_expiring.filter(|s| *s > 0 && branch.is_some()), ..limits }; // (READ WRITE, MAX_ROWS 0: as none; an EXPIRING without WRITES TO BRANCH: none)
            let u = User { login, verifier, superuser, created_ms: crate::log::now_ms(), limits, ..Default::default() };
            lake.cat.commit(vec![put(&name, &u)], &[]).await?;
            j!({ if login { "user" } else { "role" }: name })
        }
        Change::Alter { name, verifier, superuser, limits, login } => {
            if login.is_some() || verifier.is_some() || superuser.is_some() {
                refuse_job_role(lake, &name).await?;
            }
            let mut u = must(&name, get(&name).await?)?;
            if let Some(l) = login {
                u.login = l; // (NOLOGIN: it signs in no more, its sessions end at their next statement, as after DROP USER)
            }
            if verifier.is_some() {
                u.verifier = verifier;
            }
            if let Some(n) = limits.max_queries {
                u.limits.max_queries = Some(n).filter(|n| *n > 0);
            }
            if let Some(s) = limits.timeout_secs {
                u.limits.timeout_secs = Some(s).filter(|s| *s > 0);
            }
            if let Some(r) = limits.read_only {
                u.limits.read_only = Some(r).filter(|r| *r); // (READ WRITE: unset, as a user that never had it)
            }
            if let Some(n) = limits.max_rows {
                u.limits.max_rows = Some(n).filter(|n| *n > 0);
            }
            if let Some(n) = limits.max_memory {
                u.limits.max_memory = Some(n).filter(|n| *n > 0);
            }
            if let Some(c) = limits.measure_checks {
                u.limits.measure_checks = Some(c); // (kept as given, Off too: a role can say no to an agent's default)
            }
            if let Some(b) = limits.to_branch {
                u.limits.to_branch = Some(b).filter(|b| *b);
                u.limits.branch_expiring = if b { limits.branch_expiring.filter(|s| *s > 0) } else { None };
            }
            if let Some(s) = superuser {
                u.superuser = s;
            }
            lake.cat.commit(vec![put(&name, &u)], &[]).await?;
            j!({"user": name, "altered": true})
        }
        Change::Drop { name, if_exists } => {
            if get(&name).await?.is_none() {
                if !if_exists {
                    return Err(crate::codes::coded("42704", format!("no user or role {name}")));
                }
                return Ok(j!({"user": name, "dropped": false}));
            }
            refuse_job_role(lake, &name).await?;
            let (puts, removals) = leaving(lake, std::slice::from_ref(&name)).await?;
            lake.cat.commit(puts, &removals).await?;
            j!({"user": name, "dropped": true})
        }
        Change::Grant { privileges, on, columns, to, database, rows } => {
            let on = on_database(lake, on, database.as_deref(), &privileges)?;
            if matches!(on, On::Database(_)) {
                crate::format::require(lake, ACROSS, "a grant on another database").await?;
            }
            if matches!(&on, On::Object { kind, .. } if kind == crate::pg_roles::SEQUENCE) {
                crate::format::require(lake, ON_OBJECTS, "a grant on a sequence").await?;
            }
            let on = resolved(lake, on).await?;
            let rows = match (&on, rows) {
                (On::Table(n), Some(text)) => Some(crate::row_filter::check(&lake.session_with(1), n, &*columns_of(lake, n).await?, &text)?),
                (_, rows) => rows, // (refused where it is parsed: `grant`)
            };
            let mut puts = vec![];
            for n in &to {
                let mut u = grantee(lake, n).await?;
                for p in &privileges {
                    let g = Grant { privilege: p.clone(), on: on.clone(), columns: if *p == Privilege::Select { columns.clone() } else { vec![] }, rows: rows.clone() };
                    // (the newest grant of it with this filter stands, its columns replaced; one with another filter, or
                    // none, is its own grant: the rows of each are read)
                    u.grants.retain(|x| !(x.privilege == g.privilege && x.on == g.on && crate::row_filter::same(x.rows.as_deref(), g.rows.as_deref())));
                    u.grants.push(g);
                }
                puts.push(put(n, &u));
            }
            lake.cat.commit(puts, &[]).await?;
            j!({"granted": privileges, "to": to})
        }
        Change::Revoke { privileges, on, columns, from, database, rows } => {
            let on = on_database(lake, on, database.as_deref(), &privileges)?;
            let on = resolved(lake, on).await?;
            let (mut puts, mut left) = (vec![], vec![]);
            let gives = crate::pg_roles::gives(lake, &on).await?;
            for n in &from {
                let mut u = grantee(lake, n).await?;
                if let Some(rows) = &rows {
                    filter_held(&u, n, &privileges, &on, rows)?;
                }
                for p in &privileges {
                    // (some columns: out of a grant of some columns; none named: the grant goes. `WHERE c`: only the grant
                    // whose filter is `c`, as kept; none: every grant of it, whatever its filter)
                    u.grants.retain_mut(|x| match x.privilege == *p && x.on == on && (rows.is_none() || crate::row_filter::same(x.rows.as_deref(), rows.as_deref())) {
                        false => true,
                        true if columns.is_empty() || x.columns.is_empty() => !columns.is_empty(),
                        true => x.without_columns(&columns),
                    });
                }
                left.extend(crate::pg_roles::left(&u, n, &privileges, &on, &gives));
                puts.push(put(n, &u));
            }
            lake.cat.commit(puts, &[]).await?;
            let mut out = j!({"revoked": privileges, "from": from});
            if !left.is_empty() {
                out["notice"] = left.join("; ").into();
            }
            out
        }
        Change::GrantRole { roles, to } => {
            granted_roles(lake, &roles).await?;
            let mut puts = vec![];
            for n in &to {
                let mut u = grantee(lake, n).await?; // (public: made when first granted to, a role as a privilege)
                for r in &roles {
                    ensure!(r != n && !member(lake, r, n, 0).await?, crate::codes::coded("0LP01", format!("{r} would then be a member of itself")));
                    if !u.roles.contains(r) {
                        u.roles.push(r.clone());
                    }
                }
                puts.push(put(n, &u));
            }
            lake.cat.commit(puts, &[]).await?;
            j!({"granted": roles, "to": to})
        }
        Change::RevokeRole { roles, from } => {
            let mut puts = vec![];
            for n in &from {
                let mut u = must(n, get(n).await?)?;
                u.roles.retain(|r| !roles.contains(r));
                puts.push(put(n, &u));
            }
            lake.cat.commit(puts, &[]).await?;
            j!({"revoked": roles, "from": from})
        }
        Change::CreateToken { name, user, expires_secs, hash } => {
            let mut u = must(&user, get(&user).await?)?;
            ensure!(u.login, crate::codes::coded("42809", format!("{user} is a role: a token is a user's")));
            ensure!(!u.tokens.iter().any(|t| t.name == name), crate::codes::coded("42710", format!("{user} already has a token {name} (DROP TOKEN {name} FOR {user})")));
            let (token, hash) = match hash {
                // (made by whoever asked: its hash is all this keeps, checked to be one)
                Some(h) => {
                    ensure!(h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()), "a token's hash is SHA-256 in hex");
                    (None, h)
                }
                None => {
                    let (token, hash) = new_token(&user);
                    (Some(token), hash)
                }
            };
            let now = crate::log::now_ms();
            u.tokens.push(Token { name: name.clone(), hash, created_ms: now, expires_ms: expires_secs.map(|s| now + s * 1000) });
            lake.cat.commit(vec![put(&user, &u)], &[]).await?;
            // (shown this once: only its hash is kept)
            let expires = expires_secs.map(|s| now + s * 1000);
            match token {
                Some(token) => j!({"token": token, "name": name, "user": user, "expires": expires}),
                None => j!({"name": name, "user": user, "expires": expires}),
            }
        }
        Change::DropToken { name, user } => {
            let mut u = must(&user, get(&user).await?)?;
            let before = u.tokens.len();
            u.tokens.retain(|t| t.name != name);
            ensure!(u.tokens.len() < before, crate::codes::coded("42704", format!("{user} has no token {name}")));
            lake.cat.commit(vec![put(&user, &u)], &[]).await?;
            j!({"token": name, "user": user, "dropped": true})
        }
        Change::CreateProvider { name, provider, replace, if_not_exists } => (Ssos::get().ok_or_else(|| no_sso("CREATE IDENTITY PROVIDER"))?.create)(lake, name, provider, replace, if_not_exists).await?,
        Change::DropProvider { name, if_exists } => drop_provider(lake, &name, if_exists).await?,
        Change::Stands(standing) => return standing.so(lake).await,
    };
    forget(lake);
    if gives_access && exposed(lake).await {
        out["notice"] = EXPOSED.into(); // (told through the door: `write.rs` passes a DDL answer's notice on)
        eprintln!("{EXPOSED}");
    }
    Ok(out)
}

fn none(name: &str) -> anyhow::Error { crate::codes::coded("42704", format!("no user or role {name} (CREATE USER {name}, CREATE ROLE {name})")) }

/// Refused where one of `roles` isn't there, or is a user.
async fn granted_roles(lake: &Lake, roles: &[String]) -> Result<()> {
    for r in roles {
        let role = lake.cat.get::<User>(&user_key(r)).await?.ok_or_else(|| none(r))?;
        ensure!(!role.login, crate::codes::coded("42809", format!("{r} is a user: a user is granted roles, not other users")));
    }
    Ok(())
}

/// Refused where what `c`, one of a statement's several changes, names isn't there: before any of them is made.
async fn named(lake: &Lake, c: &Change) -> Result<()> {
    match c {
        Change::Grant { privileges, on, database, .. } | Change::Revoke { privileges, on, database, .. } => resolved(lake, on_database(lake, on.clone(), database.as_deref(), privileges)?).await.map(drop),
        Change::Drop { name, if_exists: false } if lake.cat.get::<User>(&user_key(name)).await?.is_none() => Err(crate::codes::coded("42704", format!("no user or role {name}"))),
        Change::Drop { name, .. } => refuse_job_role(lake, name).await,
        Change::GrantRole { roles, .. } => granted_roles(lake, roles).await,
        _ => Ok(()),
    }
}

/// Refuses the first user who signs in at an open node, where they are no superuser: from then on the node answers nobody else (`any`), and
/// this one could grant nothing, not even to themself. The node's own work, and the command line on its machine (`pondra token`), may.
pub(crate) async fn may_lock(app: &crate::app::App, ddls: &[crate::ddl::Ddl], by: &crate::auth::Principal) -> Result<()> {
    // (gathered first: a future that holds the closure over its awaits is no `Send` one to the compiler)
    let changes = ddls.iter().flat_map(|d| match d {
        crate::ddl::Ddl::Users(c) => std::slice::from_ref(c),
        crate::ddl::Ddl::UsersEach(all) => all.as_slice(),
        _ => &[],
    });
    for c in changes.collect::<Vec<_>>() {
        let (Change::Create { name, .. } | Change::Alter { name, .. } | Change::CreateToken { user: name, .. }) = c else { continue };
        if by.door == "node" || !app.open().await {
            return Ok(());
        }
        // (whether they can sign in once it is done, and are a superuser then; nobody of the name: its own refusal says so)
        let (signs_in, superuser) = match (c, app.lake.cat.get::<User>(&user_key(name)).await?) {
            (Change::Create { login, verifier, superuser, .. }, None) => (*login && verifier.is_some(), *superuser),
            (Change::Alter { verifier, superuser, login, .. }, Some(u)) => (login.unwrap_or(u.login) && (verifier.is_some() || u.verifier.is_some() || !u.tokens.is_empty()), superuser.unwrap_or(u.superuser)),
            (Change::CreateToken { .. }, Some(u)) => (u.login, u.superuser),
            _ => continue,
        };
        if !signs_in {
            continue;
        }
        ensure!(superuser, crate::codes::coded("55000", format!("{name} would be the first user to sign in here, and from then on every connection must, with no superuser among them to grant anything: run CREATE USER root PASSWORD '…' SUPERUSER first, then this one as root")));
    }
    Ok(())
}

/// The puts and removals that take the roles `names` out of every role they are in (one put for each user changed): what
/// DROP ROLE does, and what UNINSTALL does to an extension's job role (`ext_jobs`), in the same commit as its other records.
pub(crate) async fn leaving(lake: &Lake, names: &[String]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let mut puts = vec![];
    for (who, mut u) in USERS.all(&lake.cat).await?.into_iter().filter(|(who, _)| !names.contains(who)) { // (one that goes itself is only removed)
        let before = u.roles.len();
        u.roles.retain(|r| !names.contains(r));
        if u.roles.len() != before {
            puts.push(USERS.put(&who, &u));
        }
    }
    Ok((puts, names.iter().map(|n| user_key(n)).collect()))
}

/// Is `name` an installed extension's job role (P3): the extension's record lists jobs, and the role is a role (`login` false)?
/// The role is the extension's own, granted what an admin gives it, and no one else drops it or lets it sign in (`refuse_job_role`).
pub(crate) async fn of_extension(lake: &Lake, name: &str) -> Result<bool> {
    let jobs = crate::extension::listed(lake).await?.iter().any(|(n, r)| n == name && !r.jobs.is_empty());
    Ok(jobs && lake.cat.get::<User>(&user_key(name)).await?.is_some_and(|u| !u.login))
}

/// Refuses to alter or drop an extension's job role (2BP01): UNINSTALL removes it, with the extension's record and tasks.
pub(crate) async fn refuse_job_role(lake: &Lake, name: &str) -> Result<()> {
    match of_extension(lake, name).await? {
        true => Err(crate::codes::coded("2BP01", format!("role {} is the extension {}'s job role: UNINSTALL {} removes it", crate::objects::ident(name), crate::objects::ident(name), crate::objects::ident(name)))),
        false => Ok(()),
    }
}

/// Does a user of this name sign in (a `User` with `login`)? A role's name is no sign-in: a job runs as one (`runs::job_who`).
pub(crate) async fn signs_in(lake: &Lake, name: &str) -> Result<bool> { Ok(lake.cat.get::<User>(&user_key(name)).await?.is_some_and(|u| u.login)) }

/// Does the lake have a user or role of its own: one that isn't an installed extension's job role (`of_extension`)? The first
/// user is made when it has none (`first_user`, `cli.rs`'s token), and a job role is no one who could sign in.
pub async fn has_users(lake: &Lake) -> Result<bool> {
    let jobbed: Vec<String> = crate::extension::listed(lake).await?.into_iter().filter(|(_, r)| !r.jobs.is_empty()).map(|(n, _)| n).collect();
    Ok(USERS.all(&lake.cat).await?.iter().any(|(n, _)| !jobbed.contains(n)))
}

/// The lake's first user, when it has no user or role at all: `pondra`, a superuser, and a token for
/// it (`first`), returned to be shown once. A node on the network with no token makes it before it
/// serves anyone (`cli.rs`), since otherwise whoever asks is an admin. None: the lake had users.
pub async fn first_user(lake: &Lake) -> Result<Option<String>> {
    if has_users(lake).await? {
        return Ok(None);
    }
    let user = crate::ddl::Ddl::Users(Change::Create { name: "pondra".into(), login: true, if_not_exists: true, verifier: None, superuser: true, limits: Limits::default() });
    crate::ddl::apply(lake, user, &crate::auth::Principal::node()).await?; // (the node's own, before it serves anyone)
    let token = crate::ddl::Ddl::Users(Change::CreateToken { name: "first".into(), user: "pondra".into(), expires_secs: None, hash: None });
    let out = crate::ddl::apply(lake, token, &crate::auth::Principal::node()).await?;
    Ok(Some(out["token"].as_str().context("the first user's token")?.to_string()))
}

/// The sentence said where the lake's keys are in the clear and users sign in (`exposed`).
const EXPOSED: &str = "the lake's own keys are in the clear in its bucket: whoever can read the bucket can sign in as anyone. Set --admin-token (or PONDRA_SECRET_KEY) on every node to seal them";

/// Are the lake's own keys in the clear where users sign in? Then whoever can read the bucket can
/// sign in as anyone (`EXPOSED`).
async fn exposed(lake: &Lake) -> bool { any(lake).await && kept(lake).await == "clear" && !crate::ext::shared_master() }

/// The grants of every principal that `f` changes: for each grant of each `u/` principal (`who`: its name), `f` gives the grants
/// that replace it (none: it goes), or None to keep it. The puts of the principals whose grants change, by one scan.
pub(crate) async fn regranted(lake: &Lake, f: impl Fn(&str, &Grant) -> Result<Option<Vec<Grant>>>) -> Result<Vec<(String, Vec<u8>)>> {
    let mut puts = vec![];
    for (name, mut u) in USERS.all(&lake.cat).await? {
        let before = u.grants.clone();
        let mut grants = vec![];
        for g in std::mem::take(&mut u.grants) {
            match f(&name, &g)? {
                Some(replaced) => grants.extend(replaced),
                None => grants.push(g),
            }
        }
        u.grants = grants;
        if u.grants != before {
            puts.push(USERS.put(&name, &u));
        }
    }
    Ok(puts)
}

/// The grants on `table` (as the catalog names it) that a RENAME of `column` to `to`, or a DROP of it (`to` None), changes,
/// as the puts of the principals holding them (`u/` records, roles, `public` and SSO principals alike), the labels of the
/// grants that refuse a DROP (a row filter that reads `column`), and whether any grant changes. A RENAME moves `column` in
/// the column lists and in the row filters; a `to` that a list still names leaves it first, so a grantee never inherits
/// the old column under the new name. Nothing refuses a RENAME.
pub(crate) async fn columns_followed(lake: &Lake, table: &str, column: &str, to: Option<&str>) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>, bool)> {
    let on = On::Table(table.to_string());
    let refused = std::sync::Mutex::new(vec![]);
    let puts = regranted(lake, |who, g| {
        if g.on != on {
            return Ok(None);
        }
        let mut g = g.clone();
        match to {
            Some(to) => {
                if !g.columns.is_empty() {
                    if !g.without_columns(&[to.to_string()]) {
                        return Ok(Some(vec![]));
                    }
                    for c in &mut g.columns {
                        if *c == column {
                            *c = to.to_string();
                        }
                    }
                }
                if let Some(rows) = g.rows.as_ref().filter(|r| crate::rules::alter::check_reads(r, column)) {
                    let renamed = crate::rules::alter::check_renamed(rows, column, to);
                    g.rows = Some(crate::row_filter::kept(&renamed)?);
                }
            }
            None => {
                if g.rows.as_deref().is_some_and(|r| crate::rules::alter::check_reads(r, column)) {
                    refused.lock().unwrap_or_else(|e| e.into_inner()).push(format!("the row filter of {} granted to {who}", g.privilege));
                }
                if !g.columns.is_empty() && !g.without_columns(&[column.to_string()]) {
                    return Ok(Some(vec![]));
                }
            }
        }
        Ok(Some(vec![g]))
    })
    .await?;
    let any = !puts.is_empty();
    Ok((puts, refused.into_inner().unwrap_or_else(|e| e.into_inner()), any))
}

/// The grants on the tables that `followed` renames (`from`, `to`, as the catalog names them) move to their new names.
pub(crate) async fn tables_renamed(lake: &Lake, followed: &[(&str, &str)]) -> Result<Vec<(String, Vec<u8>)>> {
    regranted(lake, |_, g| {
        let On::Table(t) = &g.on else { return Ok(None) };
        Ok(followed.iter().find(|(f, _)| *f == t.as_str()).map(|(_, to)| vec![Grant { on: On::Table(to.to_string()), ..g.clone() }]))
    })
    .await
}

/// The grants on the sequence `name` as it is called `to` from here on, or gone (None).
pub(crate) async fn sequence_followed(lake: &Lake, name: &str, to: Option<&str>) -> Result<Vec<(String, Vec<u8>)>> {
    let on = |name: &str| On::Object { kind: crate::pg_roles::SEQUENCE.into(), name: name.into() };
    let was = on(name);
    regranted(lake, |_, g| Ok((g.on == was).then(|| to.map(|to| Grant { on: on(to), ..g.clone() }).into_iter().collect()))).await
}

/// Whom a grant goes to: a user, a role, or `public` (every user: made when first granted to).
pub(crate) async fn grantee(lake: &Lake, name: &str) -> Result<User> {
    match lake.cat.get::<User>(&user_key(name)).await? {
        Some(u) => Ok(u),
        None if name == "public" => Ok(User::default()),
        None => Err(crate::codes::coded("42704", format!("no user or role {name} (CREATE ROLE {name})"))),
    }
}

/// Is `who` a member of `role`, through any of its roles?
async fn member(lake: &Lake, who: &str, role: &str, depth: usize) -> Result<bool> {
    if depth > 16 {
        return Ok(true); // (a cycle: refused)
    }
    let Some(u) = lake.cat.get::<User>(&user_key(who)).await? else { return Ok(false) };
    for r in &u.roles {
        if r == role || Box::pin(member(lake, r, role, depth + 1)).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Is there a table or view `n` in `lake`?
async fn there(lake: &Lake, n: &str) -> Result<bool> {
    Ok(lake.cat.get::<Value>(&crate::store::table_key(n)).await?.is_some() || lake.cat.get::<Value>(&crate::ddl::query_key(n)).await?.is_some())
}

/// The columns of table `n` (as `resolved` names it, here or in a database attached here) a filter on its rows may read:
/// a table's or a materialized view's, as SQL reads them. A plain view's rows are its query's: refused.
async fn columns_of(lake: &Lake, n: &str) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    let (other, local) = crate::ddl::resolve(lake, n).await?;
    let Some(meta) = other.as_deref().unwrap_or(lake).table_meta_if(&local).await? else {
        return Err(crate::codes::coded("0A000", format!("{n} is a view: a filter on rows is a table's (GRANT SELECT ON t TO r WHERE …, t a table the view reads)")));
    };
    crate::answer::schema_of(meta.star_as_read().iter().map(|(c, t)| (c.as_str(), t.as_str())))
}

/// What a grant is on, named as the catalog names it, and there.
async fn resolved(lake: &Lake, on: On) -> Result<On> {
    let here = crate::ddl::lake_name(lake);
    let strip = |n: &str| {
        let parts: Vec<&str> = n.split('.').collect();
        let parts = if parts.len() == 3 && parts[0] == here { &parts[1..] } else { &parts[..] };
        match parts {
            [s, t] if *s == crate::text::PUBLIC => t.to_string(),
            p => p.join("."),
        }
    };
    Ok(match on {
        On::Table(n) => {
            let n = strip(&n);
            if let Ok((Some(other), local)) = crate::ddl::resolve(lake, &n).await {
                // (another database's table, `l.t`: what its own sign-in lets through, this grant narrows: `across`)
                ensure!(there(&other, &local).await?, "no table or view {n}");
                return Ok(On::Table(format!("{}.{local}", n.split('.').next().unwrap_or_default())));
            }
            ensure!(there(lake, &n).await?, "no table or view {n}");
            On::Table(n)
        }
        On::Schema(s) => {
            ensure!(crate::ddl::schemas(lake).await?.contains(&s), "no schema {s}");
            On::Schema(s)
        }
        On::Secret(s) => {
            ensure!(lake.cat.get::<Value>(&format!("e/{s}")).await?.is_some(), crate::codes::coded("42704", format!("no secret {s}"))); // (`ext::secret_key`)
            On::Secret(s)
        }
        On::Lake => On::Lake,
        On::Database(d) => On::Database(d), // (checked by `on_database`, where the grant comes in)
        On::Object { kind, name } if kind == crate::pg_roles::SEQUENCE => {
            let name = match name.strip_suffix(".*") {
                Some(s) => {
                    ensure!(crate::ddl::schemas(lake).await?.iter().any(|x| x == s), crate::codes::coded("3F000", format!("no schema {s}")));
                    name
                }
                None => crate::seq::called(lake, &name).await?,
            };
            On::Object { kind, name }
        }
        On::Object { kind, name } => {
            let k = granted_kind(&kind).ok_or_else(|| crate::codes::coded("42704", format!("{kind}: this node's build has no extension that adds it")))?;
            if lake.cat.get::<Value>(&format!("{}{name}", k.prefix)).await?.is_none() {
                return Err(crate::codes::or("42704", anyhow::anyhow!("no {kind} {name}")));
            }
            On::Object { kind, name }
        }
    })
}

// ---------------------------------------------------------------- passwords, tokens, sessions

pub fn sha256(s: &str) -> String { crate::text::hex(&crate::crypto::sha256(s.as_bytes())) }

/// A new token for `user`, as `CREATE TOKEN` makes it: `pt_<user>_<32 random bytes>` (base64url) and
/// its SHA-256 (hex), the only part kept. The randomness can't fail on a machine that runs this.
pub fn new_token(user: &str) -> (String, String) {
    let mut secret = [0u8; 32];
    crate::crypto::random(&mut secret).expect("randomness");
    let token = format!("pt_{}_{}", B64U.encode(user), B64U.encode(secret));
    let hash = sha256(&token);
    (token, hash)
}

fn hmac256(key: &[u8], data: &[u8]) -> Vec<u8> { crate::crypto::hmac_sha256(key, data).to_vec() }

/// SCRAM's iterations (RFC 7677's 4,096 at least; Postgres's default is 4,096): a login costs this
/// many HMACs, about 10 ms; a password checked is remembered a minute (`VERIFIED`).
const ITERATIONS: u32 = 10_000;

impl Verifier {
    pub fn of(password: &str) -> Verifier {
        let mut salt = [0u8; 16];
        crate::crypto::random(&mut salt).expect("randomness");
        Verifier::with(password, &salt, ITERATIONS)
    }
    pub fn with(password: &str, salt: &[u8], iterations: u32) -> Verifier {
        let salted = salted(password, salt, iterations);
        let client_key = hmac256(&salted, b"Client Key");
        Verifier {
            salt: B64.encode(salt),
            iterations,
            stored_key: B64.encode(crate::crypto::sha256(&client_key)),
            server_key: B64.encode(hmac256(&salted, b"Server Key")),
        }
    }
    /// The verifier `given` is, as Postgres keeps a password and `pg_dumpall` writes one: `SCRAM-SHA-256$4096:salt$stored:server`. So a user
    /// comes with the password it has. None: a password. MD5's has nothing SCRAM could check: refused.
    fn kept(given: &str) -> Result<Option<Verifier>> {
        if given.len() == 35 && given.strip_prefix("md5").is_some_and(|h| h.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(crate::codes::coded("0A000", "an MD5 password's hash checks no sign-in here: give the password itself, or its SCRAM-SHA-256 verifier"));
        }
        let Some(rest) = given.strip_prefix("SCRAM-SHA-256$") else { return Ok(None) };
        let read = || {
            let (salted, keys) = rest.split_once('$')?;
            let ((iterations, salt), (stored, server)) = (salted.split_once(':')?, keys.split_once(':')?);
            let bytes = |b: &str| B64.decode(b).ok().map(|b| b.len());
            let iterations = iterations.parse::<u32>().ok().filter(|n| (1..=10_000_000).contains(n))?;
            (bytes(salt)? > 0 && bytes(stored)? == 32 && bytes(server)? == 32).then(|| Verifier { salt: salt.into(), iterations, stored_key: stored.into(), server_key: server.into() })
        };
        read().map(Some).ok_or_else(|| crate::codes::coded("22023", "a SCRAM-SHA-256 verifier is SCRAM-SHA-256$iterations:salt$stored key:server key, as Postgres keeps it"))
    }
    /// Is this the password? (Computed as a client would, compared in constant time.)
    pub fn matches(&self, password: &str) -> bool {
        let Ok(salt) = B64.decode(&self.salt) else { return false };
        let other = Verifier::with(password, &salt, self.iterations);
        crate::crypto::same(other.stored_key.as_bytes(), self.stored_key.as_bytes())
    }
}

/// SCRAM's Hi(): PBKDF2-HMAC-SHA-256 of the password (SASLprep'd as ASCII-printable is: as given).
fn salted(password: &str, salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut out = vec![0u8; 32];
    crate::crypto::pbkdf2_sha256(std::num::NonZeroU32::new(iterations.max(1)).expect("non-zero"), salt, password.as_bytes(), &mut out);
    out
}

/// A Postgres client's SCRAM-SHA-256 exchange, on the server's side: the server's first message
/// for the client's, then the client's proof checked and the server's signature for it.
pub struct Scram {
    pub verifier: Verifier,
    nonce: String,
    first_bare: String,
    server_first: String,
}

impl Scram {
    /// The client's first message (`n,,n=user,r=nonce`): the server's (`r=…,s=salt,i=n`).
    pub fn first(verifier: Verifier, client_first: &str) -> Result<(Scram, String)> {
        let bare = client_first.strip_prefix("n,,").or_else(|| client_first.strip_prefix("y,,")).context("SCRAM without channel binding (n,,)")?;
        let cnonce = bare.split(',').find_map(|p| p.strip_prefix("r=")).context("the client's nonce")?;
        let mut more = [0u8; 18];
        crate::crypto::random(&mut more)?;
        let nonce = format!("{cnonce}{}", B64.encode(more));
        let server_first = format!("r={nonce},s={},i={}", verifier.salt, verifier.iterations);
        Ok((Scram { verifier, nonce, first_bare: bare.to_string(), server_first: server_first.clone() }, server_first))
    }
    /// The client's final message (`c=…,r=…,p=proof`): the server's (`v=signature`), if the proof
    /// shows the client knows the password.
    pub fn last(&self, client_final: &str) -> Result<String> {
        let (without, proof) = client_final.rsplit_once(",p=").context("the client's proof")?;
        ensure!(without.split(',').any(|p| p.strip_prefix("r=") == Some(&self.nonce)), "the nonce changed");
        let auth = format!("{},{},{}", self.first_bare, self.server_first, without);
        let stored = B64.decode(&self.verifier.stored_key)?;
        let signature = hmac256(&stored, auth.as_bytes());
        let proof = B64.decode(proof)?;
        ensure!(proof.len() == signature.len(), "a proof of the wrong length");
        let client_key: Vec<u8> = proof.iter().zip(&signature).map(|(a, b)| a ^ b).collect();
        let check = crate::crypto::sha256(&client_key);
        ensure!(crate::crypto::same(&check, &stored), "password authentication failed");
        Ok(format!("v={}", B64.encode(hmac256(&B64.decode(&self.verifier.server_key)?, auth.as_bytes()))))
    }
}

/// The lake's own keys, made the first time they're wanted: the one sessions are signed with, and
/// the one nodes call each other with when no admin token is set. Kept in the catalog, sealed by the
/// master key when every node shares one (`Kept`): a key that only reads the bucket, as a branch on
/// another server holds (ADR-058), must not sign anyone in.
#[derive(Serialize, Deserialize, Clone)]
struct Keys {
    session: String,
    node: String,
    /// The sessions' key from before `seal_keys` made a new one: a branch's key given then still renews its pin with
    /// it, and does nothing else (`signed_before_sealing`, `branch::keyed`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    branches: Option<String>,
}

/// `z/auth` as kept: sealed (`ext::seal`, at format 3), or in the clear (a lake whose nodes share no
/// master key, or one made before; its leader seals it once every node can read it sealed: `seal_keys`).
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Kept {
    Sealed { sealed: String, key: String },
    Clear(Keys),
}

/// The format the lake's keys are sealed at, and a branch's keys in its bases (`branch::Base`): a
/// release before it would find none.
pub const SEALED: u32 = 3;

/// The format a grant on another database needs (`On::Database`): a node from before reads none of
/// the users once one is there (`any`).
pub const ACROSS: u32 = 4;

/// The lake format whose nodes all read a grant on an object by its kind (`On::Object`): one from before can't read a user that holds it.
pub const ON_OBJECTS: u32 = 11;

fn sealed(k: &Keys) -> Result<Kept> {
    let (sealed, key) = crate::ext::seal(&serde_json::to_vec(k)?)?;
    Ok(Kept::Sealed { sealed, key })
}

/// Each user's turns among the statements it runs at once on this node (its `Limits`), as the lake's state.
#[derive(Default)]
pub struct Turns(Mutex<HashMap<String, (u32, Arc<tokio::sync::Semaphore>)>>);

impl crate::lake_state::LakeState for Turns {
    const NAME: &'static str = "turns";
    const ABOUT: &'static str = "each user's turns among the statements it runs at once on this node (its `Limits`)";
    fn make() -> Self { Turns::default() }
}

/// What this node worked out about its lake's sign-in, kept as the lake's (it was the process's, keyed by the lake's url or
/// not by lake at all): its keys, whether it is signed, the passwords checked lately, its users' access, and whether anyone
/// signs in.
#[derive(Default)]
pub struct SignIns {
    /// The lake's own keys, once made or read here (`keys`), before the catalog is asked again.
    keys: Mutex<Option<Keys>>,
    /// Made once: a request may ask while the leader makes them.
    making: tokio::sync::Mutex<()>,
    /// Read as signed (`signed`): kept for good, since a lake that was served with tokens stays so.
    signed: std::sync::atomic::AtomicBool,
    /// Read as unsigned, and when (as `any` remembers its answers).
    unsigned: Mutex<Option<(Stamp, crate::clock::Instant)>>,
    /// Passwords checked lately (by their hash with the user's name): a minute, so a client that sends
    /// its password with every request (HTTP Basic) pays for SCRAM's hashing once.
    verified: Mutex<HashMap<String, crate::clock::Instant>>,
    /// Users' access, by name, as of a catalog version (grants change seldom: a check is a lookup).
    access: Mutex<HashMap<String, (Stamp, crate::clock::Instant, Arc<Access>, bool)>>,
    /// Whether the lake has a user who signs in, or an identity provider, as of a catalog version (`any`).
    any: Mutex<Option<(Stamp, crate::clock::Instant, bool)>>,
}

impl crate::lake_state::LakeState for SignIns {
    const NAME: &'static str = "users";
    const ABOUT: &'static str = "what its sign-ins worked out: its keys, whether it is signed, its users' access, the passwords checked lately";
    fn make() -> Self { SignIns::default() }
}

/// The lake's sign-in state, when this build keeps it (`None`: nothing is cached, and each answer is worked out again).
fn sign_ins(lake: &Lake) -> Option<Arc<SignIns>> { lake.state::<SignIns>().ok() }

/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn keys<'a>(lake: &'a Lake) -> futures::future::BoxFuture<'a, Result<Keys>> {
    Box::pin(keys_body(lake))
}

/// `keys`'s body, as its box polls it.
async fn keys_body(lake: &Lake) -> Result<Keys> {
    let signs = sign_ins(lake);
    if let Some(k) = signs.as_ref().and_then(|s| s.keys.lock().unwrap().clone()) {
        return Ok(k);
    }
    let _one = match &signs {
        Some(s) => Some(s.making.lock().await), // (made once: a request may ask while the leader makes them)
        None => None,
    };
    if let Some(k) = signs.as_ref().and_then(|s| s.keys.lock().unwrap().clone()) {
        return Ok(k);
    }
    let found = match lake.cat.get::<Kept>(KEYS).await? {
        // (a follower whose mirror was seeded before the leader's keys were flushed: its commit
        // stream won't open without them where users sign in, so they come from its own view)
        None if !lake.cat.is_writer() => lake.cat.from_view(KEYS).await?.map(|v| serde_json::from_slice(&v)).transpose()?,
        found => found,
    };
    let k = match found {
        Some(Kept::Clear(k)) => k,
        Some(Kept::Sealed { sealed, key }) => opened(&sealed, &key)?,
        None => {
            let k = Keys { session: new_session_key()?, node: new_node_key()?, branches: None };
            ensure!(lake.cat.is_writer(), "the lake's keys aren't made yet: its leader makes them when it starts");
            // (sealed from the first write when no release older than format 3 can read the lake; otherwise
            // in the clear, and `seal_keys` seals them once every node can read them sealed)
            let fresh = crate::format::made(lake) || crate::format::of(&lake.cat).await?.format >= SEALED;
            let kept = match crate::ext::shared_master() && fresh {
                true => {
                    crate::format::require(lake, SEALED, "the lake's own keys, sealed").await?;
                    sealed(&k)?
                }
                false => Kept::Clear(k.clone()),
            };
            lake.cat.commit(vec![(KEYS.to_string(), json(&kept))], &[]).await?;
            k
        }
    };
    if let Some(s) = &signs {
        *s.keys.lock().unwrap() = Some(k.clone());
    }
    Ok(k)
}

fn opened(sealed: &str, key: &str) -> Result<Keys> {
    let plain = crate::ext::unseal(sealed, key).map_err(|e| anyhow!("the lake's own keys are sealed by a master key this node doesn't have ({e:#}): every node needs the same PONDRA_SECRET_KEY, PONDRA_ADMIN_TOKEN or PONDRA_SHARED_KEY_FILE (or PONDRA_KMS_COMMAND; the one before a change as PONDRA_SECRET_KEY_PREVIOUS or PONDRA_ADMIN_TOKEN_PREVIOUS)"))?;
    Ok(serde_json::from_slice(&plain)?)
}

fn new_session_key() -> Result<String> {
    let mut a = [0u8; 32];
    crate::crypto::random(&mut a)?;
    Ok(B64.encode(a))
}

fn new_node_key() -> Result<String> {
    let mut b = [0u8; 32];
    crate::crypto::random(&mut b)?;
    Ok(format!("pn_{}", B64U.encode(b)))
}

/// The nodes' key as sealed in this node's own view of the bucket, kept here with the sessions' key when it is new: a
/// leader that seals keys that were in the clear seals new ones (`seal_keys`), and a follower that knew the old ones
/// takes the new ones from the bucket, since its commit stream, which the old nodes' key signed it in to, is refused
/// now. Only sealed keys are taken: a view from before the seal still shows the old ones in the clear.
pub async fn sealed_node_key(lake: &Lake) -> Option<String> {
    let Ok(Some(Kept::Sealed { sealed, key })) = lake.cat.from_view(KEYS).await.ok()?.map(|v| serde_json::from_slice::<Kept>(&v)).transpose() else { return None };
    let k = opened(&sealed, &key).ok()?;
    if let Some(s) = sign_ins(lake) {
        let mut here = s.keys.lock().unwrap();
        if here.as_ref().is_none_or(|h| h.node != k.node) {
            *here = Some(k.clone());
        }
    }
    Some(k.node)
}

/// Leader: make the lake's keys if there are none yet (when it starts).
pub async fn make_keys(lake: &Lake) -> Result<()> { keys(lake).await.map(|_| ()) }

/// How often a node looks for a new nodes' key in the bucket (`sealed_node_key`).
pub const NODE_KEY_LOOK: std::time::Duration = std::time::Duration::from_secs(10);

/// Leader: the lake's own keys sealed by the master key once every node can read them sealed
/// (format 3), when every node shares one (`ext::shared_master`); and wrapped again after the
/// master key changed (`PONDRA_SECRET_KEY_PREVIOUS`), as `ext::rewrap` does secrets'.
pub async fn seal_keys(lake: &Lake) -> Result<()> {
    keys(lake).await?; // (made, if they aren't yet)
    match lake.cat.get::<Kept>(KEYS).await? {
        Some(Kept::Clear(k)) if crate::ext::shared_master() => {
            crate::format::require(lake, SEALED, "the lake's own keys, sealed").await?;
            // (keys in the clear could be read from the bucket, and copied: sealed, they'd go on signing in whoever
            // copied them, the nodes' key now from anywhere (`nodes_key`), so new ones are sealed (audit 10-31 M7).
            // Everyone signs in again; a share's links and a sign-in's flow last minutes. Branches' keys given before,
            // which last, still renew their pins with the old sessions' key, and let none go: `branch::keyed`)
            let k = Keys { session: new_session_key()?, node: new_node_key()?, branches: k.branches.or(Some(k.session)) };
            lake.cat.commit(vec![(KEYS.to_string(), json(&sealed(&k)?))], &[]).await?;
            lake.cat.followed(); // (its other nodes find the new keys in their own view, `sealed_node_key`: a leader on the log opens its store for it)
            if let Some(s) = sign_ins(lake) {
                *s.keys.lock().unwrap() = Some(k.clone());
            }
            crate::calls::set_node_key(&lake.node, k.node);
            eprintln!("the lake's own keys are sealed by its master key now, made new (the ones in the clear could be read from the bucket): everyone signs in again, and its other nodes take them from the bucket within {} s", NODE_KEY_LOOK.as_secs());
        }
        Some(Kept::Sealed { sealed, key }) => {
            if let Some(key) = crate::ext::rewrapped(&key)? {
                lake.cat.commit(vec![(KEYS.to_string(), json(&Kept::Sealed { sealed, key }))], &[]).await?;
                lake.cat.followed(); // (as above)
                eprintln!("the lake's own keys rewrapped with the master key in use now");
            }
        }
        _ => {
            if exposed(lake).await {
                eprintln!("{EXPOSED}"); // (once, as a leader starts: a user made later is said by its CREATE)
            }
        }
    }
    Ok(())
}

/// Leader, with a token set: the lake remembers it (once; nothing clears it, `pondra token` is the way back
/// in). A node started without tokens on such a lake is never open, and makes no user (`signed`).
pub async fn mark_signed(lake: &Lake) -> Result<()> {
    if let Some(mark) = signed_mark(lake).await? {
        lake.cat.commit(vec![mark], &[]).await?;
    }
    Ok(())
}

/// The mark `mark_signed` writes, when the lake has none yet: to go in another commit (an identity provider's).
pub async fn signed_mark(lake: &Lake) -> Result<Option<(String, Vec<u8>)>> {
    Ok(lake.cat.get::<Value>(SIGNED).await?.is_none().then(|| (SIGNED.into(), json(&j!({"at_ms": crate::log::now_ms()})))))
}

/// Has the lake been served with tokens (`mark_signed`)? Then a request with nothing signed is refused, saying
/// so, by a node with no tokens of its own (`server.rs`). A key that can't be read counts as signed, and is
/// read again next time (as `any` takes users that can't be read).
pub async fn signed(lake: &Lake) -> bool {
    let signs = sign_ins(lake);
    if signs.as_ref().is_some_and(|s| s.signed.load(std::sync::atomic::Ordering::Relaxed)) {
        return true;
    }
    let version = stamp(lake);
    if signs.as_ref().is_some_and(|s| s.unsigned.lock().unwrap().as_ref().is_some_and(|c| fresh(lake, version, c.0, c.1))) {
        return false;
    }
    match lake.cat.get::<Value>(SIGNED).await {
        Ok(Some(_)) => {
            if let Some(s) = &signs {
                s.signed.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            true
        }
        Ok(None) => {
            if let Some(s) = &signs {
                *s.unsigned.lock().unwrap() = Some((version, crate::clock::Instant::now()));
            }
            false
        }
        Err(_) => true,
    }
}

/// How the lake's own keys are kept: "sealed", "clear", or "none" yet (`/stats`).
pub async fn kept(lake: &Lake) -> &'static str {
    match lake.cat.get::<Kept>(KEYS).await {
        Ok(Some(Kept::Sealed { .. })) => "sealed",
        Ok(Some(Kept::Clear(_))) => "clear",
        _ => "none",
    }
}

/// The key nodes call each other with when no admin token is set (`dial::http`).
pub async fn node_key(lake: &Lake) -> Result<String> { Ok(keys(lake).await?.node) }

/// The nodes' key in hand before this node calls its leader for a caller (`write::on_node_as`): a
/// follower that just started may sign a user in, its catalog holding the users, a moment before the
/// loop that reads the key (`cli.rs`) has it, and a call sent without it is refused as unsigned (CI's
/// `harness.py guarded`, "a change a follower forwards…"). It waits 10 s at most, and not at all for a
/// key sealed by a master key this node doesn't have: waiting won't help that one.
pub async fn node_key_in_hand(lake: &Lake) {
    if crate::env::is_set("PONDRA_TOKEN") || crate::env::is_set("PONDRA_ADMIN_TOKEN") || crate::calls::node_key(&lake.node).is_some() {
        return;
    }
    for _ in 0..40 {
        match node_key(lake).await {
            Ok(k) => return crate::calls::set_node_key(&lake.node, k),
            Err(e) if format!("{e:#}").contains("master key") => return,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(250)).await,
        }
    }
}

/// The nodes' key if the lake's keys are made, never making them: a new leader asks its members
/// what they hold before it writes anything (`replica::recover`).
pub async fn node_key_made(lake: &Lake) -> Option<String> {
    match kept(lake).await {
        "none" => None,
        _ => node_key(lake).await.ok(),
    }
}

/// How long a signed-in session lasts: `PONDRA_SESSION_HOURS` (12).
fn session_ms() -> u64 { (crate::env::value::<f64>("PONDRA_SESSION_HOURS").max(0.0) * 3_600_000.0) as u64 }

/// `data` signed with the lake's key (base64url).
async fn sign(lake: &Lake, data: &[u8]) -> Result<String> { Ok(B64U.encode(hmac256(&B64.decode(keys(lake).await?.session)?, data))) }

/// `data` signed with the lake's key for one purpose: a sign-in's flow or code (`sso_flow.rs`), a share's link
/// (`vend.rs`), a branch's key (`branch.rs`). The purpose is signed with it, so a value made for one is never
/// taken for another, nor for a session, which alone is signed bare (`ps_`). Signed alike, a flow's cookie, a
/// command line's code and a session each passed for the others (H1 of the 10-17 audit).
pub async fn sign_for(lake: &Lake, purpose: &str, data: &[u8]) -> Result<String> { Ok(B64U.encode(hmac256(&B64.decode(keys(lake).await?.session)?, &labelled(purpose, data)))) }

/// `data` signed for `purpose` as `sign_for` signed it before `seal_keys` made the lake's keys new, if it did: with
/// the sessions' key that was kept in the clear, which whoever copied it from the bucket can sign with too.
pub async fn signed_before_sealing(lake: &Lake, purpose: &str, data: &[u8]) -> Result<Option<String>> {
    let Some(old) = keys(lake).await?.branches else { return Ok(None) };
    Ok(Some(B64U.encode(hmac256(&B64.decode(old)?, &labelled(purpose, data)))))
}

/// `payload` (base64url JSON) if `sig` is the lake's key's signature of it for `purpose` (`sign_for`).
pub async fn signed_for(lake: &Lake, purpose: &str, payload: &str, sig: &str) -> Option<Value> { verified(lake, &labelled(purpose, payload.as_bytes()), payload, sig).await }

/// A purpose and the data signed for it. A session's payload is base64url, which holds no newline, so none is ever one.
fn labelled(purpose: &str, data: &[u8]) -> Vec<u8> { [purpose.as_bytes(), b"\n", data].concat() }

/// A session for `user`: `ps_<payload>.<signature>`, checked by any node with the lake's key.
pub async fn session(lake: &Lake, user: &str) -> Result<(String, u64)> {
    let me = lake.cat.get::<User>(&user_key(user)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no user {user}")))?;
    signed_session(lake, j!({"u": user, "k": password_mark(lake, user, &me).await?})).await
}

/// What a user's session holds of the user it was made for: their password's verifier and when they were made, signed
/// with the lake's key for this purpose alone (so it tells its holder nothing of the password). A new password, or the
/// user dropped and made again, changes it, and every session made before ends at once, as a Postgres connection does
/// (`pg::signed_again`): a session taken from a user outlived their changing the password by up to its 12 hours.
async fn password_mark(lake: &Lake, user: &str, me: &User) -> Result<String> {
    let stored = me.verifier.as_ref().map_or("", |v| v.stored_key.as_str());
    sign_for(lake, "session-password", format!("{user}\0{}\0{stored}", me.created_ms).as_bytes()).await
}

/// A session an identity provider's sign-in made (ADR-074 §5): it names the provider and the roles its token
/// claimed, so it signs no one in once the provider is dropped, and a user it vouches for with no user here
/// (`USERS 'any'`) keeps those roles. It lasts its hours, as `/login`'s does, not the token's.
pub async fn session_of(lake: &Lake, c: &Claimed) -> Result<(String, u64)> { signed_session(lake, j!({"u": c.user, "p": c.provider, "r": c.roles})).await }

/// The session a door hands back to whom its sign-in signed in, to sign in with from then on (Flight's handshake): for one
/// an identity provider's token signed in, `session_of`'s, from what the sign-in kept (`Principal::provider`: the token
/// isn't checked again); else its user's (`session`).
#[cfg(feature = "doors")]
pub async fn session_for(lake: &Lake, p: &Principal) -> Result<(String, u64)> {
    match &p.provider {
        Some((provider, roles)) => signed_session(lake, j!({"u": p.name, "p": provider, "r": roles})).await, // (as `session_of` signs it)
        None => session(lake, &p.name).await,
    }
}

async fn signed_session(lake: &Lake, mut payload: Value) -> Result<(String, u64)> {
    let until = crate::log::now_ms() + session_ms();
    payload["x"] = j!(until);
    let payload = B64U.encode(serde_json::to_vec(&payload)?);
    let sig = sign(lake, payload.as_bytes()).await?; // (a session alone is signed bare: `sign_for`)
    Ok((format!("ps_{payload}.{sig}"), until))
}

/// `payload` (base64url JSON) if `sig` is the lake's key's signature of `data`: `payload` itself for a session,
/// `labelled` for anything else.
async fn verified(lake: &Lake, data: &[u8], payload: &str, sig: &str) -> Option<Value> {
    let key = B64.decode(keys(lake).await.ok()?.session).ok()?;
    crate::crypto::verify_hmac_sha256(&key, data, &B64U.decode(sig).ok()?).then_some(())?;
    serde_json::from_slice(&B64U.decode(payload).ok()?).ok()
}

/// Whom a session signs in: its user, or what its provider's sign-in claimed while that provider is there.
async fn session_principal(lake: &Lake, token: &str) -> Option<Principal> {
    let (payload, sig) = token.strip_prefix("ps_")?.split_once('.')?;
    let v = verified(lake, payload.as_bytes(), payload, sig).await?;
    let (until, user) = (v["x"].as_u64()?, v["u"].as_str()?);
    if until <= crate::log::now_ms() {
        return None;
    }
    let Some(name) = v["p"].as_str() else {
        // (a session from before marks were kept has none, and signs no one in: its user signs in again, once)
        let me = lake.cat.get::<User>(&user_key(user)).await.ok()??;
        if !me.login || v["k"].as_str()? != password_mark(lake, user, &me).await.ok()? {
            return None;
        }
        return principal(lake, user).await.ok().map(|p| Principal { until: Some(until), ..p });
    };
    let all = providers(lake).await.ok()?;
    let (_, p) = all.iter().find(|(n, _)| n == name)?;
    let roles = v["r"].as_array().map(|r| r.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    claimed(lake, &Claimed { user: user.into(), roles, provider: name.into(), any: p.any, expires_ms: until }).await.ok()
}

/// Is this `user`'s password? (Its verifier checked, or remembered as checked.)
pub async fn password_ok(lake: &Lake, user: &str, password: &str) -> bool {
    let key = sha256(&format!("{user}\0{password}"));
    let Ok(Some(u)) = lake.cat.get::<User>(&user_key(user)).await else { return false };
    // (remembered for a minute only as the verifier it was checked against: a user who may no longer
    // sign in, or whose password changed, is refused at once)
    let key = sha256(&format!("{key}\0{}", u.verifier.as_ref().map(|v| v.stored_key.as_str()).unwrap_or_default()));
    let signs = sign_ins(lake);
    if u.login && signs.as_ref().is_some_and(|s| s.verified.lock().unwrap().get(&key).is_some_and(|t| t.elapsed().as_secs() < 60)) {
        return true;
    }
    let ok = u.login && u.verifier.as_ref().is_some_and(|v| v.matches(password));
    if ok {
        if let Some(s) = &signs {
            let mut all = s.verified.lock().unwrap();
            if all.len() > 10_000 {
                all.clear();
            }
            all.insert(key, crate::clock::Instant::now());
        }
    }
    ok
}

/// A user's verifier, for a Postgres client's SCRAM exchange.
pub async fn verifier(lake: &Lake, user: &str) -> Option<Verifier> { lake.cat.get::<User>(&user_key(user)).await.ok()?.filter(|u| u.login)?.verifier }

/// Does `user` sign in with tokens of its own (`CREATE TOKEN … FOR USER`)? The Postgres port asks such a user for
/// one as a password, even where a provider takes OAUTHBEARER (`pg.rs`).
pub async fn has_tokens(lake: &Lake, user: &str) -> bool {
    lake.cat.get::<User>(&user_key(user)).await.ok().flatten().is_some_and(|u| u.login && !u.tokens.is_empty())
}

/// A user's token (`pt_…`): whose, if it is theirs and hasn't expired.
async fn token_user(lake: &Lake, token: &str) -> Option<(String, Option<u64>)> {
    let user = String::from_utf8(B64U.decode(token.strip_prefix("pt_")?.split_once('_')?.0).ok()?).ok()?;
    let u = lake.cat.get::<User>(&user_key(&user)).await.ok()??;
    let hash = sha256(token);
    let now = crate::log::now_ms();
    let t = u.tokens.iter().find(|t| crate::crypto::same(t.hash.as_bytes(), hash.as_bytes()) && t.expires_ms.is_none_or(|x| x > now))?;
    u.login.then_some((user, t.expires_ms))
}

/// `user`'s principal, signed in by its token `pt_…` (`token_user`): until the token expires.
async fn token_principal(lake: &Lake, user: &str, until: Option<u64>) -> Option<Principal> { principal(lake, user).await.ok().map(|p| Principal { until, ..p }) }

// ---------------------------------------------------------------- who is asking, and what they may do

/// What a user may do: every grant of its own, its roles' (and theirs') and public's.
#[derive(Default, Debug)]
pub struct Access {
    grants: Vec<Grant>,
    pub(crate) names: HashSet<String>, // (itself, its roles, public: whose grants they are; `rights::Scope::names`)
    pub limits: Limits,     // (the tightest of its own, its roles' and public's: `Limits::tightest`)
    pub(crate) branch: Option<Home>, // (WRITES TO BRANCH: where its writes land, `rights::Scope::branch`)
    key: std::sync::OnceLock<String>, // (`key`: worked out once, at the first remembered answer)
}

/// Where a principal under WRITES TO BRANCH writes (step 6 piece 6d): its branch's name here (`agent::branch_name`) and
/// the URL of the lake it is a branch of, which its mark must name (`agent::mine`).
#[derive(Debug, Clone, PartialEq)]
pub struct Home {
    pub name: String,
    pub base: String,
}

impl Access {
    /// One with these grants and no roles (the rights tests').
    #[cfg(test)]
    pub fn granted(grants: Vec<Grant>) -> Access { Access { grants, ..Default::default() } }
    /// The columns of `table` (as the catalog names it) it may use for `privilege`: None, none;
    /// Some(None), every column; Some(Some(these)).
    pub fn columns(&self, privilege: &Privilege, table: &str) -> Option<Option<HashSet<String>>> {
        let schema = crate::text::split(table).0;
        let mut some: Option<HashSet<String>> = None;
        for g in self.grants.iter().filter(|g| g.privilege == *privilege) {
            match &g.on {
                On::Lake => return Some(None),
                On::Schema(s) if s == schema => return Some(None),
                On::Table(t) if t == table && g.columns.is_empty() => return Some(None),
                On::Table(t) if t == table => some.get_or_insert_with(HashSet::new).extend(g.columns.iter().cloned()),
                _ => {}
            }
        }
        some.map(Some)
    }
    pub fn may(&self, privilege: &Privilege, table: &str) -> bool { self.columns(privilege, table).is_some() }
    /// The filters on the rows of `table` it may use for `privilege` (`Grant.rows`), its grants' that give it: None, every
    /// row (one of them has none, or no grant gives it, which `columns` refuses); Some(these), the rows where any holds, as
    /// Postgres's permissive policies join. `named`: a table of another lake attached here, which only grants naming it
    /// give (`named`). Rows and columns join apart, as Postgres's column grants and policies do: the columns one grant
    /// gives are read in the rows any gives.
    pub fn rows(&self, privilege: &Privilege, table: &str, named: bool) -> Option<Vec<&str>> {
        let schema = crate::text::split(table).0;
        let gives = |g: &Grant| match &g.on {
            On::Table(t) => t == table,
            On::Schema(s) => !named && s == schema,
            On::Lake => !named,
            _ => false,
        };
        let mut some: Option<Vec<&str>> = None;
        for g in self.grants.iter().filter(|g| g.privilege == *privilege && gives(g)) {
            match &g.rows {
                None => return None,
                Some(r) => some.get_or_insert_with(Vec::new).push(r.as_str()),
            }
        }
        some.map(|mut these| {
            these.sort_unstable();
            these.dedup();
            these
        })
    }
    /// Every filter on rows its grants hold, any privilege's, any table's (`rights::Scope::key`: what is filled in for its
    /// reader is in the key).
    pub(crate) fn filters(&self) -> impl Iterator<Item = &str> { self.grants.iter().filter_map(|g| g.rows.as_deref()) }
    /// Whether it holds any privilege on `table` (or view), SELECT, INSERT, UPDATE or DELETE, on it, its schema or the
    /// lake: then it knows the table is there.
    pub fn knows(&self, table: &str) -> bool { Privilege::TABLE.iter().any(|p| self.columns(p, table).is_some()) }
    /// The same, for a table of another lake attached here (`named`).
    pub fn knows_named(&self, table: &str) -> bool { Privilege::TABLE.iter().any(|p| self.named(p, table).is_some()) }
    /// What it holds, as one name (`rights::Scope::key`): its grants and its names, each in any order, hashed. Not its
    /// limits, which change no answer.
    pub fn key(&self) -> &str {
        self.key.get_or_init(|| {
            let mut grants: Vec<String> = self.grants.iter().map(|g| serde_json::to_string(g).unwrap_or_default()).collect();
            grants.sort();
            grants.dedup();
            let mut names: Vec<&str> = self.names.iter().map(String::as_str).collect();
            names.sort();
            sha256(&serde_json::to_string(&(grants, names)).unwrap_or_default())[..32].to_string() // (JSON: no two contents spell alike)
        })
    }
    /// The same, for a table of another lake attached here (`l.t`, `l.s.t`): only grants naming
    /// it count; ON ALL TABLES and ON SCHEMA are this lake's.
    pub fn named(&self, privilege: &Privilege, table: &str) -> Option<Option<HashSet<String>>> {
        let mut some: Option<HashSet<String>> = None;
        for g in self.grants.iter().filter(|g| g.privilege == *privilege && g.on == On::Table(table.to_string())) {
            if g.columns.is_empty() {
                return Some(None);
            }
            some.get_or_insert_with(HashSet::new).extend(g.columns.iter().cloned());
        }
        some.map(Some)
    }
    pub fn secret(&self, name: &str) -> bool { self.grants.iter().any(|g| g.privilege == Privilege::Usage && g.on == On::Secret(name.to_string())) }
    /// Whether it may use the object `name` of an extension's `kind` for `privilege` (`READ` on a connection), granted to it,
    /// a role of its or public.
    pub fn may_use(&self, kind: &str, name: &str, privilege: &Privilege) -> bool {
        self.grants.iter().any(|g| g.privilege == *privilege && matches!(&g.on, On::Object { kind: k, name: n } if k == kind && n == name))
    }
    /// The schemas this user may clone a branch of, or pin one for (ADR-058): None, no CLONE grant;
    /// Some(none), every schema (CLONE ON DATABASE); Some(these), CLONE ON SCHEMA.
    pub fn clones(&self) -> Option<Vec<String>> {
        let mut some: Option<Vec<String>> = None;
        for g in self.grants.iter().filter(|g| g.privilege == Privilege::Clone) {
            match &g.on {
                On::Lake => return Some(vec![]),
                On::Schema(s) => some.get_or_insert_with(Vec::new).push(s.clone()),
                _ => {}
            }
        }
        some
    }
    /// Whether this user may clone `db`, a database attached here, through its attachment (GRANT CLONE
    /// ON DATABASE db, ADR-058): `branch::door`.
    pub fn clones_of(&self, db: &str) -> bool { self.grants.iter().any(|g| g.privilege == Privilege::Clone && g.on == On::Database(db.to_string())) }
    /// Whether this user may apply to this database (GRANT APPLY ON DATABASE, ADR-058): `apply::ask`.
    pub fn applies(&self) -> bool { self.grants.iter().any(|g| g.privilege == Privilege::Apply && g.on == On::Lake) }
    /// Whether this user may approve a plan of this database (GRANT APPROVE ON DATABASE, E3): `apply::approve`.
    pub fn approves(&self) -> bool { self.grants.iter().any(|g| g.privilege == Privilege::Approve && g.on == On::Lake) }
    /// Whether this user was granted what `action` asks of the sequence `name`, by its name or with every one of its schema (`pg_roles::SEQUENCE`).
    pub fn sequence(&self, name: &str, action: crate::rights::Action) -> bool {
        let privilege = match action {
            crate::rights::Action::Insert => Privilege::Usage, // (its next number)
            crate::rights::Action::Update => Privilege::Update,
            _ => Privilege::Select,
        };
        [name, &crate::pg_roles::sequences_of(crate::pg_roles::schema_of(name))].iter().any(|on| self.may_use(crate::pg_roles::SEQUENCE, on, &privilege))
    }
    fn writes(&self) -> bool { self.grants.iter().any(|g| matches!(g.privilege, Privilege::Insert | Privilege::Update | Privilege::Delete) && !matches!(g.on, On::Object { .. })) }
}

/// What this lake's sign-ins worked out goes at once (elsewhere, within `fresh`'s second): its users' access, whether anyone
/// signs in, and that it reads as unsigned.
pub(crate) fn forget(lake: &Lake) {
    if let Some(s) = sign_ins(lake) {
        s.access.lock().unwrap().clear();
        *s.any.lock().unwrap() = None;
        *s.unsigned.lock().unwrap() = None;
    }
}

/// The principal `user` signs in as: a superuser's rights are the admin token's; anyone else's
/// are its grants.
pub async fn principal(lake: &Lake, user: &str) -> Result<Principal> { principal_with(lake, user, &[], false).await }

/// Whom an identity provider's token signs in as (ADR-074, invariant 410): a user made here (never a
/// role), or one the provider vouches for (`USERS 'any'`) with public's grants; and, with either, the
/// roles here that its roles claim names.
pub async fn claimed(lake: &Lake, c: &Claimed) -> Result<Principal> {
    ensure!(!c.user.is_empty(), "it names no user");
    ensure!(!BUILT_IN.contains(&c.user.as_str()), "it names {}, a token's name, which no identity provider signs in as", c.user);
    match lake.cat.get::<User>(&user_key(&c.user)).await? {
        Some(u) => ensure!(u.login, "{} is a role, and no one signs in as a role", c.user),
        None => ensure!(c.any, "no user {} here: CREATE USER \"{}\" (identity provider {} signs in only the users made here, unless it is made with USERS 'any')", c.user, c.user, c.provider),
    }
    Ok(Principal { until: (c.expires_ms > 0).then_some(c.expires_ms), ..principal_with(lake, &c.user, &c.roles, c.any).await? })
}

/// `user`'s principal, with `claimed` roles besides its own (those of them that are roles here); `unmade`:
/// a user not made here may be (it has public's grants and those roles').
async fn principal_with(lake: &Lake, user: &str, claimed: &[String], unmade: bool) -> Result<Principal> {
    let epoch = lake.cat.rights_version(); // (before its records are read: a change after it moves the version past it)
    let version = stamp(lake);
    let id = std::iter::once(user).chain(claimed.iter().map(String::as_str)).collect::<Vec<_>>().join("\0"); // (cached by the roles claimed too)
    let signs = sign_ins(lake);
    let cached = signs.as_ref().and_then(|s| s.access.lock().unwrap().get(&id).filter(|c| fresh(lake, version, c.0, c.1)).map(|c| (c.2.clone(), c.3)));
    let (access, superuser) = match cached {
        Some(c) => c,
        None => {
            let me = match lake.cat.get::<User>(&user_key(user)).await? {
                Some(u) => u,
                None if unmade => User { login: true, ..Default::default() },
                None => bail!(crate::codes::coded("42704", format!("no user {user}"))),
            };
            let mut grants = vec![];
            let mut seen = HashSet::new();
            // (a name, the user if read, and whether a token claimed it: only a role counts then)
            let mut todo = vec![("public".to_string(), None, false), (user.to_string(), Some(me.clone()), false)];
            todo.extend(claimed.iter().map(|r| (r.clone(), None, true)));
            let mut superuser = me.superuser;
            let mut limits = Limits::default(); // (the tightest of its own, its roles' and public's: `Limits::tightest`)
            while let Some((n, u, claim)) = todo.pop() {
                if seen.contains(&n) {
                    continue;
                }
                let u = match u {
                    Some(u) => Some(u),
                    None => lake.cat.get::<User>(&user_key(&n)).await?,
                };
                if claim && u.as_ref().is_none_or(|u| u.login) {
                    continue; // (a claimed name that is no role here, or a user's: no one becomes another user by a group's name)
                }
                if !seen.insert(n.clone()) || seen.len() > 64 {
                    continue;
                }
                let Some(u) = u else { continue };
                superuser |= u.superuser && n != "public";
                limits = limits.tightest(&u.limits);
                grants.extend(u.grants.iter().cloned());
                todo.extend(u.roles.iter().map(|r| (r.clone(), None, false)));
            }
            let branch = limits.writes_to_branch().then(|| Home { name: crate::agent::branch_name(user), base: lake.url.clone() });
            let access = Arc::new(Access { grants, names: seen, limits, branch, ..Default::default() });
            if let Some(s) = &signs {
                s.access.lock().unwrap().insert(id, (version, crate::clock::Instant::now(), access.clone(), superuser));
            }
            (access, superuser)
        }
    };
    // (READ ONLY: a reader's role, whatever it is granted; a superuser takes no option from a role or public)
    let role = if superuser { Role::Admin } else if access.writes() && !access.limits.read_only() { Role::Write } else { Role::Read };
    Ok(Principal { name: user.to_string(), role, scope: if superuser { crate::rights::Scope::everything() } else { crate::rights::Scope::granted(access) }, door: "node", from: None, client_name: None, operator: false, epoch, until: None, reads: false, provider: None }.asking())
}

/// Seconds as said: `90 seconds`, `5 minutes`, `1 hour`.
fn span(s: u64) -> String {
    let (n, unit) = match s {
        _ if s >= 3600 && s % 3600 == 0 => (s / 3600, "hour"),
        _ if s >= 60 && s % 60 == 0 => (s / 60, "minute"),
        _ => (s, "second"),
    };
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

/// The quota of the statement being run (its user's `Limits`): a turn among its statements on this
/// node, and how long it may take. Tokens and superusers have no turns, but a session's
/// `statement_timeout` still applies to them.
pub struct Quota {
    turns: Option<(Arc<tokio::sync::Semaphore>, u32)>,
    pub timeout: Option<std::time::Duration>,
    pub user: String,
    /// The timeout in force is the session's (or the node's default), not the user's own.
    pub by_session: bool,
}

/// What each user's running statements on this node hold of the lake's query memory together (`MAX_MEMORY`), as the
/// lake's state: one `Holding` a user, which every statement of theirs grows and shrinks (`ledger::Capped::for_user`).
#[derive(Default)]
pub struct Memory(Mutex<HashMap<String, Arc<crate::ledger::Holding>>>);

impl crate::lake_state::LakeState for Memory {
    const NAME: &'static str = "user memory";
    const ABOUT: &'static str = "what each user's running statements on this node hold of its query memory together (`MAX_MEMORY`)";
    fn make() -> Self { Memory::default() }
}

/// The session a statement planned for `scope` runs in when its principal has a `MAX_MEMORY`: its pool over the lake's,
/// what all its statements on this node hold together held to it (`ledger::Capped::for_user`), and each sort keeping aside
/// to merge its spills a part of it the others leave room beside: DataFusion's 10 MB is most of a small one, and is kept
/// again by each partition's sort. None without one: a superuser, the node, and a user with none run in the lake's
/// session, as before.
pub fn capped_session(lake: &Lake, scope: &crate::rights::Scope) -> Option<datafusion::prelude::SessionContext> {
    use datafusion::execution::memory_pool::MemoryPool;
    let most = usize::try_from(scope.max_memory()?).unwrap_or(usize::MAX);
    let user = scope.asker().unwrap_or_default().to_string();
    let holding = lake.state::<Memory>().ok()?.0.lock().unwrap().entry(user.clone()).or_default().clone();
    let partitions = lake.partitions().max(1);
    let over = |lakes: Arc<dyn MemoryPool>| crate::ledger::Capped::for_user(lakes, most, holding.clone(), &user) as Arc<dyn MemoryPool>;
    let ctx = lake.session_on(partitions, Some(&over as &dyn Fn(_) -> _));
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        let aside = &mut state.config_mut().options_mut().execution.sort_spill_reservation_bytes;
        *aside = (*aside).min(most / 4 / partitions); // (a quarter of it, shared by the partitions' sorts)
    }
    Some(ctx)
}

/// The quota a statement runs under for `by`, its asker (`audit::statement`'s): its session's timeout, and its user's own
/// limits (none for a scope that is whole, or no sign-in), its turns counted by `lake`'s node.
pub fn quota(lake: &Lake, by: Option<&crate::auth::Principal>) -> Quota {
    // (a session that set `statement_timeout` keeps its own, 0 included; one that set none gets the node's default)
    let session = match crate::set::shown("statement_timeout") {
        Some(set) => crate::settings::limit(&set),
        None => node_timeout(),
    };
    let Some((user, limits)) = by.and_then(|p| Some((p.name.clone(), p.scope.limits()?))) else { return Quota { turns: None, timeout: session, user: String::new(), by_session: session.is_some() } };
    let most = limits.max_queries.map(u64::from).or_else(|| crate::env::parse::<u64>("PONDRA_USER_QUERIES")).filter(|n| *n > 0).map(|n| n.min(10_000) as u32);
    let timeout = limits.timeout_secs.map(std::time::Duration::from_secs).or_else(|| crate::env::get("PONDRA_USER_STATEMENT_TIMEOUT").and_then(|v| crate::settings::limit(&v))).filter(|t| !t.is_zero());
    // (the shorter of the session's and the user's is in force)
    let (timeout, by_session) = match (session, timeout) {
        (Some(s), Some(t)) if s >= t => (Some(t), false),
        (Some(s), _) => (Some(s), true),
        (None, t) => (t, false),
    };
    let turns = most.and_then(|n| {
        let state = lake.state::<Turns>().ok()?;
        let mut all = state.0.lock().unwrap();
        let e = all.entry(user.clone()).or_insert_with(|| (n, Arc::new(tokio::sync::Semaphore::new(n as usize))));
        if e.0 != n {
            *e = (n, Arc::new(tokio::sync::Semaphore::new(n as usize))); // (changed: the new number from now on)
        }
        Some((e.1.clone(), n))
    });
    Quota { turns, timeout, user, by_session }
}

/// The node's `statement_timeout`, for a session that set none (`PONDRA_STATEMENT_TIMEOUT`): read once, since every
/// statement asks for it. The environment read and the table's default cost more than the rest of `quota` together.
fn node_timeout() -> Option<std::time::Duration> {
    static AT: std::sync::LazyLock<Option<std::time::Duration>> = std::sync::LazyLock::new(|| crate::settings::limit(&crate::env::text("PONDRA_STATEMENT_TIMEOUT")));
    *AT
}

impl Quota {
    /// Its turn: at once if fewer than its number run, else when one ends (30 s at most).
    pub async fn turn(&self) -> std::result::Result<Option<tokio::sync::OwnedSemaphorePermit>, String> {
        let Some((s, n)) = &self.turns else { return Ok(None) };
        match tokio::time::timeout(std::time::Duration::from_secs(30), s.clone().acquire_owned()).await {
            Ok(Ok(p)) => Ok(Some(p)),
            _ => Err(format!("quota: {} runs at most {n} statements at once (MAX_QUERIES); this one waited 30 s for its turn", self.user)),
        }
    }
}

/// When what a sign-in worked out was worked out (`fresh`): the catalog's version and its rights version, read before
/// the records it read, so a change meanwhile makes it stale.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    version: Option<u64>,
    rights: u64,
}

/// The lake's stamp now (`Stamp`).
pub(crate) fn stamp(lake: &Lake) -> Stamp { Stamp { version: lake.cat.version(), rights: lake.cat.rights_version() } }

/// Is what was worked out at `then` (at `at`) still so? Never once the lake's rights moved since: a stream asked again
/// as the commit that moved them is applied (`rights::follow_until`), or a connection's next statement, must not be told
/// what was so before it. Else, on the leader, until the catalog changes; elsewhere (a follower's version may not move
/// with every commit it is sent), a second at most.
pub(crate) fn fresh(lake: &Lake, now: Stamp, then: Stamp, at: crate::clock::Instant) -> bool {
    now.rights == then.rights && ((lake.cat.is_writer() && now.version.is_some() && now.version == then.version) || at.elapsed() < std::time::Duration::from_secs(1))
}

/// May the request being served (its `scope`) read or write the tables of `other`, a lake attached here as `ns`?
/// Refused, saying why, when that lake has a sign-in of its own (a user who signs in, or the node's
/// tokens) and the request isn't from whoever runs the nodes (`scope.operator()`): a user signed in
/// here is nobody there, and a database nothing locks opens nothing of another (the lake server's
/// databases attach each other). A user granted some tables needs a grant naming the other lake's
/// table besides (`Access::named`). `here`: the lake the request is served on.
pub async fn across(here: &Lake, other: &Lake, ns: &str, scope: &crate::rights::Scope) -> Result<()> {
    if let Some(r) = other.node.reaches.of(&other.url).filter(|r| r.read_only) {
        return read_only(&r, ns, scope);
    }
    if scope.operator() || !(crate::auth::tokens_on(&other.node) || any(other).await) {
        return Ok(());
    }
    // (its own branch under WRITES TO BRANCH, made for it by the node: read and written with its grants here, `Scope::own`)
    if let Some(home) = scope.home().filter(|h| h.name == ns) {
        if crate::agent::mine(other, scope.asker().unwrap_or_default(), &home.base).await? {
            return Ok(());
        }
    }
    // (an agent's branch of this database, made by the node with this database's users: its superusers are superusers there,
    // and review the agent's work from here, step 6 piece 6d-2 E)
    if scope.superuser() && crate::agent::whose(other, &here.url).await?.is_some() {
        return Ok(());
    }
    bail!("permission denied: {ns} signs in on its own: its tables are read and written through it (the database {ns}), or with one of the nodes' tokens")
}

/// A lake on another server, attached READ_ONLY (ADR-058): its users sign in there, and its bucket
/// key reads all of it whoever asks, so here it is read by whoever may use that key's secret (a
/// user granted USAGE on it), and by tokens, as files under a secret's scope are.
fn read_only(r: &crate::reaches::Reach, ns: &str, scope: &crate::rights::Scope) -> Result<()> {
    if scope.whole() {
        return Ok(());
    }
    match &r.secret {
        Some(s) if scope.secret(s) => Ok(()),
        Some(s) => bail!("permission denied: {ns} is read with the secret {s}: GRANT USAGE ON SECRET {s} TO …"),
        None => bail!("permission denied: {ns} is read with this server's own key: a token's, or an admin's"),
    }
}

/// The same for a write to `table` of that lake (its name there), and, for a `scope` granted some
/// tables (the writer's), a grant naming it for each privilege the write needs.
pub async fn across_write(here: &Lake, other: &Lake, ns: &str, table: &str, stmt: &crate::write::Stmt, scope: &crate::rights::Scope) -> Result<()> {
    across(here, other, ns, scope).await?;
    named_there(ns, table, &crate::rights::asks(stmt).1, scope)
}

/// A write's `actions` on `table` of the lake attached as `ns` (its name there), for a `scope` granted some tables: a grant
/// naming it for each privilege they need (ON ALL TABLES and ON SCHEMA are this database's). SQL's (`across_write`) and a
/// row door's (`writer::Writer`): one rule for every door.
pub fn named_there(ns: &str, table: &str, actions: &[crate::rights::Action], scope: &crate::rights::Scope) -> Result<()> {
    let table = format!("{ns}.{table}");
    match actions.iter().filter_map(|a| a.privilege()).find(|p| scope.named(p, &table).is_none()) {
        Some(p) => bail!("permission denied: {} on {table}, another database's table: GRANT {} ON {table} TO … (ON ALL TABLES and ON SCHEMA are this database's)", p, p),
        None => Ok(()),
    }
}

/// Does the lake have a user who signs in (a password or a token), or an identity provider? Then a
/// request with nothing signed is refused, as with a token set.
pub async fn any(lake: &Lake) -> bool {
    let version = stamp(lake);
    let signs = sign_ins(lake);
    if let Some(c) = signs.as_ref().and_then(|s| s.any.lock().unwrap().clone()).filter(|c| fresh(lake, version, c.0, c.1)) {
        return c.2;
    }
    let yes = match USERS.all(&lake.cat).await {
        Ok(all) => all.iter().any(|(_, u)| u.login && (u.verifier.is_some() || !u.tokens.is_empty())) || provided(lake).await.unwrap_or(true),
        Err(_) => return true, // (users that can't be read are taken for ones who sign in, and read again next time: open only when surely so)
    };
    if let Some(s) = &signs {
        *s.any.lock().unwrap() = Some((version, crate::clock::Instant::now(), yes));
    }
    yes
}

/// Does an identity provider sign users in here (`providers`, as every sign-in by token reads them)? Err: the lake's
/// providers can't be read, which `any` takes for yes, and MCP's 401 for no (HTTP's `challenge`, through
/// `signin::provided`).
pub async fn provided(lake: &Lake) -> Result<bool> { providers(lake).await.map(|p| !p.is_empty()) }

/// Whom a credential signs in (`auth::Credential`, read alike at every door): a token's role, a user's token or session,
/// or a user's name and password. For a request from this machine or with the nodes' authority's certificate (`vouched`)
/// or from anyone else: the nodes' key counts as `nodes_key` says. Err: nobody (refused where a sign-in is needed), and
/// why when there is something to say: an identity provider's token says why (expired, another audience, no such user here).
pub async fn who_or_why(lake: &Lake, auth: &crate::auth::Auth, credential: &crate::auth::Credential, vouched: bool) -> Result<Principal, Option<String>> {
    who_and_how(lake, auth, credential, vouched).await.map(|(p, _)| p)
}

/// How a sign-in was made: by a token, or by a user's own password. A value in a token's form may be either (`signed_in`),
/// so a door that lets a token cross where a password may not asks this, never the value's form (11-28 audit M1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum By {
    Token,
    Password,
}

/// `who_or_why`, and how it signed in (`By`).
pub async fn who_and_how(lake: &Lake, auth: &crate::auth::Auth, credential: &crate::auth::Credential, vouched: bool) -> Result<(Principal, By), Option<String>> {
    match credential {
        crate::auth::Credential::Password { user, password } => signed_in(lake, auth, user, password).await,
        crate::auth::Credential::Token(token) => of_token(lake, auth, token, vouched).await.map(|p| (p, By::Token)),
        _ => Err(None),
    }
}

/// Whom a token signs in: a lent one's, a node's role, an identity provider's user, the nodes' key (`nodes_key`), a
/// session's, or a user's own (`pt_`).
async fn of_token(lake: &Lake, auth: &crate::auth::Auth, token: &str, vouched: bool) -> Result<Principal, Option<String>> {
    if let Some(p) = auth.lent_principal(lake, token) {
        return Ok(p);
    }
    let role = auth.token_role(token);
    if role > Role::None {
        return Ok(Principal::token(role));
    }
    if let Some(c) = provider_token(lake, token).await {
        // (an identity provider's: ADR-074. Refused, it says why, which every door tells: `signin`. Signed in, it keeps its
        // provider and the roles it claimed, which a session handed back for it names: `session_for`)
        let provider = |e: anyhow::Error| Some(format!("the identity provider's token: {e:#}"));
        let c = c.map_err(provider)?;
        let p = claimed(lake, &c).await.map_err(provider)?;
        return Ok(Principal { provider: Some((c.provider, c.roles)), ..p });
    }
    // (where an admin token is set the nodes call each other with it, so a `pn_` key read from the bucket opens nothing)
    if token.starts_with("pn_") && nodes_key(auth.admin_set(), crate::ext::shared_master(), vouched) && keys(lake).await.is_ok_and(|k| crate::crypto::same(k.node.as_bytes(), token.as_bytes())) {
        return Ok(Principal::token(Role::Admin));
    }
    if token.starts_with("ps_") {
        return session_principal(lake, token).await.ok_or(None);
    }
    let (user, until) = token_user(lake, token).await.ok_or(None)?;
    token_principal(lake, &user, until).await.ok_or(None)
}

/// Does the lake's key for its nodes (`pn_`) sign a request in? Only without an admin token (the nodes call each
/// other with that), and, while the lake's keys are in the clear in its bucket (no shared master key to seal them:
/// `ext::shared_master`), only from this machine or with a certificate the nodes' authority signed (`vouched`,
/// which the bucket doesn't hold): read from the bucket, it signs nobody in from elsewhere (invariant 260; security
/// pass 2 found a bucket reader signing in as admin on a node with users and no token).
pub fn nodes_key(admin_set: bool, sealed: bool, vouched: bool) -> bool { !admin_set && (sealed || vouched) }

/// Is this sign-in's password a token, by `sign_in`'s own rule: a token's name (`admin`, `writer`, `reader`), or a token's
/// form (`token_form`)? Every door asks this one question (11-22 audit H1: four forms of it differed, and the Postgres
/// door's missed `ps_`). A token may cross a plain connection under `PONDRA_TLS=optional`, a password never
/// (`net::Listening::may_send_password`).
pub fn is_token(auth: &crate::auth::Auth, user: &str, password: &str) -> bool { BUILT_IN.contains(&user) || token_form(auth, password) }

/// The forms of Pondra's own tokens: a user's (`pt_`), a session (`ps_`), the nodes' key (`pn_`), a branch's key (`pb_`).
/// A password can't begin with one (`CREATE | ALTER USER … PASSWORD`).
pub const TOKEN_PREFIXES: [&str; 4] = ["pt_", "ps_", "pn_", "pb_"];

/// Is `password` a token, by its form: a node's token, a user's (`pt_`), a session (`ps_`), an identity provider's
/// (`shaped`)? Not the nodes' key or a branch's, which no name and password carries.
pub fn token_form(auth: &crate::auth::Auth, password: &str) -> bool {
    auth.token_role(password) > Role::None || password.starts_with("pt_") || password.starts_with("ps_") || shaped(password)
}

/// A name and a password, or a token as the password: the Postgres, Kafka and Flight doors' and HTTP Basic's. A token
/// signs in the token's principal whatever the name (redesign step 7, piece 2): a node's token, a user's `pt_`, a session,
/// an identity provider's. The name tells nothing a token doesn't, and the audit line records it beside (`signin`). Else
/// a user's own password; a token's name (`admin`, `writer`, `reader`) takes none.
#[cfg(test)]
pub async fn sign_in(lake: &Lake, auth: &crate::auth::Auth, user: &str, password: &str) -> Option<Principal> { signed_in(lake, auth, user, password).await.ok().map(|(p, _)| p) }

/// `sign_in`, or why not when a token says (`who_or_why`). A value in a token's form that signs no one in as a token is
/// still the user's password when it is one: a password set before such were refused (#864) signs in at every door, as
/// SCRAM and `/login` take it (11-22 audit L1), and its miss is a guess (`signin::Attempt::refuse`).
async fn signed_in(lake: &Lake, auth: &crate::auth::Auth, user: &str, password: &str) -> Result<(Principal, By), Option<String>> {
    let by_password = || async { principal(lake, user).await.map(|p| (p, By::Password)).map_err(|_| None) };
    if token_form(auth, password) {
        let why = match of_token(lake, auth, password, false).await {
            Ok(p) => return Ok((p, By::Token)),
            Err(why) => why,
        };
        return match !BUILT_IN.contains(&user) && password_ok(lake, user, password).await {
            true => by_password().await,
            false => Err(why),
        };
    }
    if BUILT_IN.contains(&user) || !password_ok(lake, user, password).await {
        return Err(None);
    }
    by_password().await
}

/// `SHOW USERS`, `SHOW GRANTS [TO name]`: what `pondra.users` and `pondra.grants` hold.
pub async fn tables(lake: &Lake, scope: &crate::rights::Scope) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampMicrosecondArray};
    use datafusion::datasource::MemTable;
    let mut all = USERS.all(&lake.cat).await?;
    if let Some(names) = scope.names() {
        all.retain(|(k, _)| names.contains(k)); // (a user's: itself and its roles)
    }
    let s = |f: &dyn Fn(&String, &User) -> Option<String>| Arc::new(all.iter().map(|(k, u)| f(k, u)).collect::<StringArray>()) as ArrayRef;
    let users = RecordBatch::try_from_iter(vec![
        ("name", s(&|n, _| Some(n.clone()))),
        ("kind", s(&|n, u| Some(if n == "public" { "every user" } else if u.login { "user" } else { "role" }.into()))),
        ("superuser", Arc::new(all.iter().map(|(_, u)| Some(u.superuser)).collect::<BooleanArray>()) as ArrayRef),
        ("password", Arc::new(all.iter().map(|(_, u)| Some(u.verifier.is_some())).collect::<BooleanArray>()) as ArrayRef),
        ("tokens", s(&|_, u| Some(u.tokens.iter().map(|t| t.name.clone()).collect::<Vec<_>>().join(", ")).filter(|t| !t.is_empty()))),
        ("member_of", s(&|_, u| Some(u.roles.join(", ")).filter(|r| !r.is_empty()))),
        ("max_queries", Arc::new(all.iter().map(|(_, u)| u.limits.max_queries.map(|n| n as i64)).collect::<datafusion::arrow::array::Int64Array>()) as ArrayRef),
        ("statement_timeout", s(&|_, u| u.limits.timeout_secs.map(span))),
        ("read_only", Arc::new(all.iter().map(|(_, u)| Some(u.limits.read_only())).collect::<BooleanArray>()) as ArrayRef), // (its own: a role's reaches its members)
        ("max_rows", Arc::new(all.iter().map(|(_, u)| u.limits.max_rows.map(|n| n as i64)).collect::<datafusion::arrow::array::Int64Array>()) as ArrayRef),
        ("max_memory", s(&|_, u| u.limits.max_memory.map(crate::ledger::size_text))),
        ("measure_checks", s(&|_, u| u.limits.measure_checks.map(|c| c.word().to_string()))),
        ("writes_to_branch", Arc::new(all.iter().map(|(_, u)| Some(u.limits.to_branch == Some(true))).collect::<BooleanArray>()) as ArrayRef), // (its own, as read_only's is)
        ("branch_expiring", s(&|_, u| u.limits.branch_expiring.map(span))),
        ("created", Arc::new(all.iter().map(|(_, u)| (u.created_ms > 0).then_some(u.created_ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef),
    ])?;
    let rows: Vec<(String, &Grant)> = all.iter().flat_map(|(k, u)| u.grants.iter().map(move |g| (k.clone(), g))).collect();
    let here = crate::ddl::lake_name(lake); // (CLONE ON DATABASE is this database, not every table)
    let g = |f: &dyn Fn(&String, &Grant) -> Option<String>| Arc::new(rows.iter().map(|(n, g)| f(n, g)).collect::<StringArray>()) as ArrayRef;
    let grants = RecordBatch::try_from_iter(vec![
        ("grantee", g(&|n, _| Some(n.clone()))),
        ("privilege", g(&|_, g| Some(g.privilege.to_string()))),
        ("on_kind", g(&|_, g| Some(match &g.on { On::Table(_) => "table", On::Schema(_) => "schema", On::Lake if g.of_database() => "database", On::Lake => "lake", On::Secret(_) => "secret", On::Database(_) => "database", On::Object { kind, .. } => kind }.into()))),
        ("on_name", g(&|_, g| match &g.on { On::Table(n) | On::Schema(n) | On::Secret(n) | On::Database(n) | On::Object { name: n, .. } => Some(n.clone()), On::Lake if g.of_database() => Some(here.clone()), On::Lake => None })),
        ("columns", g(&|_, g| Some(g.columns.join(", ")).filter(|c| !c.is_empty()))),
        ("rows", g(&|_, g| g.rows.clone())), // (its filter on the rows, as kept: none, every row)
    ])?;
    let mem = |b: RecordBatch| -> Result<Arc<dyn datafusion::catalog::TableProvider>> { Ok(Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?)) };
    let mut out = vec![("users", mem(users)?), ("grants", mem(grants)?)];
    out.extend(crate::shares::tables(lake, scope).await?); // (`pondra.shares`, `pondra.recipients`)
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_nodes_key_from_the_bucket_signs_in_only_from_this_machine_while_the_keys_are_in_the_clear() {
        assert!(nodes_key(false, true, false), "sealed keys: a node on another machine");
        assert!(nodes_key(false, false, true), "in the clear: a node on this machine, or with the authority's certificate");
        assert!(!nodes_key(false, false, false), "in the clear: from elsewhere, nobody (a bucket reader)");
        assert!(!nodes_key(true, true, true), "an admin token: the nodes call with it, the key opens nothing");
    }

    use super::*;

    /// 11-10 audit H1: the node's own work (a task's tick, a view's refresh) is no one's who runs the nodes, so another
    /// database that signs in on its own opens nothing to it; a token of the nodes' it opens, as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_nodes_own_work_opens_no_database_that_signs_in_on_its_own() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-across-{}", uuid::Uuid::new_v4()));
        let other = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let here = Lake::open(&format!("memory://here-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let node = crate::auth::Principal::node().scope;
        let token = crate::auth::Principal::token(Role::Admin).scope;
        assert!(across(&here, &other, "b", &node).await.is_ok(), "a database nothing locks opens to the node's own work");
        let verifier = Some(Verifier::with("ann-password-1", b"0123456789abcdef", 4096)); // (a user who signs in: `any`)
        apply(&other, Change::Create { name: "ann".into(), login: true, if_not_exists: false, verifier, superuser: false, limits: Limits::default() }).await?;
        let e = across(&here, &other, "b", &node).await.expect_err("b has a user: the node's own work is nobody there");
        assert!(e.to_string().contains("b signs in on its own"), "{e}");
        assert!(across(&here, &other, "b", &token).await.is_ok(), "a token of the nodes' opens it");
        assert!(!node.operator() && node.whole() && node.superuser(), "whole and an admin's, but not the operator's");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn a_password_in_a_tokens_form_is_refused() {
        let made = |p: &str| parse(Words::of(&format!("CREATE USER ann PASSWORD '{p}'")).unwrap(), None).map(|_| ()).map_err(|e| e.to_string());
        for t in TOKEN_PREFIXES {
            let said = made(&format!("{t}0123456789")).unwrap_err();
            assert!(said.contains(&format!("can't begin {t}")), "{t}: {said}");
        }
        assert!(made("eyJhbGciOi.eyJzdWIi.c2lnbmF0dXJl").is_err(), "a JSON Web Token's shape");
        assert!(made("a-good-password_pt_").is_ok(), "a token's form inside a password is a password");
        let altered = parse(Words::of("ALTER USER ann PASSWORD 'pt_0123456789'").unwrap(), None).map(|_| ()).unwrap_err().to_string();
        assert!(altered.contains("can't begin pt_"), "ALTER too: {altered}");
    }

    /// One "is this a token" for every door: a token's name, or a token's form, a session's `ps_` among them (11-22 audit H1).
    /// A password set in a token's form before such were refused still signs its user in, and no one else (11-22 audit L1).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_token_is_one_test_and_an_old_password_in_its_form_is_still_its_users() -> Result<()> {
        let auth = crate::auth::Auth::new(None, None, Some("an-admin-token-1".into()));
        for (user, password, token) in [("bob", "ps_0123456789", true), ("bob", "pt_0123456789", true), ("bob", "an-admin-token-1", true),
            ("admin", "a-wrong-one", true), ("bob", "a-password-1", false), ("bob", "pn_0123456789", false)] {
            assert_eq!(is_token(&auth, user, password), token, "{user} {password}");
        }
        let dir = std::env::temp_dir().join(format!("pondra-old-password-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let old = "ps_an-old-password-1";
        for (name, verifier) in [("ann", Some(Verifier::of(old))), ("svc", None)] {
            apply(&lake, Change::Create { name: name.into(), login: true, if_not_exists: false, verifier, superuser: false, limits: Limits::default() }).await?;
        }
        assert_eq!(sign_in(&lake, &auth, "ann", old).await.map(|p| p.name), Some("ann".into()), "its own user's password still");
        assert!(sign_in(&lake, &auth, "svc", old).await.is_none(), "and no one else's");
        assert!(sign_in(&lake, &auth, "ann", "ps_another-one-1").await.is_none());
        // (how it signed in, which a door that lets a token cross a plain connection asks: 11-28 audit M1)
        let how = |user: &str, password: &str| {
            let credential = crate::auth::Credential::Password { user: user.into(), password: password.into() };
            let (lake, auth) = (&lake, &auth);
            async move { who_and_how(lake, auth, &credential, false).await.map(|(p, by)| (p.name, by)).ok() }
        };
        assert_eq!(how("ann", old).await, Some(("ann".into(), By::Password)), "the old password in a token's form is a password");
        let (session, _) = session(&lake, "ann").await?;
        assert_eq!(how("svc", &session).await, Some(("ann".into(), By::Token)), "a session is a token, whatever the name");
        assert_eq!(how("admin", "an-admin-token-1").await.map(|(_, by)| by), Some(By::Token));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// What a sign-in worked out is never kept past a move of the lake's rights, even within its second (`fresh`): a stream
    /// woken by the commit that moved them asks again at once (`rights::follow_until`), and on a follower, which is sent
    /// the commit, nothing forgets what it worked out. (Before: a stream asked again a second later, and was told the old.)
    #[tokio::test]
    async fn what_a_sign_in_worked_out_goes_once_the_rights_move() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-stamp-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let ann = |superuser: bool| (user_key("ann"), serde_json::to_vec(&User { login: true, superuser, verifier: Some(Verifier::of("ann-password-1")), ..Default::default() }).unwrap());
        assert!(!any(&lake).await, "nobody signs in yet");
        lake.cat.commit(vec![ann(false)], &[]).await?; // (written as a follower is sent it: nothing here forgets)
        assert!(any(&lake).await, "ann signs in now, at once");
        assert!(!principal(&lake, "ann").await?.superuser(), "ann as she was made");
        lake.cat.commit(vec![ann(true)], &[]).await?;
        assert!(principal(&lake, "ann").await?.superuser(), "ann a superuser at once, not a second on");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_lakes_keep_their_users_access_apart() -> Result<()> {
        let mut lakes = vec![];
        for _ in 0..2 {
            let dir = std::env::temp_dir().join(format!("pondra-two-users-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await?;
            apply(&lake, Change::Create { name: "ann".into(), login: true, if_not_exists: false, verifier: None, superuser: false, limits: Limits::default() }).await?;
            lakes.push((lake, dir));
        }
        // (a writes, b only reads: the same user, a different role in each lake)
        let (a, b) = (&lakes[0].0, &lakes[1].0);
        apply(a, Change::Grant { privileges: vec!["insert".into()], on: On::Table("t".into()), columns: vec![], to: vec!["ann".into()], database: None, rows: None }).await?;
        apply(b, Change::Grant { privileges: vec!["select".into()], on: On::Table("t".into()), columns: vec![], to: vec!["ann".into()], database: None, rows: None }).await?;
        assert_eq!(principal(a, "ann").await?.role, Role::Write, "a's ann writes in a");
        assert_eq!(principal(b, "ann").await?.role, Role::Read, "b's ann reads in b, not a's grant");
        assert_eq!(sign_ins(a).expect("a's sign-ins").access.lock().unwrap().len(), 1, "a kept ann's access");
        assert_eq!(sign_ins(b).expect("b's sign-ins").access.lock().unwrap().len(), 1, "b kept ann's access");
        forget(a);
        assert!(sign_ins(a).expect("a's sign-ins").access.lock().unwrap().is_empty(), "forget clears a's access");
        assert_eq!(sign_ins(b).expect("b's sign-ins").access.lock().unwrap().len(), 1, "forget(a) leaves b's access kept");
        for (lake, dir) in lakes {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(())
    }

    /// APPROVE is a database's right, as APPLY is (E3, r): granted ON DATABASE only, and a user who holds it alone approves a
    /// plan and reads no table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn approve_is_a_database_right_that_reads_no_rows() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-approve-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await?;
        apply(&lake, Change::Create { name: "ann".into(), login: true, if_not_exists: false, verifier: None, superuser: false, limits: Limits::default() }).await?;
        // (the words are checked where a GRANT is written: a table's APPROVE is no statement)
        let refused = match crate::write::parse("GRANT APPROVE ON TABLE t TO ann") {
            Some(crate::write::Stmt::Invalid(why) | crate::write::Stmt::Refused(_, why)) => why,
            _ => String::new(),
        };
        assert!(refused.contains("APPROVE is a database's"), "ON DATABASE, not a table's: {refused}");
        assert!(matches!(crate::write::parse("GRANT APPROVE ON DATABASE prod TO leads"), Some(crate::write::Stmt::Ddl(_))), "and ON DATABASE is a grant");
        let here = crate::ddl::lake_name(&lake);
        apply(&lake, Change::Grant { privileges: vec!["approve".into()], on: On::Lake, columns: vec![], to: vec!["ann".into()], database: Some(here), rows: None }).await?;
        let ann = principal(&lake, "ann").await?;
        assert!(ann.scope.approves(), "the grant is APPROVE on the database");
        assert!(ann.scope.holds(&crate::rights::Privilege::Select, "t", false).is_none(), "APPROVE alone reads no rows");
        // (SHOW GRANTS' privilege column is the privilege's name, as REVOKE spells it back)
        assert_eq!(crate::rights::Privilege::Approve.to_string(), "APPROVE", "SHOW GRANTS names APPROVE");
        assert!(matches!(crate::write::parse("REVOKE APPROVE ON DATABASE prod FROM leads"), Some(crate::write::Stmt::Ddl(_))), "REVOKE APPROVE takes it back");
        assert_eq!(crate::rights::Privilege::of("approve"), crate::rights::Privilege::Approve, "the word is APPROVE's");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn scram_round_trip() {
        // RFC 7677's example: user, pencil, its nonces and salt.
        let v = Verifier::with("pencil", &B64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap(), 4096);
        let (s, first) = Scram::first(v.clone(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO").unwrap();
        assert!(first.starts_with("r=rOprNGfwEbeRWgbNEkqO") && first.ends_with(",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"));
        // (a client's proof, computed as a client would, for the nonce this server picked)
        let nonce = first.split(',').next().unwrap().strip_prefix("r=").unwrap();
        let without = format!("c=biws,r={nonce}");
        let auth = format!("n=user,r=rOprNGfwEbeRWgbNEkqO,{first},{without}");
        let salted = salted("pencil", &B64.decode(&v.salt).unwrap(), 4096);
        let client_key = hmac256(&salted, b"Client Key");
        let stored = crate::crypto::sha256(&client_key);
        let sig = hmac256(&stored, auth.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(&sig).map(|(a, b)| a ^ b).collect();
        let last = s.last(&format!("{without},p={}", B64.encode(proof))).unwrap();
        assert_eq!(last, format!("v={}", B64.encode(hmac256(&hmac256(&salted, b"Server Key"), auth.as_bytes()))));
        assert!(s.last(&format!("{without},p={}", B64.encode([0u8; 32]))).is_err());
        assert!(v.matches("pencil") && !v.matches("pencil2"));
    }

    #[test]
    fn statements() {
        // (read as the front reads it: CREATE, ALTER and DROP by the section's entries, GRANT and REVOKE by `statement`; null
        // for a statement not users')
        let p = |s: &str| match crate::statements::matched(s).or_else(|| statement(s)) {
            Some(crate::write::Stmt::Ddl(d)) => match &d[0] {
                crate::ddl::Ddl::Users(c) => serde_json::to_value(c).unwrap(),
                _ => j!(null),
            },
            Some(crate::write::Stmt::Invalid(e)) => j!({"error": e}),
            Some(crate::write::Stmt::Refused(code, e)) => j!({"error": e, "code": code}),
            _ => j!(null),
        };
        assert_eq!(p("CREATE USER ann PASSWORD 'longenough'")["do"], "create");
        assert_eq!(p("create role analyst")["login"], false);
        assert!(p("CREATE USER ann PASSWORD 'short'")["error"].as_str().unwrap().contains("8 characters"));
        assert!(p("CREATE USER admin")["error"].as_str().unwrap().contains("token"));
        let g = p("GRANT SELECT (id, name) ON TABLE sales.orders TO analyst, bob");
        assert_eq!((g["on"]["name"].as_str(), g["columns"].as_array().unwrap().len(), g["to"].as_array().unwrap().len()), (Some("sales.orders"), 2, 2));
        assert_eq!(p("GRANT ALL ON ALL TABLES IN SCHEMA sales TO analyst")["privileges"].as_array().unwrap().len(), 4);
        assert_eq!(p("GRANT SELECT ON ALL TABLES IN SCHEMA PUBLIC TO ROLE analyst")["do"], "grant"); // (Snowflake's TO ROLE)
        assert_eq!(p("REVOKE SELECT ON ALL TABLES IN SCHEMA PUBLIC FROM ROLE analyst")["do"], "revoke");
        assert_eq!(p("GRANT USAGE ON SECRET s3_sales TO analyst")["on"]["kind"], "secret");
        assert!(p("GRANT USAGE ON TABLE t TO analyst")["error"].is_string());
        assert_eq!(p("GRANT analyst TO ann")["do"], "grant_role");
        assert_eq!(p("REVOKE analyst FROM ann")["do"], "revoke_role");
        assert_eq!(p("REVOKE INSERT ON t FROM analyst")["do"], "revoke");
        assert_eq!(p("CREATE TOKEN ci FOR USER ann EXPIRES IN '30 days'")["expires_secs"], 30 * 86400);
        assert_eq!(p("DROP TOKEN ci FOR ann")["do"], "drop_token");
        assert_eq!(p("DROP USER IF EXISTS ann")["if_exists"], true);
        // (NOLOGIN alone, and beside another option, is kept; nothing to change is a usage error, 42601: 11-08 audit M12)
        assert_eq!(p("ALTER USER ana NOLOGIN")["login"], false);
        let both = p("ALTER USER ana NOLOGIN SUPERUSER");
        assert_eq!((both["login"].clone(), both["superuser"].clone()), (j!(false), j!(true)));
        assert_eq!(p("ALTER ROLE analyst LOGIN")["login"], true);
        assert_eq!(p("ALTER USER ana PASSWORD 'longenough'")["login"], j!(null));
        let none = p("ALTER USER ana");
        assert_eq!(none["code"], "42601");
        assert!(none["error"].as_str().unwrap().contains("NOLOGIN"));
        assert_eq!(p("CREATE TABLE t (a INT)"), j!(null));
        assert_eq!(p("CREATE SECRET s (TYPE s3)"), j!(null));
    }

    #[test]
    fn a_grant_takes_a_filter_on_rows_after_its_words() {
        let p = |s: &str| match statement(s) {
            Some(crate::write::Stmt::Ddl(d)) => match &d[0] {
                crate::ddl::Ddl::Users(c) => serde_json::to_value(c).unwrap(),
                _ => panic!(),
            },
            Some(crate::write::Stmt::Invalid(e)) => j!({"error": e}),
            Some(crate::write::Stmt::Refused(code, e)) => j!({"error": e, "code": code}),
            _ => j!(null),
        };
        // (kept as its parse prints it: spacing, keyword case and unquoted names' case never make two filters differ)
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE Dept = 'eng'")["rows"], "dept = 'eng'");
        assert_eq!(p("grant select on t to ann where  LOWER( dept )   =  'x'  and n>1 ;")["rows"], "lower(dept) = 'x' AND n > 1");
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE owner = CURRENT_USER -- hers")["rows"], "owner = current_user");
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE \"Dept\" = 'eng'")["rows"], "\"Dept\" = 'eng'");
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE n > - -1")["rows"], "n > - -1", "a minus before a minus prints apart (`--1` reads as a comment)");
        let g = p("GRANT SELECT (id, amount) ON TABLE sales.orders TO ann, bob WHERE region = 'eu'");
        assert_eq!((g["columns"].as_array().unwrap().len(), g["to"].as_array().unwrap().len(), g["rows"].clone()), (2, 2, j!("region = 'eu'")));
        assert_eq!(p("REVOKE SELECT ON t FROM ann WHERE dept='eng'")["rows"], "dept = 'eng'");
        assert_eq!(p("REVOKE SELECT ON t FROM ann").get("rows"), None, "no filter: every grant of it, kept as before");
        assert_eq!(p("GRANT SELECT ON \"where\" TO ann").get("rows"), None, "a name quoted is no WHERE");
        // (on one table, SELECT's: the writes' filters come with their writes)
        for on in ["SCHEMA s", "ALL TABLES IN SCHEMA s", "ALL TABLES"] {
            assert_eq!(p(&format!("GRANT SELECT ON {on} TO ann WHERE a = 1"))["error"], "a filter on rows is a table's: GRANT SELECT ON t TO r WHERE …", "{on}");
        }
        assert_eq!(p("GRANT USAGE ON SECRET s TO ann WHERE a = 1")["code"], "0A000");
        assert_eq!(p("GRANT analyst TO ann WHERE a = 1")["code"], "0A000");
        assert_eq!(p("GRANT INSERT ON t TO ann WHERE a = 1")["rows"], "a = 1");
        assert_eq!(p("GRANT ALL ON t TO ann WHERE a = 1")["privileges"], j!(["select", "insert", "update", "delete"]), "the four, each with it");
        assert_eq!(p("GRANT UPDATE, DELETE ON t TO ann WHERE Dept = 'eng'")["rows"], "dept = 'eng'", "UPDATE's and DELETE's: their writes read through it");
        assert_eq!(p("REVOKE DELETE ON t FROM ann WHERE dept = 'eng'")["rows"], "dept = 'eng'");
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE")["code"], "42601");
        assert_eq!(p("GRANT SELECT ON t TO ann WHERE a = 1; DROP TABLE t")["code"], "42601", "one condition, and nothing after it");
        // (Postgres's own filters on rows: refused, naming ours)
        for sql in ["CREATE POLICY mine ON t FOR SELECT TO ann USING (owner = current_user)", "ALTER POLICY mine ON t RENAME TO hers", "DROP POLICY mine ON t", "ALTER TABLE t ENABLE ROW LEVEL SECURITY", "ALTER TABLE t FORCE ROW LEVEL SECURITY", "ALTER TABLE t DISABLE ROW LEVEL SECURITY"] {
            match crate::write::parse(sql) {
                Some(crate::write::Stmt::Refused(code, e)) => assert_eq!((code, e.as_str()), ("0A000", "a filter on rows is kept on the grant here: GRANT SELECT ON t TO r WHERE …"), "{sql}"),
                _ => panic!("{sql}: not refused"),
            }
        }
    }

    /// A role's options (step 6 piece 6a): each once, READ ONLY or READ WRITE, MAX_MODEL_CALLS not yet; a member is held to
    /// the tightest of its own, its roles' and public's; READ ONLY reads and writes nothing, whatever is granted, and READ
    /// WRITE takes it back; a superuser takes none.
    #[tokio::test]
    async fn a_member_is_held_to_the_tightest_of_its_roles_options() -> Result<()> {
        let said = |s: &str| match crate::write::parse(s) {
            Some(crate::write::Stmt::Refused(code, e)) => format!("{code}: {e}"),
            Some(crate::write::Stmt::Invalid(e)) => e,
            Some(_) => "ok".into(),
            None => "none".into(),
        };
        assert_eq!(said("CREATE ROLE agent READ ONLY MAX_QUERIES 2"), "ok");
        assert_eq!(said("ALTER USER bot WITH READ WRITE"), "ok");
        assert_eq!(said("ALTER USER bot MAX_QUERIES 2 READ ONLY MAX_QUERIES 3"), "42601: MAX_QUERIES is given twice: each option once");
        assert_eq!(said("ALTER USER bot LOGIN NOLOGIN"), "42601: NOLOGIN is given twice: each option once");
        assert_eq!(said("ALTER USER bot MAX_MODEL_CALLS 10"), "0A000: MAX_MODEL_CALLS comes with ai_agent, in 1.1: a role's model calls aren't counted yet; until then, leave MAX_MODEL_CALLS out");
        assert_eq!(said("ALTER ROLE agent MAX_ROWS 'many'"), "22023: MAX_ROWS is a whole number: 1000 (0: no limit)");
        assert_eq!(said("ALTER ROLE agent MEASURE_CHECKS maybe"), "22023: MEASURE_CHECKS is ERROR, NOTICE or OFF");
        assert_eq!(said("ALTER ROLE agent MEASURE_CHECKS = 'Error'"), "ok");
        for bad in ["ALTER ROLE agent MAX_MEMORY 1000", "ALTER ROLE agent MAX_MEMORY 'lots'", "ALTER ROLE agent MAX_MEMORY '1000'"] {
            assert_eq!(said(bad), "22023: MAX_MEMORY is a size: '2 GB' (or KB, MB, TB; 0: no limit)", "{bad}");
        }
        assert!(said("ALTER USER bot READ MOSTLY").contains("READ ONLY (it reads, and writes nothing to the lake, whatever it is granted) or READ WRITE"));
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-role-options-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
            for sql in ["CREATE ROLE agent READ ONLY MAX_QUERIES 2 MAX_ROWS 100 MAX_MEMORY '1 GB'", "CREATE USER bot PASSWORD 'long enough' MAX_QUERIES 5 STATEMENT_TIMEOUT '1 minute' MAX_ROWS 500 MAX_MEMORY = '2GB'",
                        "CREATE USER boss PASSWORD 'long enough' SUPERUSER", "GRANT agent TO bot", "GRANT agent TO boss", "GRANT SELECT, INSERT ON t TO bot",
                        "CREATE ROLE slow STATEMENT_TIMEOUT '10 seconds'", "GRANT slow TO public"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                }
            }
            let t = crate::rights::Object::Table("t");
            let bot = principal(&lake, "bot").await?;
            assert_eq!(bot.scope.limits(), Some(Limits { max_queries: Some(2), timeout_secs: Some(10), read_only: Some(true), max_rows: Some(100), max_memory: Some(1 << 30), ..Default::default() }), "its role's 2, 100 rows and 1 GB, public's role's 10 s");
            assert_eq!(bot.role, Role::Read, "a reader, though granted INSERT");
            assert!(crate::rights::may(&bot, crate::rights::Action::Select, t).is_ok());
            assert_eq!(crate::rights::may(&bot, crate::rights::Action::Insert, t).err().map(|r| r.text).as_deref(),
                Some("permission denied: bot is READ ONLY (an option of its own or of a role it holds), so it may not write"));
            assert!(crate::rights::may(&bot, crate::rights::Action::Define, crate::rights::Object::Lake).is_err());
            let boss = principal(&lake, "boss").await?;
            assert!(boss.scope.limits().is_none() && crate::rights::may(&boss, crate::rights::Action::Insert, t).is_ok(), "a superuser takes no option from a role");
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse("ALTER ROLE agent READ WRITE MAX_QUERIES 0 MAX_ROWS 0 MAX_MEMORY 0") else { panic!() };
            for d in ds {
                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
            }
            let bot = principal(&lake, "bot").await?;
            assert_eq!(bot.scope.limits(), Some(Limits { max_queries: Some(5), timeout_secs: Some(10), read_only: None, max_rows: Some(500), max_memory: Some(2 << 30), ..Default::default() }), "READ WRITE and 0 take the role's back: its own 5, 500 rows and 2 GB");
            assert!(bot.role == Role::Write && crate::rights::may(&bot, crate::rights::Action::Insert, t).is_ok());
            anyhow::Ok(())
        }
        .await
    }

    /// `MEASURE_CHECKS` (semantic S3-7): the strictest of a role's levels wins (ERROR over NOTICE over OFF), an explicit OFF is
    /// kept, and unset on a role that writes to a branch is ERROR.
    #[test]
    fn measure_checks_is_the_strictest_and_an_agents_is_error() {
        let level = |c: Option<Checks>| Limits { measure_checks: c, ..Default::default() };
        let branch = |c: Option<Checks>| Limits { to_branch: Some(true), measure_checks: c, ..Default::default() };
        assert_eq!(level(Some(Checks::Off)).tightest(&level(Some(Checks::Notice))).measure_checks, Some(Checks::Notice));
        assert_eq!(level(None).tightest(&level(Some(Checks::Off))).measure_checks, Some(Checks::Off));
        assert_eq!(level(Some(Checks::Error)).tightest(&level(Some(Checks::Notice))).measure_checks(), Some(Checks::Error));
        assert_eq!(level(None).measure_checks(), None, "unset, on a role that writes nothing to a branch");
        assert_eq!(branch(None).measure_checks(), Some(Checks::Error), "an agent's, unset");
        assert_eq!(branch(Some(Checks::Off)).measure_checks(), Some(Checks::Off), "a role can say no to the default");
        assert_eq!(branch(Some(Checks::Notice)).tightest(&level(Some(Checks::Off))).measure_checks(), Some(Checks::Notice));
        // (an agent granted another role that says OFF is still at ERROR: L3's review of #1255; its own OFF is kept)
        assert_eq!(branch(None).tightest(&level(Some(Checks::Off))).measure_checks(), Some(Checks::Error));
        assert_eq!(level(Some(Checks::Off)).tightest(&branch(None)).measure_checks(), Some(Checks::Error));
        assert_eq!(branch(Some(Checks::Off)).tightest(&level(None)).measure_checks(), Some(Checks::Off));
        assert_eq!(Checks::of("Notice"), Some(Checks::Notice));
        assert_eq!(Checks::of("maybe"), None);
        assert_eq!(Checks::Error.word(), "error");
    }

    /// `WRITES TO BRANCH` (step 6 piece 6d): an option of its own, given once with `NO WRITES TO BRANCH` (`EXPIRING` a span,
    /// else none); a principal's is the tightest of its roles', the least EXPIRING of them; READ ONLY wins over it.
    #[tokio::test]
    async fn writes_to_branch_is_an_option_of_its_own_and_its_roles() -> Result<()> {
        let said = |s: &str| match crate::write::parse(s) {
            Some(crate::write::Stmt::Refused(code, e)) => format!("{code}: {e}"),
            Some(crate::write::Stmt::Invalid(e)) => e,
            Some(_) => "ok".into(),
            None => "none".into(),
        };
        assert_eq!(said("ALTER USER bot WRITES TO BRANCH"), "ok");
        assert_eq!(said("ALTER USER bot WITH WRITES TO BRANCH EXPIRING '1 day'"), "ok");
        assert_eq!(said("ALTER USER bot NO WRITES TO BRANCH"), "ok");
        assert_eq!(said("ALTER USER bot WRITES TO BRANCH NO WRITES TO BRANCH"), "42601: WRITES TO BRANCH is given twice: each option once");
        assert_eq!(said("ALTER USER bot NO WRITES TO BRANCH WRITES TO BRANCH EXPIRING '1 day'"), "42601: WRITES TO BRANCH is given twice: each option once");
        for bad in ["ALTER USER bot WRITES TO BRANCH EXPIRING 5", "ALTER USER bot WRITES TO BRANCH EXPIRING 'soon'"] {
            assert_eq!(said(bad), "22023: EXPIRING is a span: '1 day' (or hours, minutes)", "{bad}");
        }
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-writes-to-branch-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
            for sql in ["CREATE ROLE agent WRITES TO BRANCH EXPIRING '1 day'", "CREATE ROLE brief WRITES TO BRANCH EXPIRING '2 hours'", "CREATE USER bot PASSWORD 'long enough'",
                        "CREATE USER ann PASSWORD 'long enough' WRITES TO BRANCH EXPIRING '1 day'", "CREATE USER boss PASSWORD 'long enough' SUPERUSER",
                        "GRANT agent TO bot", "GRANT brief TO bot", "GRANT agent TO boss"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                }
            }
            let bot = principal(&lake, "bot").await?;
            let l = bot.scope.limits().expect("its roles' options");
            assert_eq!((l.to_branch, l.branch_expiring), (Some(true), Some(7200)), "its roles': the least EXPIRING, 2 hours");
            assert!(l.writes_to_branch());
            assert!(principal(&lake, "boss").await?.scope.limits().is_none(), "a superuser takes no option from a role");
            // (READ ONLY wins: it writes nowhere, so it needs no branch; the option itself is kept)
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse("ALTER ROLE brief READ ONLY") else { panic!() };
            for d in ds {
                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
            }
            let l = principal(&lake, "bot").await?.scope.limits().expect("its roles' options");
            assert_eq!(l.to_branch, Some(true));
            assert!(!l.writes_to_branch(), "READ ONLY: no branch");
            // (NO WRITES TO BRANCH takes it back, as READ WRITE takes READ ONLY back; neither leaves an expiry)
            for sql in ["ALTER ROLE agent NO WRITES TO BRANCH", "ALTER ROLE brief NO WRITES TO BRANCH READ WRITE"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                }
            }
            let l = principal(&lake, "bot").await?.scope.limits().unwrap_or_default();
            assert_eq!((l.to_branch, l.branch_expiring), (None, None));
            // (pondra.users: the option of its own, and its span as `statement_timeout` shows one)
            let shown = tables(&lake, &crate::rights::Scope::everything()).await?;
            let ctx = datafusion::prelude::SessionContext::new();
            for (name, table) in shown {
                ctx.register_table(name, table)?;
            }
            let batches = ctx.sql("SELECT writes_to_branch, branch_expiring FROM users WHERE name = 'ann'").await?.collect().await?;
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
            let b = &batches[0];
            let on = b.column(0).as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>().expect("a boolean");
            let expiring = b.column(1).as_any().downcast_ref::<datafusion::arrow::array::StringArray>().expect("text");
            assert!(on.value(0));
            assert_eq!(expiring.value(0), span(86400));
            anyhow::Ok(())
        }
        .await
    }

    /// A user under `MAX_MEMORY` plans on a pool of its own over the lake's (`session`): a statement that would hold more is
    /// refused naming the option, the node's own runs the same statement on the lake's pool, and a statement that ends
    /// gives back what it held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_users_statements_are_held_to_its_max_memory() -> Result<()> {
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-max-memory-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            for sql in ["CREATE ROLE small MAX_MEMORY '1 MB'", "CREATE USER bot PASSWORD 'long enough'", "GRANT small TO bot"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                }
            }
            let bot = principal(&lake, "bot").await?;
            assert_eq!(bot.scope.max_memory(), Some(1 << 20), "its role's");
            let sql = "SELECT count(DISTINCT md5(x::text)) AS n FROM generate_series(1, 200000) t(x)";
            let ctx = crate::query::session_for(&lake, sql, "", None, &bot.scope).await?;
            assert!(ctx.runtime_env().memory_pool.to_string().starts_with("max_memory("), "{}", ctx.runtime_env().memory_pool);
            let e = ctx.sql(sql).await?.collect().await.expect_err("200,000 strings to tell apart, in 1 MB");
            assert!(e.to_string().contains("MAX_MEMORY 1 MB, which holds bot"), "{e}");
            assert_eq!(crate::codes::of(&anyhow::Error::from(e)), "53200");
            let node = crate::query::session_for(&lake, sql, "", None, &crate::auth::Principal::node().scope).await?;
            assert!(!node.runtime_env().memory_pool.to_string().starts_with("max_memory("));
            assert_eq!(node.sql(sql).await?.collect().await?[0].num_rows(), 1, "the node's own: the lake's pool");
            // (the refused plan's streams give their reservations back as their tasks end, which may be just after its error
            // came back on another worker thread: a flake on CI, 12-08 run 48041085687, held 240. Waited for, a while at most)
            drop(ctx);
            let held = || lake.state::<Memory>().map(|m| m.0.lock().unwrap().get("bot").map(|h| h.held()));
            for _ in 0..500 {
                if held()? == Some(0) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(held()?, Some(0), "what its refused statement held, given back");
            anyhow::Ok(())
        }
        .await
    }

    #[tokio::test]
    async fn a_grant_checks_its_filter_on_rows_and_revoke_takes_back_that_one() -> Result<()> {
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-grant-rows-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"], ["dept", "Utf8"], ["owner", "Utf8"]]}"#).await?;
            let run = |sql: &'static str| {
                let lake = lake.clone();
                async move {
                    match crate::write::parse(sql) {
                        Some(crate::write::Stmt::Ddl(ds)) => {
                            for d in ds {
                                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                            }
                            Ok(())
                        }
                        Some(crate::write::Stmt::Refused(code, e)) => Err(crate::codes::coded(code, e)),
                        Some(crate::write::Stmt::Invalid(e)) => Err(anyhow!(e)),
                        _ => panic!("{sql}: not a write"),
                    }
                }
            };
            let said = |r: Result<()>| r.err().map(|e| format!("{}: {}", crate::codes::of(&e), crate::ext::said(&e))).unwrap_or_default();
            let held = || {
                let lake = lake.clone();
                async move {
                    let u: User = lake.cat.get(&user_key("ann")).await?.expect("ann");
                    anyhow::Ok(u.grants.iter().map(|g| (g.privilege.clone(), g.columns.join(","), g.rows.clone().unwrap_or_default())).collect::<Vec<_>>())
                }
            };
            run("CREATE USER ann PASSWORD 'long enough'").await?;
            run("CREATE VIEW v AS SELECT k FROM t").await?;
            // (checked against the table's columns when it is granted)
            assert_eq!(said(run("GRANT SELECT ON t TO ann WHERE salary > 3").await), "42703: t has no column salary");
            assert_eq!(said(run("GRANT SELECT ON t TO ann WHERE random() > 0.5").await).get(..5), Some("42P17"));
            assert_eq!(said(run("GRANT SELECT ON t TO ann WHERE k + 1").await).get(..5), Some("42804"));
            assert_eq!(said(run("GRANT SELECT ON v TO ann WHERE k = 1").await), "0A000: v is a view: a filter on rows is a table's (GRANT SELECT ON t TO r WHERE …, t a table the view reads)");
            assert!(held().await?.is_empty(), "nothing granted by a refused grant");
            // (several filters stand side by side; the same one again replaces its columns; one without stays its own)
            run("GRANT SELECT ON t TO ann WHERE dept = 'eng'").await?;
            run("GRANT SELECT (k) ON t TO ann WHERE owner = current_user").await?;
            run("GRANT SELECT (k, dept) ON t TO ann WHERE owner = CURRENT_USER").await?;
            run("GRANT SELECT ON t TO ann").await?;
            assert_eq!(
                held().await?,
                vec![("select".into(), "".into(), "dept = 'eng'".into()), ("select".into(), "k,dept".into(), "owner = current_user".into()), ("select".into(), "".into(), "".into())]
            );
            // (REVOKE … WHERE c: the grant whose filter is c's only; without WHERE, every grant of it)
            run("REVOKE SELECT ON t FROM ann WHERE Dept = 'eng'").await?;
            // (none such while others give rows: refused, not "revoked"; a privilege not held at all changes nothing)
            assert_eq!(
                said(run("REVOKE SELECT ON t FROM ann WHERE dept = 'hr'").await),
                "42704: ann has no such grant WHERE dept = 'hr', but SELECT WHERE owner = current_user, SELECT of every row: name that one's condition, or leave WHERE out to take back every one"
            );
            run("REVOKE UPDATE ON t FROM ann WHERE dept = 'hr'").await?;
            // (each privilege by its own filters: one held by another filter only refuses the statement, and nothing is taken)
            run("GRANT UPDATE ON t TO ann WHERE dept = 'eng'").await?;
            assert_eq!(
                said(run("REVOKE SELECT, UPDATE ON t FROM ann WHERE owner = current_user").await),
                "42704: ann has no such grant WHERE owner = current_user, but UPDATE WHERE dept = 'eng': name that one's condition, or leave WHERE out to take back every one"
            );
            run("REVOKE UPDATE ON t FROM ann").await?;
            assert_eq!(held().await?, vec![("select".into(), "k,dept".into(), "owner = current_user".into()), ("select".into(), "".into(), "".into())]);
            let shown = tables(&lake, &crate::auth::Principal::node().scope).await?;
            let grants = &shown.iter().find(|(n, _)| *n == "grants").expect("pondra.grants").1;
            assert_eq!(grants.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["grantee", "privilege", "on_kind", "on_name", "columns", "rows"]);
            run("REVOKE SELECT ON t FROM ann").await?;
            assert!(held().await?.is_empty());
            anyhow::Ok(())
        }
        .await
    }

}
