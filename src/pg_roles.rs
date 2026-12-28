//! What Postgres's statements about roles say that is so here already, so that a script that sets a role up for Postgres runs, and is told
//! what each came to (ADR-198). A user here never makes a table, a schema or a role (a superuser does); it sees a schema by its
//! rights on tables; it may always sign in and make temporary tables; and a grant on a schema is for its tables made later too. So `GRANT
//! USAGE ON SCHEMA`, `GRANT CONNECT ON DATABASE`, `NOCREATEDB` and the like change nothing that is kept, and answer as Postgres does, with
//! a notice. A sequence gives its numbers to whoever may write a table that takes them, and to whom it is granted (ADR-202). One that asks for what no user has here, or takes back what a
//! user still has another way, is refused with the statement that does it (`Standing::so`, invariant 676): never answered as if it had.
use crate::codes::coded;
use crate::rights::Privilege;
use crate::store::Lake;
use crate::users::{Change, Grant, On, User};
use crate::words::{Words, W};
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};

/// A statement that changes no kept right: what it is about, for the leader to look that it is so.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug, Default)]
pub struct Standing {
    pub grant: bool,
    pub who: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<String>, // (none: every schema)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sequences: bool, // (about the sequences made later)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub functions: Vec<String>,
    /// The rights on tables made later (`ALTER DEFAULT PRIVILEGES … ON TABLES`), which a grant on the schema gives.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub later: Vec<Privilege>,
    /// A REVOKE of what a right on a table there gives: none may be left.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub by_tables: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub said: Option<String>,
}

fn refused<T>(words: impl Into<String>) -> Result<T> { Err(coded("0A000", words.into())) }

/// One of the words Postgres has for what a role may do, read where every role here is so (`NOCREATEDB`, `INHERIT`), and refused where none
/// is. False, with nothing read: another word.
pub(crate) fn attribute(w: &mut Words) -> Result<bool> {
    if ["inherit", "nocreatedb", "nocreaterole", "noreplication", "nobypassrls"].iter().any(|so| w.is(so)) {
        return Ok(true);
    }
    let Some(word) = w.peek_word() else { return Ok(false) };
    match word.as_str() {
        "createdb" | "createrole" | "replication" | "bypassrls" => refused(format!("{}: only a superuser makes databases and roles and reads every row here: write SUPERUSER, or leave it out", word.to_uppercase())),
        "noinherit" => refused("NOINHERIT: a member of a role always has the role's rights here: leave it out, and grant the role only to who should have them"),
        "encrypted" => { // (a password is kept as its SCRAM verifier, always)
            w.next();
            ensure!(w.peek_word().as_deref() == Some("password"), "expected PASSWORD {}", w.near());
            Ok(true)
        }
        "connection" => {
            w.next();
            w.expect("limit")?;
            let none = w.sym('-');
            match w.next() {
                Some(W::Num(n)) if none && n == "1" => Ok(true),
                Some(W::Num(_)) if !none => refused("CONNECTION LIMIT: a user's connections aren't counted here: MAX_QUERIES n limits its queries at one time, so write that instead"),
                _ => Err(coded("42601", "CONNECTION LIMIT is a whole number: -1 (no limit)")),
            }
        }
        "valid" => {
            w.expect_all(&["valid", "until"])?;
            match w.string()?.eq_ignore_ascii_case("infinity") {
                true => Ok(true),
                false => refused("VALID UNTIL: a password has no end here, and a token has one: CREATE TOKEN t FOR u EXPIRES IN '90 days', and leave VALID UNTIL out"),
            }
        }
        _ => Ok(false),
    }
}

/// The roles a GRANT or a REVOKE names, to its end: `[GROUP | ROLE] a, b`, and what Postgres takes past them. Who granted isn't kept, and
/// nobody has a grant of someone else's that a REVOKE could take along (CASCADE, RESTRICT); an option to grant on is refused.
pub(crate) fn grantees(w: &mut Words, grant: bool) -> Result<Vec<String>> {
    w.expect(if grant { "to" } else { "from" })?;
    if w.0.len() > 1 {
        let _ = w.is("role") || w.is("group"); // (a user named so is still one)
    }
    let who = w.names()?.iter().map(|n| crate::users::plain(n)).collect::<Result<Vec<_>>>()?;
    if grant && w.is("with") {
        match (w.is("inherit"), w.is("true")) {
            (true, true) => {}
            _ => return refused("WITH GRANT OPTION, WITH ADMIN OPTION: only a superuser grants here: leave it out, or make who grants a superuser (ALTER USER u SUPERUSER)"),
        }
    }
    if w.is("granted") {
        w.expect("by")?;
        w.name()?;
    }
    let _ = !grant && (w.is("cascade") || w.is("restrict"));
    w.done()?;
    Ok(who)
}

/// A GRANT's text taken apart: what comes before its TO, the roles it names (`grantees`), and its filter on rows. None: it doesn't read.
pub(crate) fn granted(sql: &str) -> Option<(&str, Vec<String>, Option<&str>)> {
    let (head, rows) = crate::users::rows_of(sql).map_or((sql, None), |(head, rows)| (head, Some(rows)));
    let mut w = Words::of(head)?;
    let to = w.0.iter().position(|x| matches!(x, W::Word(x, false) if x == "to"))?; // (the words are last first: the last TO, a quoted one none)
    w.0.truncate(to + 1);
    let what = head[..w.at()].trim();
    Some((what, grantees(&mut w, true).ok()?, rows))
}

/// The roles a project's grant names (`name`: the words after GRANT, its key in the project).
pub(crate) fn grants_to(name: &str) -> Vec<String> { granted(&format!("GRANT {name}")).map_or(vec![], |(_, who, _)| who) }

/// Whether `list`, a GRANT's privileges as written, has one of `words`.
fn any(list: &[String], words: &[&str]) -> bool { list.iter().any(|p| words.contains(&p.as_str())) }

/// Is the next word one of `kinds`, said of the name after it (`ON FUNCTION f`)? A table named so has TO, FROM or a comma after it.
fn of_kind(w: &Words, kinds: &[&str]) -> bool {
    let named = matches!(w.0.iter().rev().nth(1), Some(W::Word(x, quoted)) if *quoted || (x != "to" && x != "from"));
    named && w.peek_word().is_some_and(|k| kinds.contains(&k.as_str()))
}

/// A table's privileges, some of Postgres's more among them: TRUNCATE is DELETE's here, and a key to a table, a trigger and its upkeep a
/// superuser's. All of Postgres's are ALL.
pub(crate) fn of_a_table(mut list: Vec<String>, grant: bool) -> Result<Vec<String>> {
    let has = |p: &str| list.iter().any(|x| x == p);
    if ["select", "insert", "update", "delete", "truncate", "references", "trigger"].iter().all(|p| has(p)) {
        return Ok(vec!["all".into()]);
    }
    if has("truncate") && !has("delete") {
        return refused("TRUNCATE: whoever may DELETE a table's rows may TRUNCATE it: write DELETE");
    }
    if grant && any(&list, &["references", "trigger", "maintain"]) {
        return refused("REFERENCES, TRIGGER, MAINTAIN: only a superuser makes keys and triggers, and sees to a table's files: leave them out, or write ALL");
    }
    list.retain(|p| !["truncate", "references", "trigger", "maintain"].contains(&p.as_str())); // (a REVOKE of what nobody has)
    Ok(list)
}

/// Reads past `(…)`, where one is next, whatever is in it.
fn past_brackets(w: &mut Words) -> Result<()> {
    let mut deep = usize::from(w.sym('('));
    while deep > 0 {
        match w.next() {
            Some(W::Sym('(')) => deep += 1,
            Some(W::Sym(')')) => deep -= 1,
            Some(_) => {}
            None => return Err(coded("42601", "expected ) after the arguments")),
        }
    }
    Ok(())
}

/// What nobody is granted: every user calls a function, and it does what its caller may.
const FOR_ALL: &str = "every user may call a function, which reads and writes what its caller may, and use a type or a language";

/// `EXECUTE ON FUNCTION f(int), …`, `ON ALL FUNCTIONS IN SCHEMA s`, `USAGE ON TYPE t` and `LANGUAGE l`: every user has these.
fn for_all(w: &mut Words, list: &[String], grant: bool) -> Result<Option<Standing>> {
    let every = [["ALL", "FUNCTIONS"], ["ALL", "PROCEDURES"], ["ALL", "ROUTINES"]].iter().any(|k| w.begins(k));
    let function = of_kind(w, &["function", "procedure", "routine"]);
    if !(every || function) && !of_kind(w, &["type", "domain", "language"]) {
        return Ok(None);
    }
    let its = if every || function { "execute" } else { "usage" };
    ensure!(list.iter().all(|p| p == its || p == "all"), "the privilege there is {}", its.to_uppercase());
    if !grant {
        return refused(format!("{FOR_ALL}: that can't be taken back, so leave the statement out"));
    }
    let mut s = Standing { grant, said: Some(FOR_ALL.into()), ..Default::default() };
    w.next();
    if every {
        w.next();
        w.expect_all(&["in", "schema"])?;
        s.schemas = w.names()?;
    } else {
        loop {
            let name = w.name()?;
            past_brackets(w)?; // (its arguments' types: a function has one form)
            if function {
                s.functions.push(name);
            }
            if !w.sym(',') {
                break;
            }
        }
    }
    s.who = grantees(w, grant)?;
    Ok(Some(s))
}

/// A GRANT's or a REVOKE's words past its ON, where they are Postgres's of a schema, a database or a sequence and change nothing here. None, with
/// nothing read: a grant to keep.
pub(crate) fn standing(w: &mut Words, list: &[String], grant: bool) -> Result<Option<Standing>> {
    let makes = |what: &str| refused(format!("{what}: only a superuser makes tables, schemas and databases here (ALTER USER u SUPERUSER); GRANT ALL ON ALL TABLES TO u gives a user every table's rows to read and write"));
    let seen = |s: Standing, w: &mut Words| Ok(Some(Standing { grant, who: grantees(w, grant)?, ..s }));
    if let Some(all) = for_all(w, list, grant)? {
        return Ok(Some(all));
    }
    if w.begins(&["SCHEMA"]) && any(list, &["usage", "create"]) {
        ensure!(list.iter().all(|p| ["usage", "create"].contains(&p.as_str())), "a schema's own privileges are USAGE and CREATE, and its tables' SELECT, INSERT, UPDATE, DELETE and ALL: a GRANT for each");
        if grant && any(list, &["create"]) {
            return makes("CREATE on a schema");
        }
        w.next();
        let schemas = w.names()?;
        let usage = any(list, &["usage"]);
        let said = (grant && usage).then(|| "a user sees a schema by its rights on the tables there: USAGE on the schema gives no more".to_string());
        return seen(Standing { schemas, said, by_tables: usage && !grant, ..Default::default() }, w);
    }
    if w.begins(&["DATABASE"]) && any(list, &["connect", "temporary", "temp", "create", "all"]) {
        ensure!(list.iter().all(|p| ["connect", "temporary", "temp", "create", "all"].contains(&p.as_str())), "CLONE, APPLY and APPROVE on a database are a GRANT of their own, apart from Postgres's CONNECT, TEMPORARY and CREATE");
        if grant && any(list, &["create", "all"]) {
            return makes(if any(list, &["all"]) { "ALL on a database is its CREATE, CONNECT and TEMPORARY" } else { "CREATE on a database" });
        }
        w.next();
        let database = Some(crate::text::database(&w.name()?));
        let said = match (grant, list == ["create"]) {
            (true, _) => Some("every user may sign in, and make temporary tables: CONNECT and TEMPORARY give no more"),
            (false, true) => None, // (nobody but a superuser has it)
            (false, false) => Some("every user may still sign in, and sees only what it is granted: ALTER USER u NOLOGIN keeps one out"),
        };
        return seen(Standing { database, said: said.map(str::to_string), ..Default::default() }, w);
    }
    Ok(None)
}

/// The kind a grant on a sequence is on (`users::On::Object`), by the sequence's name or by `sequences_of` its schema.
pub(crate) const SEQUENCE: &str = "sequence";

/// What a grant on every sequence of `schema`, those made later too, is on.
pub(crate) fn sequences_of(schema: &str) -> String { format!("{schema}.*") }

/// The same as SQL says it: `SEQUENCE q`, or `ALL SEQUENCES IN SCHEMA s`.
pub(crate) fn sequence_said(name: &str) -> String {
    match name.strip_suffix(".*") {
        Some(s) => format!("ALL SEQUENCES IN SCHEMA {}", crate::objects::ident(s)),
        None => format!("SEQUENCE {}", crate::objects::name_sql(name)),
    }
}

/// A GRANT's or a REVOKE's `ON SEQUENCE a, b` or `ON ALL SEQUENCES IN SCHEMA s, …`: its privileges, and what they are on. None, with nothing
/// read: it is on something else.
pub(crate) fn on_sequences(w: &mut Words, list: &[String]) -> Result<Option<(Vec<Privilege>, Vec<String>)>> {
    let every = w.begins(&["ALL", "SEQUENCES"]);
    if !every && !of_kind(w, &["sequence"]) {
        return Ok(None);
    }
    ensure!(list.iter().all(|p| ["usage", "select", "update", "all"].contains(&p.as_str())), "a sequence's privileges are USAGE, SELECT, UPDATE and ALL");
    let privileges = match any(list, &["all"]) {
        true => vec![Privilege::Usage, Privilege::Select, Privilege::Update],
        false => list.iter().map(|p| Privilege::of(p)).collect(),
    };
    w.next();
    if every {
        w.next();
        w.expect_all(&["in", "schema"])?;
        return Ok(Some((privileges, w.names()?.iter().map(|s| sequences_of(s)).collect())));
    }
    let named = w.names()?;
    if let Some(n) = named.iter().find(|n| n.ends_with(".*")) {
        bail!(coded("42P01", format!("relation \"{n}\" does not exist")));
    }
    Ok(Some((privileges, named)))
}

/// What a grant on the sequences made later comes to.
const BY_TABLES: &str = "a sequence's numbers are for whoever may INSERT or UPDATE a table that takes them; those of one that no table takes from are given by GRANT USAGE ON ALL SEQUENCES IN SCHEMA s, for the ones made later too";

/// `ALTER DEFAULT PRIVILEGES [FOR ROLE r, …] [IN SCHEMA s, …] GRANT | REVOKE … ON TABLES | SEQUENCES | … TO | FROM …`: rights on what is made
/// later. A grant on a schema gives those here, so this one stands where its roles have it, and is refused with it where they don't. (Whoever makes
/// a table is a superuser: `FOR ROLE` tells nothing apart.)
pub(crate) fn defaults(w: &mut Words) -> Result<crate::write::Stmt> { Ok(crate::users::answered(default_rights(w).map(|standing| vec![Change::Stands(standing)]))) }

fn default_rights(w: &mut Words) -> Result<Standing> {
    w.expect_all(&["alter", "default", "privileges"])?;
    if w.is("for") {
        ensure!(w.is("role") || w.is("user"), "expected ROLE {}", w.near());
        w.names()?;
    }
    let mut s = Standing::default();
    if w.is("in") {
        w.expect("schema")?;
        s.schemas = w.names()?;
    }
    s.grant = w.is("grant");
    if !s.grant {
        w.expect("revoke")?;
    }
    let mut list = vec![];
    loop {
        list.push(w.name()?);
        w.is("privileges"); // (ALL PRIVILEGES)
        if !w.sym(',') {
            break;
        }
    }
    w.expect("on")?;
    match w.next().map(|k| k.word()).as_deref() {
        Some("tables") => s.later = crate::users::of_tables(&of_a_table(list, s.grant)?)?,
        Some("sequences") => {
            (s.sequences, s.by_tables) = (true, !s.grant);
            s.said = s.grant.then(|| BY_TABLES.to_string());
        }
        Some("schemas") if any(&list, &["create", "all"]) && s.grant => return refused("CREATE on schemas: only a superuser makes tables here (ALTER USER u SUPERUSER)"),
        Some("functions" | "routines" | "types" | "schemas") if s.grant => s.said = Some(format!("{FOR_ALL}, and see a schema by its rights on the tables there")),
        Some("functions" | "routines" | "types" | "schemas") => return refused(format!("{FOR_ALL}: that can't be taken back, so leave the statement out")),
        _ => anyhow::bail!("expected TABLES, SEQUENCES, FUNCTIONS, TYPES or SCHEMAS"),
    }
    s.who = grantees(w, s.grant)?;
    Ok(s)
}

impl Standing {
    /// Leader: what the statement says, looked up, is so; or why it isn't, and what makes it so.
    pub(crate) async fn so(self, lake: &Lake) -> Result<Value> {
        let here = crate::ddl::lake_name(lake);
        if let Some(d) = self.database.as_ref().filter(|d| **d != here) {
            return refused(format!("this is the database {here}: GRANT … ON DATABASE {d} is run on {d}"));
        }
        let made = crate::ddl::schemas(lake).await?;
        for s in &self.schemas {
            ensure!(made.contains(s), coded("3F000", format!("no schema {s}")));
        }
        for f in &self.functions {
            let missing = || coded("42883", format!("function {f} does not exist"));
            let local = crate::ddl::local(lake, f).ok_or_else(missing)?;
            ensure!(crate::routines::listed(lake).await?.contains_key(&local), missing());
        }
        let verb = if self.grant { ("GRANT", "TO") } else { ("REVOKE", "FROM") };
        let on = |schemas: &[String]| if schemas.is_empty() { "ALL TABLES".to_string() } else { format!("SCHEMA {}", schemas.join(", ")) };
        for who in &self.who {
            let u = crate::users::grantee(lake, who).await?;
            let there = || if self.schemas.is_empty() { held(&u, &On::Lake) } else { self.schemas.iter().any(|s| held(&u, &On::Schema(s.clone()))) };
            if self.by_tables && there() {
                return refused(format!("{who} still has rights on tables there, and with them what this takes back: REVOKE ALL ON {} FROM {who} first, and REVOKE ALL ON t FROM {who} for a table it was granted by name", on(&self.schemas)));
            }
            // (a grant on every sequence of a schema is for those made later too)
            let of_later = |s: &str| u.grants.iter().any(|g| matches!(&g.on, On::Object { kind, name } if kind == SEQUENCE && *name == sequences_of(s)));
            if let Some(s) = made.iter().find(|s| self.sequences && !self.grant && (self.schemas.is_empty() || self.schemas.contains(s)) && of_later(s)) {
                return refused(format!("{who} has rights on the sequences made later by its grant on every one there: REVOKE ALL ON ALL SEQUENCES IN SCHEMA {s} FROM {who} takes back both"));
            }
            let has = |p: &Privilege| later(&u, p, &self.schemas, self.grant);
            if if self.grant { !self.later.iter().all(has) } else { self.later.iter().any(has) } {
                let privileges = self.later.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(", ");
                let what = format!("{} {privileges} ON {} {} {who}", verb.0, on(&self.schemas), verb.1);
                return refused(match self.grant {
                    true => format!("a grant on a schema is for the tables made later too, and there is none for those alone: {what} gives {who} both"),
                    false => format!("{who} has rights on the tables made later by its grant on every table: {what} takes back both"),
                });
            }
        }
        let said = self.said.or_else(|| (self.grant && !self.later.is_empty()).then(|| "its grant on every table there is for those made later too: there was nothing to add".to_string()));
        let mut out = j!({ if self.grant { "granted" } else { "revoked" }: [], if self.grant { "to" } else { "from" }: self.who });
        if let Some(said) = said {
            out["notice"] = said.into();
        }
        Ok(out)
    }
}

/// The schema of a table or a sequence, as the catalog names it.
pub(crate) fn schema_of(name: &str) -> &str { name.rsplit_once('.').map_or(crate::text::PUBLIC, |(s, _)| s) }

/// Whether a grant on `a` and one on `b` are of a table both are for (a table, a schema's tables or every table), or of a sequence.
fn meet(a: &On, b: &On) -> bool {
    match (a, b) {
        (On::Lake, On::Lake | On::Schema(_) | On::Table(_)) | (On::Schema(_) | On::Table(_), On::Lake) => true,
        (On::Table(a), On::Table(b)) | (On::Schema(a), On::Schema(b)) => a == b,
        (On::Table(t), On::Schema(s)) | (On::Schema(s), On::Table(t)) => schema_of(t) == s,
        (On::Object { kind, name: a }, On::Object { kind: of, name: b }) if kind == SEQUENCE && of == SEQUENCE => a == b || *a == sequences_of(schema_of(b)) || *b == sequences_of(schema_of(a)),
        _ => false,
    }
}

/// Whether `u` itself has a right on a table that `on` is for, whatever its rows and columns.
fn held(u: &User, on: &On) -> bool { u.grants.iter().any(|g| g.privilege.of_tables() && meet(&g.on, on)) }

/// What a GRANT of ALL on a schema comes to, told with it: in Postgres it is USAGE and CREATE, and gives no row of a table.
pub(crate) fn all_of_a_schema(who: &[String]) -> Standing {
    let said = "ALL on a schema is SELECT, INSERT, UPDATE and DELETE on its tables, those made later too (in Postgres it is USAGE and CREATE)";
    Standing { grant: true, who: who.to_vec(), said: Some(said.into()), ..Default::default() }
}

/// The tables that give what a grant on `on` gives, too: a sequence's numbers are for whoever may write one that takes them.
pub(crate) async fn gives(lake: &Lake, on: &On) -> Result<Vec<On>> {
    Ok(match on {
        On::Object { kind, name } if kind == SEQUENCE => match name.strip_suffix(".*") {
            Some(s) => vec![On::Schema(s.to_string())],
            None => crate::seq::tables(lake, name).await?.into_iter().map(On::Table).collect(),
        },
        _ => vec![],
    })
}

/// What `who` still has of `privileges` where a REVOKE of them on `on` was, by a grant on a table of that schema, or on the schema or
/// every table that this one is in: a grant is taken back as it was given. A sequence's (`given`, as `gives` has it) the same, and by
/// a table's: `nextval` for whoever may INSERT or UPDATE there, `setval` for UPDATE, its last value for any right (`seq::moved_by`).
pub(crate) fn left(u: &User, who: &str, privileges: &[Privilege], on: &On, given: &[On]) -> Option<String> {
    use Privilege::{Insert, Update, Usage};
    let sequence = matches!(on, On::Object { .. });
    let same = |p: &Privilege| privileges.contains(p) || sequence && *p == Update && privileges.contains(&Usage);
    let of_its_own = |g: &Grant| (g.privilege.of_tables() || sequence) && same(&g.privilege) && g.on != *on && meet(&g.on, on);
    let of_a_table = |g: &Grant| {
        g.privilege.of_tables() && given.iter().any(|t| meet(&g.on, t)) && privileges.iter().any(|p| match p {
            Usage => matches!(g.privilege, Insert | Update),
            Update => g.privilege == Update,
            _ => true,
        })
    };
    let mut ons: Vec<&On> = vec![];
    for g in u.grants.iter().filter(|g| of_its_own(g) || of_a_table(g)) {
        if !ons.contains(&&g.on) {
            ons.push(&g.on);
        }
    }
    let said = |on: &&On| match on {
        On::Table(t) => format!("ON {t}"),
        On::Schema(s) => format!("ON SCHEMA {s}"),
        On::Object { name, .. } => format!("ON {}", sequence_said(name)),
        _ => "ON ALL TABLES".into(),
    };
    let first = ons.iter().take(3).map(said).collect::<Vec<_>>().join(", ");
    let more = if ons.len() > 3 { format!(" and {} more", ons.len() - 3) } else { String::new() };
    (!ons.is_empty()).then(|| format!("{who} still has rights there by a grant {first}{more}: a REVOKE takes back a grant on what it was given on"))
}

/// Is `sql`, a GRANT or a REVOKE, one that changes nothing that is kept (`Standing`)? A project that no longer says one has nothing to take back.
pub(crate) fn keeps_nothing(sql: &str) -> bool {
    matches!(crate::write::parse(sql), Some(crate::write::Stmt::Ddl(all)) if all.iter().all(|d| matches!(d, crate::ddl::Ddl::Users(Change::Stands(_)))))
}

/// Whether `u` itself has `p` on every table that will be made: in the lake, or in `schemas`, each of them (`all`) or one.
fn later(u: &User, p: &Privilege, schemas: &[String], all: bool) -> bool {
    let has = |on: &On| u.grants.iter().any(|g| g.privilege == *p && g.rows.is_none() && g.columns.is_empty() && g.on == *on);
    let of = |s: &String| has(&On::Schema(s.clone()));
    has(&On::Lake) || (!schemas.is_empty() && if all { schemas.iter().all(of) } else { schemas.iter().any(of) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write::Stmt;

    /// What a statement answers at a leader: its notice (nothing said: ""), or its code and words.
    async fn told(lake: &Lake, sql: &str) -> std::result::Result<String, String> {
        let words = |e: anyhow::Error| format!("{}: {}", crate::codes::of(&e), crate::ext::said(&e));
        match crate::write::parse(sql) {
            Some(Stmt::Ddl(ds)) => {
                let mut said = String::new();
                for d in ds {
                    let out = crate::ddl::apply(lake, d, &crate::auth::Principal::node()).await.map_err(words)?;
                    said = out["notice"].as_str().unwrap_or_default().to_string();
                }
                Ok(said)
            }
            Some(Stmt::Refused(code, why)) => Err(format!("{code}: {why}")),
            Some(Stmt::Invalid(why)) => Err(words(crate::write::unread(&why))),
            _ => panic!("{sql}: not a statement about users"),
        }
    }

    async fn lake() -> Result<std::sync::Arc<Lake>> {
        let lake = Lake::open(&format!("memory://roles-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        for q in ["q", "alone"] {
            crate::seq::made(&lake, q).await?;
        }
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]], "defaults": {"k": "nextval('q')"}}"#).await?;
        crate::write::create_table(&lake, "u", r#"{"columns": [["k", "Int64"]]}"#).await?;
        for sql in ["CREATE SCHEMA s", "CREATE FUNCTION f(a INT) RETURNS INT RETURN a + 1", "CREATE ROLE r", "CREATE ROLE r2"] {
            told(&lake, sql).await.map_err(anyhow::Error::msg)?;
        }
        Ok(lake)
    }

    async fn grants(lake: &Lake, who: &str) -> Vec<String> {
        let u: User = lake.cat.get(&format!("u/{who}")).await.unwrap().expect("a role");
        u.grants.iter().map(|g| format!("{} {:?}", g.privilege, g.on)).collect()
    }

    /// Invariant 676: a statement of Postgres's that gives nothing here says so, and one that takes back what a user still has is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grant_that_gives_nothing_says_so_and_a_revoke_of_what_stands_is_refused() -> Result<()> {
        let lake = lake().await?;
        let db = crate::ddl::lake_name(&lake);
        for (sql, said) in [
            ("GRANT USAGE ON SCHEMA public, s TO r", "a user sees a schema by its rights"),
            ("GRANT USAGE ON SCHEMA public TO GROUP r GRANTED BY pondra", "a user sees a schema by its rights"),
            (&format!("GRANT CONNECT, TEMPORARY ON DATABASE {db} TO r"), "every user may sign in"),
            ("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO r", "a sequence's numbers are for whoever"),
            ("GRANT EXECUTE ON FUNCTION f(int, numeric(10, 2)), public.f TO r", "every user may call a function"),
            ("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO r", "every user may call a function"),
            ("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO r", "every user may call a function"),
            ("GRANT USAGE ON LANGUAGE plpgsql TO r", "every user may call a function"),
            // (nobody has what these take back: nothing to say)
            ("REVOKE CREATE ON SCHEMA public FROM PUBLIC", ""),
            ("REVOKE USAGE ON SCHEMA public FROM r CASCADE", ""),
            ("REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM r", ""),
            (&format!("REVOKE ALL ON DATABASE {db} FROM PUBLIC"), "every user may still sign in"),
        ] {
            let got = told(&lake, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(got.starts_with(said) && got.is_empty() == said.is_empty(), "{sql}: {got}");
        }
        assert!(grants(&lake, "r").await.is_empty(), "none of them is a right to keep");
        for (sql, said) in [
            ("GRANT CREATE ON SCHEMA public TO r", "0A000: CREATE on a schema: only a superuser"),
            (&format!("GRANT ALL PRIVILEGES ON DATABASE {db} TO r"), "0A000: ALL on a database is its CREATE"),
            ("GRANT CONNECT ON DATABASE elsewhere TO r", "0A000: this is the database"),
            ("GRANT USAGE ON SCHEMA nowhere TO r", "3F000: no schema nowhere"),
            ("GRANT USAGE ON SCHEMA public TO nobody", "42704: no user or role nobody"),
            ("GRANT SELECT ON t TO r WITH GRANT OPTION", "0A000: WITH GRANT OPTION"),
            ("REVOKE ALL ON FUNCTION f(int) FROM PUBLIC", "0A000: every user may call a function"),
            ("GRANT EXECUTE ON FUNCTION g(int) TO r", "42883: function g does not exist"),
            ("GRANT USAGE ON SEQUENCE nowhere TO r", "42P01"),
            ("GRANT USAGE ON ALL SEQUENCES IN SCHEMA nowhere TO r", "3F000: no schema nowhere"),
            ("GRANT USAGE ON SEQUENCE \"s.*\" TO r", "42P01"),
            ("GRANT INSERT ON SEQUENCE q TO r", "42601: a sequence's privileges are USAGE, SELECT, UPDATE and ALL"),
            ("GRANT TRUNCATE ON t TO r", "0A000: TRUNCATE: whoever may DELETE"),
            ("GRANT SELECT, REFERENCES ON t TO r", "0A000: REFERENCES, TRIGGER, MAINTAIN: only a superuser"),
            ("GRANT r TO r2 WITH ADMIN OPTION", "0A000: WITH GRANT OPTION"),
            ("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO r", "0A000: a grant on a schema is for the tables made later too, and there is none for those alone: GRANT SELECT ON SCHEMA public TO r"),
        ] {
            let got = told(&lake, sql).await.expect_err(sql);
            assert!(got.starts_with(said), "{sql}: {got}");
        }
        // All of a database takes back what is kept of it, and all of a schema says what it gives.
        told(&lake, &format!("GRANT CLONE, APPLY ON DATABASE {db} TO r")).await.map_err(anyhow::Error::msg)?;
        assert!(told(&lake, &format!("REVOKE ALL PRIVILEGES ON DATABASE {db} FROM r")).await.is_ok_and(|s| s.starts_with("every user may still sign in")));
        assert!(grants(&lake, "r").await.is_empty());
        assert!(told(&lake, "GRANT ALL ON SCHEMA s TO r").await.is_ok_and(|s| s.starts_with("ALL on a schema is SELECT, INSERT, UPDATE and DELETE")));
        assert_eq!(grants(&lake, "r").await.len(), 4);
        told(&lake, "REVOKE ALL ON SCHEMA s FROM r").await.map_err(anyhow::Error::msg)?;
        // A right on one table there: the schema is seen by it, and the sequence read, so neither is taken back while it stands.
        told(&lake, "GRANT SELECT ON t TO r").await.map_err(anyhow::Error::msg)?;
        for sql in ["REVOKE USAGE ON SCHEMA public FROM r", "ALTER DEFAULT PRIVILEGES REVOKE ALL ON SEQUENCES FROM r"] {
            let got = told(&lake, sql).await.expect_err(sql);
            assert!(got.starts_with("0A000: r still has rights on tables there"), "{sql}: {got}");
        }
        assert_eq!(told(&lake, "REVOKE USAGE ON SCHEMA s FROM r").await, Ok(String::new()), "it has none in s");
        // A grant on the schema is what default privileges ask for; taken back alone they'd still stand.
        told(&lake, "GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO r").await.map_err(anyhow::Error::msg)?;
        let held = grants(&lake, "r").await;
        assert!(told(&lake, "ALTER DEFAULT PRIVILEGES FOR ROLE pondra IN SCHEMA public GRANT SELECT ON TABLES TO r").await.is_ok_and(|s| s.starts_with("its grant on every table there")));
        for sql in ["ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, DELETE ON TABLES TO r", "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO r", "ALTER DEFAULT PRIVILEGES IN SCHEMA public, s GRANT SELECT ON TABLES TO r",
            "ALTER DEFAULT PRIVILEGES IN SCHEMA s, public REVOKE INSERT ON TABLES FROM r"] {
            let got = told(&lake, sql).await.expect_err(sql);
            assert!(got.starts_with("0A000"), "{sql}: {got}");
        }
        assert_eq!(told(&lake, "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE DELETE ON TABLES FROM r").await, Ok(String::new()));
        assert_eq!(grants(&lake, "r").await, held, "none of them changed a right");
        // A REVOKE takes back a grant on what it was given on, and says which others still stand.
        let still = told(&lake, "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM r").await;
        assert_eq!(still, Ok("r still has rights there by a grant ON t: a REVOKE takes back a grant on what it was given on".into()));
        assert!(told(&lake, "REVOKE INSERT ON t, u FROM r").await.is_ok_and(|s| s.matches("by a grant ON SCHEMA public").count() == 1));
        told(&lake, "REVOKE INSERT ON SCHEMA public FROM r").await.map_err(anyhow::Error::msg)?;
        assert_eq!(told(&lake, "REVOKE ALL ON t FROM r").await, Ok(String::new()));
        assert!(grants(&lake, "r").await.is_empty());
        assert!(keeps_nothing("GRANT USAGE ON SCHEMA public TO r") && !keeps_nothing("GRANT SELECT ON t TO r") && !keeps_nothing("SELECT 1"));
        crate::memory_lake::forget_memory(&lake.url);
        Ok(())
    }

    /// A grant on a sequence is kept, by its name or for every one of a schema's, and what a REVOKE leaves of it is told: by the other
    /// of the two, and by a right on a table that takes the numbers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grant_on_a_sequence_is_kept_and_what_a_revoke_leaves_is_told() -> Result<()> {
        let lake = lake().await?;
        let went = |sql: &'static str| { let lake = lake.clone(); async move { told(&lake, sql).await } };
        let on = |p: &str, name: &str| format!("{p} Object {{ kind: \"sequence\", name: \"{name}\" }}");
        for sql in ["GRANT USAGE, SELECT ON SEQUENCE alone, public.q TO r", "GRANT ALL ON ALL SEQUENCES IN SCHEMA s TO r"] {
            assert_eq!(went(sql).await, Ok(String::new()), "{sql}");
        }
        assert_eq!(grants(&lake, "r").await, [on("USAGE", "alone"), on("SELECT", "alone"), on("USAGE", "q"), on("SELECT", "q"), on("USAGE", "s.*"), on("SELECT", "s.*"), on("UPDATE", "s.*")]);
        assert_eq!(went("REVOKE ALL ON ALL SEQUENCES IN SCHEMA s FROM r").await, Ok(String::new()));
        went("GRANT UPDATE ON ALL SEQUENCES IN SCHEMA public TO r").await.map_err(anyhow::Error::msg)?;
        let still = |by: &str| Ok(format!("r still has rights there by a grant {by}: a REVOKE takes back a grant on what it was given on"));
        assert_eq!(went("REVOKE USAGE ON SEQUENCE alone FROM r").await, still("ON ALL SEQUENCES IN SCHEMA public"), "whoever may set it takes its numbers");
        assert_eq!(went("REVOKE SELECT ON SEQUENCE alone FROM r").await, Ok(String::new()));
        assert_eq!(went("REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM r").await, still("ON SEQUENCE q"));
        // (q numbers t's rows)
        went("GRANT SELECT ON t TO r").await.map_err(anyhow::Error::msg)?;
        assert_eq!(went("REVOKE USAGE ON SEQUENCE q FROM r").await, Ok(String::new()), "whoever only reads t takes no number");
        assert_eq!(went("REVOKE SELECT ON SEQUENCE q FROM r").await, still("ON t"));
        went("GRANT INSERT ON SCHEMA public TO r").await.map_err(anyhow::Error::msg)?;
        assert_eq!(went("REVOKE USAGE ON SEQUENCE q FROM r").await, still("ON SCHEMA public"));
        assert_eq!(went("REVOKE USAGE ON SEQUENCE alone FROM r").await, Ok(String::new()), "no table takes its numbers");
        // (one for the sequences made later is what a grant on every one there is)
        went("GRANT USAGE ON ALL SEQUENCES IN SCHEMA s TO r").await.map_err(anyhow::Error::msg)?;
        let later = went("ALTER DEFAULT PRIVILEGES IN SCHEMA s REVOKE USAGE ON SEQUENCES FROM r").await;
        assert!(later.as_ref().is_err_and(|e| e.starts_with("0A000: r has rights on the sequences made later")), "{later:?}");
        crate::memory_lake::forget_memory(&lake.url);
        Ok(())
    }

    /// One statement's several tables, schemas or roles are granted, or dropped, together: a name that isn't there leaves the others as they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grant_on_several_tables_is_made_of_all_or_of_none() -> Result<()> {
        let lake = lake().await?;
        let went = |sql: &'static str| { let lake = lake.clone(); async move { told(&lake, sql).await } };
        assert_eq!(went("GRANT SELECT ON t, nowhere TO r").await, Err("42P01: no table or view nowhere".into()));
        assert!(grants(&lake, "r").await.is_empty());
        went("GRANT SELECT, INSERT ON TABLE t, u TO r, r2").await.map_err(anyhow::Error::msg)?;
        assert_eq!(grants(&lake, "r2").await, ["SELECT Table(\"t\")", "INSERT Table(\"t\")", "SELECT Table(\"u\")", "INSERT Table(\"u\")"]);
        went("REVOKE INSERT ON t, u FROM r").await.map_err(anyhow::Error::msg)?;
        assert_eq!(grants(&lake, "r").await, ["SELECT Table(\"t\")", "SELECT Table(\"u\")"]);
        // (all of Postgres's privileges on a table are ALL)
        went("GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON u TO r2").await.map_err(anyhow::Error::msg)?;
        assert_eq!(grants(&lake, "r2").await.len(), 6);
        went("REVOKE UPDATE, DELETE, TRUNCATE, REFERENCES ON u FROM r2").await.map_err(anyhow::Error::msg)?;
        assert_eq!(grants(&lake, "r2").await.len(), 4);
        went("GRANT SELECT ON ALL TABLES IN SCHEMA s, public TO r").await.map_err(anyhow::Error::msg)?;
        assert_eq!(grants(&lake, "r").await[2..], ["SELECT Schema(\"s\")", "SELECT Schema(\"public\")"]);
        assert_eq!(went("CREATE ROLE r3 IN ROLE nobody").await.unwrap_err().get(..5), Some("42704"));
        assert_eq!(went("DROP ROLE r2, r3").await, Err("42704: no user or role r3".into()), "r3 wasn't made");
        went("CREATE ROLE r3 IN ROLE r, r2").await.map_err(anyhow::Error::msg)?;
        assert_eq!(lake.cat.get::<User>("u/r3").await?.expect("r3").roles, ["r", "r2"]);
        // (a role that is there is left as it is, its memberships too)
        went("CREATE ROLE r3").await.expect_err("made already");
        went("CREATE ROLE IF NOT EXISTS r2 IN ROLE r").await.map_err(anyhow::Error::msg)?;
        assert!(lake.cat.get::<User>("u/r2").await?.expect("r2").roles.is_empty());
        went("DROP ROLE r2, r3, r2").await.map_err(anyhow::Error::msg)?;
        assert!(lake.cat.get::<User>("u/r2").await?.is_none() && lake.cat.get::<User>("u/r").await?.is_some());
        crate::memory_lake::forget_memory(&lake.url);
        Ok(())
    }

    /// The words `pg_dumpall`, pgAdmin and most scripts write on a role: read where they are so here, refused where they aren't, and a password
    /// comes as its verifier.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_is_made_with_postgress_words() -> Result<()> {
        let lake = lake().await?;
        let went = |sql: String| { let lake = lake.clone(); async move { told(&lake, &sql).await } };
        went("CREATE ROLE ann WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS CONNECTION LIMIT -1 ENCRYPTED PASSWORD 'long enough' VALID UNTIL 'infinity'".into()).await.map_err(anyhow::Error::msg)?;
        let ann: User = lake.cat.get("u/ann").await?.expect("ann");
        assert!(ann.login && !ann.superuser && ann.verifier.is_some_and(|v| v.matches("long enough")));
        went("ALTER ROLE ann NOCREATEDB".into()).await.map_err(anyhow::Error::msg)?;
        // (Postgres 16's own of the password `long enough`, as pg_dumpall writes it)
        went(format!("ALTER ROLE r WITH LOGIN PASSWORD '{PG16}'")).await.map_err(anyhow::Error::msg)?;
        let r: User = lake.cat.get("u/r").await?.expect("r");
        assert!(r.verifier.as_ref().is_some_and(|v| v.matches("long enough") && !v.matches(PG16)), "the password signs in, not its verifier");
        for (sql, said) in [
            ("CREATE ROLE x CREATEDB", "0A000: CREATEDB: only a superuser"),
            ("CREATE ROLE x NOINHERIT", "0A000: NOINHERIT"),
            ("CREATE ROLE x CONNECTION LIMIT 5", "0A000: CONNECTION LIMIT"),
            ("CREATE USER x PASSWORD 'long enough' VALID UNTIL '2030-01-01'", "0A000: VALID UNTIL"),
            ("CREATE USER x PASSWORD 'md5a3556571e93b0d20722ba62be61e8c2d'", "0A000: an MD5"),
            ("CREATE USER x PASSWORD 'SCRAM-SHA-256$4096:abcd'", "22023: a SCRAM-SHA-256 verifier"),
            ("CREATE ROLE x FLIES", "42601: expected PASSWORD"),
            ("CREATE ROLE x ENCRYPTED 'hunter2secret'", "42601: expected PASSWORD near a text in quotes"), // (never which: errors are logged)
            ("GRANT SELECT ON t TO", "42601"),
        ] {
            let got = went(sql.into()).await.expect_err(sql);
            assert!(got.starts_with(said), "{sql}: {got}");
        }
        assert!(lake.cat.get::<User>("u/x").await?.is_none());
        crate::memory_lake::forget_memory(&lake.url);
        Ok(())
    }

    const PG16: &str = "SCRAM-SHA-256$4096:gY9eIZYDnOIE4x170Tecbg==$y95peuTdXbRfoHg3lMEyDiu8mLhcoZ01pD6IUXbO4N8=:IovifLvGPFB5ORm4SGRytvbvkL1yZfdHREOVHmNuuLc=";
}
