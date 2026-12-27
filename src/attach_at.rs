//! A database as it was at a moment, attached under a name of its own (V4 of the views design, his yes 12-02):
//! `ATTACH shop AS shop_nov1 AT (TIMESTAMP => '2026-11-01')`. `shop` is this database, by its name, or one attached
//! here. The moment is worked out once, when it is attached (VERSION is shop's own commit; OFFSET, seconds before
//! then; a moment still to come is refused), and kept in the attachment (`ddl::Attachment::at`).
//!
//! Nothing is opened for it. A statement that names `shop_nov1.t` reads `shop.t AT (…)` at that moment (`past.rs`):
//! each table and view it names there (`query::session_reading`), by the grants that read `shop.t`. A table made after
//! the moment isn't there. Nothing is written into it (25006), and no session switches to it: it is a database by its
//! name, as an attached one is. DETACH lets it go; shop itself is untouched.

use crate::ddl::{attachment_key, Attachment};
use crate::past_names::Spec;
use crate::store::{json, Lake};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};

/// The moment a database attached at one stands at.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Moment {
    /// The database it is, by its name here: this one's own, or one attached.
    pub of: String,
    pub when: When,
    /// The URL of the database it is when attached: another database attached under the same name is not it, and a read
    /// at the moment refuses (`query::session_reading`). Empty for a moment attached before this was kept: not checked.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
}

/// A commit of that database, or a time (microseconds since 1970, UTC).
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum When {
    Version(i64),
    Time(i64),
}

impl Moment {
    /// As AT says it: `VERSION => 5`, `TIMESTAMP => '2026-11-01T00:00:00.000000Z'` (to the microsecond).
    pub fn said(&self) -> String {
        match self.when {
            When::Version(n) => format!("VERSION => {n}"),
            When::Time(us) => format!("TIMESTAMP => '{}'", time(us)),
        }
    }

    /// The name a session reads `name`, a table or view of `of` by its name there (`t`, `s.t`), under: `of.t AT (…)`'s
    /// (`past_names::Spec`). `home`: this database's name, whose own tables are named as they are here.
    pub(crate) fn read(&self, home: &str, name: &str) -> Result<String> {
        let table = if self.of == home { name.to_string() } else { format!("{}.{name}", self.of) };
        let (at, expr) = match self.when {
            When::Version(n) => ("version", n.to_string()),
            When::Time(us) => ("timestamp", format!("'{}'", time(us))),
        };
        Spec { table, at: at.into(), expr, within: None, query: None, moment: true }.name()
    }
}

fn time(us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(us).map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)).unwrap_or_default()
}

/// `ATTACH of AS name AT (at => expr)`, the leader's: the moment worked out, and kept under `name`.
pub async fn attach(lake: &Lake, name: &str, of: &str, at: &str, expr: &str, scope: &crate::rights::Scope) -> Result<Value> {
    crate::ddl::attachable(lake, name, false).await?;
    let asked = format!("ATTACH {of} AS {name} AT ({} => {expr})", at.to_uppercase());
    if let Some(m) = moment(lake, of).await? {
        return Err(crate::codes::coded("42809", format!("{asked}: {of} is {} as it was at {}; attach {} at another moment (ATTACH {} AS {name} AT (…))", m.of, m.said(), m.of, m.of)));
    }
    if crate::ext::is_attached(lake, of).await? {
        return Err(crate::codes::coded("0A000", format!("{asked}: {of} is another engine's tables, read as they are now; a Pondra database is read at a moment")));
    }
    let Some(there) = crate::ddl::database(lake, of).await? else {
        return Err(crate::codes::coded("3D000", format!("{asked}: no database {of} (this one is {}, and none is attached as {of})", crate::ddl::lake_name(lake))));
    };
    let when = crate::past::moment(lake, &asked, at, expr, scope).await?;
    match when {
        When::Version(n) => {
            let newest = there.visible();
            if n < 0 || n as u64 > newest {
                return Err(crate::codes::coded("22023", format!("{asked}: {of} has versions up to {newest}")));
            }
        }
        When::Time(us) => {
            if us > crate::log::now_us() as i64 {
                return Err(crate::codes::coded("22023", format!("{asked}: {} is still to come", time(us))));
            }
        }
    }
    let m = Moment { of: of.into(), when, url: there.url.clone() };
    if let Some(a) = lake.cat.get::<Attachment>(&attachment_key(name)).await? {
        ensure!(a.at.as_ref().is_some_and(|x| x.of == m.of && x.when == m.when), "{name} is attached already{}", a.at.map(|m| format!(", as {} at {}", m.of, m.said())).unwrap_or_else(|| format!(", to {}", a.dir)));
        return Ok(j!({"attached": name, "of": of, "at": m.said(), "unchanged": true}));
    }
    lake.cat.commit(vec![(attachment_key(name), json(&Attachment { object_id: Default::default(), dir: String::new(), read_only: true, endpoint: None, at: Some(m.clone()), agent: None, waiting: false }))], &[]).await?;
    Ok(j!({"attached": name, "of": of, "at": m.said(), "read_only": true}))
}

/// The moment `name` stands at, when it is a database attached at one.
pub async fn moment(lake: &Lake, name: &str) -> Result<Option<Moment>> {
    Ok(lake.cat.get::<Attachment>(&attachment_key(name)).await?.and_then(|a| a.at))
}

/// Every database attached at a moment here: (its name, its moment).
pub async fn all(lake: &Lake) -> Result<Vec<(String, Moment)>> {
    Ok(lake.cat.scan::<Attachment>("a/", "a0").await?.into_iter().filter_map(|(k, a)| Some((k[2..].to_string(), a.at?))).collect())
}

/// A statement that changes what it names, refused when that is in a database at a moment (`DROP TABLE nov1.t`, `ALTER TABLE
/// nov1.t …`): those name this database's objects, so it would be told there is no such table.
pub async fn into(lake: &Lake, d: &crate::ddl::Ddl) -> Result<()> {
    for name in crate::protect::objects_named(d) {
        if let Some((db, _)) = name.split_once('.') {
            if let Some(m) = moment(lake, db).await? {
                return Err(refused(db, &m));
            }
        }
    }
    Ok(())
}

/// What a write, or anything else that would change it or read it as a database of its own, is told.
pub fn refused(name: &str, m: &Moment) -> anyhow::Error {
    crate::codes::coded("25006", format!("{name} is {} as it was at {} (ATTACH … AT): read-only, its tables read by name ({name}.t); {}.t AT (…) reads another moment", m.of, m.said(), m.of))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moment_is_said_as_at_says_it_and_read_as_its_database_at_it() -> Result<()> {
        let m = Moment { of: "shop".into(), when: When::Time(1_764_547_200_123_456), url: String::new() };
        assert_eq!(m.said(), "TIMESTAMP => '2025-12-01T00:00:00.123456Z'");
        let spec = Spec::of(&m.read("shop", "s.t")?)?;
        assert_eq!((spec.table.as_str(), spec.at.as_str(), spec.expr.as_str()), ("s.t", "timestamp", "'2025-12-01T00:00:00.123456Z'"), "this database's own: named as here");
        let m = Moment { of: "shop".into(), when: When::Version(5), url: String::new() };
        let spec = Spec::of(&m.read("home", "t")?)?;
        assert_eq!((spec.table.as_str(), spec.at.as_str(), spec.expr.as_str(), m.said()), ("shop.t", "version", "5", "VERSION => 5".to_string()), "an attached one's: by its name");
        assert_eq!(serde_json::to_string(&m)?, r#"{"of":"shop","when":{"version":5}}"#);
        Ok(())
    }

    #[test]
    fn attach_at_is_read_as_its_own_statement() -> Result<()> {
        use crate::{ddl::Ddl, write::Stmt};
        let sql = "ATTACH shop AS Nov1 AT (TIMESTAMP => '2026-11-01');";
        assert!(!crate::dialect::parse(sql).1.contains(&"past_names.at"), "no `pondra_at` made of it");
        match crate::ext::read_attach(sql)? {
            Stmt::Ddl(d) => assert!(matches!(&d[..], [Ddl::AttachAt { name, of, at, expr }] if (name.as_str(), of.as_str(), at.as_str(), expr.as_str()) == ("nov1", "shop", "timestamp", "'2026-11-01'"))),
            _ => panic!("ATTACH … AT"),
        }
        match crate::ext::read_attach("ATTACH shop AS back AT (OFFSET => -60 * 60)")? {
            Stmt::Ddl(d) => assert!(matches!(&d[..], [Ddl::AttachAt { at, expr, .. }] if at == "offset" && expr == "-60 * 60")),
            _ => panic!("OFFSET"),
        }
        for refused in ["ATTACH shop AT (VERSION => 1)", "ATTACH shop AS x AT (SNAPSHOT => 1)", "ATTACH shop AS x AT (VERSION => 1) extra", "ATTACH 'dir' AS x AT (VERSION => 1)"] {
            assert!(matches!(crate::ext::read_attach(refused)?, Stmt::Invalid(_)), "{refused}");
        }
        Ok(())
    }
}
