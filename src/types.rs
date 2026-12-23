//! Enum types (round 34): `CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`, as Postgres and
//! DuckDB make them, and MySQL's `ENUM('a', 'b')` written as a column's type. A column of one holds
//! text in its files, so Delta and Iceberg readers and every client read it as a string, and every
//! door that writes rows refuses a value its labels don't list (`check`, from `rules::checks`:
//! Postgres's 22P02, the writer's alone). Each table keeps the labels of its enum columns
//! (its column's `labels`, `store::Col`), so a write's check reads nothing else; `ALTER TYPE … ADD VALUE` adds the
//! label to every table using the type, in the type's own commit. A label is never renamed or
//! taken out: rows keep the text they were written with, and files are never rewritten. Values
//! compare and sort as text, not in their labels' order (`array_position(enum_range(NULL::mood),
//! m)` is that order).
//!
//! A type is in a schema, under `ty/{schema.name}`; it is listed in `pondra.objects`, shown by
//! `SHOW CREATE TYPE`, described by `COMMENT ON TYPE`, and isn't dropped while a column uses it.
//! Postgres's catalog lists it as Postgres does (`pg_type`, `pg_enum`, the column's type and
//! `information_schema`: `pg_catalog.rs`), while the wire sends the values as text. Where SQL comes
//! in, a cast to it is a cast to text (a literal checked against its labels) and `enum_range`,
//! `enum_first` and `enum_last` are its labels (`pg_casts::rewrite`).
//!
//! `UUID`, `JSON`, `JSONB` and `VARCHAR(n)` are held as text too, as Delta, Spark, Snowflake and BigQuery hold one, and
//! how each keeps and refuses its values is `rules::typed`'s.
use crate::store::{json, table_key, Lake, TableMeta};
use crate::write::Stmt;
use anyhow::{ensure, Context, Result};
use datafusion::sql::sqlparser::ast;
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeMap;
use crate::pg_casts::quoted;
use crate::rules::create::{enum_labels, labelled, plain_moment, sql_type};
use crate::rules::typed::length;
use crate::rules::types::{add_label, exists, in_use, label_skipping, missing, skipping};

pub use crate::rules::types::Change;

pub fn key(name: &str) -> String { format!("ty/{name}") }

/// A type as the catalog keeps it: its labels, in order.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Type {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub labels: Vec<String>,
}

pub use crate::table_record::Enum;


/// `CREATE [OR REPLACE] TYPE`, `ALTER TYPE` and `DROP TYPE`: the statements section's entries' reader (`core_statements.rs`,
/// step 8 PR 8c2).
pub(crate) fn read(w: &mut crate::words::Words) -> Result<Stmt> {
    let verb = w.next().map(|v| v.word()).unwrap_or_default();
    // (a composite, a range or a type of C's is a kind that isn't kept, and no mistake as an enum written wrong is)
    let mut form = w.clone();
    let as_enum = w.0.windows(2).any(|two| two[1].word() == "as" && two[0].word() == "enum"); // (the next word is the last)
    let unkept = !as_enum && form.is("type") && form.name().is_ok();
    Ok(match crate::rules::types::read(&verb, w) {
        Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::Type(c)]),
        Err(why) if verb == "create" => Stmt::Refused(if unkept { "0A000" } else { "42601" }, why),
        Err(why) => Stmt::Invalid(why),
    })
}

/// Leader: carry one out, for `by` (who a dropped type's kept copy says dropped it).
pub async fn apply(lake: &Lake, c: Change, by: &str) -> Result<Value> {
    match c {
        Change::Create { name, labels, if_not_exists } => {
            let name = crate::ddl::new_name(lake, &name).await?;
            if lake.cat.get::<Type>(&key(&name)).await?.is_some() {
                ensure!(if_not_exists, exists(&name));
                return Ok(j!({"type": name, "exists": true, "notice": skipping(&name)}));
            }
            labelled(&labels)?;
            lake.cat.commit(vec![(key(&name), json(&Type { object_id: Default::default(), labels }))], &[]).await?;
            Ok(j!({"type": name}))
        }
        Change::Add { name, label, if_not_exists, before, after } => {
            let (name, mut t) = find(lake, &name).await?.with_context(|| missing(&name))?;
            if !add_label(&mut t.labels, &label, before.as_deref(), after.as_deref(), if_not_exists)? {
                return Ok(j!({"type": name, "unchanged": true, "notice": label_skipping(&label)}));
            }
            // (every table using it takes the label in the same commit: a write checks its own copy)
            let mut puts = vec![(key(&name), json(&t))];
            for (table, mut m) in users(lake, &name).await? {
                m.edit_enums(&name, |e| e.labels = t.labels.clone());
                puts.push((table_key(&table), json(&m)));
            }
            lake.cat.commit(puts, &[]).await?;
            Ok(j!({"type": name, "added": label}))
        }
        Change::Rename { name, to } => {
            let (name, t) = find(lake, &name).await?.with_context(|| missing(&name))?;
            let to = crate::ddl::new_name(lake, &crate::text::join(crate::text::split(&name).0, &to)).await?;
            ensure!(lake.cat.get::<Type>(&key(&to)).await?.is_none(), exists(&to));
            let mut puts = vec![(key(&to), json(&t))];
            for (table, mut m) in users(lake, &name).await? {
                m.edit_enums(&name, |e| e.of = Some(to.clone()));
                puts.push((table_key(&table), json(&m)));
            }
            lake.cat.commit(puts, &[key(&name)]).await?;
            Ok(j!({"type": name, "renamed": to}))
        }
        Change::Drop { names, if_exists } => {
            let mut gone = vec![];
            for n in names {
                let Some((n, _)) = find(lake, &n).await? else {
                    ensure!(if_exists, missing(&n));
                    continue;
                };
                // Every column that uses the type, named as table.column (SQL's names), for the same message
                // whichever way the drop was written.
                let mut using = vec![];
                for (table, m) in users(lake, &n).await? {
                    for c in m.list().columns.iter().filter(|c| uses(c, &n)) {
                        using.push(format!("{table}.{}", c.name));
                    }
                }
                in_use(&n, &using)?;
                gone.push(n);
            }
            let mut kept = vec![]; // (each kept to be undropped)
            for n in &gone {
                kept.extend(crate::undrop::aside(lake, "type", n, &[key(n)], by).await?);
            }
            lake.cat.commit(kept, &gone.iter().map(|n| key(n)).collect::<Vec<_>>()).await?;
            Ok(j!({"type": gone.first(), "dropped": gone}))
        }
    }
}

/// The type a name resolves to in this lake.
async fn find(lake: &Lake, name: &str) -> Result<Option<(String, Type)>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), "{name} is an attached lake's type: change it from a node of that lake");
    Ok(lake.cat.get::<Type>(&key(&local)).await?.map(|t| (local, t)))
}

/// The labels of the enum type `name` names in this lake, in order (`Host::enum_labels`); None when there is no such type.
pub(crate) async fn labels(lake: &Lake, name: &str) -> Option<Vec<String>> { find(lake, name).await.ok().flatten().map(|(_, t)| t.labels) }

/// The tables (their names and entries) with a column of this type, dropped columns aside.
async fn users(lake: &Lake, name: &str) -> Result<Vec<(String, TableMeta)>> {
    let all = crate::store::TABLES.all(&lake.cat).await?;
    Ok(all.into_iter().filter(|(_, m)| m.list().columns.iter().any(|c| uses(c, name))).collect())
}

/// Is this a live column of the enum type `name`?
fn uses(c: &crate::store::Col, name: &str) -> bool { !c.dropped && c.labels.as_ref().is_some_and(|e| e.of.as_deref() == Some(name)) }

/// A column's declared type, if it is an enum: `ENUM('a', 'b')`, or a type of this lake's.
pub async fn of(lake: &Lake, t: &ast::DataType) -> Result<Option<Enum>> {
    Ok(match t {
        ast::DataType::Enum(..) => enum_labels(t)?.map(|labels| Enum { of: None, labels }),
        ast::DataType::Custom(name, args) if args.is_empty() => {
            let name = crate::text::object(name);
            find(lake, &name).await?.map(|(of, t)| Enum { of: Some(of), labels: t.labels })
        }
        _ => None,
    })
}

/// A table's enum columns and its other SQL types' columns by SQL's names (`CREATE TABLE t LIKE
/// s`): none when it has none, or isn't this lake's table.
pub async fn of_table(lake: &Lake, name: &str) -> (BTreeMap<String, Enum>, BTreeMap<String, String>) {
    let Ok((None, local)) = crate::ddl::resolve(lake, name).await else { return Default::default() };
    match lake.cat.get::<TableMeta>(&table_key(&local)).await {
        Ok(Some(m)) => {
            let live = || m.list().columns.iter().filter(|c| !c.dropped);
            (live().filter_map(|c| Some((c.name.clone(), c.labels.clone()?))).collect(), live().filter_map(|c| Some((c.name.clone(), c.held.clone()?))).collect())
        }
        _ => Default::default(),
    }
}

/// A table's declared columns with every enum's, uuid's and VARCHAR(n)'s type said as text (what its files
/// hold), the enums by column, and the other SQL types by column (`sql_types`). A moment's (TIMESTAMP(p), TIME(p)) is
/// said as its plain type, which its rows are stored in and rounded to its places (`rules::create::plain_moment`).
pub async fn columns(lake: &Lake, cols: &[ast::ColumnDef]) -> Result<(Vec<ast::ColumnDef>, BTreeMap<String, Enum>, BTreeMap<String, String>)> {
    let (mut out, mut enums, mut sql_types) = (cols.to_vec(), BTreeMap::new(), BTreeMap::new());
    for c in out.iter_mut() {
        if let Some(e) = of(lake, &c.data_type).await? {
            enums.insert(crate::text::ident(&c.name), e);
            c.data_type = ast::DataType::Varchar(None);
        } else if let Some(t) = sql_type(&c.data_type)? {
            c.data_type = plain_moment(&t).unwrap_or(ast::DataType::Varchar(None));
            sql_types.insert(crate::text::ident(&c.name), t);
        }
    }
    Ok((out, enums, sql_types))
}

/// A column's type as SQL writes it (`SHOW CREATE`, `pondra.parts`): an enum's, `uuid`, a moment's as SQL reads it back
/// (`TIMESTAMP(3)`, `TIMESTAMP(2) WITH TIME ZONE`, `TIME(2)`), or what its Arrow type is (`objects::sql_type`), in the one
/// case every door gives a type in (`type_names`).
pub fn shown(c: &crate::store::Col) -> String {
    match (&c.labels, &c.held) {
        (Some(e), _) => e.sql(),
        (None, Some(t)) => match crate::type_names::places(t) {
            Some(("timestamptz", p)) => format!("TIMESTAMP({p}) WITH TIME ZONE"),
            Some((word, p)) => format!("{}({p})", word.to_uppercase()),
            None => t.to_lowercase(),
        },
        (None, None) => crate::objects::sql_type(&c.dtype),
    }
}

/// A column's declared type's one name where its Arrow type doesn't say it: an enum's type by its
/// name (an inline one `enum('a', 'b')`), a held one by `format_type`'s words (`type_names::declared`: `character varying(3)`, `uuid`); None for
/// any other column.
pub fn one_name(c: &crate::store::Col) -> Option<String> {
    match (&c.labels, &c.held) {
        (Some(e), _) => Some(e.of.as_deref().map_or_else(|| format!("enum({})", crate::table_record::quoted(&e.labels)), crate::kinds::name_sql)),
        (None, Some(t)) => Some(crate::type_names::declared(t)),
        (None, None) => None,
    }
}

/// The declared types of `name`'s columns where their Arrow types don't say them (`one_name`), by column: a session's
/// temporary table's, or a table's of the lake (or of a lake attached). Empty for a view, or a name with no table.
pub async fn declared_of(lake: &Lake, name: &str) -> std::collections::HashMap<String, String> {
    if let Some(cols) = crate::temp::columns_of(name) {
        return cols.into_iter().filter_map(|(c, held)| Some((c, crate::type_names::declared(held.as_deref()?)))).collect();
    }
    let Ok((other, local)) = crate::ddl::resolve(lake, name).await else { return Default::default() };
    match other.as_deref().unwrap_or(lake).cat.meta(&table_key(&local)).await {
        Ok(Some(m)) => m.list().columns.iter().filter_map(|c| Some((c.name.clone(), one_name(c)?))).collect(),
        _ => Default::default(),
    }
}

/// The type of each of `name`'s columns by the one name of its Arrow type (`type_names::named`), of the tables `declared_of`
/// tells of.
pub async fn types_of(lake: &Lake, name: &str) -> std::collections::HashMap<String, String> {
    let types = |m: &TableMeta| m.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.name.clone(), crate::type_names::named(c.sql_type()))).collect();
    if let Some(of) = crate::temp::entry(name, types) {
        return of;
    }
    let Ok((other, local)) = crate::ddl::resolve(lake, name).await else { return Default::default() };
    match other.as_deref().unwrap_or(lake).cat.meta(&table_key(&local)).await {
        Ok(Some(m)) => types(&m),
        _ => Default::default(),
    }
}

/// A type as `ALTER COLUMN … TYPE` writes it, as `sql_type` keeps it (None for one it doesn't, or
/// one it can't read).
pub fn declared(written: &str) -> Result<Option<String>> {
    match Parser::new(&GenericDialect {}).try_with_sql(written).and_then(|mut p| p.parse_data_type()) {
        // (a moment's places are not kept by ALTER … TYPE, a routine's parameter or a Python function's: they stay as they are)
        Ok(t) => Ok(sql_type(&t)?.filter(|held| crate::type_names::places(held).is_none())),
        Err(_) => Ok(None),
    }
}

/// A column held as `had` (None: as plain text) may be declared `wanted` from now on: its rows were
/// checked against that, or against a shorter length.
pub fn grows(had: Option<&str>, wanted: &str) -> bool {
    had == Some(wanted) || matches!((had.and_then(length), length(wanted)), (Some(k), Some(n)) if n >= k)
}

/// `CREATE TYPE name AS ENUM (…)`, as `SHOW CREATE TYPE` writes it.
pub fn create_sql(name: &str, t: &Type) -> String { format!("CREATE TYPE {name} AS ENUM ({})", quoted(&t.labels)) }
