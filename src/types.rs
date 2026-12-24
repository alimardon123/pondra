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
use std::sync::Arc;
use crate::pg_casts::quoted;
use crate::rules::create::{enum_labels, labelled, plain_moment, sql_type};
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
        (None, Some(t)) => written(t),
        (None, None) => crate::objects::sql_type(&c.dtype),
    }
}

/// A held type (`Col::held`) as a statement writes it.
pub(crate) fn written(held: &str) -> String {
    match crate::type_names::places(held) {
        Some(("timestamptz", p)) => format!("TIMESTAMP({p}) WITH TIME ZONE"),
        Some((word, p)) => format!("{}({p})", word.to_uppercase()),
        None => held.to_lowercase(),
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

/// What `name`'s columns were declared as, by column: a session's temporary table's, or a table's of the lake (or of a lake
/// attached). Empty for a view, or a name with no table.
pub async fn declared_of(lake: &Lake, name: &str) -> std::collections::HashMap<String, crate::front::Declared> {
    if let Some(of) = crate::temp::entry(name, |m| declared_in(m, false)) {
        return of;
    }
    let Some((other, local, m)) = kept(lake, name).await else { return Default::default() };
    let view = !m.key.is_empty() && crate::ddl::is_materialized(other.as_deref().unwrap_or(lake), &local).await.unwrap_or(true);
    declared_in(&m, view)
}

/// The entry of the stored table `name` as this session's statements read it (what its open transaction has of it first),
/// with the attached lake it is in, if it is, and its name there. None for a view, a temporary one that takes a table's name
/// too, and for a name with no table.
async fn kept(lake: &Lake, name: &str) -> Option<(Option<Arc<Lake>>, String, Arc<TableMeta>)> {
    if crate::temp::views(name).iter().any(|(n, _)| n == name) {
        return None;
    }
    let (other, local) = crate::ddl::resolve(lake, name).await.ok()?;
    let m = match other.is_none().then(|| crate::txn::own_in(lake, &local)).flatten() {
        Some(own) => own?,
        None => other.as_deref().unwrap_or(lake).cat.meta(&table_key(&local)).await.ok()??,
    };
    Some((other, local, m))
}

/// `declared_of` for the table `m`. `view`: a materialized view's, whose key is its GROUP BY's, not one its rows were declared
/// to have (a group may be NULL).
fn declared_in(m: &TableMeta, view: bool) -> std::collections::HashMap<String, crate::front::Declared> {
    let m = m.logical_ref(); // (SQL's names)
    let unique = |c: &String| m.constraints.iter().any(|u| u.is_checked_unique() && u.columns[..] == [c.clone()]);
    m.list().columns.iter().filter(|c| !c.dropped).map(|c| {
        let primary = !view && m.key.contains(&c.name);
        let declared = crate::front::Declared {
            sql_type: one_name(c),
            not_null: c.not_null || primary,
            key: if primary { Some("PRI") } else { unique(&c.name).then_some("UNI") },
            default: c.shown_default().cloned(),
        };
        (c.name.clone(), declared)
    }).collect()
}

/// The type of each of `name`'s columns by the one name of its Arrow type (`type_names::named`), of the tables `declared_of`
/// tells of.
pub async fn types_of(lake: &Lake, name: &str) -> std::collections::HashMap<String, String> {
    let types = |m: &TableMeta| m.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.name.clone(), crate::type_names::named(c.sql_type()))).collect();
    if let Some(of) = crate::temp::entry(name, types) {
        return of;
    }
    kept(lake, name).await.map(|(_, _, m)| types(&m)).unwrap_or_default()
}

/// A type as `ALTER COLUMN … TYPE` writes it, as `sql_type` keeps it (None for one it doesn't, or
/// one it can't read).
pub fn declared(written: &str) -> Result<Option<String>> {
    match Parser::new(&GenericDialect {}).try_with_sql(written).and_then(|mut p| p.parse_data_type()) {
        Ok(t) => sql_type(&t),
        Err(_) => Ok(None),
    }
}

/// `CREATE TYPE name AS ENUM (…)`, as `SHOW CREATE TYPE` writes it.
pub fn create_sql(name: &str, t: &Type) -> String { format!("CREATE TYPE {name} AS ENUM ({})", quoted(&t.labels)) }
