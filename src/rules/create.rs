//! A `CREATE TABLE`'s rules, read in the core, so a page makes a table's rules with the node's code. The parts of a statement
//! that read only its AST move here from `constraints`, `seq`, `types` and `write`: the constraints, the sequence options an
//! identity column takes, an inline ENUM's labels, the types a column's text holds, and `declared`, what the statement declares
//! (the key, identity, NOT NULL, DEFAULTs, CHECKs, WITH options, MERGE and constraints). `Table::of_create` makes the table
//! those declare over the columns a form planned. Nothing here reads a catalog, a lake or a session, so the same rules run in
//! a browser as on a node.
use pondra_base::sorts::Sorts;
use crate::text::{ident, object};
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast;
use std::collections::{BTreeMap, HashMap, HashSet};

use super::{Column, Table};

// ---------------------------------------------------------------- constraints (`constraints.rs`)

pub use crate::table_record::{Constraint, Kind};
use crate::table_record::{Action, Defer, Held};


/// Does `c` declare a FOREIGN KEY, a column's or the table's?
pub fn references(c: &ast::CreateTable) -> bool {
    let column = |c: &ast::ColumnDef| c.options.iter().any(|o| matches!(o.option, ast::ColumnOption::ForeignKey(_)));
    c.constraints.iter().any(|k| matches!(k, ast::TableConstraint::ForeignKey(_))) || c.columns.iter().any(column)
}

/// Is a PRIMARY KEY (a column's or the table's) said NOT ENFORCED: a fact, not the table's key?
pub fn informational(c: &Option<ast::ConstraintCharacteristics>) -> bool { matches!(c, Some(c) if c.enforced == Some(false)) }

/// The UNIQUE, NOT ENFORCED PRIMARY KEY and FOREIGN KEY constraints a `CREATE TABLE` declares
/// (columns by SQL's names), named as Postgres names them when they aren't: `{table}_{columns}_key`,
/// `{table}_pkey`, `{table}_{columns}_fkey`. `links`: each FOREIGN KEY's ON VIOLATION by its name, as `listed` read it
/// (`carried`); one not among them is Keep (counted).
pub fn constraints_of(c: &ast::CreateTable, table: &str, links: &[(String, crate::rules::OnViolation)]) -> Result<Vec<Constraint>> { constraints_beside(c, table, links, HashMap::new()) }

/// `constraints_of`, beside the table's checks and its key, whose `names` they can't take, each with whether it is an index's.
fn constraints_beside(c: &ast::CreateTable, table: &str, links: &[(String, crate::rules::OnViolation)], mut names: HashMap<String, bool>) -> Result<Vec<Constraint>> {
    let mut out: Vec<(bool, Constraint)> = vec![]; // (whether the statement names it, and it)
    for col in &c.columns {
        let one = vec![crate::text::ident(&col.name)];
        for o in &col.options {
            let named = |n: &Option<ast::Ident>| n.as_ref().or(o.name.as_ref()).map(crate::text::ident);
            match &o.option {
                ast::ColumnOption::Unique(u) => out.push((named(&u.name).is_some(), unique(named(&u.name), one.clone(), u, table)?)),
                ast::ColumnOption::PrimaryKey(p) if informational(&p.characteristics) => out.push((named(&p.name).is_some(), fact(named(&p.name), Kind::PrimaryKey, one.clone(), None, table))),
                ast::ColumnOption::ForeignKey(f) => out.push((named(&f.name).is_some(), foreign(named(&f.name), one.clone(), f, table, Some(links))?)),
                _ => {}
            }
        }
    }
    for k in &c.constraints {
        let named = match k {
            ast::TableConstraint::Unique(u) => u.name.is_some(),
            ast::TableConstraint::PrimaryKey(p) => p.name.is_some(),
            ast::TableConstraint::ForeignKey(f) => f.name.is_some(),
            _ => false,
        };
        out.extend(of(k, table, Some(links))?.map(|k| (named, k)));
    }
    let keys = c.columns.iter().flat_map(|c| &c.options).filter(|o| matches!(o.option, ast::ColumnOption::PrimaryKey(_))).count() + c.constraints.iter().filter(|k| matches!(k, ast::TableConstraint::PrimaryKey(_))).count();
    ensure!(keys <= 1, "multiple primary keys for table \"{table}\" are not allowed"); // (two columns' PRIMARY KEYs made one key of both)
    // (a name `listed` wrote for a FOREIGN KEY said ON VIOLATION that has none is Postgres's for it, and gives way as one named here does)
    let default = |k: &Constraint| k.kind == Kind::ForeignKey && k.name == fk_name(table, &k.columns) && links.iter().any(|(n, _)| *n == k.name);
    out.iter_mut().filter(|(_, k)| default(k)).for_each(|(named, _)| *named = false);
    // (one named here goes past the FOREIGN KEYs' given names too)
    let written: HashSet<String> = out.iter().filter(|(named, k)| *named && k.kind == Kind::ForeignKey).map(|(_, k)| k.name.clone()).collect();
    for (named, k) in out.iter_mut() {
        let index = k.is_checked_unique();
        match (*named, names.get(&k.name)) {
            (true, Some(other)) => return Err(name_taken(table, &k.name, index && *other)),
            (true, None) => {}
            (false, _) => k.name = crate::rules::free_name(&k.name, &|n| written.contains(n) || names.contains_key(n)),
        }
        names.insert(k.name.clone(), index);
    }
    Ok(out.into_iter().map(|(_, k)| k).collect())
}

/// Why a constraint of `table` can't be named `name`, which another of its constraints has, in Postgres's words. `indexes`: both
/// are an index there (`is_checked_unique`, a key).
pub fn name_taken(table: &str, name: &str, indexes: bool) -> anyhow::Error {
    match indexes {
        true => crate::codes::coded("42P07", format!("relation \"{name}\" already exists")),
        false => crate::codes::coded("42710", format!("constraint \"{name}\" for relation \"{}\" already exists", table.rsplit('.').next().unwrap_or(table))),
    }
}

/// A table constraint (`CONSTRAINT … UNIQUE (a, b)`, `… FOREIGN KEY …`, a NOT ENFORCED PRIMARY
/// KEY) as kept; None for the others (an enforced PRIMARY KEY is the table's key, a CHECK is a
/// check). `links`: Some for a table's (each FOREIGN KEY checked, `said`), None for a view's facts (never checked).
pub fn of(k: &ast::TableConstraint, table: &str, links: Option<&[(String, crate::rules::OnViolation)]>) -> Result<Option<Constraint>> {
    let cols = |c: &[ast::IndexColumn]| c.iter().map(|i| match &i.column.expr {
        ast::Expr::Identifier(i) => Ok(crate::text::ident(i)),
        e => bail!("{e}: a constraint is on columns"),
    }).collect::<Result<Vec<_>>>();
    let name = |n: &Option<ast::Ident>| n.as_ref().map(crate::text::ident);
    Ok(match k {
        ast::TableConstraint::Unique(u) => Some(unique(name(&u.name), cols(&u.columns)?, u, table)?),
        ast::TableConstraint::PrimaryKey(p) if informational(&p.characteristics) => Some(fact(name(&p.name), Kind::PrimaryKey, cols(&p.columns)?, None, table)),
        ast::TableConstraint::ForeignKey(f) => Some(foreign(name(&f.name), f.columns.iter().map(crate::text::ident).collect(), f, table, links)?),
        // (MySQL's index in a table's list, dropped without a word before: the table was made, and the index not)
        ast::TableConstraint::Index(ast::IndexConstraint { columns, name, .. }) | ast::TableConstraint::FulltextOrSpatial(ast::FullTextOrSpatialConstraint { columns, opt_index_name: name, .. }) => {
            let (called, on) = (name.as_ref().map(|n| format!("{n} ")).unwrap_or_default(), columns.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", "));
            return Err(crate::codes::coded("0A000", format!("{k} is MySQL's: write CREATE INDEX {called}ON {table} ({on}), a statement of its own")));
        }
        _ => None,
    })
}

fn unique(name: Option<String>, columns: Vec<String>, u: &ast::UniqueConstraint, table: &str) -> Result<Constraint> {
    if matches!(u.nulls_distinct, ast::NullsDistinctOption::NotDistinct) {
        return Err(crate::codes::coded("0A000", "UNIQUE NULLS NOT DISTINCT isn't taken yet: a UNIQUE column holds any number of NULLs, as by default; write plain UNIQUE"));
    }
    deferred(&u.characteristics)?;
    Ok(Constraint { name: name.unwrap_or_else(|| format!("{table}_{}_key", columns.join("_"))), kind: Kind::Unique, columns, references: None, enforced: !informational(&u.characteristics), on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None })
}

/// A FOREIGN KEY as its statement says it. Said NOT ENFORCED, it is a link on a table (`links` Some: checked on each write,
/// Keep unless its ON VIOLATION says otherwise: `said`) and a fact on a view (`links` None). Not said so, it is a table's
/// enforced key, how it is held in `held`.
fn foreign(name: Option<String>, columns: Vec<String>, f: &ast::ForeignKeyConstraint, table: &str, links: Option<&[(String, crate::rules::OnViolation)]>) -> Result<Constraint> {
    use crate::codes::coded;
    let refs = format!("REFERENCES {}", f.foreign_table);
    let told = informational(&f.characteristics); // (said NOT ENFORCED)
    if links.is_none() && !told {
        return Err(coded("0A000", format!("{} {refs}: a view's FOREIGN KEY is a fact: write NOT ENFORCED", columns.join(", "))));
    }
    if told {
        deferred(&f.characteristics)?;
        // (nothing cascades from a key Pondra doesn't enforce; Postgres takes these and never runs them: L6's rule 2)
        for (when, action) in [("DELETE", &f.on_delete), ("UPDATE", &f.on_update)] {
            if let Some(a) = action.as_ref().filter(|a| !matches!(a, ast::ReferentialAction::NoAction | ast::ReferentialAction::Restrict)) {
                return Err(coded("0A000", format!("ON {when} {a}: nothing cascades from a key Pondra doesn't enforce; write ON {when} NO ACTION, or leave it out")));
            }
        }
    }
    if matches!(f.match_kind, Some(ast::ConstraintReferenceMatchKind::Partial)) {
        return Err(coded("0A000", "MATCH PARTIAL not yet implemented: leave MATCH out, which is MATCH SIMPLE"));
    }
    let full = matches!(f.match_kind, Some(ast::ConstraintReferenceMatchKind::Full)); // (L6's rule 3)
    // (its ON VIOLATION by the name its text gives, before any default name is made: another FOREIGN KEY's can't take it, D2)
    let to = (crate::text::object(&f.foreign_table), f.referred_columns.iter().map(crate::text::ident).collect());
    if told {
        let on = links.map(|l| said(name.as_deref(), l));
        return Ok(Constraint { on, full, ..fact(name, Kind::ForeignKey, columns, Some(to), table) });
    }
    let held = Held { on_delete: action_of(f.on_delete.as_ref()), on_update: action_of(f.on_update.as_ref()), defer: defer_of(&f.characteristics)?, unproven: false };
    Ok(Constraint { enforced: true, on: Some(crate::rules::OnViolation::Fail), full, held, ..fact(name, Kind::ForeignKey, columns, Some(to), table) })
}

/// What a FOREIGN KEY's ON DELETE or ON UPDATE says a parent's change does (none said: NO ACTION, as Postgres).
fn action_of(a: Option<&ast::ReferentialAction>) -> Action {
    match a {
        Some(ast::ReferentialAction::Restrict) => Action::Restrict,
        Some(ast::ReferentialAction::Cascade) => Action::Cascade,
        Some(ast::ReferentialAction::SetNull) => Action::SetNull,
        Some(ast::ReferentialAction::SetDefault) => Action::SetDefault,
        _ => Action::NoAction,
    }
}

/// When an enforced FOREIGN KEY is checked, as its characteristics say: INITIALLY DEFERRED (which needs DEFERRABLE, and
/// makes it so), DEFERRABLE alone (checked at each statement unless said deferred), or neither (checked at each statement).
fn defer_of(c: &Option<ast::ConstraintCharacteristics>) -> Result<Defer> {
    let (deferrable, initially) = match c {
        Some(c) => (c.deferrable, c.initially.as_ref()),
        None => (None, None),
    };
    match (deferrable, initially) {
        (Some(false), Some(ast::DeferrableInitial::Deferred)) => Err(crate::codes::coded("42601", "constraint declared INITIALLY DEFERRED must be DEFERRABLE")),
        (_, Some(ast::DeferrableInitial::Deferred)) => Ok(Defer::Deferred),
        (Some(true), _) => Ok(Defer::Immediate),
        _ => Ok(Defer::Never),
    }
}

/// What the FOREIGN KEY named `name` (as its text names it) does with a row that breaks it: what its ON VIOLATION said
/// (`listed`), else Keep (counted).
fn said(name: Option<&str>, links: &[(String, crate::rules::OnViolation)]) -> crate::rules::OnViolation {
    name.and_then(|n| links.iter().find(|(l, _)| l == n)).map_or(crate::rules::OnViolation::Keep, |(_, on)| *on)
}

/// A FOREIGN KEY's name when it is given none, as Postgres names it: `{table}_{columns}_fkey`.
pub(crate) fn fk_name(table: &str, columns: &[String]) -> String { format!("{table}_{}_fkey", columns.join("_")) }

fn fact(name: Option<String>, kind: Kind, columns: Vec<String>, references: Option<(String, Vec<String>)>, table: &str) -> Constraint {
    let name = name.unwrap_or_else(|| match kind {
        Kind::PrimaryKey => format!("{table}_pkey"),
        _ => fk_name(table, &columns),
    });
    Constraint { name, kind, columns, references, enforced: false, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None }
}

/// Refuses a constraint said DEFERRABLE, a key too: only a FOREIGN KEY Pondra enforces is, which `SET CONSTRAINTS` goes by.
pub(crate) fn deferred(c: &Option<ast::ConstraintCharacteristics>) -> Result<()> {
    match c {
        Some(c) if c.deferrable == Some(true) => Err(crate::codes::coded("0A000", "DEFERRABLE: a constraint is checked at each statement; leave it out, as it is by default")),
        Some(c) if c.initially == Some(ast::DeferrableInitial::Deferred) => Err(crate::codes::coded("0A000", "INITIALLY DEFERRED: a constraint is checked at each statement; write INITIALLY IMMEDIATE, or leave it out")),
        _ => Ok(()),
    }
}

/// The rules a CREATE TABLE declares, over `schema`: its columns as the form planned them (a uuid, json, varchar(n)
/// or enum column as text), without `_deleted`; a named type's labels are `types`' (None: no such type, refused 42704). A node's
/// table has the same rules (`TableMeta::to_rules`).
#[cfg_attr(feature = "server", allow(dead_code))] // (the node's tests make it; a page calls it)
pub fn table_of(c: &ast::CreateTable, schema: &datafusion::arrow::datatypes::SchemaRef, types: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Table> {
    // The statement's column types first, as the node reads them (`types::columns`, before the spec): an inline ENUM's
    // labels, a held type, and a named type's labels with the type's name.
    let mut written = BTreeMap::new();
    for w in &c.columns {
        let inline = enum_labels(&w.data_type)?;
        let held = sql_type(&w.data_type)?;
        let labels = match (inline, &w.data_type) {
            (Some(labels), _) => Some((None, labels)),
            (None, ast::DataType::Custom(name, _)) if held.is_none() && named(&w.data_type) => {
                let of = object(name);
                let Some(labels) = types(&of) else { return Err(crate::codes::coded("42704", crate::rules::types::missing(&of))) };
                Some((Some(of), labels))
            }
            _ => None,
        };
        written.insert(ident(&w.name), (held, labels));
    }
    let d = declared(c)?;
    if !d.expect.is_empty() {
        // (a page's table: its writes don't yet carry what such checks find, so nothing would count or keep their rows)
        return Err(crate::codes::coded("0A000", format!("{}: EXPECT and ON VIOLATION DROP ROW checks are a node's table's for now", c.name)));
    }
    if let Some(k) = d.constraints.iter().find(|k| k.is_held_link()) {
        // (its writes look in no other table)
        return Err(crate::codes::coded("0A000", format!("{}: a FOREIGN KEY Pondra enforces is a node's table's for now: write it on a node, or write NOT ENFORCED, which keeps {} as a fact", c.name, k.name)));
    }
    if let Some(k) = d.constraints.iter().find(|k| matches!(k.on, Some(crate::rules::OnViolation::Drop | crate::rules::OnViolation::Fail))) {
        // (a page's writes check no link: `links` stays empty below; NOT ENFORCED alone is a fact a page takes)
        return Err(crate::codes::coded("0A000", format!("{}: a FOREIGN KEY's ON VIOLATION is a node's table's for now: write it on a node, or use NOT ENFORCED alone, which keeps {} as a fact", c.name, k.name)));
    }
    // The columns as the node's table holds them: each type as `create_spec` and `create_table` write it, the delete marker last.
    let mut fields: Vec<(String, String)> = schema
        .fields()
        .iter()
        .map(|f| -> Result<(String, String)> { Ok((f.name().clone(), crate::answer::type_name(&crate::answer::dtype(&crate::answer::type_name(f.data_type()))?))) })
        .collect::<Result<_>>()?;
    if d.keyed() && !fields.iter().any(|(n, _)| n == "_deleted") {
        fields.push(("_deleted".into(), "Boolean".into()));
    }
    for (name, t) in fields.iter_mut() {
        if let Some(s) = written.get(name).and_then(|(held, _)| held.as_deref()).and_then(crate::column_types::stored) {
            *t = crate::answer::type_name(&s); // (INET: its 16 bytes, as `create_spec` holds it)
        }
    }
    let table = object(&c.name); // (the table's name as the node has it: its identity columns' sequences are named from it)
    let columns: Vec<Column> = fields
        .iter()
        .map(|(name, _)| {
            let (held, labels) = written.get(name).cloned().unwrap_or((None, None));
            let identity = d.identity.get(name);
            Column {
                name: name.clone(),
                stored: name.clone(),
                not_null: required(name, &d.not_null, &d.key, &d.identity),
                default: match identity {
                    Some(_) => Some(identity_default(&identity_sequence(&table, name))),
                    None => d.defaults.get(name).cloned(),
                },
                always: identity.is_some_and(|i| i.always),
                held,
                labels,
            }
        })
        .collect();
    constraint_columns(&fields, &d.constraints).map_err(definition)?; // (create_table's refusals, as its block maps them)
    identity_types(&fields, &d.identity).map_err(definition)?;
    let plain = crate::answer::schema(&fields)?;
    let held = |n: &str| columns.iter().find(|c| c.name == n).and_then(|c| c.held.as_deref());
    let schema = crate::column_types::parsing(plain.clone(), held);
    let typed = crate::column_types::typed(plain, held);
    Ok(Table {
        schema,
        typed,
        order: columns.iter().map(|c: &crate::rules::Column| c.name.clone()).collect(),
        columns,
        key: d.key.clone(),
        key_name: d.key_name.clone(),
        key_checked: d.keyed(),
        unique: d.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| (c.name.clone(), c.columns.clone())).collect(),
        checks: d.checks.clone(),
        expect: vec![], // (refused above while a temporary table's writes don't carry what they find)
        mapped: false,
        planned: Default::default(),
        planned_expect: Default::default(),
        links: vec![],
        filled: None,
        kept_for: None,
    })
}

// ---------------------------------------------------------------- identity columns (`seq.rs`)

pub use crate::table_record::{identity_default, Identity, Opt};
pub use crate::sequencer::{options_sql, shape, Shape};

/// The parser's options (an identity column's), checked.
pub fn options(given: &[ast::SequenceOptions]) -> Result<Vec<Opt>> {
    use ast::SequenceOptions as S;
    let n = |e: &ast::Expr| e.to_string().replace(' ', "").parse::<i64>().with_context(|| format!("{e}: a sequence's options are whole numbers"));
    let mut out = vec![];
    for o in given {
        out.push(match o {
            S::IncrementBy(e, _) => Opt::Increment(n(e)?),
            S::MinValue(e) => Opt::Min(e.as_ref().map(n).transpose()?),
            S::MaxValue(e) => Opt::Max(e.as_ref().map(n).transpose()?),
            S::StartWith(e, _) => Opt::Start(n(e)?),
            S::Cache(e) => Opt::Cache(n(e)?),
            S::Cycle(no) => Opt::Cycle(!no),
        });
    }
    shape(&out)?;
    Ok(out)
}

/// A sequence's options as Postgres takes them, in any order (`START 10 INCREMENT 5`, `INCREMENT BY
/// 5 START WITH 10`), checked; with `alter`, `RESTART [[WITH] n]` too.
pub fn parse_options(text: &str, alter: bool) -> Result<(Vec<Opt>, Option<Option<i64>>)> { options_in(text.split_whitespace().map(str::to_uppercase).collect(), alter) }

/// `parse_options` of the options' words, upper-cased, one a word (`["START", "WITH", "-5"]`).
pub fn options_in(words: Vec<String>, alter: bool) -> Result<(Vec<Opt>, Option<Option<i64>>)> {
    const USAGE: &str = "[AS smallint | integer | bigint] [INCREMENT [BY] n] [MINVALUE n | NO MINVALUE] [MAXVALUE n | NO MAXVALUE] [START [WITH] n] [CACHE n] [[NO] CYCLE]";
    let (mut out, mut restart, mut i) = (vec![], None, 0);
    let number = |i: usize| -> Result<i64> {
        let w = words.get(i).with_context(|| format!("a number after {}", words[i - 1]))?;
        w.parse().with_context(|| format!("{w}: a sequence's options are whole numbers"))
    };
    let after = |i: usize, w: &str| words.get(i).is_some_and(|x| x == w);
    while i < words.len() {
        let skip = |by: &str| if after(i + 1, by) { 2 } else { 1 };
        match words[i].as_str() {
            "AS" => {
                out.push(Opt::As(words.get(i + 1).context("AS smallint | integer | bigint")?.to_lowercase()));
                i += 2;
            }
            "INCREMENT" => {
                let k = skip("BY");
                out.push(Opt::Increment(number(i + k)?));
                i += k + 1;
            }
            "START" => {
                let k = skip("WITH");
                out.push(Opt::Start(number(i + k)?));
                i += k + 1;
            }
            "MINVALUE" | "MAXVALUE" | "CACHE" => {
                let n = number(i + 1)?;
                out.push(match words[i].as_str() { "MINVALUE" => Opt::Min(Some(n)), "MAXVALUE" => Opt::Max(Some(n)), _ => Opt::Cache(n) });
                i += 2;
            }
            "CYCLE" => {
                out.push(Opt::Cycle(true));
                i += 1;
            }
            "NO" => {
                out.push(match words.get(i + 1).map(String::as_str) {
                    Some("MINVALUE") => Opt::Min(None),
                    Some("MAXVALUE") => Opt::Max(None),
                    Some("CYCLE") => Opt::Cycle(false),
                    _ => bail!("NO MINVALUE, NO MAXVALUE or NO CYCLE"),
                });
                i += 2;
            }
            "RESTART" if alter => {
                let k = skip("WITH");
                restart = Some(if words.get(i + k).is_some_and(|w| w.parse::<i64>().is_ok()) { Some(number(i + k)?) } else { None });
                i += if restart == Some(None) { 1 } else { k + 1 };
            }
            "OWNED" => bail!("OWNED BY: an identity column owns its sequence (GENERATED BY DEFAULT AS IDENTITY); a sequence of its own is no column's"),
            w => bail!("{w}: a sequence takes {USAGE}{}", if alter { ", RESTART [WITH n] or RENAME TO name" } else { "" }),
        }
    }
    if !alter {
        shape(&out)?; // (refused as written: a MINVALUE over the MAXVALUE, a START outside them, …)
    }
    Ok((out, restart))
}

/// `… AS IDENTITY (START WITH 100 INCREMENT BY 10)` with its options in the order the parser
/// takes them (Postgres takes any), or None when there's nothing to put in order.
pub fn in_order(sql: &str) -> Option<String> {
    static OPTIONS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)\bAS\s+IDENTITY\s*\(([^()]*)\)").expect("a regex"));
    if !OPTIONS.is_match(sql) {
        return None;
    }
    let out = OPTIONS.replace_all(sql, |c: &regex::Captures| match parse_options(&c[1], false) {
        Ok((o, _)) => format!("AS IDENTITY ({})", options_sql(&o)),
        Err(_) => c[0].to_string(), // (the parser says what's wrong)
    });
    (out != sql).then(|| out.into_owned())
}


/// A column's option that makes it an identity (GENERATED … AS IDENTITY, IDENTITY(1, 1), AUTO_INCREMENT): ALWAYS or not, and
/// its options. None: another option. A computed column (`GENERATED ALWAYS AS (expr)`) isn't taken yet, and says so.
pub(super) fn counted(column: &ast::Ident, option: &ast::ColumnOption) -> Result<Option<Identity>> {
    Ok(match option {
        ast::ColumnOption::Generated { generation_expr: Some(e), .. } => return Err(crate::codes::coded("0A000", format!("{column} … GENERATED ALWAYS AS ({e}): generated columns come after 1.0; write a view that computes it"))),
        ast::ColumnOption::Generated { generated_as, sequence_options, .. } => {
            let always = matches!(generated_as, ast::GeneratedAs::Always);
            Some(Identity { always, declared: options(sequence_options.as_deref().unwrap_or_default())?, ..Default::default() })
        }
        ast::ColumnOption::Identity(ast::IdentityPropertyKind::Identity(p) | ast::IdentityPropertyKind::Autoincrement(p)) => {
            let declared = match &p.parameters {
                Some(ast::IdentityPropertyFormatKind::FunctionCall(x) | ast::IdentityPropertyFormatKind::StartAndIncrement(x)) => options(&[ast::SequenceOptions::StartWith(x.seed.clone(), true), ast::SequenceOptions::IncrementBy(x.increment.clone(), true)])?,
                None => vec![],
            };
            Some(Identity { declared, ..Default::default() })
        }
        ast::ColumnOption::DialectSpecific(t) if matches!(&t[..], [w] if ["AUTO_INCREMENT", "AUTOINCREMENT"].contains(&w.to_string().to_uppercase().as_str())) => Some(Identity::default()),
        _ => None,
    })
}

/// A column of `CREATE TABLE`, or of `ADD COLUMN`, that is an identity, by one of its options (`counted`) or by its type (`serial`).
pub fn identity_of(c: &ast::ColumnDef) -> Result<Option<Identity>> {
    let mut out = None;
    for o in &c.options {
        out = counted(&c.name, &o.option)?.or(out);
    }
    if let ast::DataType::Custom(n, a) = &c.data_type {
        if a.is_empty() && ["serial", "bigserial", "smallserial", "serial4", "serial8", "serial2"].contains(&n.to_string().to_lowercase().as_str()) {
            out = out.or(Some(Identity { serial: true, ..Default::default() }));
        }
    }
    // (an identity counts its own values, so a DEFAULT beside it is refused, as Postgres refuses it)
    if out.is_some() && c.options.iter().any(|o| matches!(o.option, ast::ColumnOption::Default(_))) {
        return Err(crate::codes::coded("42601", format!("both default and identity specified for column \"{}\"", ident(&c.name))));
    }
    Ok(out)
}

/// The types `serial` stands for.
pub fn serial_type(t: &ast::DataType) -> Option<&'static str> {
    let ast::DataType::Custom(n, a) = t else { return None };
    match (a.is_empty(), n.to_string().to_lowercase().as_str()) {
        (true, "serial" | "serial4") => Some("INTEGER"),
        (true, "bigserial" | "serial8") => Some("BIGINT"),
        (true, "smallserial" | "serial2") => Some("SMALLINT"),
        _ => None,
    }
}

/// The base name of an identity column's sequence, `{table}_{column}_seq` in the table's schema: `seq::owned` makes the first
/// of it, or of `…_seq1`, `…_seq2`, that no relation has, and the column's DEFAULT names it.
pub fn identity_sequence(table: &str, column: &str) -> String {
    let (schema, t) = crate::text::split(table);
    crate::text::join(schema, &format!("{t}_{column}_seq"))
}

// ---------------------------------------------------------------- types (`types.rs`)

/// The held moment a SQL type names, as its word and its digits past the second (`type_names::places`): TIMESTAMP(p), TIMESTAMP(p)
/// WITH TIME ZONE (TIMESTAMPTZ(p)), TIME(p), MySQL's DATETIME(p), Databricks' TIMESTAMP_NTZ(p) and DuckDB's TIMESTAMP_S and
/// TIMESTAMP_MS (0 and 3 digits). None for one of more than 6 digits (`TIMESTAMP(9)` is nanoseconds) and for any other type.
pub fn places_of(t: &ast::DataType) -> Option<(&'static str, u32)> {
    use ast::{DataType as D, TimezoneInfo as Z};
    let (word, p): (&'static str, u64) = match t {
        D::Timestamp(Some(p), Z::WithTimeZone | Z::Tz) => ("timestamptz", *p),
        D::Timestamp(Some(p), Z::None | Z::WithoutTimeZone) => ("timestamp", *p),
        D::Time(Some(p), Z::None | Z::WithoutTimeZone) => ("time", *p),
        D::Datetime(Some(p)) | D::TimestampNtz(Some(p)) => ("timestamp", *p),
        D::Custom(name, args) if args.is_empty() => match crate::friendly::duckdbs(&name.to_string())? {
            D::Timestamp(Some(p), Z::None) => ("timestamp", p),
            _ => return None,
        },
        _ => return None,
    };
    (p <= 6).then_some((word, p as u32))
}

/// The plain type a held moment is stored as (`TIMESTAMP`, `TIMESTAMP WITH TIME ZONE`, `TIME`): its column is that type in
/// DataFusion, and its values are rounded to the held places (`rules::typed`). None for a held type that isn't a moment.
pub fn plain_moment(held: &str) -> Option<ast::DataType> {
    use ast::{DataType as D, TimezoneInfo as Z};
    Some(match crate::type_names::places(held)?.0 {
        "timestamptz" => D::Timestamp(None, Z::WithTimeZone),
        "timestamp" => D::Timestamp(None, Z::None),
        _ => D::Time(None, Z::None),
    })
}

/// A column's declared type, if it is one the lake checks that isn't an enum: `uuid`, `json`, `jsonb`, a column type's
/// name (`inet`, held as its own storage: `column_types::stored`), `varchar(n)` for a length (`VARCHAR(n)`, `CHARACTER VARYING(n)`,
/// `NVARCHAR(n)`), or a moment's places (`timestamp(3)`, `timestamptz(2)`, `time(2)`: `places_of`). An array of uuids is
/// refused by name (a list's items aren't checked yet).
pub fn sql_type(t: &ast::DataType) -> Result<Option<String>> {
    use ast::{ArrayElemTypeDef as A, DataType as D};
    if let Some((word, p)) = places_of(t) {
        return Ok(Some(format!("{word}({p})")));
    }
    if let Some(n) = crate::text::length_of(t)? {
        return Ok(Some(format!("varchar({n})")));
    }
    match t {
        D::Uuid => Ok(Some("uuid".into())),
        D::JSON => Ok(Some("json".into())),
        D::JSONB => Ok(Some("jsonb".into())),
        // (a column type of the registry's by its name alone, INET: `column_types`)
        D::Custom(name, args) if args.is_empty() && name.0.len() == 1 => Ok(crate::column_types::named(&name.to_string().to_lowercase()).map(|t| t.name.to_string())),
        D::Array(A::AngleBracket(e) | A::SquareBracket(e, _) | A::Parenthesis(e)) if matches!(**e, D::Uuid) => {
            Err(crate::codes::coded("0A000", "UUID[]: an array of uuids isn't kept yet; write TEXT[] to hold them as text, or a table of its own with a row each"))
        }
        _ => Ok(None),
    }
}

/// A declared column's type, `t`, refused where it is or holds a DECIMAL of a negative scale: no file has one. (A query's column of
/// one is the whole number, `optimize::WholeLiterals`.)
pub fn whole(t: &datafusion::arrow::datatypes::DataType) -> Result<()> {
    let found = std::cell::Cell::new(None);
    pondra_base::nested::holds(t, &|t| {
        let whole = crate::type_names::whole_type(t);
        let is = whole.is_some();
        found.set(whole.map(|w| (t.clone(), w)));
        is // (the first ends the look)
    });
    let Some((t, whole)) = found.take() else { return Ok(()) };
    let (t, whole) = (crate::type_names::name(&t), crate::type_names::name(&whole));
    Err(crate::codes::coded("0A000", format!("a column can't be {t}, which rounds to tens or more: declare it {whole}, and write round(x, n) to it with n below 0")))
}

/// The labels of an inline ENUM type (`ENUM('a', 'b')` written as a column's type), checked; None for any other type.
pub fn enum_labels(t: &ast::DataType) -> Result<Option<Vec<String>>> {
    match t {
        ast::DataType::Enum(members, _) => {
            let labels: Vec<String> = members.iter().map(|m| match m {
                ast::EnumMember::Name(n) | ast::EnumMember::NamedValue(n, _) => n.clone(),
            }).collect();
            labelled(&labels)?;
            Ok(Some(labels))
        }
        _ => Ok(None),
    }
}

/// Labels an enum may have: some, each once, none empty or too long (Postgres's 63 bytes).
pub(crate) fn labelled(labels: &[String]) -> Result<()> {
    ensure!(!labels.is_empty(), crate::codes::coded("42601", "an enum has at least one label: ENUM ('a', 'b')"));
    for (i, l) in labels.iter().enumerate() {
        ensure!(!l.is_empty() && l.len() <= 63, crate::codes::coded("42602", format!("invalid enum label \"{l}\": labels are 1 to 63 bytes long")));
        ensure!(!labels[..i].contains(l), crate::codes::coded("42710", format!("enum label \"{l}\" used more than once")));
    }
    Ok(())
}

// ---------------------------------------------------------------- statements (`write.rs`)

/// A table's definition refused: invalid_table_definition (42P16) unless the error says its own
/// code, never an internal error (XX000, which HTTP answers 500).
pub(crate) fn definition(e: anyhow::Error) -> anyhow::Error { crate::codes::or("42P16", e) }

/// An option's value as text: a string however quoted (`'op = ''D'''` is `op = 'D'`, `E'a\\b'` is `a\b`), anything
/// else as written.
pub(crate) fn option_text(v: &ast::Expr) -> String {
    match v {
        // (sqlparser's own reading of a string literal: E'…', U&'…', N'…', $$…$$ and the rest)
        ast::Expr::Value(ast::ValueWithSpan { value, .. }) => match value.clone().into_string() {
            Some(s) => s,
            None => v.to_string().trim_matches('\'').to_string(),
        },
        // (a list: `publish = (delta, iceberg)`, `cluster_by = (a, b)`, as a string's commas)
        ast::Expr::Tuple(t) => t.iter().map(option_text).collect::<Vec<_>>().join(", "),
        ast::Expr::Nested(e) => option_text(e),
        other => other.to_string().trim_matches('\'').to_string(),
    }
}

/// An option as it is written, `(name, value)`. A partition may be written as SQL (`partition_by = (days(ts), truncate(2, s))`),
/// and is then read as `PARTITION BY`'s own fields are.
pub(crate) fn option(key: &ast::Ident, value: &ast::Expr) -> (String, String) {
    fn fields(v: &ast::Expr) -> String {
        match v {
            ast::Expr::Tuple(t) => t.iter().map(fields).collect::<Vec<_>>().join(", "),
            ast::Expr::Nested(e) => fields(e),
            ast::Expr::Value(_) => option_text(v),
            e => crate::write::partition_text(e),
        }
    }
    let key = key.value.to_lowercase();
    let value = if key == "partition_by" { fields(value) } else { option_text(value) };
    (key, value)
}

/// The WITH options a table takes.
const OPTIONS: [&str; 10] = ["publish", "cluster_by", "partition_by", "ttl", "order_by", "merge", "retention", "file_format", "table_format", "metadata_file"];

/// A Postgres storage parameter's value, as Postgres checks it (`reloptions.c`).
enum Takes {
    Int(i64, i64),
    Real(f64, f64),
    Bool,
    Choice(&'static [&'static str]),
}

/// Postgres 16's storage parameters of a table's heap, as `CREATE TABLE … WITH`
/// and `ALTER TABLE … SET` take them: how its pages fill and when autovacuum runs. They tune Postgres's heap, which Pondra
/// doesn't have (its files are rewritten whole and merged as rows arrive), so they are taken and kept nowhere, as `ANALYZE`
/// is (`set::current`): pgbench's `WITH (fillfactor=100)` and pg_dump's `WITH (autovacuum_enabled='false')` run. Its TOAST
/// table's (pg_dump's `toast.autovacuum_enabled`) don't parse, a dotted option name: refused with what to write (`toast_pass`).
const STORAGE: [(&str, Takes); 22] = [
    ("fillfactor", Takes::Int(10, 100)),
    ("toast_tuple_target", Takes::Int(128, 8160)),
    ("parallel_workers", Takes::Int(0, 1024)),
    ("autovacuum_enabled", Takes::Bool),
    ("vacuum_index_cleanup", Takes::Choice(&["auto", "on", "off", "true", "false", "yes", "no", "1", "0"])),
    ("vacuum_truncate", Takes::Bool),
    ("autovacuum_vacuum_threshold", Takes::Int(0, i32::MAX as i64)),
    ("autovacuum_vacuum_insert_threshold", Takes::Int(-1, i32::MAX as i64)),
    ("autovacuum_analyze_threshold", Takes::Int(0, i32::MAX as i64)),
    ("autovacuum_vacuum_cost_limit", Takes::Int(1, 10000)),
    ("autovacuum_freeze_min_age", Takes::Int(0, 1_000_000_000)),
    ("autovacuum_freeze_max_age", Takes::Int(100_000, 2_000_000_000)),
    ("autovacuum_freeze_table_age", Takes::Int(0, 2_000_000_000)),
    ("autovacuum_multixact_freeze_min_age", Takes::Int(0, 1_000_000_000)),
    ("autovacuum_multixact_freeze_max_age", Takes::Int(10_000, 2_000_000_000)),
    ("autovacuum_multixact_freeze_table_age", Takes::Int(0, 2_000_000_000)),
    ("log_autovacuum_min_duration", Takes::Int(-1, i32::MAX as i64)),
    ("autovacuum_vacuum_scale_factor", Takes::Real(0.0, 100.0)),
    ("autovacuum_vacuum_insert_scale_factor", Takes::Real(0.0, 100.0)),
    ("autovacuum_analyze_scale_factor", Takes::Real(0.0, 100.0)),
    ("autovacuum_vacuum_cost_delay", Takes::Real(-1.0, 100.0)),
    ("user_catalog_table", Takes::Bool),
];

/// Is `key` (lowercase) one of Postgres's storage parameters of a table (`STORAGE`), whatever its value?
pub fn is_storage_parameter(key: &str) -> bool { STORAGE.iter().any(|(k, _)| *k == key) }

/// Is `key` (lowercase) one of Postgres's storage parameters of a table (`STORAGE`), its value one Postgres takes? Ok(false):
/// not one. Refused as Postgres refuses a value it doesn't take (22023).
pub fn storage_parameter(key: &str, value: &str) -> Result<bool> {
    let Some((_, takes)) = STORAGE.iter().find(|(k, _)| *k == key) else { return Ok(false) };
    let v = value.trim().to_lowercase();
    let refused = |what: &str| Err(crate::codes::coded("22023", format!("invalid value for {what} option \"{key}\": {value}")));
    match takes {
        Takes::Int(lo, hi) => match v.parse::<i64>() {
            Ok(n) if (*lo..=*hi).contains(&n) => {}
            Ok(_) => return Err(crate::codes::coded("22023", format!("value {value} out of bounds for option \"{key}\": valid values are between \"{lo}\" and \"{hi}\""))),
            Err(_) => return refused("integer"),
        },
        Takes::Real(lo, hi) => match v.parse::<f64>() {
            Ok(n) if (*lo..=*hi).contains(&n) => {}
            Ok(_) => return Err(crate::codes::coded("22023", format!("value {value} out of bounds for option \"{key}\": valid values are between \"{lo}\" and \"{hi}\""))),
            Err(_) => return refused("floating point"),
        },
        Takes::Bool if !["true", "false", "on", "off", "yes", "no", "1", "0", "t", "f", "y", "n"].contains(&v.as_str()) => return refused("boolean"),
        Takes::Choice(c) if !c.contains(&v.as_str()) => return refused("enum"),
        _ => {}
    }
    Ok(true)
}

/// The front's refusal of a TOAST table's storage parameter, with what to write (pg_dump's `toast.autovacuum_enabled = 'false'`
/// in `CREATE TABLE … WITH (…)` and `ALTER TABLE … SET (…)`: 12-01 audit L11). The parser takes no dotted option name and no
/// hook reads one; a text pass writing it as one name would add a form written before the parse, whose count may only fall
/// (`passes::tests`). Pondra has no TOAST table for it to tune, so leaving it out loses nothing.
pub(crate) fn toast_pass() -> crate::passes::Pass {
    fn run(sql: &str) -> Result<()> {
        match toast(sql) {
            Some(name) => Err(crate::codes::coded("0A000", format!("storage parameter toast.{name}: Pondra has no TOAST table for it to tune; leave the toast.… parameters out (the table's own storage parameters, such as {name}, are taken and kept nowhere)"))),
            None => Ok(()),
        }
    }
    crate::passes::Pass { name: "create.toast", order: 40, words: vec![], marks: vec![&["toast", "."]], literals: true, run: crate::passes::Run::Refuse(run) }
}

/// The first `toast.name =` that starts an item of a CREATE or ALTER statement's `WITH (…)` or `SET (…)`: its name. None where
/// there is none. Strings, quoted names and comments are left out (the tokens').
fn toast(sql: &str) -> Option<String> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let t = crate::text::tokens(sql)?;
    let code: Vec<usize> = (0..t.toks.len()).filter(|&i| !matches!(t.toks[i], Token::Whitespace(_))).collect(); // (the tokens but whitespace and comments)
    let word = |i: usize, w: &str| matches!(&t.toks[i], Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    if !code.first().is_some_and(|&i| word(i, "create") || word(i, "alter")) {
        return None;
    }
    let (mut depth, mut list) = (0usize, None::<usize>); // (`list`: the depth inside an option list's parenthesis)
    for (n, &i) in code.iter().enumerate() {
        match &t.toks[i] {
            Token::LParen => {
                depth += 1;
                if list.is_none() && n > 0 && (word(code[n - 1], "with") || word(code[n - 1], "set")) {
                    list = Some(depth);
                }
            }
            Token::RParen => {
                if list == Some(depth) {
                    list = None;
                }
                depth = depth.saturating_sub(1);
            }
            _ if list == Some(depth) && word(i, "toast") && matches!(t.toks[code[n - 1]], Token::LParen | Token::Comma) => {
                let at = |k: usize| code.get(n + k).map(|&j| &t.toks[j]);
                if let (Some(Token::Period), Some(Token::Word(w)), Some(Token::Eq)) = (at(1), at(2), at(3)) {
                    if w.quote_style.is_none() {
                        return Some(w.value.to_lowercase());
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// The NOTICE that says the storage parameters a statement gave were taken and kept nowhere (`storage_parameter`).
pub(crate) fn kept_nowhere(names: &[&str]) {
    if names.is_empty() {
        return;
    }
    let (s, they) = if names.len() == 1 { ("", "it tunes") } else { ("s", "they tune") };
    let names = names.join(", ");
    crate::routines::heard(crate::answer::Notice::notice(format!("storage parameter{s} {names}: taken and kept nowhere, as {they} Postgres's heap, which Pondra doesn't have")));
}

/// What a `CREATE TABLE` declares, read from its AST alone. `write::create_spec` keeps it in a table's spec. It is computed
/// in the order a node refuses a statement's faults: the key, the identity columns, the NOT NULLs, the DEFAULTs, the CHECKs,
/// the WITH options (an unknown one, or MySQL's `ENGINE=`, refused), MERGE, and the constraints.
#[derive(Clone, Debug, PartialEq)]
pub struct Declared {
    /// The enforced PRIMARY KEY's columns, the table's then the columns' (as written).
    pub key: Vec<String>,
    /// The name the statement gives it (`CONSTRAINT pk PRIMARY KEY (…)`), empty when it gives none.
    pub key_name: String,
    /// Each identity column (as written), with its options and whether it is ALWAYS.
    pub identity: BTreeMap<String, Identity>,
    /// The columns said NOT NULL (as written).
    pub not_null: Vec<String>,
    /// Each column's DEFAULT, as written.
    pub defaults: BTreeMap<String, String>,
    /// Each CHECK: its name (Postgres's when none is written) and its condition, as written.
    pub checks: Vec<(String, String)>,
    /// The checks that keep (EXPECT) or leave out (ON VIOLATION DROP ROW) a row instead of failing its write, ids not given.
    pub expect: Vec<crate::rules::Expect>,
    /// The WITH options, the names lowercased and the values as text.
    pub options: BTreeMap<String, String>,
    /// The MERGE functions by column (`merge = 'total:sum'`).
    pub merge: BTreeMap<String, String>,
    /// The UNIQUE, and the PRIMARY KEY and FOREIGN KEY said NOT ENFORCED, constraints (`constraints_of`).
    pub constraints: Vec<Constraint>,
}

/// What a `LIKE t [INCLUDING … | EXCLUDING …]` takes of t beside its columns, their types and their NOT NULL, as Postgres
/// says it: a later word wins over an earlier one.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Taken {
    pub defaults: bool,
    pub identity: bool,
    pub constraints: bool,
    pub indexes: bool,
}

/// The table's name in the pseudo column that a `LIKE t` in a CREATE TABLE's list is read as (`dialect::columns_named`): a
/// column named `like`, unquoted, of the type t.
pub fn like_mut(c: &mut ast::ColumnDef) -> Option<&mut ast::ObjectName> {
    match &mut c.data_type {
        ast::DataType::Custom(t, _) if c.name.quote_style.is_none() && c.name.value.eq_ignore_ascii_case("like") => Some(t),
        _ => None,
    }
}

/// The table such a column names, and what is taken of it.
pub fn like(c: &ast::ColumnDef) -> Result<Option<(ast::ObjectName, Taken)>> {
    let Some(table) = like_mut(&mut c.clone()).map(|t| t.clone()) else { return Ok(None) };
    let mut taken = Taken::default();
    let ast::DataType::Custom(_, words) = &c.data_type else { return Ok(None) };
    for pair in words.chunks(2) {
        let (on, what) = (pair[0].eq_ignore_ascii_case("including"), pair.get(1).map(|w| w.to_lowercase()).unwrap_or_default());
        match what.as_str() {
            "all" => taken = Taken { defaults: on, identity: on, constraints: on, indexes: on },
            "defaults" => taken.defaults = on,
            "identity" => taken.identity = on,
            "constraints" => taken.constraints = on,
            "indexes" => taken.indexes = on,
            // (what a table here has none of, or, a comment, keeps for itself)
            "comments" | "compression" | "generated" | "statistics" | "storage" => {}
            _ => return Err(crate::codes::coded("42601", format!("LIKE {table} … {}: ALL, COMMENTS, COMPRESSION, CONSTRAINTS, DEFAULTS, GENERATED, IDENTITY, INDEXES, STATISTICS or STORAGE", pair.join(" ").to_uppercase()))),
        }
    }
    Ok(Some((table, taken)))
}

/// A LIKE's columns and constraints: `of`, the CREATE TABLE of the table it names (`objects::table_sql`), without what isn't
/// `taken`. The names of its key and its UNIQUEs are left out, so the new table names its own, as Postgres's does; a CHECK
/// keeps its name. A FOREIGN KEY is never taken. `serial` gives a column's DEFAULT where Postgres has one and the table an
/// identity: a `serial` column's, which counts in the sequence of the table it is LIKE.
pub fn like_that(of: ast::CreateTable, taken: Taken, serial: &dyn Fn(&str) -> Option<ast::Expr>) -> (Vec<ast::ColumnDef>, Vec<ast::TableConstraint>) {
    use ast::{ColumnOption, ColumnOptionDef, TableConstraint};
    let mut columns = of.columns;
    let key: Vec<String> = of.constraints.iter().flat_map(|k| match k {
        TableConstraint::PrimaryKey(k) => k.columns.iter().map(|c| c.column.expr.to_string().trim_matches('"').to_string()).collect(),
        _ => vec![],
    }).collect();
    for c in &mut columns {
        let name = ident(&c.name);
        let next = serial(&name);
        let numbered = c.options.iter().any(|o| matches!(o.option, ColumnOption::Generated { .. } | ColumnOption::Identity(_)));
        c.options.retain(|o| match &o.option {
            ColumnOption::NotNull => true,
            ColumnOption::Default(_) => taken.defaults,
            ColumnOption::Generated { .. } | ColumnOption::Identity(_) => taken.identity && next.is_none(),
            _ => false,
        });
        let mut add = |option| c.options.push(ColumnOptionDef { name: None, option });
        // (a key's column and an identity's are NOT NULL, which their table's text leaves unsaid)
        if (numbered && !(taken.identity && next.is_none())) || (!taken.indexes && key.contains(&name)) {
            add(ColumnOption::NotNull);
        }
        if let Some(next) = next.filter(|_| taken.defaults) {
            add(ColumnOption::Default(next));
        }
    }
    let constraints = of.constraints.into_iter().filter_map(|mut k| {
        let keep = match &mut k {
            TableConstraint::Check(_) => taken.constraints,
            TableConstraint::PrimaryKey(k) => { k.name = None; taken.indexes }
            TableConstraint::Unique(k) => { k.name = None; taken.indexes }
            _ => false,
        };
        keep.then_some(k)
    }).collect();
    (columns, constraints)
}

/// A CHECK said NOT ENFORCED was enforced: refused, with what lets such rows in. So is one with a clause that its functions don't take.
pub(crate) fn check_enforced(k: &ast::CheckConstraint) -> Result<()> {
    let e = || crate::text::print(&*k.expr);
    ensure!(k.enforced != Some(false), crate::codes::coded("0A000", format!("CHECK ({}) NOT ENFORCED isn't taken: write CONSTRAINT name EXPECT ({}), which lets the rows in and counts those that break it, or leave the CHECK out", e(), e())));
    crate::dropped_clauses::refused_in(&k.expr)
}

/// What `c` declares (see `Declared`). Its refusals are the node's, with the same codes and words.
pub fn declared(c: &ast::CreateTable) -> Result<Declared> {
    if c.on_commit.is_some() && !c.temporary {
        return Err(crate::codes::coded("42P16", "ON COMMIT can only be used on temporary tables"));
    }
    // (a column as SQL names it: unquoted, in lower case; quoted, as written, as the table's columns are)
    let name = |e: &ast::Expr| match e {
        ast::Expr::Identifier(i) => ident(i),
        e => e.to_string().trim_matches('"').to_string(),
    };
    // (a PRIMARY KEY said NOT ENFORCED is a fact, not the key: `informational`)
    let mut key: Vec<String> = c.constraints.iter().flat_map(|k| match k {
        ast::TableConstraint::PrimaryKey(pk) if !informational(&pk.characteristics) => pk.columns.iter().map(|i| name(&i.column.expr)).collect(),
        _ => vec![],
    }).collect();
    key.extend(c.columns.iter().filter(|c| c.options.iter().any(|o| matches!(&o.option, ast::ColumnOption::PrimaryKey(pk) if !informational(&pk.characteristics)))).map(|c| ident(&c.name)));
    let of_table = c.constraints.iter().filter_map(|k| match k { ast::TableConstraint::PrimaryKey(pk) => Some((pk, None)), _ => None });
    let of_columns = c.columns.iter().flat_map(|c| &c.options).filter_map(|o| match &o.option { ast::ColumnOption::PrimaryKey(pk) => Some((pk, o.name.as_ref())), _ => None });
    let enforced = of_table.chain(of_columns).find(|(pk, _)| !informational(&pk.characteristics));
    if let Some((pk, _)) = enforced {
        deferred(&pk.characteristics)?;
    }
    // (a table made of its columns: one of a query, a file or another table has them from there)
    let (listed, elsewhere) = (|k: &str| c.columns.iter().any(|c| ident(&c.name) == k), c.columns.is_empty() || c.query.is_some() || c.like.is_some() || c.clone.is_some());
    if let Some(k) = key.iter().find(|k| !elsewhere && !listed(k)) {
        return Err(crate::codes::coded("42703", format!("column \"{k}\" named in key does not exist")));
    }
    let key_name = enforced.and_then(|(pk, before)| pk.name.as_ref().or(before)).map(ident).unwrap_or_default();
    let identity: BTreeMap<String, Identity> = c.columns.iter().filter_map(|c| identity_of(c).transpose().map(|i| i.map(|i| (ident(&c.name), i)))).collect::<Result<_>>().map_err(definition)?;
    let not_null: Vec<String> = c.columns.iter().filter(|c| c.options.iter().any(|o| matches!(o.option, ast::ColumnOption::NotNull))).map(|c| ident(&c.name)).collect();
    let defaults: BTreeMap<String, String> = c.columns.iter().filter_map(|c| c.options.iter().find_map(|o| match &o.option {
        ast::ColumnOption::Default(e) => Some((ident(&c.name), crate::text::print(e))),
        _ => None,
    })).collect();
    // CHECKs, named as Postgres names them when they aren't (`rules::check_name`: `{table}_{column}_check`, `{table}_check`),
    // past the names its rules that keep or leave out a row took
    let table = object(&c.name).rsplit('.').next().unwrap_or_default().to_string();
    let Carried { expect, links, unique } = carried(c)?;
    let mut checks: Vec<(String, String)> = vec![];
    let mut check = |name: Option<&ast::Ident>, expr: &ast::Expr| -> Result<()> {
        let cond = crate::text::print(expr);
        let taken = |n: &str| checks.iter().any(|(c, _)| c == n) || expect.iter().any(|e| e.name == n);
        let name = name.map(ident).unwrap_or_else(|| crate::rules::check_name(&table, &cond, crate::rules::OnViolation::Fail, &taken));
        if checks.iter().any(|(c, _)| *c == name) {
            return Err(crate::codes::coded("42710", format!("check constraint \"{name}\" already exists")));
        }
        checks.push((name, cond));
        Ok(())
    };
    for col in &c.columns {
        for o in &col.options {
            if let ast::ColumnOption::Check(k) = &o.option {
                check_enforced(k)?;
                check(k.name.as_ref().or(o.name.as_ref()), &k.expr)?;
            }
        }
    }
    for k in &c.constraints {
        if let ast::TableConstraint::Check(k) = k {
            check_enforced(k)?;
            check(k.name.as_ref(), &k.expr)?;
        }
    }
    let mut opts: BTreeMap<String, String> = BTreeMap::new();
    if let ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o) = &c.table_options {
        for o in o {
            if let ast::SqlOption::KeyValue { key, value } = o {
                if key.value != CARRIED {
                    opts.extend([option(key, value)]);
                }
            }
        }
    }
    // (`PARTITION BY`, `CLUSTER BY`, `SEQUENCE BY`, `TTL` and `MERGE sum` came in as these options: `layout.rs`)
    if let o @ (ast::CreateTableOptions::Plain(_) | ast::CreateTableOptions::TableProperties(_)) = &c.table_options {
        // (MySQL's `ENGINE=…` and the like: a feature of another engine, refused by name with its SQLSTATE)
        return Err(crate::codes::coded("0A000", format!("CREATE TABLE {} … {o}: a table's options go in WITH (name = value, …)", c.name)));
    }
    // (Postgres's storage parameters: checked as Postgres checks them, and kept nowhere)
    let mut taken = vec![];
    for (k, v) in &opts {
        if storage_parameter(k, v)? {
            taken.push(k.as_str());
        }
    }
    kept_nowhere(&taken);
    opts.retain(|k, v| !matches!(storage_parameter(k, v), Ok(true)));
    if let Some(k) = opts.keys().find(|k| !OPTIONS.contains(&k.as_str())) {
        return Err(crate::codes::coded("22023", format!("CREATE TABLE … WITH ({k} = …): tables take {}", OPTIONS.join(", ")))); // (invalid_parameter_value, as Postgres refuses an option it doesn't know)
    }
    let mut d = Declared { key, key_name, identity, not_null, defaults, checks, expect, options: opts, merge: BTreeMap::new(), constraints: vec![] };
    // (the last `:`: a column's name may hold one, a function's never; one with none is refused: the table would replace its
    // rows where its writer meant them combined)
    d.merge = d.list("merge").unwrap_or_default().iter().map(|m| match m.rsplit_once(':') {
        Some((c, f)) => Ok((crate::text::unquoted(c), f.into())),
        None => Err(crate::codes::coded("22023", format!("CREATE TABLE … WITH (merge = '{m}'): name each column and how its values combine (sum, count, min or max), as merge = 'amount:sum, n:count'"))),
    }).collect::<Result<_>>()?;
    // (the key is named after the checks, those that keep or leave out a row among them, and the rest after both, as Postgres
    // does: one it names itself goes past the names taken)
    let mut names: HashMap<String, bool> = d.checks.iter().map(|(n, _)| n).chain(d.expect.iter().map(|e| &e.name)).map(|n| (n.clone(), false)).collect();
    if !d.key.is_empty() {
        let called = crate::table_record::pkey(&d.key_name, &table);
        if names.contains_key(&called) {
            if !d.key_name.is_empty() {
                return Err(name_taken(&table, &called, false));
            }
            d.key_name = crate::rules::free_name(&called, &|n| names.contains_key(n));
        }
        names.insert(crate::table_record::pkey(&d.key_name, &table), true);
    }
    d.constraints = constraints_beside(c, &table, &links, names).map_err(definition)?;
    d.constraints.extend(unique);
    Ok(d)
}

impl Declared {
    /// A WITH option as a list of names (`text::names`).
    pub fn list(&self, k: &str) -> Option<Vec<String>> { self.options.get(k).map(|v| crate::text::names(v)) }

    /// Is the table keyed: its key is checked by a plain INSERT, and no MERGE combines its rows (`TableMeta::key_checked`).
    pub fn keyed(&self) -> bool { !self.key.is_empty() && self.merge.is_empty() }
}

/// Must a write give `column` a value: it is NOT NULL, or a key's, or an identity column. `create_table` and `of_create` both
/// read it so, by the column's name as the table's columns have it.
pub fn required(column: &str, not_null: &[String], key: &[String], identity: &BTreeMap<String, Identity>) -> bool {
    not_null.iter().any(|c| c == column) || key.iter().any(|c| c == column) || identity.contains_key(column)
}

/// The option a CREATE TABLE's parse carries its checks that keep or leave out a row in (`carry`): `write::parse` puts it
/// there from their words (`listed`), and refuses a statement that writes it itself.
pub const CARRIED: &str = "expect";

/// What `carry` puts on a parse (JSON, under `CARRIED`): what a CREATE TABLE declares that the parser has no words for.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Carried {
    /// Its checks that keep or leave out a row.
    #[serde(default)]
    pub expect: Vec<crate::rules::Expect>,
    /// Each FOREIGN KEY's ON VIOLATION by its name.
    #[serde(default)]
    pub links: Vec<(String, crate::rules::OnViolation)>,
    /// The UNIQUEs over expressions, or for some rows, of the tables it is LIKE (`INCLUDING INDEXES`): no name, `create_table` gives one.
    #[serde(default)]
    pub unique: Vec<Constraint>,
}

/// `c` carries `what` to `declared`, in the place of what it carried (`CARRIED`).
pub fn carry(c: &mut ast::CreateTable, what: &Carried) {
    if let ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o) = &mut c.table_options {
        o.retain(|o| !matches!(o, ast::SqlOption::KeyValue { key, .. } if key.value == CARRIED));
    }
    if what.expect.is_empty() && what.links.is_empty() && what.unique.is_empty() {
        return;
    }
    let j = serde_json::json!(what).to_string();
    let o = ast::SqlOption::KeyValue { key: ast::Ident::new(CARRIED), value: ast::Expr::value(ast::Value::SingleQuotedString(j)) };
    match &mut c.table_options {
        ast::CreateTableOptions::With(v) | ast::CreateTableOptions::Options(v) => v.push(o),
        other => *other = ast::CreateTableOptions::With(vec![o]),
    }
}

/// What `c` carries (`carry`): nothing, for most.
pub fn carried(c: &ast::CreateTable) -> Result<Carried> {
    let (ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o)) = &c.table_options else { return Ok(Carried::default()) };
    match o.iter().find_map(|o| match o {
        ast::SqlOption::KeyValue { key, value } if key.value == CARRIED => Some(option_text(value)),
        _ => None,
    }) {
        Some(j) => crate::from_json::read(&j).context("a CREATE TABLE's checks"),
        None => Ok(Carried::default()),
    }
}

/// Does a statement's own text give `CARRIED`, which only `carry` may (`write::parse` refuses it)?
pub fn carries(c: &ast::CreateTable) -> bool {
    matches!(&c.table_options, ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o) if o.iter().any(|o| matches!(o, ast::SqlOption::KeyValue { key, .. } if key.value.eq_ignore_ascii_case(CARRIED))))
}

/// What `listed` reads of a statement's checks that keep or leave out a row: words sqlparser doesn't take.
#[derive(Debug, PartialEq)]
pub enum Listed {
    /// A CREATE TABLE (or an ALTER TABLE … ADD CHECK (…) ON VIOLATION FAIL): the text to parse instead, without them (each
    /// CHECK given no name named where it stands, so names follow the written order), them, and each FOREIGN KEY said
    /// ON VIOLATION, by its name (an ALTER's: its one, named or not).
    Text(String, Vec<crate::rules::Expect>, Vec<(String, crate::rules::OnViolation)>),
    /// `ALTER TABLE t ADD [CONSTRAINT n] EXPECT (…) | CHECK (…) ON VIOLATION DROP ROW`: its table as written, and
    /// the check (an empty name: its leader names it among the table's, `rules::check_name`).
    Add { table: String, rule: crate::rules::Expect },
}

/// A statement's tokens but whitespace and comments, with their bytes: what `listed` and a view's list read.
pub(crate) struct Words<'a> {
    sql: &'a str,
    t: std::sync::Arc<crate::text::Tokens>,
    solid: Vec<usize>,
}

impl<'a> Words<'a> {
    pub(crate) fn of(sql: &'a str) -> Option<Words<'a>> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let t = crate::text::tokens(sql)?;
        let solid = (0..t.toks.len()).filter(|&i| !matches!(t.toks[i], Token::Whitespace(_))).collect();
        Some(Words { sql, t, solid })
    }
    pub(crate) fn len(&self) -> usize { self.solid.len() }
    pub(crate) fn token(&self, i: usize) -> Option<&datafusion::sql::sqlparser::tokenizer::Token> { self.solid.get(i).map(|&j| &self.t.toks[j]) }
    /// Token `i`, an unquoted word, in capitals; "" for anything else.
    pub(crate) fn word(&self, i: usize) -> String {
        match self.token(i) {
            Some(datafusion::sql::sqlparser::tokenizer::Token::Word(w)) if w.quote_style.is_none() => w.value.to_uppercase(),
            _ => String::new(),
        }
    }
    pub(crate) fn is(&self, i: usize, t: datafusion::sql::sqlparser::tokenizer::Token) -> bool { self.token(i) == Some(&t) }
    /// Token `i` as a name: unquoted in lower case, quoted as written.
    pub(crate) fn name(&self, i: usize) -> Option<String> {
        match self.token(i) {
            Some(datafusion::sql::sqlparser::tokenizer::Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_lowercase()),
            Some(datafusion::sql::sqlparser::tokenizer::Token::Word(w)) => Some(w.value.clone()),
            _ => None,
        }
    }
    pub(crate) fn start(&self, i: usize) -> usize { self.t.start[self.solid[i]] }
    pub(crate) fn end(&self, i: usize) -> usize { self.t.end[self.solid[i]] }
    /// Tokens `a` to `b` as written (a token's own Display drops a string's doubled quote, `'it''s'`).
    pub(crate) fn text(&self, a: usize, b: usize) -> &'a str { &self.sql[self.start(a)..self.end(b)] }
    /// The `)` closing the `(` at `open`.
    pub(crate) fn close(&self, open: usize) -> Option<usize> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let mut depth = 0usize;
        for i in open..self.len() {
            match self.token(i)? {
                Token::LParen => depth += 1,
                Token::RParen if depth == 1 => return Some(i),
                Token::RParen => depth = depth.checked_sub(1)?,
                _ => {}
            }
        }
        None
    }
    /// The items of the list whose `(` is at `open`, each its first and last token, and the index of its `)`.
    pub(crate) fn items(&self, open: usize) -> Option<(Vec<(usize, usize)>, usize)> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let close = self.close(open)?;
        let (mut items, mut from, mut depth) = (vec![], open + 1, 0usize);
        for i in open + 1..close {
            match self.token(i)? {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Comma if depth == 0 => {
                    items.push((from, i - 1));
                    from = i + 1;
                }
                _ => {}
            }
        }
        items.push((from, close - 1));
        Some((items.into_iter().filter(|(a, b)| a <= b).collect(), close))
    }
}

/// A check as its words are read (`rule_at`): its name if given, what it does, its condition (grouped once,
/// `grouping::expression`), the tokens it spans, and whether it said ON VIOLATION.
pub(crate) struct Rule {
    pub name: Option<String>,
    pub on: crate::rules::OnViolation,
    pub check: String,
    pub span: (usize, usize),
    pub open: usize,
    pub said: bool,
}

/// The check that starts at token `k`: `[CONSTRAINT n] CHECK (…) [ON VIOLATION DROP ROW | FAIL [UPDATE]]` or
/// `[CONSTRAINT n] EXPECT (…)` (a word `expect` with no `(` after it is a name). None where none starts. EXPECT takes no
/// ON VIOLATION (42601, M19: his yes 12-02).
pub(crate) fn rule_at(w: &Words, k: usize) -> Result<Option<Rule>> {
    use crate::rules::OnViolation;
    use datafusion::sql::sqlparser::tokenizer::Token;
    let (name, at) = match w.word(k).as_str() {
        "CONSTRAINT" => (Some(w.name(k + 1).context("CONSTRAINT <name> CHECK (…)")?), k + 2),
        _ => (None, k),
    };
    let on = match w.word(at).as_str() {
        "CHECK" => OnViolation::Fail,
        "EXPECT" if w.is(at + 1, Token::LParen) => OnViolation::Keep,
        _ => return Ok(None),
    };
    let said = w.word(at);
    ensure!(w.is(at + 1, Token::LParen), "{said} (…): the condition in parentheses");
    let close = w.close(at + 1).with_context(|| format!("{said} (…): the condition in parentheses"))?;
    ensure!(close > at + 2, "{said} (…): a condition");
    let check = crate::grouping::expression(w.text(at + 2, close - 1)).into_owned(); // (grouped once, here: every write runs it)
    if let Ok(e) = crate::parsed::expression(&check) {
        crate::dropped_clauses::refused_in(&e)?;
    }
    if !(w.word(close + 1) == "ON" && w.word(close + 2) == "VIOLATION") {
        return Ok(Some(Rule { name, on, check, span: (k, close), open: at, said: false }));
    }
    if on == OnViolation::Keep {
        return Err(crate::codes::coded("42601", "EXPECT (…) should hold: a row that breaks it is kept and counted, and takes no ON VIOLATION. CHECK (…) must hold: write CHECK (…) ON VIOLATION DROP ROW to leave such a row out, or CHECK (…) to fail its write"));
    }
    let Some((on, end)) = violation(w, close + 1) else { bail!("after {said} (…): ON VIOLATION DROP ROW, or ON VIOLATION FAIL") };
    Ok(Some(Rule { name, on, check, span: (k, end), open: at, said: true }))
}

/// The words after `ON VIOLATION` (`ON` at `k`): what a row that breaks the rule does, and the clause's last token. One
/// grammar for a CHECK's (`rule_at`) and a FOREIGN KEY's (`link_at`, which takes FAIL bare).
fn violation(w: &Words, k: usize) -> Option<(crate::rules::OnViolation, usize)> {
    use crate::rules::OnViolation;
    match (w.word(k + 2).as_str(), w.word(k + 3).as_str()) {
        ("DROP", "ROW") => Some((OnViolation::Drop, k + 3)),
        ("FAIL", "UPDATE") => Some((OnViolation::Fail, k + 3)),
        ("FAIL", _) => Some((OnViolation::Fail, k + 2)),
        _ => None,
    }
}

/// A FOREIGN KEY's `ON VIOLATION …` as `link_at` reads it: the key's name if written, the token its definition starts at
/// (where a name is written for one given none), its columns, what it does, and the clause's tokens (`ON` to its last).
struct LinkWords {
    name: Option<String>,
    at: usize,
    columns: Vec<String>,
    on: crate::rules::OnViolation,
    clause: (usize, usize),
}

/// The FOREIGN KEY whose `ON VIOLATION` starts at token `k` (`ON`), in the item (or ALTER change) that starts at `from`: a
/// table's `[CONSTRAINT n] FOREIGN KEY (…) REFERENCES …`, or a column's `… [CONSTRAINT n] REFERENCES …`, the last of its
/// constraints before the clause. The clause stands right after NOT ENFORCED and says DROP ROW or a bare FAIL (L6's rule
/// 1); anywhere else it is refused (42601), saying where it goes.
fn link_at(w: &Words, from: usize, k: usize) -> Result<LinkWords> {
    let place = || crate::codes::coded("42601", "ON VIOLATION is said right after a FOREIGN KEY's NOT ENFORCED (… REFERENCES t (…) NOT ENFORCED ON VIOLATION DROP ROW | FAIL), or after a CHECK (…)");
    if k < 2 || w.word(k - 2) != "NOT" || w.word(k - 1) != "ENFORCED" {
        return Err(place());
    }
    // (FAIL bare: a FOREIGN KEY takes no FAIL UPDATE)
    let Some((on, end)) = violation(w, k).filter(|_| w.word(k + 3) != "UPDATE") else {
        return Err(crate::codes::coded("42601", "after … NOT ENFORCED: ON VIOLATION DROP ROW, or ON VIOLATION FAIL"));
    };
    let head = if w.word(from) == "CONSTRAINT" { from + 2 } else { from };
    let (at, columns) = if w.word(head) == "FOREIGN" && w.word(head + 1) == "KEY" {
        if !w.is(head + 2, datafusion::sql::sqlparser::tokenizer::Token::LParen) {
            return Err(place());
        }
        let (items, _) = w.items(head + 2).ok_or_else(place)?;
        (from, items.iter().map(|&(a, _)| w.name(a).unwrap_or_default()).collect())
    } else {
        let last = (from + 1..k).rev().find(|&j| matches!(w.word(j).as_str(), "REFERENCES" | "PRIMARY" | "UNIQUE" | "CHECK")).filter(|&j| w.word(j) == "REFERENCES").ok_or_else(place)?;
        let at = if last >= 2 && w.word(last - 2) == "CONSTRAINT" { last - 2 } else { last };
        (at, vec![w.name(from).unwrap_or_default()])
    };
    let name = if w.word(at) == "CONSTRAINT" { w.name(at + 1) } else { None };
    Ok(LinkWords { name, at, columns, on, clause: (k, end) })
}

/// An ALTER TABLE t ADD that adds a column (`ADD [COLUMN] [IF NOT EXISTS] c type …`, from token `k`), up to its change's
/// end: a check in it that keeps or leaves out a row is refused by name (0A000), as a plain CHECK there is
/// (`rules::alter::not_alone`), never a parse error. None for anything else, sqlparser's to read.
fn added_alone(w: &Words, table: &str, mut k: usize) -> Result<Option<Listed>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    if w.word(k) == "COLUMN" {
        k += 1;
    }
    if w.word(k) == "IF" && w.word(k + 1) == "NOT" && w.word(k + 2) == "EXISTS" {
        k += 3;
    }
    if matches!(w.word(k).as_str(), "CONSTRAINT" | "PRIMARY" | "UNIQUE" | "FOREIGN") {
        return Ok(None);
    }
    let column = k;
    k += 1;
    while k < w.len() && !w.is(k, Token::Comma) {
        match rule_at(w, k)? {
            Some(r) if r.on != crate::rules::OnViolation::Fail || r.said => {
                return Err(crate::codes::coded("0A000", crate::rules::alter::not_alone(table, w.text(column, column), w.text(r.span.0, r.span.1))));
            }
            Some(r) => k = r.span.1 + 1,
            None if w.is(k, Token::LParen) => k = w.close(k).map_or(w.len(), |c| c + 1),
            None => k += 1,
        }
    }
    Ok(None)
}

/// A FOREIGN KEY's column list after SET NULL or SET DEFAULT (`ON DELETE SET NULL (a)`), which sqlparser doesn't read (42601): refused
/// by name, as Pondra has no list on a key's action yet. Postgres takes one after ON DELETE only; the rest is left out, and every
/// column of the key is set.
fn refused_column_lists(sql: &str) -> Result<()> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(w) = Words::of(sql) else { return Ok(()) };
    for k in 0..w.len() {
        let action = w.word(k + 3);
        if w.word(k) != "ON" || w.word(k + 2) != "SET" || !matches!(action.as_str(), "NULL" | "DEFAULT") || !w.is(k + 4, Token::LParen) {
            continue;
        }
        let set = format!("SET {action}");
        match w.word(k + 1).as_str() {
            "DELETE" => return Err(crate::codes::coded("0A000", format!("ON DELETE {set} (…): a list of columns isn't taken yet: leave it out, and every column of the key is set"))),
            "UPDATE" => return Err(crate::codes::coded("0A000", format!("a column list with {set} is only supported for ON DELETE actions"))),
            _ => {}
        }
    }
    Ok(())
}

/// A CREATE TABLE's or an ALTER TABLE … ADD's checks that keep (`EXPECT (…)`) or leave out (`CHECK (…) ON VIOLATION DROP
/// ROW`) a row, which sqlparser doesn't read: taken out of the text, from the table's list or a column's definition, and
/// given back (`Listed`). None for every other statement, at the cost of a look at its head and one case-blind scan of its
/// text for either word.
pub fn listed(sql: &str) -> Result<Option<Listed>> {
    use crate::rules::{Expect, OnViolation};
    use datafusion::sql::sqlparser::tokenizer::Token;
    let head = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default();
    let creates = head.eq_ignore_ascii_case("create") || head.eq_ignore_ascii_case("alter");
    // (a column list after a FOREIGN KEY's SET NULL or SET DEFAULT is read as words here, before the early return: sqlparser doesn't read it)
    if creates && crate::text::contains_ci(sql, "references") {
        refused_column_lists(sql)?;
    }
    if !creates || !(crate::text::contains_ci(sql, "expect") || crate::text::contains_ci(sql, "violation")) {
        return Ok(None);
    }
    let Some(w) = Words::of(sql) else { return Ok(None) };
    let on_at = |k: usize| w.word(k) == "ON" && w.word(k + 1) == "VIOLATION";
    let mut i;
    let skip = |words: &[&str], i: &mut usize| {
        while words.contains(&w.word(*i).as_str()) {
            *i += 1;
        }
    };
    if w.word(0) == "ALTER" {
        // ALTER TABLE [IF EXISTS] [ONLY] t ADD [CONSTRAINT n] …: a check that keeps or leaves out a row, the change itself
        if w.word(1) != "TABLE" {
            return Ok(None);
        }
        i = 2;
        if w.word(i) == "IF" && w.word(i + 1) == "EXISTS" {
            i += 2;
        }
        if w.word(i) == "ONLY" {
            i += 1;
        }
        let first = i;
        i += 1;
        while w.is(i, Token::Period) {
            i += 2;
        }
        let table = w.text(first, i - 1).to_string();
        if w.word(i) != "ADD" {
            return Ok(None);
        }
        // ALTER TABLE t ADD [CONSTRAINT n] FOREIGN KEY (…) REFERENCES … NOT ENFORCED ON VIOLATION …: the clause taken out and
        // given back (`write::parse` sets it on the one constraint the change adds)
        let head = if w.word(i + 1) == "CONSTRAINT" { i + 3 } else { i + 1 };
        if w.word(head) == "FOREIGN" {
            let Some(k) = (head..w.len()).find(|&k| on_at(k)) else { return Ok(None) };
            let l = link_at(&w, i + 1, k)?;
            ensure!((l.clause.1 + 1..w.len()).all(|j| w.is(j, Token::SemiColon)), "ALTER TABLE {table} ADD … FOREIGN KEY … ON VIOLATION …: one change, the statement's last");
            let rest = format!("{}{}", &sql[..w.end(l.clause.0 - 1)], &sql[w.end(l.clause.1)..]);
            return Ok(Some(Listed::Text(rest, vec![], vec![(l.name.unwrap_or_default(), l.on)])));
        }
        let Some(r) = rule_at(&w, i + 1)? else { return added_alone(&w, &table, i + 1) };
        if r.on == OnViolation::Fail && !r.said {
            return Ok(None); // (sqlparser's own: a plain ADD CHECK)
        }
        ensure!((r.span.1 + 1..w.len()).all(|j| w.is(j, Token::SemiColon)), "ALTER TABLE {table} ADD … {} (…): one change, the statement's last", w.word(r.open));
        return Ok(Some(match r.on {
            OnViolation::Fail => Listed::Text(format!("{}{}", &sql[..w.end(w.close(r.open + 1).unwrap_or(r.span.1))], &sql[w.end(r.span.1)..]), vec![], vec![]), // (ON VIOLATION FAIL: a plain CHECK)
            on => Listed::Add { table, rule: Expect { name: r.name.unwrap_or_default(), check: r.check, on, id: String::new() } },
        }));
    }
    // CREATE [OR REPLACE] [GLOBAL | LOCAL] [TEMP | TEMPORARY | UNLOGGED | TRANSIENT] TABLE [IF NOT EXISTS] t (…)
    i = 1;
    skip(&["OR", "REPLACE"], &mut i);
    skip(&["GLOBAL", "LOCAL"], &mut i);
    skip(&["TEMP", "TEMPORARY", "UNLOGGED", "TRANSIENT"], &mut i);
    if w.word(i) != "TABLE" {
        return Ok(None);
    }
    i += 1;
    if w.word(i) == "IF" && w.word(i + 1) == "NOT" && w.word(i + 2) == "EXISTS" {
        i += 3;
    }
    i += 1;
    while w.is(i, Token::Period) {
        i += 2;
    }
    let table = w.name(i - 1).unwrap_or_default(); // (its own name, the last part: what a check given no name is named after)
    if !w.is(i, Token::LParen) {
        return Ok(None);
    }
    let Some((items, close)) = w.items(i) else { return Ok(None) };
    // Every check in the list, where it stands: a table's item, or within a column's definition (past its name and type)
    let mut found: Vec<(usize, Rule)> = vec![]; // (its item, the check)
    let mut given: Vec<String> = vec![]; // (every name a constraint is given: a check given none is named past them)
    let mut links: Vec<(usize, LinkWords)> = vec![]; // (its item, a FOREIGN KEY said ON VIOLATION)
    for (n, &(a, b)) in items.iter().enumerate() {
        if w.word(a) == "CONSTRAINT" {
            given.extend(w.name(a + 1));
        }
        if let Some(r) = rule_at(&w, a)? {
            if r.span.1 != b && (r.on != OnViolation::Fail || r.said) {
                bail!("after {} (…): ON VIOLATION DROP ROW, or ON VIOLATION FAIL", w.word(r.open));
            }
            found.push((n, r));
            continue;
        }
        if matches!(w.word(a).as_str(), "CONSTRAINT" | "PRIMARY" | "UNIQUE" | "FOREIGN" | "EXCLUDE" | "LIKE" | "INDEX" | "KEY") {
            // (a table's constraint of another kind; a FOREIGN KEY's ON VIOLATION is read here, `link_at`)
            if let Some(k) = (a..=b).find(|&k| on_at(k)) {
                links.push((n, link_at(&w, a, k)?));
            }
            continue;
        }
        let mut k = a + 1;
        while k <= b {
            if w.word(k) == "CONSTRAINT" {
                given.extend(w.name(k + 1));
            }
            if on_at(k) {
                // (a column's FOREIGN KEY's ON VIOLATION, after its NOT ENFORCED: a CHECK's was taken with its CHECK, by `rule_at`)
                let l = link_at(&w, a, k)?;
                k = l.clause.1 + 1;
                links.push((n, l));
                continue;
            }
            match rule_at(&w, k)? {
                Some(r) if r.span.1 <= b => {
                    k = r.span.1 + 1;
                    found.push((n, r));
                }
                _ => k += 1,
            }
        }
    }
    if links.is_empty() && !found.iter().any(|(_, r)| r.on != OnViolation::Fail || r.said) {
        return Ok(None); // (plain CHECKs only: sqlparser's, named by `declared` as here)
    }
    // Names, in written order (`rules::check_name`); then each item written again: a check that keeps or leaves out a row
    // taken out (an item that is one, gone), ON VIOLATION FAIL's words taken off, a plain CHECK given its name where it stands
    let mut edits: Vec<Vec<(usize, usize, String)>> = vec![vec![]; items.len()]; // (per item: bytes from, to, written instead)
    let mut gone = vec![false; items.len()];
    let (mut expect, mut named): (Vec<Expect>, Vec<String>) = (vec![], vec![]);
    for (n, r) in found {
        let taken = |c: &str| given.iter().any(|g| g == c) || named.iter().any(|g| g == c);
        let name = r.name.clone().unwrap_or_else(|| crate::rules::check_name(&table, &r.check, r.on, &taken));
        named.push(name.clone());
        match r.on {
            OnViolation::Fail => {
                if r.name.is_none() {
                    edits[n].push((w.start(r.open), w.start(r.open), format!("CONSTRAINT \"{}\" ", name.replace('"', "\"\""))));
                }
                if r.said {
                    let cond = w.close(r.open + 1).unwrap_or(r.span.1);
                    edits[n].push((w.end(cond), w.end(r.span.1), String::new()));
                }
            }
            on => {
                match r.span.0 == items[n].0 && r.span.1 == items[n].1 {
                    true => gone[n] = true,
                    false => edits[n].push((w.start(r.span.0), w.end(r.span.1), String::new())),
                }
                expect.push(Expect { name, check: r.check, on, id: String::new() });
            }
        }
    }
    // Each FOREIGN KEY said ON VIOLATION by its name, as the parse carries it (`carry`, `said`): one given none is named where
    // it stands, as Postgres names it (`fk_name`), past every name written or given above (D2); its clause taken out
    let mut said: Vec<(String, OnViolation)> = vec![];
    for (n, l) in links {
        let name = match l.name {
            Some(name) if given.iter().filter(|g| **g == name).count() > 1 => {
                return Err(name_taken(&table, &name, false));
            }
            Some(name) => name,
            None => {
                let taken = |c: &str| given.iter().any(|g| g == c) || named.iter().any(|g| g == c);
                let name = crate::rules::free_name(&fk_name(&table, &l.columns), &taken);
                edits[n].push((w.start(l.at), w.start(l.at), format!("CONSTRAINT \"{}\" ", name.replace('"', "\"\""))));
                named.push(name.clone());
                name
            }
        };
        edits[n].push((w.end(l.clause.0 - 1), w.end(l.clause.1), String::new())); // (from the end of NOT ENFORCED)
        said.push((name, l.on));
    }
    let kept: Vec<String> = items.iter().enumerate().filter(|(n, _)| !gone[*n]).map(|(n, &(a, b))| {
        let (at, mut text) = (w.start(a), w.text(a, b).to_string());
        let mut e = std::mem::take(&mut edits[n]);
        e.order_by_key(|(f, _, _)| std::cmp::Reverse(*f));
        for (from, to, put) in e {
            text.replace_range(from - at..to - at, &put);
        }
        text
    }).collect();
    let rest = format!("{}{}{}", &sql[..w.end(i)], kept.join(", "), &sql[w.start(close)..]);
    Ok(Some(Listed::Text(rest, expect, said)))
}

/// A new table's checks as its leader takes them (`table_def`, whatever door sent its definition): each must hold of one row
/// (`rules::not_a_row_rule`) and plan over `columns`; the ones that keep or leave out a row (`expect`) are Keep or Drop, named
/// apart from every other constraint (42710), and each given an id where it has none (`pondra$expectations`' `id`: a check
/// dropped and added again counts from 0).
pub fn rules_of(table: &str, columns: &[(String, String)], checks: &[(String, String)], constraints: &[Constraint], expect: &mut [crate::rules::Expect], keyed: bool) -> Result<()> {
    use crate::rules::OnViolation;
    let empty = datafusion::arrow::record_batch::RecordBatch::new_empty(crate::answer::schema(columns)?);
    // (an EXPECT over aggregates is a whole-table rule: its totals planned over the table's columns, refused as `whole` says)
    let base = crate::defaults::base();
    let mut row_rules = vec![];
    for e in expect.iter() {
        match (e.on, crate::rules::whole::of(&e.check, base).with_context(|| format!("CONSTRAINT {}", e.name))?) {
            (OnViolation::Keep, Some(w)) => {
                if keyed {
                    // (a key's new row replaces its old one, which no running total takes back yet)
                    return Err(crate::codes::coded("0A000", format!("CONSTRAINT {} EXPECT ({}): a whole-table rule keeps running totals, which a keyed table's replaced rows would leave wrong: put it on a table without a PRIMARY KEY", e.name, e.check)));
                }
                crate::rules::whole::Partials::plan(base, &empty.schema(), &w).with_context(|| format!("CONSTRAINT {} EXPECT ({})", e.name, e.check))?;
            }
            _ => row_rules.push((&e.name, &e.check)),
        }
    }
    let conditions = checks.iter().map(|(n, c)| (n, c)).chain(row_rules);
    for (n, c) in conditions {
        if let Some(e) = crate::rules::not_a_row_rule(c, "check constraint") {
            return Err(e.context(format!("CONSTRAINT {n}")));
        }
        crate::rules::fit::breaking(crate::defaults::base(), &empty, c).with_context(|| format!("CONSTRAINT {n} CHECK ({c})"))?;
    }
    let mut names: Vec<&str> = checks.iter().map(|(n, _)| n.as_str()).chain(constraints.iter().map(|c| c.name.as_str())).collect();
    for e in expect.iter() {
        ensure!(e.on != OnViolation::Fail, "CONSTRAINT {}: a check that fails its write is one of the table's checks", e.name);
        ensure!(!e.name.is_empty(), "a check that keeps or leaves out a row is named");
        if names.contains(&e.name.as_str()) {
            return Err(name_taken(table, &e.name, false));
        }
        names.push(&e.name);
    }
    let mut ids: Vec<String> = vec![];
    for e in expect.iter_mut() {
        if e.id.is_empty() || ids.contains(&e.id) {
            e.id = uuid::Uuid::new_v4().to_string();
        }
        ids.push(e.id.clone());
    }
    Ok(())
}

/// The refusal a constraint meets when it names a column the table doesn't have (42703). `columns` are the planned columns
/// (name, type), the delete marker among them, as `create_table` has them.
pub fn constraint_columns(columns: &[(String, String)], constraints: &[Constraint]) -> Result<()> {
    match constraints.iter().flat_map(crate::over::reads).find(|c| !columns.iter().any(|(n, _)| n == *c)) {
        Some(c) => Err(crate::codes::coded("42703", format!("column \"{c}\" named in a constraint does not exist"))),
        None => Ok(()),
    }
}

/// The refusal an identity column meets when it isn't smallint, integer or bigint. `columns` are the planned columns (name,
/// type), as `create_table` has them.
pub fn identity_types(columns: &[(String, String)], identity: &BTreeMap<String, Identity>) -> Result<()> {
    if let Some((c, t)) = columns.iter().find(|(c, t)| identity.contains_key(c) && !["Int16", "Int32", "Int64"].contains(&t.as_str())) {
        bail!("{c} is an identity column: it counts in smallint, integer or bigint, not {t}");
    }
    Ok(())
}

/// Is `t` a named type (a CREATE TYPE's, that a node's catalog would hold): a name with no arguments that is no serial and not
/// VARIANT, which a node plans as text (`write::sql_type`).
fn named(t: &ast::DataType) -> bool {
    matches!(t, ast::DataType::Custom(_, args) if args.is_empty()) && serial_type(t).is_none() && !t.to_string().eq_ignore_ascii_case("variant")
}


// (the node's parser, store and sequencer make the tables these compare with: the lake only)
#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::store::{table_key, Lake, TableMeta};
    use crate::write::Stmt;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use std::sync::Arc;

    /// `partition_by` in a table's own options is read as `PARTITION BY` is, quoted or not; any other option is its text.
    #[test]
    fn a_partition_option_is_read_as_its_clause() {
        let said = |set: &str| match crate::write::parse(&format!("ALTER TABLE t SET ({set})")) {
            Some(Stmt::SetOptions(_, options, _)) => options.into_iter().map(|(_, v)| v).collect::<Vec<_>>().join(" | "),
            _ => panic!("not an ALTER TABLE … SET: {set}"),
        };
        assert_eq!(said("partition_by = (trunc(2, s), at::DATE, days(at), bucket(4, id), \"Reg ion\")"), "truncate(2, s), day(at), day(at), bucket(4, id), \"Reg ion\"");
        assert_eq!(said("partition_by = trunc(2, s)"), "truncate(2, s)");
        assert_eq!(said("partition_by = 'truncate(2, s), day(at)'"), "truncate(2, s), day(at)");
        assert_eq!(said("partition_by = '', cluster_by = (a, b)"), " | a, b");
    }

    /// The statement's CREATE TABLE, as a node parses it.
    fn create(sql: &str) -> ast::CreateTable {
        match crate::write::parse(sql) {
            Some(Stmt::Create(c)) => *c,
            _ => panic!("not a CREATE TABLE: {sql}"),
        }
    }

    /// A LIKE among a table's columns is read as the table it names and what it takes of it, and gives the columns and
    /// constraints of that table's definition: Postgres's.
    #[test]
    fn a_like_takes_what_its_words_say() {
        let items = |sql: &str| create(sql).columns.iter().map(|c| super::like(c).map(|l| l.map(|(t, taken)| (t.to_string(), taken)))).collect::<Result<Vec<_>>>();
        let taken = |defaults, identity, constraints, indexes| super::Taken { defaults, identity, constraints, indexes };
        assert_eq!(items("CREATE TABLE a (LIKE s.b)").unwrap(), [Some(("s.b".into(), taken(false, false, false, false)))]);
        assert_eq!(items("CREATE TABLE a (x int, LIKE \"B\" INCLUDING ALL EXCLUDING INDEXES INCLUDING COMMENTS, y text)").unwrap(), [None, Some(("\"B\"".into(), taken(true, true, true, false))), None]);
        assert_eq!(items("CREATE TEMP TABLE a (LIKE date INCLUDING DEFAULTS)").unwrap(), [Some(("\"date\"".into(), taken(true, false, false, false)))]);
        assert_eq!(items("CREATE TABLE a (\"like\" mood)").unwrap(), [None]);
        assert_eq!(crate::codes::of(&items("CREATE TABLE a (LIKE b INCLUDING NOTHING)").unwrap_err()), "42601");
        // (what the parser gives is written and read back as it is)
        let text = crate::text::print(&ast::Statement::CreateTable(create("CREATE TABLE a (LIKE date INCLUDING ALL, y text)")));
        assert_eq!(crate::text::print(&ast::Statement::CreateTable(create(&text))), text);

        let of = || create("CREATE TABLE t (id int GENERATED BY DEFAULT AS IDENTITY, k int, n text NOT NULL DEFAULT 'x', CONSTRAINT tk PRIMARY KEY (k), CONSTRAINT c CHECK (n <> ''), CONSTRAINT u UNIQUE (n), CONSTRAINT f FOREIGN KEY (n) REFERENCES p (n))");
        let next = |c: &str| (c == "id").then(|| crate::parsed::expression("nextval('t_id_seq')").unwrap());
        let made = |words: super::Taken, serial: bool| {
            let (columns, constraints) = super::like_that(of(), words, &|c| next(c).filter(|_| serial));
            columns.iter().map(|c| c.to_string()).chain(constraints.iter().map(|c| c.to_string())).collect::<Vec<_>>()
        };
        assert_eq!(made(super::Taken::default(), false), ["id INT NOT NULL", "k INT NOT NULL", "n TEXT NOT NULL"]);
        assert_eq!(made(taken(true, false, false, false), true), ["id INT NOT NULL DEFAULT nextval('t_id_seq')", "k INT NOT NULL", "n TEXT NOT NULL DEFAULT 'x'"]);
        assert_eq!(made(taken(true, true, true, true), false), ["id INT GENERATED BY DEFAULT AS IDENTITY", "k INT", "n TEXT NOT NULL DEFAULT 'x'", "PRIMARY KEY (k)", "CONSTRAINT c CHECK (n <> '')", "UNIQUE (n)"]);
    }

    /// `c`'s columns, each of a text type: all a page's refusals need of its form's columns.
    fn text_schema(c: &ast::CreateTable) -> SchemaRef {
        Arc::new(Schema::new(c.columns.iter().map(|w| Field::new(ident(&w.name), DataType::Utf8, true)).collect::<Vec<_>>()))
    }

    /// `c`'s columns as the node plans them (`create_spec`'s): the planned fields a page's form gives `of_create`.
    async fn planned(lake: &Lake, c: &ast::CreateTable) -> Result<SchemaRef> {
        let (columns, _, _) = crate::types::columns(lake, &c.columns).await?;
        let fields = crate::write::declared(&crate::write::columns_sql(&columns)).await?;
        Ok(Arc::new(Schema::new(fields)))
    }

    /// The node's refusal for `c`: its spec's (`create_spec`), else its table's (`create_table`), in the words it has.
    async fn node_refusal(lake: &Lake, c: &ast::CreateTable) -> Option<anyhow::Error> {
        let spec = match crate::write::create_spec(c, lake, false, &crate::auth::Principal::node().scope).await {
            Ok(spec) => spec,
            Err(e) => return Some(e),
        };
        crate::write::create_table(lake, &object(&c.name), &spec).await.err()
    }

    /// Statements the node refuses, each with the SQLSTATE and the words its refusal has.
    const REFUSED: [(&str, &str, &str); 32] = [
        ("CREATE TABLE t (a INT) ON COMMIT DELETE ROWS", "42P16", "ON COMMIT can only be used on temporary tables"),
        ("CREATE TABLE t (a INT GENERATED ALWAYS AS (a * 2) STORED)", "0A000", "generated columns come after 1.0"),
        ("CREATE TABLE t (a INT, UNIQUE (a) DEFERRABLE)", "0A000", "DEFERRABLE: a constraint is checked at each statement"),
        ("CREATE TABLE t (a INT, UNIQUE NULLS NOT DISTINCT (a))", "0A000", "UNIQUE NULLS NOT DISTINCT isn't taken yet"),
        ("CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)", "42P16", "multiple primary keys for table"),
        ("CREATE TABLE t (a INT) WITH (colour = 'red')", "22023", "tables take"),
        ("CREATE TABLE t (a INT) ENGINE=InnoDB", "0A000", "a table's options go in WITH"),
        ("CREATE TABLE t (a VARCHAR(0))", "22023", "a length is at least 1"),
        ("CREATE TABLE t (a UUID[])", "0A000", "an array of uuids isn't kept yet"),
        ("CREATE TABLE t (a INT, UNIQUE (zz))", "42703", "column \"zz\" named in a constraint does not exist"),
        ("CREATE TABLE t (a INT PRIMARY KEY, b INT, FOREIGN KEY (zz) REFERENCES s (x) NOT ENFORCED)", "42703", "named in a constraint does not exist"),
        ("CREATE TABLE t (id TEXT GENERATED ALWAYS AS IDENTITY)", "42P16", "is an identity column: it counts in smallint, integer or bigint, not Utf8"),
        ("CREATE TABLE t (a INT REFERENCES s (x) ON DELETE CASCADE NOT ENFORCED)", "0A000", "ON DELETE CASCADE: nothing cascades"),
        ("CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES s (x) ON UPDATE SET NULL NOT ENFORCED)", "0A000", "ON UPDATE SET NULL: nothing cascades"),
        ("CREATE TABLE t (a INT REFERENCES s (x) MATCH PARTIAL NOT ENFORCED)", "0A000", "MATCH PARTIAL not yet implemented"),
        ("CREATE TABLE t (a INT REFERENCES s (x) NOT ENFORCED DEFERRABLE)", "0A000", "DEFERRABLE: a constraint is checked at each statement"),
        ("CREATE TABLE t (a INT UNIQUE INITIALLY DEFERRED)", "0A000", "INITIALLY DEFERRED: a constraint is checked at each statement"),
        ("CREATE TABLE t (a INT, CONSTRAINT k PRIMARY KEY (a) DEFERRABLE)", "0A000", "DEFERRABLE: a constraint is checked at each statement"),
        ("CREATE TABLE t (a INT PRIMARY KEY INITIALLY DEFERRED)", "0A000", "INITIALLY DEFERRED: a constraint is checked at each statement"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x PRIMARY KEY (a), CONSTRAINT x UNIQUE (b))", "42P07", "relation \"x\" already exists"),
        // (two constraints of one name, given to both or to one after it named another: as Postgres 16 says each)
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x UNIQUE (a), CONSTRAINT x UNIQUE (b))", "42P07", "relation \"x\" already exists"),
        ("CREATE TABLE t (a INT PRIMARY KEY, b INT, CONSTRAINT t_pkey UNIQUE (b))", "42P07", "relation \"t_pkey\" already exists"),
        ("CREATE TABLE t (a INT UNIQUE, b INT CONSTRAINT t_a_key UNIQUE)", "42P07", "relation \"t_a_key\" already exists"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x CHECK (a > 1), CONSTRAINT x CHECK (b > 1))", "42710", "check constraint \"x\" already exists"),
        ("CREATE TABLE t (a INT, b INT CHECK (b > 0), CONSTRAINT t_b_check CHECK (a > 0))", "42710", "check constraint \"t_b_check\" already exists"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x UNIQUE (b), CONSTRAINT x CHECK (a > 1))", "42710", "constraint \"x\" for relation \"t\" already exists"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x PRIMARY KEY (b), CONSTRAINT x CHECK (a > 1))", "42710", "constraint \"x\" for relation \"t\" already exists"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x UNIQUE (a), CONSTRAINT x FOREIGN KEY (b) REFERENCES s (x) NOT ENFORCED)", "42710", "constraint \"x\" for relation \"t\" already exists"),
        ("CREATE TABLE t (a INT, b INT, CONSTRAINT x PRIMARY KEY (b), CONSTRAINT x EXPECT (a > 1))", "42710", "constraint \"x\" for relation \"t\" already exists"),
        // (MySQL's index in the list was dropped, and nothing said)
        ("CREATE TABLE t (a INT, b INT, INDEX (a, b))", "0A000", "INDEX (a, b) is MySQL's: write CREATE INDEX ON t (a, b)"),
        ("CREATE TABLE t (a INT, KEY k USING BTREE (a))", "0A000", "write CREATE INDEX k ON t (a)"),
        ("CREATE TABLE t (a TEXT, FULLTEXT KEY k (a))", "0A000", "FULLTEXT KEY k (a) is MySQL's"),
    ];

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_the_node_refuses_is_refused_the_same_by_a_page() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-create-refused-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for (sql, code, words) in REFUSED {
            let c = create(sql);
            let node = node_refusal(&lake, &c).await.unwrap_or_else(|| panic!("the node takes {sql}"));
            // (a statement whose columns the node can't plan is refused by its column types first: a text form stands in)
            let schema = match planned(&lake, &c).await {
                Ok(schema) => schema,
                Err(_) => text_schema(&c),
            };
            let page = table_of(&c, &schema, &|_| None).err().unwrap_or_else(|| panic!("a page takes {sql}"));
            assert_eq!(crate::codes::of(&page), crate::codes::of(&node), "{sql}");
            assert_eq!(format!("{page:#}"), format!("{node:#}"), "{sql}");
            assert_eq!(crate::codes::of(&page), code, "{sql}");
            assert!(crate::codes::words(&page).contains(words), "{sql}: {}", crate::codes::words(&page));
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// pgbench's `WITH (fillfactor=100)` and pg_dump's autovacuum settings are taken and kept nowhere; a value Postgres refuses
    /// is refused in its words (22023), and an option neither Postgres nor Pondra has still is.
    #[test]
    fn postgres_storage_parameters_are_taken_and_kept_nowhere() -> Result<()> {
        let d = declared(&create("CREATE TABLE pgbench_tellers (tid int NOT NULL, bid int) WITH (fillfactor=100, autovacuum_enabled='false', autovacuum_vacuum_scale_factor=0.05, cluster_by=(bid))"))?;
        assert_eq!(d.options.keys().collect::<Vec<_>>(), ["cluster_by"], "only Pondra's own are kept");
        for (sql, words) in [
            ("CREATE TABLE t (a int) WITH (fillfactor=5)", "value 5 out of bounds for option \"fillfactor\": valid values are between \"10\" and \"100\""),
            ("CREATE TABLE t (a int) WITH (fillfactor='full')", "invalid value for integer option \"fillfactor\": full"),
            ("CREATE TABLE t (a int) WITH (autovacuum_enabled='maybe')", "invalid value for boolean option \"autovacuum_enabled\": maybe"),
            ("CREATE TABLE t (a int PRIMARY KEY, n int) WITH (merge='sum')", "CREATE TABLE … WITH (merge = 'sum'): name each column and how its values combine (sum, count, min or max), as merge = 'amount:sum, n:count'"),
            ("CREATE TABLE t (a int) WITH (fill_factor=90)", "CREATE TABLE … WITH (fill_factor = …): tables take publish, cluster_by, partition_by, ttl, order_by, merge, retention, file_format, table_format, metadata_file"),
        ] {
            let Err(e) = declared(&create(sql)) else { panic!("taken: {sql}") };
            assert_eq!((crate::codes::of(&e), crate::codes::words(&e)), ("22023", words.to_string()), "{sql}");
        }
        assert!(storage_parameter("vacuum_index_cleanup", "AUTO")? && !storage_parameter("publish", "delta")?);
        // (pg_dump's TOAST table's: refused with what to write, 12-01 audit L11)
        let dumped = "CREATE TABLE public.t (a integer)\nWITH (autovacuum_enabled='false', TOAST . autovacuum_enabled='false')";
        assert_eq!(toast(dumped).as_deref(), Some("autovacuum_enabled"));
        assert_eq!(toast("ALTER TABLE t SET (toast.vacuum_truncate = on)").as_deref(), Some("vacuum_truncate"));
        for left in ["SELECT * FROM toast WHERE (toast.x = 1)", "CREATE TABLE u AS SELECT * FROM toast WHERE (toast.x = 1)", "CREATE TABLE t (a int) WITH (publish = 'toast.x = 1')", "UPDATE t SET (toast.a) = (1)"] {
            assert_eq!(toast(left), None, "{left}");
        }
        let crate::passes::Run::Refuse(refuse) = toast_pass().run else { panic!("a refusal") };
        let e = refuse(dumped).unwrap_err();
        assert_eq!(crate::codes::of(&e), "0A000");
        assert!(crate::codes::words(&e).starts_with("storage parameter toast.autovacuum_enabled: Pondra has no TOAST table"), "{e}");
        Ok(())
    }

    #[test]
    fn a_named_type_that_is_not_there_is_refused_and_serial_and_variant_are_not_named() -> Result<()> {
        let c = create("CREATE TABLE t (a mood)");
        let Err(e) = table_of(&c, &text_schema(&c), &|_| None) else { panic!("a named type") };
        assert_eq!(crate::codes::of(&e), "42704");
        assert_eq!(crate::codes::words(&e), "type \"mood\" does not exist");
        // (a serial is an integer column the form plans, a VARIANT a text one)
        let c = create("CREATE TABLE t (id SERIAL PRIMARY KEY, a VARIANT)");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false), Field::new("a", DataType::Utf8, true)]));
        table_of(&c, &schema, &|_| None)?;
        Ok(())
    }

    #[test]
    fn a_named_type_takes_its_labels_and_its_name_from_the_types_it_is_given() -> Result<()> {
        let c = create("CREATE TABLE t (a INT, m mood)");
        let t = table_of(&c, &text_schema(&c), &|n| (n == "mood").then(|| vec!["sad".into(), "ok".into()]))?;
        assert_eq!(t.column("m").and_then(|m| m.labels.clone()), Some((Some("mood".into()), vec!["sad".into(), "ok".into()])));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_page_makes_a_tables_rules_as_the_node_does() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-create-rules-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let _sequencer = crate::log::Sequencer::start(lake.clone(), None).await?;
        for sql in [
            "CREATE TABLE s (x INT PRIMARY KEY)", // (t's FOREIGN KEY's parent)
            "CREATE TABLE t (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, a TEXT NOT NULL DEFAULT 'x', u UUID, v VARCHAR(5), j JSONB, m ENUM('a','b'), n INT CHECK (n > 0), o INT UNIQUE, p INT, CONSTRAINT pq UNIQUE (p, o), CHECK (n < 100), CHECK (p <> 0), r INT REFERENCES s(x) NOT ENFORCED)",
            "CREATE TABLE t2 (a INT, b TEXT)",
            "CREATE TABLE t3 (k INT PRIMARY KEY, v BIGINT) WITH (merge = 'v:sum')",
            "CREATE TABLE t4 (id SERIAL PRIMARY KEY, a INT)",
            // (unquoted names in lower case, quoted ones as written, as the columns are)
            "CREATE TABLE t5 (Id INT PRIMARY KEY, \"Name\" TEXT NOT NULL DEFAULT 'x', Qty INT CHECK (Qty > 0), Seq BIGINT GENERATED BY DEFAULT AS IDENTITY)",
            "CREATE TABLE t6 (Ka INT, KB TEXT, V INT, PRIMARY KEY (Ka, KB))",
        ] {
            let c = create(sql);
            let name = object(&c.name);
            let page = table_of(&c, &planned(&lake, &c).await?, &|_| None)?;
            let spec = crate::write::create_spec(&c, &lake, false, &crate::auth::Principal::node().scope).await?;
            crate::write::create_table(&lake, &name, &spec).await?;
            let node = lake.cat.get::<TableMeta>(&table_key(&name)).await?.expect("the table is made").to_rules()?;
            // (t's FOREIGN KEY is a link the node checks; a page keeps no links, and is otherwise the node's table)
            assert_eq!(node.links.len(), usize::from(name == "t"), "{sql}");
            assert_eq!(page, Table { links: vec![], ..node }, "{sql}");
            if name.ends_with("t5") {
                assert_eq!(page.key, ["id"], "{sql}");
                assert!(page.column("Name").is_some_and(|c| c.not_null && c.default.is_some()), "{sql}");
                assert_eq!(page.checks.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["t5_qty_check"], "{sql}");
            }
            if name.ends_with("t6") {
                assert_eq!(page.key, ["ka", "kb"], "{sql}");
            }
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A CHECK given no name is named as Postgres names one (`rules::check_name`), column-level or table-level alike.
    #[test]
    fn checks_given_no_name_are_named_as_postgres_names_them() {
        let d = declared(&create("CREATE TABLE t (a INT CHECK (a > 0), b INT, CHECK (a > b), CHECK (b > 0), CHECK (a < 9), CONSTRAINT mine CHECK (b < 9))")).unwrap();
        let names: Vec<&str> = d.checks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["t_a_check", "t_check", "t_b_check", "t_a_check1", "mine"]);
        assert!(d.expect.is_empty());
        // (the key and a UNIQUE too, past the names the checks have: both had a name one of those was given)
        let d = declared(&create("CREATE TABLE t (a INT PRIMARY KEY, b INT UNIQUE, CONSTRAINT t_pkey CHECK (b > 0), CONSTRAINT t_b_key CHECK (b > 1))")).unwrap();
        assert_eq!((d.key_name.as_str(), d.constraints[0].name.as_str()), ("t_pkey1", "t_b_key1"));
        // (one that keeps or leaves out a row has its name as a CHECK does: the key and it had one name, and the UNIQUE was refused)
        let d = declared(&create("CREATE TABLE t (a INT PRIMARY KEY, b INT UNIQUE, CONSTRAINT t_pkey EXPECT (b > 0), CONSTRAINT t_b_key CHECK (b > 1) ON VIOLATION DROP ROW)")).unwrap();
        assert_eq!((d.key_name.as_str(), d.constraints[0].name.as_str(), d.expect.len()), ("t_pkey1", "t_b_key1", 2));
    }

    /// A table's checks as its leader takes them: each holds of one row, those that keep or leave out a row are named apart
    /// from every constraint (42710) and given ids, a given id kept unless another check has it.
    #[test]
    fn a_tables_rules_are_checked_and_given_ids_by_its_leader() {
        use crate::rules::{Expect, OnViolation};
        let columns = vec![("a".to_string(), "Int64".to_string()), ("b".to_string(), "Utf8".to_string())];
        let rule = |name: &str, check: &str, on: OnViolation, id: &str| Expect { name: name.into(), check: check.into(), on, id: id.into() };
        let checks = vec![("t_a_check".to_string(), "a > 0".to_string())];
        let mut expect = vec![rule("t_a_expect", "a < 10", OnViolation::Keep, ""), rule("t_b_check", "b <> 'x'", OnViolation::Drop, "kept"), rule("again", "a <> 5", OnViolation::Keep, "kept")];
        rules_of("t", &columns, &checks, &[], &mut expect, false).unwrap();
        assert!(!expect[0].id.is_empty() && expect[1].id == "kept" && expect[2].id != "kept" && expect[0].id != expect[2].id, "{expect:?}");
        let refused = |checks: &[(String, String)], mut expect: Vec<Expect>| rules_of("t", &columns, checks, &[], &mut expect, false).map(|_| ()).unwrap_err();
        let e = refused(&checks, vec![rule("t_a_check", "a < 10", OnViolation::Keep, "")]);
        assert_eq!(crate::codes::of(&e), "42710", "{e:#}");
        assert!(format!("{e:#}").contains(r#"constraint "t_a_check" for relation "t" already exists"#), "{e:#}");
        assert!(format!("{:#}", refused(&[], vec![rule("f", "a > 0", OnViolation::Fail, "")])).contains("one of the table's checks"));
        rules_of("t", &columns, &checks, &[], &mut [rule("s", "sum(a) > 0", OnViolation::Keep, "")], false).expect("an EXPECT over aggregates is a whole-table rule");
        let keyed = rules_of("t", &columns, &checks, &[], &mut [rule("s", "sum(a) > 0", OnViolation::Keep, "")], true).unwrap_err();
        assert_eq!(crate::codes::of(&keyed), "0A000", "{keyed:#}");
        assert_eq!(crate::codes::of(&refused(&[], vec![rule("s", "sum(a) > 0", OnViolation::Drop, "")])), "42803", "a whole table's rows aren't left out");
        assert_eq!(crate::codes::of(&refused(&[("c".into(), "sum(a) > 0".into())], vec![])), "42803", "nor does a CHECK hold of them");
        assert_eq!(crate::codes::of(&refused(&[], vec![rule("s", "sum(a) > a", OnViolation::Keep, "")])), "42803", "a column outside an aggregate");
        assert_eq!(crate::codes::of(&refused(&[], vec![rule("s", "count(DISTINCT a) > 0", OnViolation::Keep, "")])), "0A000", "no running total");
        assert_eq!(crate::codes::of(&refused(&[("c".into(), "a IN (SELECT 1)".into())], vec![])), "0A000", "a plain CHECK too");
        assert!(refused(&[], vec![rule("n", "nope > 0", OnViolation::Drop, "")]).to_string().contains("CONSTRAINT n"), "a column it hasn't");
    }

    /// A definition declares the checks a table has when their conditions and what they do are the same: the names
    /// Postgres gives (`t_a_check`) are not the ones tables made before had (`t_check`).
    #[test]
    fn a_definition_declares_a_tables_checks_by_what_they_check() {
        use crate::rules::{Expect, OnViolation};
        let mut m = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        m.checks = vec![("t_check".into(), "a > 0".into())];
        let keep = Expect { name: "big".into(), check: "a < 10".into(), on: OnViolation::Keep, id: "x".into() };
        m.expect = vec![keep.clone()];
        let spec = |checks: serde_json::Value, expect: serde_json::Value| serde_json::json!({"checks": checks, "expect": expect});
        let named = serde_json::json!([["t_a_check", "a > 0"]]);
        assert!(m.same_checks(&spec(named.clone(), serde_json::json!([{"name": "other", "check": "a < 10", "on": keep.on, "id": ""}]))));
        assert!(!m.same_checks(&spec(named.clone(), serde_json::json!([]))), "a check that keeps a row taken out");
        assert!(!m.same_checks(&spec(serde_json::json!([]), serde_json::to_value(&m.expect).unwrap())), "a CHECK taken out");
        assert!(!m.same_checks(&spec(named, serde_json::json!([{"name": "big", "check": "a < 10", "on": OnViolation::Drop, "id": ""}]))), "what it does changed");
    }

    /// A table's checks that keep or leave out a row, from their words (`listed`): taken out of the list, a table's item or
    /// within a column's definition, each named in written order (a plain CHECK where it stands), and carried on the parse to
    /// `declared`. ON VIOLATION FAIL is a plain CHECK; EXPECT takes no ON VIOLATION (42601).
    #[test]
    fn a_tables_checks_are_read_from_their_words() {
        use crate::rules::{Expect, OnViolation::{Drop, Keep}};
        let rule = |name: &str, check: &str, on| Expect { name: name.into(), check: check.into(), on, id: String::new() };
        let sql = "CREATE TABLE sales.orders (id BIGINT, amount NUMERIC(12,2) CHECK (amount > 0), customer BIGINT,\n  CONSTRAINT has_customer CHECK (customer IS NOT NULL) ON VIOLATION DROP ROW, EXPECT (amount < 10000))";
        let Some(Listed::Text(rest, expect, links)) = listed(sql).unwrap() else { panic!("read") };
        assert_eq!(rest, r#"CREATE TABLE sales.orders (id BIGINT, amount NUMERIC(12,2) CONSTRAINT "orders_amount_check" CHECK (amount > 0), customer BIGINT)"#);
        assert_eq!(expect, [rule("has_customer", "customer IS NOT NULL", Drop), rule("orders_amount_expect", "amount < 10000", Keep)]);
        assert!(links.is_empty(), "no FOREIGN KEY said ON VIOLATION");
        let d = declared(&create(sql)).unwrap();
        assert_eq!(d.checks, [("orders_amount_check".to_string(), "amount > 0".to_string())]);
        assert_eq!(d.expect, expect, "carried on the parse");
        // (a column's, beside its other options; ON VIOLATION FAIL a plain CHECK; names numbered in written order)
        let d = declared(&create("CREATE TABLE t (a INT CHECK (a > 0) ON VIOLATION DROP ROW NOT NULL, b INT EXPECT (b < 5), CHECK (a < 9) ON VIOLATION FAIL, CHECK (a <> 3))")).unwrap();
        assert_eq!(d.not_null, ["a"]);
        assert_eq!(d.expect, [rule("t_a_check", "a > 0", Drop), rule("t_b_expect", "b < 5", Keep)]);
        assert_eq!(d.checks, [("t_a_check1".to_string(), "a < 9".to_string()), ("t_a_check2".to_string(), "a <> 3".to_string())]);
        let e = listed("CREATE TABLE t (a INT, CONSTRAINT c EXPECT (a > 0) ON VIOLATION DROP ROW)").unwrap_err();
        assert_eq!(crate::codes::of(&e), "42601", "{e:#}");
        assert!(format!("{:#}", listed("CREATE TABLE t (a INT, CHECK (a > 0) ON VIOLATION SKIP)").unwrap_err()).contains("ON VIOLATION DROP ROW, or ON VIOLATION FAIL"));
        // (none: a column named expect, a statement with neither word, a plain CHECK alone)
        for sql in ["CREATE TABLE t (expect INT, expected_at TIMESTAMP)", "SELECT 1", "CREATE TABLE t (a INT CHECK (a > 0))", "INSERT INTO t VALUES ('on violation drop row')"] {
            assert_eq!(listed(sql).unwrap(), None, "{sql}");
        }
        assert!(matches!(crate::write::parse("CREATE TABLE t (a INT) WITH (expect = '[]')"), Some(Stmt::Invalid(m)) if m.contains("written in its list")), "a statement's own carrier is refused");
    }

    /// `ALTER TABLE t ADD [CONSTRAINT n] EXPECT (…) | CHECK (…) ON VIOLATION DROP ROW` is the change itself; ON VIOLATION FAIL
    /// is a plain ADD CHECK, which sqlparser reads, as one with no ON VIOLATION; a plain one given no name is named by the leader.
    #[test]
    fn an_alter_adds_a_tables_check_from_its_words() {
        use crate::constraints::Change;
        use crate::rules::{Expect, OnViolation::{Drop, Fail, Keep}};
        let rule = |name: &str, check: &str, on| Expect { name: name.into(), check: check.into(), on, id: String::new() };
        assert_eq!(listed("ALTER TABLE s.t ADD CONSTRAINT big EXPECT (a < 50);").unwrap(), Some(Listed::Add { table: "s.t".into(), rule: rule("big", "a < 50", Keep) }));
        let (table, c) = change(r#"ALTER TABLE s."T" ADD CHECK (a < 1e6) ON VIOLATION DROP ROW"#);
        assert_eq!(table, "s.T");
        assert!(matches!(c, Change::AddRule(e) if e == rule("", "a < 1e6", Drop)));
        assert!(matches!(change("ALTER TABLE t ADD CONSTRAINT p CHECK (a > 0) ON VIOLATION FAIL").1, Change::AddCheck(n, c) if n == "p" && c == "a > 0"));
        assert!(matches!(change("ALTER TABLE t ADD CHECK (a > 0)").1, Change::AddRule(e) if e == rule("", "a > 0", Fail)));
        assert_eq!(listed("ALTER TABLE t ADD CHECK (a > 0)").unwrap(), None, "sqlparser's own");
        assert!(listed("ALTER TABLE t ADD EXPECT (a > 0), ADD COLUMN b INT").is_err(), "one change, the last");
        // (a column added with one: refused by name, as a plain CHECK there is, not a parse error)
        for sql in ["ALTER TABLE s.t ADD COLUMN c INT EXPECT (c > 0)", "ALTER TABLE t ADD IF NOT EXISTS c INT NOT NULL CHECK (c > 0) ON VIOLATION DROP ROW", "ALTER TABLE t ADD COLUMN c INT CONSTRAINT p EXPECT (c > 0), ADD COLUMN d INT"] {
            let e = listed(sql).expect_err(sql);
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(format!("{e:#}").contains("takes its type, NOT NULL, a DEFAULT or an identity, no constraint") && format!("{e:#}").contains(" c … "), "{sql}: {e:#}");
        }
        assert_eq!(listed("ALTER TABLE t ADD COLUMN c INT CHECK (c > 0)").unwrap(), None, "sqlparser's own, refused there");
        assert_eq!(listed("ALTER TABLE t ADD COLUMN expect INT DEFAULT (1), ADD COLUMN d INT").unwrap(), None, "a column named expect");
    }

    /// The change one ALTER TABLE statement makes (`write::parse`'s), with its table as written.
    fn change(sql: &str) -> (String, crate::constraints::Change) {
        match crate::write::parse(sql) {
            Some(Stmt::Ddl(d)) => match &d[..] {
                [crate::ddl::Ddl::Constraint { table, change }] => (table.clone(), change.clone()),
                _ => panic!("{sql}: not one constraint's change"),
            },
            _ => panic!("{sql}: not a DDL"),
        }
    }

    /// A table's FOREIGN KEYs said ON VIOLATION, from their words (`listed`): each taken out of the text (a FOREIGN KEY given
    /// no name named where it stands, as Postgres names it), its ON VIOLATION carried by its name, and each constraint's `on`
    /// read where the words are (`declared`): DROP ROW or FAIL where said, else Keep (a link, its id empty until the leader).
    #[test]
    fn a_links_on_violation_is_read_from_its_words() {
        use crate::rules::OnViolation::{Drop, Fail, Keep};
        let sql = "CREATE TABLE shop.orders (a INT, customer BIGINT REFERENCES customers NOT ENFORCED ON VIOLATION DROP ROW UNIQUE, shop INT, CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES shops (id) NOT ENFORCED ON VIOLATION FAIL, FOREIGN KEY (a) REFERENCES things (id) NOT ENFORCED, CHECK (a > 0) ON VIOLATION DROP ROW)";
        let Some(Listed::Text(rest, expect, links)) = listed(sql).unwrap() else { panic!("read") };
        assert_eq!(rest, r#"CREATE TABLE shop.orders (a INT, customer BIGINT CONSTRAINT "orders_customer_fkey" REFERENCES customers NOT ENFORCED UNIQUE, shop INT, CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES shops (id) NOT ENFORCED, FOREIGN KEY (a) REFERENCES things (id) NOT ENFORCED)"#);
        assert_eq!((expect.len(), expect[0].name.as_str(), expect[0].on), (1, "orders_a_check", Drop));
        assert_eq!(links, [("orders_customer_fkey".to_string(), Drop), ("has_shop".to_string(), Fail)]);
        let d = declared(&create(sql)).unwrap();
        let fk = |name: &str, on: crate::rules::OnViolation, to: &str, keys: &[&str]| (name.to_string(), Kind::ForeignKey, Some(on), Some((to.to_string(), keys.iter().map(|k| k.to_string()).collect::<Vec<_>>())));
        let read: Vec<_> = d.constraints.iter().map(|c| (c.name.clone(), c.kind, c.on, c.references.clone())).collect();
        assert_eq!(read, [fk("orders_customer_fkey", Drop, "customers", &[]), ("orders_customer_key".to_string(), Kind::Unique, None, None), fk("has_shop", Fail, "shops", &["id"]), fk("orders_a_fkey", Keep, "things", &["id"])]);
        assert!(d.constraints.iter().all(|c| c.id.is_empty()), "the leader gives the ids");
        // (no ON VIOLATION said: each FOREIGN KEY a link that keeps its rows; two unnamed on one column numbered as Postgres)
        assert_eq!(listed("CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED)").unwrap(), None);
        assert_eq!(declared(&create("CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED)")).unwrap().constraints[0].on, Some(Keep));
        let d = declared(&create("CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED, FOREIGN KEY (a) REFERENCES q (id) NOT ENFORCED ON VIOLATION FAIL)")).unwrap();
        let read: Vec<_> = d.constraints.iter().map(|c| (c.name.as_str(), c.on, c.references.clone().map(|r| r.0))).collect();
        assert_eq!(read, [("t_a_fkey", Some(Keep), Some("p".to_string())), ("t_a_fkey1", Some(Fail), Some("q".to_string()))]);
    }

    /// `ON VIOLATION` is said only right after a FOREIGN KEY's NOT ENFORCED (42601, where it goes), and a name written twice
    /// is refused as Postgres refuses it (42710).
    #[test]
    fn on_violation_is_said_only_after_a_links_not_enforced() {
        for sql in [
            "CREATE TABLE t (a INT REFERENCES p (id) ON VIOLATION FAIL)",
            "CREATE TABLE t (a INT UNIQUE NOT ENFORCED ON VIOLATION FAIL)",
            "CREATE TABLE t (a INT, PRIMARY KEY (a) NOT ENFORCED ON VIOLATION DROP ROW)",
            "CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL UPDATE)",
            "CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED ON VIOLATION SKIP)",
        ] {
            let e = listed(sql).unwrap_err();
            assert_eq!(crate::codes::of(&e), "42601", "{sql}: {e:#}");
        }
        let e = listed("CREATE TABLE t (a INT CONSTRAINT k REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL, b INT CONSTRAINT k UNIQUE)").unwrap_err();
        assert_eq!(crate::codes::of(&e), "42710", "{e:#}");
    }

    /// `ALTER TABLE t ADD … FOREIGN KEY … NOT ENFORCED ON VIOLATION …` is the change itself, its ON VIOLATION on the one
    /// constraint it adds; without one it is a link that keeps its rows; ON DELETE CASCADE is refused (0A000) only as NOT ENFORCED.
    #[test]
    fn an_alter_adds_a_link_as_its_words_say() {
        use crate::constraints::Change;
        use crate::rules::OnViolation::{Drop, Fail, Keep};
        assert_eq!(listed("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) NOT ENFORCED ON VIOLATION DROP ROW").unwrap(), Some(Listed::Text("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) NOT ENFORCED".into(), vec![], vec![("".to_string(), Drop)])));
        let (table, c) = change("ALTER TABLE s.orders ADD CONSTRAINT o_c FOREIGN KEY (c) REFERENCES customers (id) NOT ENFORCED ON VIOLATION FAIL;");
        assert_eq!(table, "s.orders");
        let Change::Add(k, false) = c else { panic!("an ADD") };
        assert_eq!((k.name.as_str(), k.on, k.references.clone()), ("o_c", Some(Fail), Some(("customers".to_string(), vec!["id".to_string()]))));
        let (_, c) = change("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) NOT ENFORCED");
        assert!(matches!(c, Change::Add(k, false) if k.name == "t_c_fkey" && k.on == Some(Keep)));
        let Some(Stmt::Refused(code, _)) = crate::write::parse("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) ON DELETE CASCADE NOT ENFORCED") else { panic!("refused") };
        assert_eq!(code, "0A000"); // (NOT ENFORCED: nothing cascades, whatever the action)
        let e = listed("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL, ADD COLUMN b INT").unwrap_err();
        assert!(format!("{e:#}").contains("one change"), "{e:#}");
    }

    /// A link's clause is written back by `sql` (after NOT ENFORCED, as `SHOW CREATE` gives it) and read again the same: Drop
    /// and Fail said, Keep and a fact (None) read back as Keep; `def` (the catalog's) never says it.
    #[test]
    fn a_links_clause_is_written_back_and_read_again() {
        use crate::rules::OnViolation::{Drop, Fail, Keep};
        let link = |on| Constraint { name: "has_shop".into(), kind: Kind::ForeignKey, columns: vec!["shop".into()], references: Some(("shops".into(), vec!["id".into()])), enforced: false, on, full: false, index: false, id: "x".into(), held: Default::default(), over: None };
        let k = link(Some(Drop));
        assert_eq!(k.sql(&crate::objects::ident), "CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES shops(id) NOT ENFORCED ON VIOLATION DROP ROW");
        assert_eq!(k.def(&crate::objects::ident), "FOREIGN KEY (shop) REFERENCES shops(id) NOT ENFORCED");
        for on in [Some(Drop), Some(Fail), Some(Keep), None] {
            let k = link(on);
            let written = k.sql(&crate::objects::ident);
            let read = declared(&create(&format!("CREATE TABLE t (shop INT, {written})"))).unwrap().constraints;
            assert_eq!(read, [Constraint { id: String::new(), on: on.or(Some(Keep)), ..k }], "{written}");
        }
    }

    /// An enforced FOREIGN KEY is read into `held` by `foreign` itself: each action on each side,
    /// each way of saying when it is checked, MATCH FULL and all of them; `sql` writes it back and it reads the same again.
    #[test]
    fn an_enforced_key_is_read_into_held_and_read_again() {
        use crate::table_record::{Action::*, Defer, Held};
        let held = |on_delete, on_update, defer| Held { on_delete, on_update, defer, unproven: false };
        let cases = [
            ("", false, held(NoAction, NoAction, Defer::Never)),
            ("ON DELETE NO ACTION", false, held(NoAction, NoAction, Defer::Never)),
            ("ON DELETE RESTRICT", false, held(Restrict, NoAction, Defer::Never)),
            ("ON DELETE CASCADE", false, held(Cascade, NoAction, Defer::Never)),
            ("ON DELETE SET NULL", false, held(SetNull, NoAction, Defer::Never)),
            ("ON DELETE SET DEFAULT", false, held(SetDefault, NoAction, Defer::Never)),
            ("ON UPDATE RESTRICT", false, held(NoAction, Restrict, Defer::Never)),
            ("ON UPDATE CASCADE", false, held(NoAction, Cascade, Defer::Never)),
            ("ON UPDATE SET NULL", false, held(NoAction, SetNull, Defer::Never)),
            ("ON UPDATE SET DEFAULT", false, held(NoAction, SetDefault, Defer::Never)),
            ("DEFERRABLE", false, held(NoAction, NoAction, Defer::Immediate)),
            ("DEFERRABLE INITIALLY IMMEDIATE", false, held(NoAction, NoAction, Defer::Immediate)),
            ("INITIALLY IMMEDIATE", false, held(NoAction, NoAction, Defer::Never)),
            ("NOT DEFERRABLE", false, held(NoAction, NoAction, Defer::Never)),
            ("INITIALLY DEFERRED", false, held(NoAction, NoAction, Defer::Deferred)),
            ("DEFERRABLE INITIALLY DEFERRED", false, held(NoAction, NoAction, Defer::Deferred)),
            ("MATCH FULL", true, held(NoAction, NoAction, Defer::Never)),
            ("MATCH FULL ON DELETE CASCADE ON UPDATE SET NULL DEFERRABLE INITIALLY DEFERRED", true, held(Cascade, SetNull, Defer::Deferred)),
        ];
        for (tail, full, want) in cases {
            let k = enforced_key(&format!("CREATE TABLE t (a INT, b INT, FOREIGN KEY (a, b) REFERENCES s (x, y) {tail})")).unwrap_or_else(|e| panic!("{tail}: {e:#}"));
            assert_eq!((k.enforced, k.full, k.held), (true, full, want), "{tail}");
            let written = k.sql(&crate::objects::ident);
            let again = enforced_key(&format!("CREATE TABLE t (a INT, b INT, {written})")).unwrap_or_else(|e| panic!("{written}: {e:#}"));
            assert_eq!(again, k, "{written}");
        }
        let both = enforced_key("CREATE TABLE t (a INT, b INT, FOREIGN KEY (a, b) REFERENCES s (x, y) INITIALLY DEFERRED NOT DEFERRABLE)");
        assert_eq!(crate::codes::of(&both.err().expect("INITIALLY DEFERRED and NOT DEFERRABLE is refused")), "42601");
    }

    /// A FOREIGN KEY's column list after SET NULL or SET DEFAULT, which sqlparser doesn't read, is refused by name (0A000) before the
    /// text is read for its checks: after ON DELETE with Postgres's words for a list, after ON UPDATE with Postgres's for SET NULL.
    #[test]
    fn a_column_list_after_an_action_is_refused_by_name() {
        for (sql, words) in [
            ("CREATE TABLE t (c INT REFERENCES p (id) ON DELETE SET NULL (c))", "ON DELETE SET NULL (…): a list of columns isn't taken yet"),
            ("ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p (id) ON DELETE SET DEFAULT (c)", "ON DELETE SET DEFAULT (…): a list of columns isn't taken yet"),
            ("CREATE TABLE t (c INT REFERENCES p (id) ON UPDATE SET NULL (c))", "a column list with SET NULL is only supported for ON DELETE actions"),
        ] {
            let e = listed(sql).unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(crate::codes::words(&e).contains(words), "{sql}: {}", crate::codes::words(&e));
        }
    }

    /// The enforced FOREIGN KEY a one-key `CREATE TABLE` says, as `foreign` reads it (no parent is looked for here).
    fn enforced_key(sql: &str) -> Result<Constraint> {
        let c = create(sql);
        let ast::TableConstraint::ForeignKey(f) = &c.constraints[0] else { bail!("{sql}: not a FOREIGN KEY") };
        foreign(None, vec!["a".into(), "b".into()], f, "t", Some(&[]))
    }

    /// A table's spec posted as JSON is held as its statement is: a FOREIGN KEY it says Pondra enforces, DEFERRABLE too, is made
    /// with the `held` it says, and its entry says what `link_to` gives it. The key names its own table, so no sequencer is asked.
    #[tokio::test]
    async fn a_specs_enforced_foreign_key_is_held_as_its_statements_is() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-create-enforced-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let c = create("CREATE TABLE t (a INT PRIMARY KEY, b INT REFERENCES t (a) NOT ENFORCED)");
        let spec = crate::write::create_spec(&c, &lake, false, &crate::auth::Principal::node().scope).await?;
        let mut enforced: serde_json::Value = serde_json::from_str(&spec)?;
        let mut key: Constraint = serde_json::from_value(enforced["constraints"][0].clone())?;
        key.enforced = true;
        key.held.defer = crate::table_record::Defer::Immediate;
        enforced["constraints"][0] = serde_json::to_value(&key)?;
        crate::write::create_table(&lake, "t", &enforced.to_string()).await?;
        let made = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await?.expect("made");
        let fk = made.constraints.iter().find(|k| k.kind == Kind::ForeignKey).expect("the key");
        assert_eq!((fk.on, fk.held.defer, fk.held.unproven, made.kept_for.as_deref()), (Some(crate::rules::OnViolation::Fail), crate::table_record::Defer::Immediate, false, Some(fk.id.as_str())));
        lake.cat.close().await?;
        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    /// MATCH FULL is taken: said, it is written back by `def` and `sql` (MATCH FULL after the key list, the parent quoted part
    /// by part) and read again the same; MATCH SIMPLE and no MATCH are not full; an ALTER's MATCH FULL adds a full link.
    #[test]
    fn a_match_full_link_is_read_written_back_and_read_again() {
        use crate::constraints::Change;
        use crate::rules::OnViolation::Fail;
        let said = declared(&create(r#"CREATE TABLE t (a INT, b INT, CONSTRAINT k FOREIGN KEY (a, b) REFERENCES s."Spots" (x, y) MATCH FULL NOT ENFORCED ON VIOLATION FAIL)"#)).unwrap().constraints;
        let k = &said[0];
        assert_eq!((k.full, k.on, k.references.clone()), (true, Some(Fail), Some(("s.Spots".to_string(), vec!["x".to_string(), "y".to_string()]))));
        assert_eq!(k.def(&crate::objects::ident), r#"FOREIGN KEY (a, b) REFERENCES s."Spots"(x, y) MATCH FULL NOT ENFORCED"#);
        let written = k.sql(&crate::objects::ident);
        assert_eq!(written, r#"CONSTRAINT k FOREIGN KEY (a, b) REFERENCES s."Spots"(x, y) MATCH FULL NOT ENFORCED ON VIOLATION FAIL"#);
        let read = declared(&create(&format!("CREATE TABLE t (a INT, b INT, {written})"))).unwrap().constraints;
        assert_eq!(read, said, "{written}");
        for tail in ["MATCH SIMPLE NOT ENFORCED", "NOT ENFORCED"] {
            let plain = declared(&create(&format!("CREATE TABLE t (a INT, b INT, CONSTRAINT k FOREIGN KEY (a, b) REFERENCES p (x, y) {tail})"))).unwrap().constraints;
            assert!(!plain[0].full && !plain[0].def(&crate::objects::ident).contains("MATCH"), "{tail}");
        }
        let (_, c) = change("ALTER TABLE t ADD CONSTRAINT k FOREIGN KEY (a, b) REFERENCES p (x, y) MATCH FULL NOT ENFORCED");
        assert!(matches!(c, Change::Add(k, false) if k.full));
    }

    /// A page takes a bare NOT ENFORCED FOREIGN KEY as a fact and keeps no link, and refuses one that checks its writes (0A000).
    #[test]
    fn a_page_takes_a_bare_link_and_refuses_one_that_checks() {
        for (sql, words) in [
            ("CREATE TABLE t (a INT, CONSTRAINT k FOREIGN KEY (a) REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL)", "a FOREIGN KEY's ON VIOLATION is a node's table's for now"),
            ("CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED ON VIOLATION DROP ROW)", "a FOREIGN KEY's ON VIOLATION is a node's table's for now"),
            ("CREATE TABLE t (a INT REFERENCES p (id))", "a FOREIGN KEY Pondra enforces is a node's table's for now"),
        ] {
            let c = create(sql);
            let Err(e) = table_of(&c, &text_schema(&c), &|_| None) else { panic!("a page takes {sql}") };
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(crate::codes::words(&e).contains(words), "{sql}: {e:#}");
        }
        let c = create("CREATE TABLE t (a INT REFERENCES p (id) NOT ENFORCED)");
        assert!(table_of(&c, &text_schema(&c), &|_| None).unwrap().links.is_empty());
    }

    /// A view's FOREIGN KEY is a fact: ON DELETE CASCADE is refused for it as for a table's (0A000), and NOT ENFORCED alone is taken.
    #[test]
    fn a_views_foreign_key_is_a_fact_and_takes_no_cascade() {
        let c = create("CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES p (id) ON DELETE CASCADE NOT ENFORCED)");
        let e = crate::constraints::of(&c.constraints[0], "t", None).unwrap_err();
        assert_eq!(crate::codes::of(&e), "0A000");
        assert!(crate::codes::words(&e).contains("ON DELETE CASCADE: nothing cascades"), "{e:#}");
        let c = create("CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES p (id) NOT ENFORCED)");
        assert_eq!(crate::constraints::of(&c.constraints[0], "t", None).unwrap().unwrap().on, None);
    }
}
