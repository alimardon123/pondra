//! COLLATE, whose name was read and forgotten over the Postgres port, and which every other door refused (12-24): `'A' = 'a' COLLATE
//! nosuch` answered, and a key declared `COLLATE "ci"` took both `Ann` and `ANN`.
//!
//! Text is compared and ordered here by its characters' numbers, which is Postgres's `"C"`. So a name of that order says nothing new,
//! and is taken everywhere. A language's (`"en_US.utf8"`, `"de-x-icu"`) orders otherwise: on a column, an index or a database, as a
//! dump has it, it is taken with a notice; in an expression, where it asks for its order, it is refused. Any other name is one that
//! doesn't exist.
use crate::codes::coded;
use crate::text::ident;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::*;
use std::collections::BTreeSet;
use std::ops::ControlFlow;

pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "collations.named", order: 2, words: vec!["collate"], marks: vec![], literals: false, run: crate::passes::Run::Wants(|sql| crate::text::mentions(sql, "collate")) }
}

/// Before the passes that read an expression's shape: `t COLLATE "C"` is `t` to them.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "collations.read", order: 0, looks: &["collations.named"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    let done = stmts.iter_mut().try_fold(false, |any, s| {
        let (changed, languages) = read(s)?;
        if !languages.is_empty() {
            let named = languages.iter().map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", ");
            crate::routines::heard(crate::answer::Notice::notice(format!("collation {named} is not kept: text is compared and ordered by its characters' numbers, as COLLATE \"C\" does")));
        }
        Ok(any | changed)
    });
    Box::pin(std::future::ready(done))
}

/// What a collation's name says of the order.
enum Order {
    /// The one text has here.
    Ours,
    Language,
}

fn order(name: &str) -> Result<Order> {
    let low = name.to_ascii_lowercase();
    if ["c", "posix", "default", "ucs_basic", "c.utf8", "c.utf-8", "pg_c_utf8", "pg_unicode_fast", "binary"].contains(&low.as_str()) {
        return Ok(Order::Ours); // (DuckDB's BINARY too)
    }
    // (the C library's: `en_US`, `sr_RS.utf8@latin`; and ICU's: `en-US-x-icu`, `unicode`. Just as Postgres writes them, so that a
    // name of someone's own, `app_case_insensitive`, isn't a language's: a key would then take what it was to refuse)
    let part = |c: char| c.is_ascii_alphanumeric() || c == '-';
    let (of, modifier) = name.split_once('@').unwrap_or((name, "latin"));
    let (of, encoding) = of.split_once('.').unwrap_or((of, "utf8"));
    let named = of.split_once('_').is_some_and(|(l, country)| {
        (2..=3).contains(&l.len()) && l.bytes().all(|b| b.is_ascii_lowercase()) && country.len() == 2 && country.bytes().all(|b| b.is_ascii_uppercase())
    });
    if name == "unicode" || name.strip_suffix("-x-icu").is_some_and(|l| !l.is_empty()) || named && encoding.chars().all(part) && modifier.chars().all(part) {
        return Ok(Order::Language);
    }
    if low.split('.').all(|p| ["nocase", "noaccent", "nfc"].contains(&p)) {
        return Err(coded("0A000", format!("COLLATE {name} isn't supported: compare or sort by lower(x), or by strip_accents(x)")).into());
    }
    Err(coded("42704", format!("collation \"{name}\" for encoding \"UTF8\" does not exist")).into())
}

/// Takes every COLLATE out of `s`: whether there was one, and the languages' it had where they are taken.
fn read(s: &mut Statement) -> Result<(bool, BTreeSet<String>)> {
    let mut read = Read { index: matches!(s, Statement::CreateIndex(_)), any: false, languages: BTreeSet::new() };
    let mut declared = |options: &mut Vec<ColumnOptionDef>| -> Result<()> {
        for o in options.iter() {
            if let ColumnOption::Collation(name) = &o.option {
                read.declared(&last(name))?;
            }
        }
        options.retain(|o| !matches!(o.option, ColumnOption::Collation(_)));
        Ok(())
    };
    match s {
        Statement::CreateTable(t) => t.columns.iter_mut().try_for_each(|c| declared(&mut c.options))?,
        Statement::AlterTable(t) => t.operations.iter_mut().try_for_each(|o| match o {
            AlterTableOperation::AddColumn { column_def, .. } => declared(&mut column_def.options),
            _ => Ok(()),
        })?,
        Statement::CreateDatabase { default_collation, .. } => {
            if let Some(name) = default_collation.take() {
                read.declared(name.trim_matches(['"', '\'']))?;
            }
        }
        _ => (),
    }
    match crate::walk::visit_mut(s, &mut read) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok((read.any, read.languages)),
    }
}

struct Read {
    /// Is it an index's, whose expressions order nothing that is seen?
    index: bool,
    any: bool,
    languages: BTreeSet<String>,
}

impl Read {
    fn declared(&mut self, name: &str) -> Result<()> {
        self.any = true;
        if let Order::Language = order(name)? {
            self.languages.insert(name.to_string());
        }
        Ok(())
    }
}

impl VisitorMut for Read {
    type Break = anyhow::Error;
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        let Expr::Collate { expr, collation } = e else { return ControlFlow::Continue(()) };
        let name = last(collation);
        let taken = match (self.index, order(&name)) {
            (false, Ok(Order::Language)) => {
                Err(coded("0A000", format!("COLLATE \"{name}\" isn't supported: text is ordered by its characters' numbers, not by a language's rules; leave it out, or write COLLATE \"C\"")).into())
            }
            (true, Ok(Order::Language)) => self.declared(&name),
            (_, read) => read.map(|_| self.any = true),
        };
        if let Err(e) = taken {
            return ControlFlow::Break(e);
        }
        *e = std::mem::replace(expr, Expr::value(Value::Null));
        ControlFlow::Continue(())
    }
}

/// A collation's name without its schema (`pg_catalog."default"`).
fn last(name: &ObjectName) -> String { name.0.last().and_then(|p| p.as_ident()).map(ident).unwrap_or_default() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_collation_is_taken_noticed_or_refused_by_its_name() {
        let said = |sql: &str| -> std::result::Result<(String, String), String> {
            let mut s = crate::parsed::once(sql).unwrap().remove(0);
            let (_, languages) = read(&mut s).map_err(|e| crate::codes::of(&e).to_string())?;
            Ok((s.to_string(), languages.into_iter().collect::<Vec<_>>().join(",")))
        };
        for (sql, want, languages) in [
            ("SELECT a COLLATE \"C\" FROM t ORDER BY a COLLATE pg_catalog.\"default\", b COLLATE POSIX", "SELECT a FROM t ORDER BY a, b", ""),
            ("SELECT a || (b COLLATE \"C.UTF-8\") FROM t", "SELECT a || (b) FROM t", ""),
            ("CREATE TABLE t (a TEXT COLLATE \"en_US.utf8\" NOT NULL, b TEXT COLLATE \"C\", c TEXT COLLATE \"de-x-icu\")", "CREATE TABLE t (a TEXT NOT NULL, b TEXT, c TEXT)", "de-x-icu,en_US.utf8"),
            ("ALTER TABLE t ADD COLUMN a TEXT COLLATE \"sr_RS@latin\"", "ALTER TABLE t ADD COLUMN a TEXT", "sr_RS@latin"),
            ("CREATE INDEX i ON t(a COLLATE \"en_US\")", "CREATE INDEX i ON t(a)", "en_US"),
        ] {
            assert_eq!(said(sql).unwrap(), (want.to_string(), languages.to_string()), "{sql}");
        }
        for (sql, code) in [
            ("SELECT 'A' = 'a' COLLATE nosuch", "42704"),
            ("CREATE TABLE t (a TEXT COLLATE \"ci\" PRIMARY KEY)", "42704"),
            ("CREATE TABLE t (a TEXT COLLATE \"Latin1_General_CI_AS\")", "42704"),
            ("CREATE TABLE t (a TEXT COLLATE \"app_case_insensitive\" UNIQUE)", "42704"),
            ("CREATE TABLE t (a TEXT COLLATE \"my_collation\", b TEXT COLLATE en_US)", "42704"),
            ("SELECT a FROM t ORDER BY a COLLATE \"en_US\"", "0A000"),
            ("SELECT a FROM t WHERE a COLLATE NOCASE.NOACCENT = 'x'", "0A000"),
        ] {
            assert_eq!(said(sql).unwrap_err(), code, "{sql}");
        }
    }
}
