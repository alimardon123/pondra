//! What a transaction's statements mean, and the words its refusals say (ADR-067): a node keeps its transactions in
//! `txn.rs`, reading BEGIN's modes, a savepoint's name and a write's word here. Every form is a node's member (a page
//! too, ADR-072), so every form takes the same statements and says the same thing.
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{Statement, TransactionAccessMode, TransactionIsolationLevel, TransactionMode};
use regex::Regex;
use std::sync::LazyLock;

pub const SERIALIZABLE: &str = "SERIALIZABLE isn't kept here: REPEATABLE READ is snapshot isolation, which allows write skew; ask for it with SET TRANSACTION ISOLATION LEVEL REPEATABLE READ";

/// A BEGIN's warning when a transaction is open already (the BEGIN is taken, and changes nothing).
pub const ALREADY: &str = "there is already a transaction in progress";

/// A COMMIT's or a ROLLBACK's warning when no transaction is open.
pub const NONE_OPEN: &str = "there is no transaction in progress";

/// A transaction word's warning, with the code Postgres gives it.
pub fn warning(text: String) -> crate::answer::Notice {
    let code = match text.as_str() {
        NONE_OPEN => "25P01",
        ALREADY => "25001",
        _ => "01000",
    };
    crate::answer::Notice { code, ..crate::answer::Notice::warning(text) }
}

/// READ COMMITTED or REPEATABLE READ (ADR-067 §1). READ UNCOMMITTED is READ COMMITTED, as in Postgres.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Level {
    Committed,
    Repeatable,
}

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Level::Committed => "read committed",
            Level::Repeatable => "repeatable read",
        }
    }
}

/// The modes of a `BEGIN` (or `START TRANSACTION`) statement, as sqlparser reads them. SQL Server's `BEGIN TRAN [name]` is
/// the `BEGIN TRANSACTION` it is here (its name labels nothing: sqlparser reads only the TRANSACTION form).
pub fn begin_modes(sql: &str) -> Result<Vec<TransactionMode>> {
    static TRAN: crate::text::Look = crate::text::Look::new(&["tran"], || Regex::new(r"(?is)^((?:\s*(?:--[^\n]*\n|/\*.*?\*/))*\s*)begin\s+tran(?:saction)?(?:\s+[a-z_][a-z0-9_]*)?\s*;?\s*$").expect("a regex"));
    // (Postgres's DEFERRABLE, which psycopg and asyncpg send where they are asked to, means something only to a SERIALIZABLE
    // transaction, and so nothing here; sqlparser doesn't know it)
    static DEFERRABLE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i),\s*(?:not\s+)?deferrable\b|\b(?:not\s+)?deferrable\b\s*,?").expect("a regex"));
    let sql = DEFERRABLE.replace_all(sql, "");
    let sql = TRAN.replace(&sql, "${1}BEGIN TRANSACTION");
    Ok(match crate::parsed::once(&sql)?.pop() {
        Some(Statement::StartTransaction { modes, .. }) => modes,
        _ => vec![],
    })
}

/// The level and access mode the modes name (None: not named). SERIALIZABLE, and the isolation levels that aren't built,
/// are refused by name (0A000); a mode named twice is refused (42601).
pub fn plan(modes: &[TransactionMode]) -> Result<(Option<Level>, Option<bool>)> {
    let (mut level, mut read_only) = (None, None);
    for m in modes {
        match m {
            TransactionMode::IsolationLevel(l) => {
                if level.is_some() {
                    return Err(crate::codes::coded("42601", "conflicting or redundant isolation levels"));
                }
                level = Some(match l {
                    TransactionIsolationLevel::ReadUncommitted | TransactionIsolationLevel::ReadCommitted => Level::Committed,
                    TransactionIsolationLevel::RepeatableRead => Level::Repeatable,
                    TransactionIsolationLevel::Serializable => return Err(crate::codes::coded("0A000", SERIALIZABLE)),
                    _ => return Err(crate::codes::coded("0A000", "that isolation level isn't built here: READ COMMITTED and REPEATABLE READ are")),
                });
            }
            TransactionMode::AccessMode(a) => {
                if read_only.is_some() {
                    return Err(crate::codes::coded("42601", "conflicting or redundant access modes"));
                }
                read_only = Some(matches!(a, TransactionAccessMode::ReadOnly));
            }
        }
    }
    Ok((level, read_only))
}

/// The name a savepoint statement gives: an unquoted one lower-cased, as Postgres folds it.
pub fn savepoint_name(sql: &str) -> Result<String> {
    let ident = match crate::parsed::once(sql)?.pop() {
        Some(Statement::Savepoint { name }) | Some(Statement::ReleaseSavepoint { name }) => name,
        Some(Statement::Rollback { savepoint: Some(name), .. }) => name,
        _ => return Err(crate::codes::coded("42601", "a savepoint statement needs a savepoint's name")),
    };
    Ok(match ident.quote_style {
        Some(_) => ident.value,
        None => ident.value.to_lowercase(),
    })
}

/// The newest of `names` (oldest first) that is `name`, or the words of its refusal (3B001: `no_savepoint`), which fail
/// the transaction, as in Postgres.
pub fn mark_of<'a>(names: impl Iterator<Item = &'a str>, name: &str) -> Result<usize, String> {
    names.collect::<Vec<_>>().iter().rposition(|n| *n == name).ok_or_else(|| format!("savepoint \"{name}\" does not exist"))
}

/// A savepoint's refusal, with the words `mark_of` gave (3B001).
pub fn no_savepoint(why: &str) -> anyhow::Error {
    crate::codes::coded("3B001", why.to_string())
}

/// A savepoint word outside a transaction (25P01): `what` is the statement, as Postgres names it.
pub fn outside(what: &str) -> anyhow::Error {
    crate::codes::coded("25P01", format!("{what} can only be used in transaction blocks"))
}

/// What `LOCK TABLE` in a mode that keeps itself out did, and what it doesn't do here (`txn::lock_tables`).
pub fn locked(tables: &[String]) -> String {
    format!("LOCK TABLE {}: another session's LOCK of it waits until this transaction ends, and its reads and writes don't", tables.join(", "))
}

/// The error for a statement in a failed transaction (25P02): until its end, only ROLLBACK (or COMMIT) goes on.
pub fn aborted(why: &str) -> anyhow::Error {
    crate::codes::coded("25P02", format!("current transaction is aborted, commands ignored until end of transaction block (it failed: {why})"))
}

/// The error for a write in a read-only transaction (25006), as Postgres words it.
pub fn read_only(word: &str) -> anyhow::Error {
    crate::codes::coded("25006", format!("cannot execute {word} in a read-only transaction"))
}

/// DDL in a REPEATABLE READ transaction (0A000): it runs at once, which the transaction's snapshot can't see.
pub fn ddl_repeatable() -> anyhow::Error {
    crate::codes::coded("0A000", "DDL in a REPEATABLE READ transaction: its snapshot can't see what the DDL makes. Run it before BEGIN or after COMMIT, or use READ COMMITTED (the default)")
}

/// DDL on a table this transaction has written (0A000): the writes were made against the shape it would change.
pub fn ddl_pending(name: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{name} has writes pending in this transaction: DDL on it would change the shape they were written against. COMMIT first, then run the DDL"))
}

/// ADD COLUMN with a DEFAULT on a table this transaction has written (0A000): the rows it wrote would need the value too.
pub fn fill_pending(name: &str, column: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{name} has writes pending in this transaction, whose rows ADD COLUMN {column} with a DEFAULT would have to fill. In the same transaction, run ADD COLUMN {column} without it, UPDATE {name} SET {column} = …, then ALTER COLUMN {column} SET DEFAULT … and SET NOT NULL; or COMMIT first"))
}

/// DDL that runs at once in a transaction that gave `name`'s rows the value of a column it added, and changed them since (0A000).
pub fn fill_changed(name: &str, column: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("this DDL runs at once, and before it the ADD COLUMN {column} of {name}, whose rows this transaction changed since: run it after COMMIT"))
}

/// DDL that runs at once in a transaction that adds a constraint to `name` which the rows there break until its COMMIT (0A000).
pub fn rule_pending(name: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("this DDL runs at once, and before it the constraints this transaction adds to {name}, which rows of {name} break until the COMMIT that changes them: run it after COMMIT"))
}

/// DDL that runs at once in a transaction that renamed a table it made since one of its savepoints (0A000): the table would be there under
/// its new name, and a ROLLBACK TO would make it again under the old.
pub fn renamed_since_savepoint() -> anyhow::Error {
    crate::codes::coded("0A000", "this DDL runs at once, and before it the table this transaction made and renamed since a savepoint: RELEASE the savepoint first, or run it after COMMIT")
}

/// The notice for a transaction's write to `table`, a table it renamed (`txn::renamed_first`): what it ran at once first (`ran`,
/// "the RENAME of a to b, …").
pub fn ran_before_write(table: &str, ran: &str) -> String {
    format!("{ran} ran at once before this write to {table}, which this transaction made or renamed: ROLLBACK won't undo it")
}

/// The notice for a transaction's ALTER of `table`, a table its CREATE TABLE made under a hidden name and it then wrote
/// (`txn::named_if_written`): what it ran at once first.
pub fn ran_before_alter(table: &str, ran: &str) -> String {
    format!("{ran} ran at once before this ALTER of {table}, which this transaction made and wrote: ROLLBACK won't undo it")
}

/// The notice DDL in a transaction sends once it has run (ADR-067 §8): it ran as a commit of its own.
pub fn ran_at_once(word: &str) -> String {
    format!("{word} ran at once: DDL isn't part of a transaction here, and ROLLBACK won't undo it")
}

/// The notice for DDL in a transaction that was refused once what the transaction had kept, `ran`, had run before it.
pub fn ran_before(ran: &str) -> String { format!("this statement was refused, but {ran} before it in this transaction ran at once, and ROLLBACK won't undo it") }

/// The notice for an agent's write to its branch in a transaction (`txn::on_branch`, step 6 piece 6d-2 D): it ran as a commit
/// of its own.
pub fn branch_at_once(word: &str, table: &str) -> String {
    format!("{word} into {table} ran at once: a transaction here doesn't keep its branch's rows yet, and ROLLBACK won't undo it")
}

/// The words Postgres names a write by in 25006: None for a statement that reads. (Its text, before the parse.)
pub fn write_word(sql: &str) -> Option<String> {
    let words: Vec<String> = crate::text::first_word(sql).trim_end_matches(';').split_whitespace().take(2).map(|w| w.to_uppercase()).collect();
    let first = words.first()?.as_str();
    match first {
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "TRUNCATE" | "GRANT" | "REVOKE" | "COMMENT" => Some(first.to_string()),
        "CREATE" | "DROP" | "ALTER" => Some(words.join(" ")),
        "COPY" => (!sql.to_uppercase().contains(" TO ")).then(|| "COPY FROM".to_string()),
        "WITH" => with_write(sql), // (its words don't say what it does: its parse does)
        _ => None,
    }
}

/// The write a `WITH` statement makes (`WITH … INSERT`, `… UPDATE`, `… DELETE`, `… MERGE`), by its parse; None for one
/// that only reads, or doesn't parse (the door reports that).
fn with_write(sql: &str) -> Option<String> {
    let Statement::Query(q) = crate::parsed::once(sql).ok()?.pop()? else { return None };
    crate::text::write_of(&q).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_begin_takes_its_modes_and_refuses_what_is_not_built() -> Result<()> {
        let serializable = plan(&begin_modes("BEGIN ISOLATION LEVEL SERIALIZABLE")?).unwrap_err();
        assert_eq!(crate::codes::of(&serializable), "0A000");
        let twice = plan(&begin_modes("BEGIN ISOLATION LEVEL READ COMMITTED, ISOLATION LEVEL REPEATABLE READ")?).unwrap_err();
        assert_eq!(crate::codes::of(&twice), "42601");
        assert_eq!(plan(&begin_modes("BEGIN READ ONLY")?)?, (None, Some(true)));
        for sql in ["BEGIN READ ONLY DEFERRABLE", "BEGIN NOT DEFERRABLE, READ ONLY", "START TRANSACTION READ ONLY, deferrable"] {
            assert_eq!(plan(&begin_modes(sql)?)?, (None, Some(true)), "{sql}");
        }
        assert_eq!(plan(&begin_modes("BEGIN DEFERRABLE;")?)?, (None, None));
        assert_eq!(plan(&begin_modes("START TRANSACTION ISOLATION LEVEL REPEATABLE READ")?)?, (Some(Level::Repeatable), None));
        Ok(())
    }

    #[test]
    fn a_savepoint_is_named_as_postgres_folds_its_name() -> Result<()> {
        assert_eq!(savepoint_name("SAVEPOINT Abc")?, "abc");
        assert_eq!(savepoint_name("RELEASE SAVEPOINT \"Abc\"")?, "Abc");
        assert_eq!(savepoint_name("ROLLBACK TO SAVEPOINT s")?, "s");
        Ok(())
    }

    #[test]
    fn the_newest_savepoint_of_a_name_is_the_one_found() {
        assert_eq!(mark_of(["a", "b", "a"].into_iter(), "a"), Ok(2));
        assert_eq!(mark_of(["a"].into_iter(), "z"), Err("savepoint \"z\" does not exist".to_string()));
    }

    #[test]
    fn a_write_is_named_by_its_word_and_a_read_is_not() {
        assert_eq!(write_word("insert into t values (1)").as_deref(), Some("INSERT"));
        assert_eq!(write_word("create table t (a int)").as_deref(), Some("CREATE TABLE"));
        assert_eq!(write_word("SELECT 1"), None);
        assert_eq!(write_word("WITH x AS (SELECT 1) SELECT * FROM x"), None);
        assert_eq!(write_word("COPY t TO 'x.csv'"), None);
        assert_eq!(write_word("COPY t FROM 'x.csv'").as_deref(), Some("COPY FROM"));
    }
}
