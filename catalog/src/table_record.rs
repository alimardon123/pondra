//! The parts of a table's catalog record (`store::TableMeta`) whose rules the floors above apply: what a write's rules
//! see of it (`Table`, made by `TableMeta::to_rules`), its constraints, the files an `ext:` table reads, a history
//! view's key, its columns' identities and enums, and a view's last step. The types are the catalog's, as the record
//! that holds them is; what they mean is their owners' (`rules`, `constraints`, `ext_names`, `views`, `seq`, `types`,
//! `finish`), whose code reads and makes them and names them as their own.
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::physical_expr::PhysicalExpr;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

/// What a table's primary key is called: `given`, the name its statement gave it (`CONSTRAINT pk PRIMARY KEY (…)`), or if it gave
/// none the one Postgres makes, `{t}_pkey`, `t` the table's name without its schema.
pub fn pkey(given: &str, table: &str) -> String {
    match given {
        "" => format!("{}_pkey", table.rsplit('.').next().unwrap_or(table)),
        given => given.to_string(),
    }
}

/// A table as a write's rules see it, made once a version of it is parsed (`TableMeta::to_rules`).
#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    /// The columns as SQL names them, `_deleted` among them: the schema a write's rows are fitted to.
    pub schema: SchemaRef,
    /// `schema` with each column of a column type's marked as one (`column_types::typed`): what the checks are planned over.
    pub typed: SchemaRef,
    /// Each column SQL sees, in order: the dropped ones left out.
    pub columns: Vec<Column>,
    /// The primary key's columns, in SQL's names (empty when the table has no key).
    pub key: Vec<String>,
    /// The name the key's statement gave it, empty when it gave none (`pkey`).
    pub key_name: String,
    /// Does a plain INSERT check its key (a key, and no merge: `TableMeta::key_checked`).
    pub key_checked: bool,
    /// The enforced UNIQUE constraints: (name, columns in SQL's names).
    pub unique: Vec<(String, Vec<String>)>,
    /// The CHECK constraints: (name, condition), as the table keeps them, over SQL's names.
    pub checks: Vec<(String, String)>,
    /// The checks that keep or leave out a row instead of failing its write (`TableMeta::expect`, `rules::expected`).
    pub expect: Vec<Expect>,
    /// Is any column renamed or dropped, so that a stored name is not SQL's.
    pub mapped: bool,
    /// SQL's names in SQL's order (`TableMeta::sql_order`): the columns an INSERT without a column list fills, first to
    /// last. `columns` and `schema` keep the stored order.
    pub order: Vec<String>,
    /// `checks` planned for `schema` once, at the first write a CHECK looks at (`checks`), not parsed and planned again at
    /// every write: three CHECKs cost a one-row INSERT 0.3 ms that way, and 0.6 ms in a transaction, whose COMMIT checks again.
    pub planned: Planned,
    /// `expect`'s conditions planned the same way: its row rules', in its order, and its whole-table rules' partial totals.
    pub planned_expect: PlannedRules,
    /// The FOREIGN KEYs checked on writes (`rules::links`).
    pub links: Vec<Link>,
    /// The last ADD COLUMN (or ALTER COLUMN … TYPE written again) that gave the rows there a value (`TableMeta::filled`): rows
    /// shaped before it lack that column, or hold the column's old type.
    pub filled: Option<String>,
    /// The last enforced FOREIGN KEY that names it (`TableMeta::kept_for`).
    pub kept_for: Option<String>,
}

impl Table {
    /// The columns but the delete marker, as `write::by_position` counts them: the values a row fills.
    pub fn width(&self) -> usize { self.columns.iter().filter(|c| c.name != "_deleted").count() }

    /// The column SQL calls `name`, if the table has one.
    pub fn column(&self, name: &str) -> Option<&Column> { self.columns.iter().find(|c| c.name == name) }

    /// Is `name` a keyed table's delete marker (`_deleted`, as `TableMeta::marker` says)?
    pub fn marker(&self, name: &str) -> bool { name == "_deleted" && !self.key.is_empty() }

    /// Does the table enforce a UNIQUE constraint (`TableMeta::enforced`)?
    pub fn checked(&self) -> bool { !self.unique.is_empty() }

    /// Does any column have a DEFAULT? Only then does a loading door work out which rows left a column out.
    pub fn fills(&self) -> bool { self.columns.iter().any(|c| c.default.is_some()) }

    /// Does a write's rows meet a rule of this table: NOT NULL, a CHECK, an enum, a held type or a FOREIGN KEY (`links`)? Otherwise `checked` has nothing to do.
    pub fn ruled(&self) -> bool { !self.checks.is_empty() || !self.expect.is_empty() || !self.links.is_empty() || self.columns.iter().any(|c| c.not_null || c.held.is_some() || c.labels.is_some()) }

    /// Does the table have rules that keep, leave out or count a row (EXPECT, DROP ROW, a checked FOREIGN KEY): only then are
    /// a write's rows decided (`decided`).
    pub fn decides(&self) -> bool { !self.expect.is_empty() || !self.links.is_empty() }

    /// Does `name` (this table's name) reference itself through a FOREIGN KEY: then a write's rows of its own are checked
    /// together, or, for a bulk write, at its end (`write::settled`).
    pub fn self_linked(&self, name: &str) -> bool { self.links.iter().any(|l| l.parent == name) }

    /// The ids a write's rows are held to, as they went through the table's rules: those that keep, leave out or count a row
    /// (EXPECT's, then each link's), then its last filled column's (`filled`). `TableMeta::rule_ids` says the same over the
    /// catalog's record.
    pub fn rule_ids(&self) -> impl Iterator<Item = &str> { self.expect.iter().map(|e| e.id.as_str()).chain(self.links.iter().map(|l| l.rule.id.as_str())).chain(self.filled.as_deref()).chain(self.kept_for.as_deref()) }

    /// Do rows `shape` made for `a` meet `b`'s rules as they are? The same `Arc` does, and so does an equal `Table` built
    /// apart. `Table` is `PartialEq`, not `Eq`, so the pointer test is explicit.
    pub fn same(a: &Arc<Table>, b: &Arc<Table>) -> bool { Arc::ptr_eq(a, b) || **a == **b }
}

/// A FOREIGN KEY as a write's rules check it (`rules::links`): `rule` is what its counts and dropped rows go under (the
/// constraint's name, `check` its clause, `on`, `id`); `columns` the child's, in SQL's names; `parent` the parent table's
/// name in the lake (`schema.table`, or `table` in public: compared with the table's own name for a self-reference);
/// `keys` the parent's columns, in its SQL names; `full`: MATCH FULL (`Constraint::full`).
#[derive(Clone, Debug, PartialEq)]
pub struct Link {
    pub rule: Expect,
    pub columns: Vec<String>,
    pub parent: String,
    pub keys: Vec<String>,
    pub full: bool,
    /// a row that breaks it is never in: its rows say when their parent was read
    pub enforced: bool,
    /// what a change of its parent's row does to the rows that name it (`Held`, as the constraint's)
    pub held: Held,
}

/// `Table::planned`: the session the plans were made in (`SessionContext::session_id`), and each CHECK's plan in the order
/// `checks` meets them. A clone starts without them, since its checks may be changed; two tables are equal by their other
/// fields.
#[derive(Default)]
pub struct Planned(pub std::sync::OnceLock<(String, Vec<Option<Arc<dyn PhysicalExpr>>>)>);

impl Clone for Planned {
    fn clone(&self) -> Self { Planned::default() }
}

impl PartialEq for Planned {
    fn eq(&self, _: &Self) -> bool { true }
}

impl std::fmt::Debug for Planned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Planned") }
}

/// `Table::planned_expect`: its row rules' plans (`Planned`), and what its whole-table rules add up, planned once
/// (`rules::whole::planned`). Neither is part of what makes two tables equal.
#[derive(Default, Clone, PartialEq, Debug)]
pub struct PlannedRules {
    pub rows: Planned,
    pub whole: Memo,
}

/// A plan the rules make once and keep with the table, as `rules` alone knows it (the catalog's floor can't name its type).
/// A clone starts without it.
#[derive(Default)]
pub struct Memo(pub std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>>);

impl Clone for Memo {
    fn clone(&self) -> Self { Memo::default() }
}

impl PartialEq for Memo {
    fn eq(&self, _: &Self) -> bool { true }
}

impl std::fmt::Debug for Memo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Memo") }
}

/// One column as the rules see it.
#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    /// The column's name in SQL.
    pub name: String,
    /// The name its files and the log keep it under: a bulk INSERT's stream checks its rows by this.
    pub stored: String,
    /// Must a write give it a value (NOT NULL; a key's columns are too).
    pub not_null: bool,
    /// The DEFAULT as SQL writes it (an identity's is its `nextval('…')`).
    pub default: Option<String>,
    /// Is it GENERATED ALWAYS AS IDENTITY.
    pub always: bool,
    /// The SQL type a text column is held as: `uuid`, `json`, `jsonb` or `varchar(n)`.
    pub held: Option<String>,
    /// An enum column's type (None for an `ENUM('a', 'b')` written in the column) and its labels.
    pub labels: Option<(Option<String>, Vec<String>)>,
}

/// A table's UNIQUE, PRIMARY KEY or FOREIGN KEY (ADR-057): the leader checks an enforced UNIQUE at every write
/// (`constraints.rs`), and the rest only describe the table.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Constraint {
    pub name: String,
    pub kind: Kind,
    pub columns: Vec<String>, // stored names (SQL's in a table's spec and in `logical()`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<(String, Vec<String>)>, // a foreign key's table and its columns, as written
    /// A FOREIGN KEY said MATCH FULL: a row whose key is part NULL breaks it (a link's: `rules::links`), all NULL passes.
    /// False: MATCH SIMPLE, Postgres's default (a NULL anywhere in the key passes).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enforced: bool,
    /// A UNIQUE said `CREATE UNIQUE INDEX`, and checked as any other: Postgres lists it as an index and as no constraint
    /// (`pg_catalog`), and a migration tool drops the constraint its model doesn't have.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub index: bool,
    /// A FOREIGN KEY checked on writes: Keep counts a row whose key no parent row holds, Drop leaves it out, Fail refuses
    /// its write. Set where its words are read (`rules::create::constraints_of`: Keep unless ON VIOLATION says otherwise);
    /// its parent found by the leader (`constraints::link_to`). None: a fact (a view's, or one made before links), never
    /// checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<OnViolation>,
    /// As `Expect::id`: a key dropped and added again counts from 0.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    /// How an enforced FOREIGN KEY is held (`Held`). All default, and not written, for any other constraint.
    #[serde(default, skip_serializing_if = "is_default")]
    pub held: Held,
    /// What a UNIQUE that isn't over columns alone reads of a row, and which rows it is for (`Over`, ADR-189).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub over: Option<Over>,
}

/// What a `CREATE UNIQUE INDEX` over expressions, or with a WHERE, has beside its columns (`over.rs`): each part that isn't a column
/// alone is a computed column, whose name among `Constraint::columns` says how it is worked out. In SQL's names, as a CHECK is.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Over {
    /// Its WHERE: the rows it is for. None: every row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<String>,
    /// The table's columns that it reads, in its parts and its WHERE.
    pub reads: Vec<String>,
    /// Its computed columns, planned at the first row that is looked at.
    #[serde(skip)]
    pub planned: Memo,
}

impl Constraint {
    /// A link: a FOREIGN KEY checked on writes, with as many parent keys as columns (`TableMeta::links`).
    pub fn is_link(&self) -> bool { self.kind == Kind::ForeignKey && self.on.is_some() && self.references.as_ref().is_some_and(|(_, k)| k.len() == self.columns.len()) }

    /// Is this an index in Postgres, as a table's key is, whose name is a relation's: an enforced UNIQUE. These are the
    /// constraints a write is checked against on the leader (`TableMeta::enforced`).
    pub fn is_checked_unique(&self) -> bool { self.enforced && self.kind == Kind::Unique }

    /// Is this a UNIQUE over columns alone and for every row: what a FOREIGN KEY may name, and a fact of the table's columns.
    pub fn is_plain_unique(&self) -> bool { self.is_checked_unique() && self.over.is_none() }

    /// Is this a FOREIGN KEY held on both its sides, as Postgres holds one (ADR-100): one that doesn't say NOT ENFORCED.
    pub fn is_held_link(&self) -> bool { self.enforced && self.kind == Kind::ForeignKey }
}

/// How a FOREIGN KEY that Pondra enforces is held: what a change of its parent's row does to the rows that name it, when it is
/// checked, and whether the rows from before it have been. All default (and not written) for any other constraint.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub struct Held {
    #[serde(default, skip_serializing_if = "is_default")]
    pub on_delete: Action,
    #[serde(default, skip_serializing_if = "is_default")]
    pub on_update: Action,
    #[serde(default, skip_serializing_if = "is_default")]
    pub defer: Defer,
    /// Said NOT VALID, or its proof not finished: rows from before it may break it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unproven: bool,
}

/// What a change of a parent's row does to the rows that name it (`ON DELETE`, `ON UPDATE`).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    #[default]
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

/// When a FOREIGN KEY is checked: `Never` is NOT DEFERRABLE; `Immediate` and `Deferred` are DEFERRABLE, the second
/// INITIALLY DEFERRED.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Defer {
    #[default]
    Never,
    Immediate,
    Deferred,
}

/// A field that says its default is not written: `skip_serializing_if` for `Held`'s parts.
fn is_default<T: Default + PartialEq>(v: &T) -> bool { *v == T::default() }

/// Which constraint a `Constraint` is.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Unique,
    PrimaryKey,
    ForeignKey,
}

/// An expectation, as Databricks' pipelines have them: a condition each of a view's or a table's rows should
/// meet, checked as they are written (`rules::expected`). A row breaks it when the condition is false (NULL passes, as
/// with Postgres's CHECK). `CONSTRAINT c CHECK (…)` fails the write that brings such a row;
/// `EXPECT (…)` keeps it and counts it, and takes no `ON VIOLATION` (M19); `CHECK (…) ON VIOLATION DROP ROW` leaves it out.
/// Counted in `pondra$expectations`, committed with the rows (`pondra.checks`). A check given no name is named from its
/// condition (`check_name`, M1).
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Expect {
    pub name: String,
    pub check: String,
    pub on: OnViolation,
    /// A table's rule's own id, given when it is added, so one dropped and added again under its name counts from 0
    /// (`pondra$expectations`' `id`). Empty for a view's, which are counted under its filling's id.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum OnViolation {
    Keep,
    Drop,
    Fail,
}

impl OnViolation {
    pub fn word(self) -> &'static str {
        match self {
            OnViolation::Keep => "keep",
            OnViolation::Drop => "drop",
            OnViolation::Fail => "fail",
        }
    }
}

pub use crate::ext_spec::Spec; // (files a query reads as one table: base's words, `ext_spec.rs`)

/// A history view's own column names, their one home: each version's first and last moments (`START`, `END`: the
/// commits that opened and closed it, `END` NULL while it is current), and the column its stored rows say a delete by
/// (`DELETE`, its `delete_when`; readers don't see it). `views::history_view` reads by them, `versions` writes type 2
/// views by them, and the catalogs list a history view by them (`TableMeta::as_read`).
pub const START: &str = "__start_at";
pub const END: &str = "__end_at";
pub const DELETE: &str = "__delete";

/// History kept per key (SCD type 2, ADR-036 §8): `(PRIMARY KEY (id)) WITH (scd = 2, sequence_by = ts
/// [, delete_when = 'op = ''D'''])`. The view keeps every version of each key as it arrives (an
/// append view: writers on any node need no coordination); a read gives each version its
/// `__start_at` (its `sequence_by`) and `__end_at` (the next version's, NULL for the current one),
/// worked out then, so versions that arrive out of order still make the right history. A version
/// `delete_when` holds for ends its key's history and isn't shown (`__delete`).
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct History {
    pub key: Vec<String>,
    pub sequence_by: String,
    #[serde(default)]
    pub deletes: bool,
}

/// How a view's answers come from its table's merged rows: `sql` reads them as `__partial`, and
/// answers `columns` (what listings, `pg_catalog` and MCP show of the view: `TableMeta::described`). What it means is
/// `finish`'s.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Finish {
    pub sql: String,
    #[serde(default)]
    pub columns: Vec<(String, String)>,
    /// What each of `columns` that isn't a stored column of the table means (a key it renames, a sum it answers as
    /// `total`), by its name: `TableMeta::described` puts it on that answer (lake format 12, `format::MEANING`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub about: BTreeMap<String, BTreeMap<String, serde_json::Value>>,
}

/// An identity column, as its table keeps it (its column's `identity`, `store::Col`). How it is said and numbered is
/// `rules::create`'s and `seq`'s.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Identity {
    pub always: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub declared: Vec<Opt>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sequence: String,
    /// Said `serial`, and numbered as any other: Postgres's catalog has no identity there but a DEFAULT, its sequence's next
    /// number (`pg_catalog`), which a migration tool compares its model with.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub serial: bool,
}

/// The DEFAULT of an identity column that counts in `sequence`: `nextval('…')`, the name as SQL reads it back (a capital's part
/// in double quotes, as Postgres writes it), its quotes doubled.
pub fn identity_default(sequence: &str) -> String { format!("nextval('{}')", crate::text::name_text(sequence).replace('\'', "''")) }

/// One option as written (`INCREMENT BY 2`, `NO MAXVALUE`, `AS integer`); a later one of a kind wins.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Opt {
    As(String),
    Increment(i64),
    Min(Option<i64>),
    Max(Option<i64>),
    Start(i64),
    Cache(i64),
    Cycle(bool),
}

/// An enum column, as its table keeps it: the labels it takes, and the type it is of (none for
/// `ENUM('a', 'b')` written in the column). What it takes is `types`'s.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Enum {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<String>,
    pub labels: Vec<String>,
}

impl Constraint {
    /// The same constraint with its columns named another way (stored names to SQL's, or back).
    pub fn named(&self, n: &dyn Fn(&String) -> String) -> Constraint { Constraint { columns: self.columns.iter().map(n).collect(), ..self.clone() } }

    /// As `CREATE TABLE` and `ALTER TABLE … ADD` write it: a link's ON VIOLATION after it (Keep, and a fact, say none).
    pub fn sql(&self, ident: &dyn Fn(&str) -> String) -> String {
        // An enforced key says nothing of its violations: its words are NOT VALID's, which SHOW CREATE does not write.
        let on = match self.on {
            _ if self.enforced => "",
            Some(OnViolation::Drop) => " ON VIOLATION DROP ROW",
            Some(OnViolation::Fail) => " ON VIOLATION FAIL",
            _ => "",
        };
        let not_enforced = if self.enforced { "" } else { " NOT ENFORCED" };
        format!("CONSTRAINT {} {}{not_enforced}{on}", ident(&self.name), self.clause(ident))
    }

    /// Without its name, as Postgres's `pg_get_constraintdef` writes it: NOT ENFORCED, or NOT VALID for an enforced key whose
    /// rows from before it are not proven yet.
    pub fn def(&self, ident: &dyn Fn(&str) -> String) -> String {
        let end = if !self.enforced { " NOT ENFORCED" } else if self.held.unproven { " NOT VALID" } else { "" };
        format!("{}{end}", self.clause(ident))
    }

    /// The constraint's clause alone (its kind and columns, without NOT ENFORCED): a FOREIGN KEY's parent named part by part
    /// through `ident`, then MATCH FULL, ON UPDATE, ON DELETE, DEFERRABLE and INITIALLY DEFERRED, in Postgres's order.
    pub fn clause(&self, ident: &dyn Fn(&str) -> String) -> String {
        let list = |c: &[String]| c.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
        match self.kind {
            Kind::Unique => format!("UNIQUE ({})", list(&self.columns)),
            Kind::PrimaryKey => format!("PRIMARY KEY ({})", list(&self.columns)),
            Kind::ForeignKey => {
                let (t, c) = self.references.clone().unwrap_or_default();
                let parent = t.split('.').map(|p| ident(p)).collect::<Vec<_>>().join(".");
                let keys = if c.is_empty() { String::new() } else { format!("({})", list(&c)) };
                format!("FOREIGN KEY ({}) REFERENCES {parent}{keys}{}{}", list(&self.columns), if self.full { " MATCH FULL" } else { "" }, self.held.words())
            }
        }
    }
}

impl Held {
    /// Can a transaction put the check off to its COMMIT (`SET CONSTRAINTS`)?
    pub fn deferrable(&self) -> bool { self.defer != Defer::Never }

    /// Is the check put off to the COMMIT unless the transaction says otherwise?
    pub fn deferred(&self) -> bool { self.defer == Defer::Deferred }

    /// What a FOREIGN KEY's clause says after its parent's columns and its MATCH, in Postgres's order; its defaults (NO ACTION, NOT
    /// DEFERRABLE, INITIALLY IMMEDIATE) aren't said.
    pub fn words(&self) -> String {
        let action = |on: &str, a: Action| if a == Action::NoAction { String::new() } else { format!(" ON {on} {}", a.word()) };
        let wait = match self.defer {
            Defer::Never => "",
            Defer::Immediate => " DEFERRABLE",
            Defer::Deferred => " DEFERRABLE INITIALLY DEFERRED",
        };
        format!("{}{}{wait}", action("UPDATE", self.on_update), action("DELETE", self.on_delete))
    }
}

impl Action {
    /// The action's words, as `ON DELETE` takes them.
    pub fn word(self) -> &'static str {
        match self {
            Action::NoAction => "NO ACTION",
            Action::Restrict => "RESTRICT",
            Action::Cascade => "CASCADE",
            Action::SetNull => "SET NULL",
            Action::SetDefault => "SET DEFAULT",
        }
    }

    /// Does it change the rows that name the parent's? (NO ACTION and RESTRICT refuse the parent's change.)
    pub fn acts(self) -> bool { !matches!(self, Action::NoAction | Action::Restrict) }

    /// The action's letter in `pg_constraint`'s `confupdtype` and `confdeltype`.
    pub fn letter(self) -> &'static str {
        match self {
            Action::NoAction => "a",
            Action::Restrict => "r",
            Action::Cascade => "c",
            Action::SetNull => "n",
            Action::SetDefault => "d",
        }
    }
}

#[cfg(feature = "lake")]
impl Identity {
    /// How `CREATE TABLE` says it.
    pub fn sql(&self) -> String {
        let options = crate::sequencer::options_sql(&self.declared);
        format!("GENERATED {} AS IDENTITY{}", if self.always { "ALWAYS" } else { "BY DEFAULT" }, if options.is_empty() { String::new() } else { format!(" ({options})") })
    }
}

#[cfg(feature = "lake")]
impl Enum {
    /// The column's type as SQL writes it: its type's name, or `ENUM('a', 'b')`.
    pub fn sql(&self) -> String {
        match &self.of {
            Some(t) => crate::kinds::name_sql(t),
            None => format!("ENUM({})", quoted(&self.labels)),
        }
    }
}

pub fn quoted(labels: &[String]) -> String { labels.iter().map(|l| format!("'{}'", l.replace('\'', "''"))).collect::<Vec<_>>().join(", ") }
