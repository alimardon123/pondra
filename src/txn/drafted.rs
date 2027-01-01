//! The DDL a transaction drafts (ADR-185): a view, an enum type, a function or procedure, a comment or a schema made, changed or
//! dropped, and an index dropped or renamed, between BEGIN and COMMIT. (Its tables' DDL is `kept_ddl`'s.)
//!
//! It is carried out here as it is outside a transaction, by its own kind's code, with its catalog writes laid in a draft
//! (`store::Draft`) that this transaction's statements alone read (`draft`): ROLLBACK forgets it, and a savepoint puts it back. COMMIT
//! sends the statements, and the leader carries them out again in the commit with the rest, under the lake's lock: so what another
//! session changed meanwhile is met by the same checks, and no kind has code of its own for either.
//!
//! The leader carries out the tables' DDL in one step (`write_changes_in`), so each drafted statement goes before it or after it:
//! after, where it read or wrote a record the tables' DDL left (a view of a table made here), and before, where it did neither (the
//! view a DROP TABLE after it no longer finds). One whose table is then renamed, dropped or loses a column can't be carried out
//! after that, so the tables' DDL runs at once there (`in_the_way`), with what was kept before it, as all DDL did.
use super::{at_once, leaves_names, writable, with_own, with_txn, Kept, NO_SESSION};
use crate::ddl::Ddl;
use crate::store::{json, table_key, Draft, Lake, Laid};
use crate::write::Stmt;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

/// The records drafted statements may write: views', functions', types', comments', schemas', indexes', and the copies kept to be
/// undropped. One that writes another kind's (a table's entry, a materialized view's) runs at once.
const WRITES: [&str; 7] = ["q/", "r/", "ty/", "cm/", "ns/", "ix/", crate::undrop::PREFIX];

/// The drafted statements, as COMMIT sends them (`Commit::drafted`).
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Drafted {
    before: Vec<Asked>, // those that go before the tables' DDL, in order
    after: Vec<Asked>,  // those that go after it
    /// The records `after` wrote in the draft, as the leader's checks of the tables' DDL read them (None: gone). A view or a function
    /// is gone for them, dropped or made: each table's DDL was checked here against those there were when it ran, and one that
    /// would take a later one's table away runs at once (`in_the_way`).
    left: BTreeMap<String, Option<String>>,
    /// The records they write, as the lake had each when the transaction first wrote it, by its hash (None: there was none):
    /// what another session made or changed since isn't the object they were checked on (`Carried`).
    was: BTreeMap<String, Option<String>>,
}

/// One statement, and who asked for it (`Principal::user`).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Asked {
    ddl: Ddl,
    by: String,
}

/// A transaction's draft so far. Each statement that adds to it makes another, so a savepoint's (`Mark`) stays as it was.
pub(super) struct Drafting {
    before: (Vec<Asked>, Laid), // (the statements, and the records they wrote)
    after: (Vec<Asked>, Laid),
    asked: BTreeSet<String>, // the tables' entries `after` named, and the prefix of all those it asked for (`in_the_way`)
    was: BTreeMap<String, Option<String>>, // `Drafted::was`
    seen: Arc<Draft>,        // what the transaction's statements read: the records of both
    counted: Arc<Counted>,
}

impl Drafting {
    pub(super) fn sent(&self) -> Drafted {
        let reads = |k: &str| k.starts_with("q/") || k.starts_with("r/");
        let left = |(k, v): (&String, &Option<bytes::Bytes>)| (k.clone(), v.as_ref().filter(|_| !reads(k)).map(|v| String::from_utf8_lossy(v).into_owned())); // (each record is JSON)
        Drafted { before: self.before.0.clone(), after: self.after.0.clone(), left: self.after.1.iter().map(left).collect(), was: self.was.clone() }
    }

    /// Refused (40001) where another session made, changed or dropped a record it writes since it was drafted: what runs at once (`run`) would
    /// replace or drop that session's.
    pub(super) async fn stands(&self, app: &crate::app::App) -> Result<()> {
        crate::write::seen_here(app).await; // (a follower reads what its leader has)
        for (k, was) in &self.was {
            if app.lake.cat.get_made(k).await?.as_deref().map(told) != *was {
                return Err(meanwhile(k));
            }
        }
        Ok(())
    }

    /// Runs its statements of one side at once, in order (`kept_run`): a rename's readers stay on the name then, as those of any
    /// that runs at once do.
    pub(super) async fn run(&self, app: &crate::app::App, before: bool) -> Result<()> {
        for a in if before { &self.before.0 } else { &self.after.0 } {
            let mut ddl = a.ddl.clone();
            if let Ddl::RenameTable { stays, .. } = &mut ddl {
                *stays = true;
            }
            Box::pin(at_once(crate::write::ddl_asked(app, ddl, &a.by))).await?;
            crate::write::seen_here(app).await; // (a follower reads it before what follows)
        }
        Ok(())
    }

    /// It with the readers of each view it renamed left on the name, where `takes` (a table's or a view's name) is one that such a
    /// rename freed (ADR-030, `ddl::staying`: a model built aside and swapped in): what follows it is worked out again. None: no
    /// view it renamed had the name, or its readers stay already.
    async fn staying(&self, lake: &Lake, takes: &[String], tables: &Laid) -> Result<Option<Drafting>> {
        let (mut first, mut then, mut any) = (self.before.0.clone(), self.after.0.clone(), false);
        for a in first.iter_mut().chain(&mut then) {
            if let Ddl::RenameTable { name, stays, .. } = &mut a.ddl {
                if !*stays && takes.contains(&crate::ddl::resolve(lake, name).await?.1) {
                    (*stays, any) = (true, true);
                }
            }
        }
        if !any {
            return Ok(None);
        }
        let before = Draft::new(&lake.cat, Laid::new(), None);
        carry_out(lake, &first, &before).await?;
        let after = Draft::of_session(&lake.cat, tables.clone(), Some(before.clone()));
        carry_out(lake, &then, &after).await?;
        Ok(Some(Drafting::of(lake, (first, before.made()), (then, after.made()), self.asked.clone(), &self.was, self.counted.clone()).await?))
    }

    async fn of(lake: &Lake, before: (Vec<Asked>, Laid), after: (Vec<Asked>, Laid), asked: BTreeSet<String>, had: &BTreeMap<String, Option<String>>, counted: Arc<Counted>) -> Result<Drafting> {
        let mut was = BTreeMap::new();
        for k in before.1.keys().chain(after.1.keys()) {
            let there = match had.get(k) {
                Some(was) => was.clone(),
                None => lake.cat.get_made(k).await?.as_deref().map(told),
            };
            was.insert(k.clone(), there);
        }
        let seen = Draft::new(&lake.cat, before.1.clone().into_iter().chain(after.1.clone()).collect(), None);
        Ok(Drafting { before, after, asked, was, seen, counted })
    }
}

/// A record's hash (`Drafted::was`).
fn told(record: &[u8]) -> String { crate::text::hex(&crate::text::sha256(record)) }

/// The name of this lake that `d` gives a view (`CREATE VIEW`, and a view's new name), and the one a table's DDL does (`names_given`).
async fn given(lake: &Lake, d: &Ddl) -> Result<Option<String>> {
    Ok(match if let Ddl::Unless { then, .. } = d { then } else { d } {
        Ddl::CreateView { name, .. } => here(lake, name).await?,
        Ddl::RenameTable { name, to, .. } => crate::ddl::rename_names(lake, name, to).await.ok().map(|(_, to)| to), // (one it can't rename is its own to refuse)
        _ => None,
    })
}

/// `name` as this lake has it. None: an attached lake's.
async fn here(lake: &Lake, name: &str) -> Result<Option<String>> { Ok(Some(crate::ddl::resolve(lake, name).await?).filter(|(of, _)| of.is_none()).map(|(_, name)| name)) }

/// The prefix of the tables' entries that `d` asks something of, whichever tables there are: those of the schema it drops, and
/// each for the type it drops or changes, by whose name a table made later may be of that type.
fn every(d: &Ddl) -> Option<String> {
    use crate::types::Change;
    match d {
        Ddl::Unless { then, .. } => every(then),
        Ddl::DropSchema { name, .. } => Some(table_key(&format!("{name}."))),
        Ddl::Type(Change::Create { .. }) => None,
        Ddl::Type(_) => Some(table_key("")),
        _ => None,
    }
}

/// The names that `stmt` gives a table or a view, as this lake has them.
async fn names_given(lake: &Lake, stmt: &Stmt) -> Result<Vec<String>> {
    Ok(match stmt {
        Stmt::Create(c) => here(lake, &crate::text::object(&c.name)).await?.into_iter().collect(),
        Stmt::Define(name, _) => here(lake, name).await?.into_iter().collect(),
        Stmt::Ddl(ds) => {
            let mut names = vec![];
            for d in ds {
                names.extend(given(lake, d).await?);
            }
            names
        }
        _ => vec![],
    })
}

/// How many drafts the sessions of a node hold (`Sessions::drafts`): none, and no read of the catalog looks for one.
struct Counted(Arc<AtomicUsize>);

impl Counted {
    fn one(of: &Arc<AtomicUsize>) -> Arc<Counted> {
        of.fetch_add(1, Relaxed);
        Arc::new(Counted(of.clone()))
    }
}

impl Drop for Counted {
    fn drop(&mut self) { self.0.fetch_sub(1, Relaxed); }
}

/// The draft this session's open transaction reads the catalog through (`Catalog::drafts`), if it has drafted anything.
fn draft() -> Option<Arc<Draft>> {
    let any = crate::temp::SESSION.try_with(|n| n.as_ref().is_some_and(|n| n.at.drafts.load(Relaxed) > 0)).unwrap_or(false);
    any.then(|| with_txn(|t| t.kept.drafted.as_ref().map(|d| d.seen.clone()))).flatten().flatten()
}

/// Is there no relation `name` in this lake?
async fn none_of(lake: &Lake, name: &str) -> Result<bool> {
    let (None, name) = crate::ddl::resolve(lake, name).await? else { return Ok(false) };
    let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some();
    Ok(!view && !crate::ddl::is_materialized(lake, &name).await? && lake.cat.meta(&table_key(&name)).await?.is_none())
}

/// Might `d` be drafted: does carrying it out change the catalog alone (no table's rows, files or appends)? What it writes there says
/// the rest (`WRITES`).
async fn drafts(lake: &Lake, d: &Ddl) -> Result<bool> {
    use crate::index::Change as Index;
    let d = if let Ddl::Unless { then, .. } = d { then } else { d };
    Ok(match d {
        Ddl::PlaceViewColumn { materialized: false, .. } | Ddl::CreateRoutine { .. } | Ddl::DropRoutine { .. } | Ddl::Type(_) => true,
        Ddl::CreateSchema { .. } | Ddl::DropSchema { cascade: false, .. } | Ddl::Object(crate::objects::Op::Comment { .. }) => true,
        // (a CREATE INDEX is `index_kept`'s, and one that is a constraint's is its table's)
        Ddl::Index(Index::Rename { name, .. }) => crate::index::find(lake, name).await?.is_some(),
        Ddl::Index(Index::Drop { names, .. }) => {
            for n in names {
                if crate::index::find(lake, n).await?.is_none() {
                    return Ok(false);
                }
            }
            true
        }
        Ddl::CreateView { name, .. } => match crate::ddl::resolve(lake, name).await? {
            (None, name) => !crate::ddl::is_materialized(lake, &name).await?, // (one it would replace goes with its rows)
            _ => false,
        },
        // (a plain view's, not a materialized view's, whose rows and files go with it; of a name that is none, refused with the list it is in)
        Ddl::DropView { name, .. } if none_of(lake, name).await? => true,
        Ddl::DropView { name, .. } | Ddl::RenameTable { name, .. } => match crate::ddl::resolve(lake, name).await? {
            (None, name) => lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some_and(|v| !v.external),
            _ => false, // (an attached lake's: its own leader's)
        },
        _ => false,
    })
}

/// Carries out DDL `stmt` in this session's draft, with what it answers. None: it isn't drafted, and nothing was.
pub(super) async fn keep(app: &crate::app::App, stmt: &Stmt, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let lake = &app.lake;
    let Stmt::Ddl(ds) = stmt else { return Ok(None) };
    for d in ds {
        if !drafts(lake, d).await? {
            return Ok(None);
        }
    }
    if ds.is_empty() {
        return Ok(None);
    }
    let ds = &crate::write::views_together(app, ds.clone()).await?;
    writable("DDL")?;
    let tables = under(lake).await?;
    if follows(lake, &tables).await? {
        return Ok(None);
    }
    let had = with_own(|t| t.kept.drafted.clone())?.context(NO_SESSION)?;
    let mut under = tables;
    under.extend(had.iter().flat_map(|h| h.after.1.clone()));
    // (begun on what must be there before it, if it reads it: the tables' DDL, and what is carried out after that)
    let draft = Draft::of_session(&lake.cat, under.clone(), lake.cat.draft());
    let (mut asked, mut out) = (vec![], j!({}));
    for d in ds {
        let mut d = d.clone();
        crate::write::ddl_door(lake, &mut d, by).await?;
        out = draft.writing(crate::ddl::apply(lake, d.clone(), by)).await?;
        asked.push(Asked { ddl: d, by: by.user() });
    }
    let made = draft.made();
    if !made.keys().all(|k| WRITES.iter().any(|p| k.starts_with(p))) {
        return Ok(None);
    }
    if made.is_empty() {
        return Ok(Some(out)); // (IF NOT EXISTS of one that is there, IF EXISTS of none)
    }
    lake.cat.drafts(self::draft);
    let counted = match &had {
        Some(h) => h.counted.clone(),
        None => Counted::one(&crate::temp::here().context(NO_SESSION)?.at.drafts),
    };
    let ((mut before, mut after), mut reads, was) = had.map(|h| ((h.before.clone(), h.after.clone()), h.asked.clone(), h.was.clone())).unwrap_or_default();
    let side = match draft.leaned() || made.keys().any(|k| under.contains_key(k)) {
        true => {
            reads.extend(draft.asked());
            reads.extend(ds.iter().filter_map(every));
            &mut after
        }
        false => &mut before,
    };
    side.0.extend(asked);
    side.1.extend(made);
    let drafting = Drafting::of(lake, before, after, reads, &was, counted).await?;
    with_own(|t| t.kept.drafted = Some(Arc::new(drafting)))?.context(NO_SESSION)?;
    Ok(Some(out))
}

/// Has the transaction renamed a table that views read by the name it had, which none of its own has now? They follow it as its
/// COMMIT carries that out (`ddl::carried_readers`), and until then name no table, so other DDL runs at once there.
async fn follows(lake: &Lake, tables: &Laid) -> Result<bool> {
    let renamed: Vec<String> = with_txn(|t| t.kept.renamed.iter().filter(|r| !r.made).map(|r| r.from.clone()).collect()).unwrap_or_default();
    for from in renamed.iter().filter(|from| matches!(tables.get(&table_key(from)), Some(None))) {
        if crate::ddl::reader_keys(lake, from).await?.iter().any(|k| k.starts_with("q/")) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What this session's transaction has made of the lake's tables, for its drafted DDL to read: their records (`tables`), and the comments
/// and indexes that go with those it renamed, dropped or took a column off, as its COMMIT moves them (`ddl::followers`). Left on a name
/// that is gone, they would be swept with it (`objects::follow`).
async fn under(lake: &Lake) -> Result<Laid> {
    let (mut all, moves, entries, before) = with_txn(|t| {
        let k = &t.kept;
        let gone = k.dropped.iter().map(|d| (d.name.clone(), None));
        let moves: Vec<(String, Option<String>)> = gone.chain(k.renamed.iter().filter(|r| !r.made).map(|r| (r.from.clone(), Some(r.to.clone())))).collect();
        let less = k.altered.iter().filter(|a| a.alters.iter().any(|x| matches!(x, super::Alter::Drop { .. })));
        let entries: Vec<(String, Arc<crate::store::TableMeta>)> = less.map(|a| (a.name.clone(), a.meta.clone())).collect();
        (tables(k), moves, entries, k.drafted.as_ref().map(|d| d.before.1.clone()).unwrap_or_default())
    }).context(NO_SESSION)?;
    if !moves.is_empty() || !entries.is_empty() {
        let moves: Vec<(&str, Option<&str>)> = moves.iter().map(|(from, to)| (from.as_str(), to.as_deref())).collect();
        let (puts, gone) = Draft::new(&lake.cat, before, None).reading(crate::ddl::followers(lake, &moves, &entries)).await?;
        all.extend(gone.into_iter().map(|k| (k, None)));
        all.extend(puts.into_iter().map(|(k, v)| (k, Some(v.into()))));
    }
    Ok(all)
}

/// The records of the tables and indexes a transaction made, changed, renamed and dropped, as its statements read them (`own_in`).
fn tables(k: &Kept) -> Laid {
    let gone = k.dropped.iter().map(|d| &d.name).chain(k.renamed.iter().map(|r| &r.from));
    let mut all: Laid = gone.map(|n| (table_key(n), None)).collect();
    let there = k.renamed.iter().map(|r| (&r.to, &r.meta)).chain(k.made.iter().map(|m| (&m.name, &m.meta))).chain(k.altered.iter().map(|a| (&a.name, &a.meta)));
    all.extend(there.map(|(n, m)| (table_key(n), Some(json(&**m).into()))));
    all.extend(k.indexes.iter().map(|i| (crate::index::key(&i.name), Some(json(&i.index).into()))));
    all
}

/// Does a statement this transaction drafted, which COMMIT carries out after the tables' DDL, read the entry of a table that `stmt`
/// drops, renames, makes, or takes a column of, or ask whether there is one? It would find another answer then.
pub(super) async fn in_the_way(lake: &Lake, stmt: &Stmt) -> Result<bool> {
    let Some(asked) = with_txn(|t| t.kept.drafted.as_ref().map(|d| d.asked.clone())).flatten().filter(|a| !a.is_empty()) else { return Ok(false) };
    // (one that leaves the table's names is in the way of none that asked for the table; a column it adds may be of a type that another
    // changed or dropped, which asked for every table)
    let stays = leaves_names(stmt);
    if stays && !matches!(stmt, Stmt::AddColumn(..) | Stmt::AddFilled(..)) {
        return Ok(false);
    }
    let mut names = names_given(lake, stmt).await?;
    for name in super::ddl_tables(stmt) {
        names.push(crate::ddl::resolve(lake, &name).await?.1);
    }
    // (a prefix ends as no table's entry does: `t/`, `t/s.`)
    Ok(names.iter().map(|n| table_key(n)).any(|k| !stays && asked.contains(&k) || asked.iter().any(|p| p.ends_with(['/', '.']) && k.starts_with(p.as_str()))))
}

/// `stmt` is to give a table or a view a name: the readers of a view that this transaction renamed from it stay on the name
/// (`Drafting::staying`).
pub(super) async fn name_taken(lake: &Lake, stmt: &Stmt) -> Result<()> {
    let Some(had) = with_txn(|t| t.kept.drafted.clone()).flatten() else { return Ok(()) };
    let names = names_given(lake, stmt).await?;
    let tables = under(lake).await?;
    if let Some(now) = had.staying(lake, &names, &tables).await? {
        with_own(|t| t.kept.drafted = Some(Arc::new(now)))?.context(NO_SESSION)?;
    }
    Ok(())
}

/// The leader's side of a COMMIT's drafted statements (`write_changes_in`): those before its tables' DDL, carried out in a draft.
pub(super) struct Carried {
    of: Drafted,
    before: Arc<Draft>,
}

impl Carried {
    /// `hidden`: the tables this transaction made aside (`Staged`), which no statement of it, nor of anyone, is to find by those names.
    pub(super) async fn before(lake: &Lake, of: Drafted, hidden: impl Iterator<Item = String>) -> Result<Carried> {
        let draft = Draft::new(&lake.cat, hidden.map(|n| (table_key(&n), None)).collect(), None);
        // (asked first: what some of them take with them goes from the bucket as they are carried out)
        for (k, was) in of.was.iter().filter(|(_, was)| was.is_some()) {
            if lake.cat.get_made(k).await?.is_some_and(|v| Some(told(&v)) != *was) {
                return Err(meanwhile(k));
            }
        }
        carry_out(lake, &of.before, &draft).await?;
        alone(&draft)?;
        let before = Draft::new(&lake.cat, draft.made(), None);
        Ok(Carried { of, before })
    }

    /// The commit's comments and indexes as its tables' DDL leaves them (`ddl::followers`), read as they are before what goes after it: that
    /// is carried out over them.
    pub(super) async fn followers(&self, lake: &Lake, moves: &[(&str, Option<&str>)], entries: &[(String, Arc<crate::store::TableMeta>)]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
        self.before.reading(crate::ddl::followers(lake, moves, entries)).await
    }

    /// What the checks of the tables' DDL read (`Drafted::left`).
    pub(super) fn seen(&self, lake: &Lake) -> Arc<Draft> {
        let left = self.of.left.iter().map(|(k, v)| (k.clone(), v.clone().map(Into::into))).collect();
        Draft::new(&lake.cat, left, Some(self.before.clone()))
    }

    /// The commit's catalog writes, `puts` and `gone` as its tables' DDL makes them (with `entries`, which its rows' flush puts),
    /// with those of the statements before it under them, and of those after it, carried out now, over them.
    pub(super) async fn over(&self, lake: &Lake, entries: &[(String, Arc<crate::store::TableMeta>)], puts: &mut BTreeMap<String, Vec<u8>>, gone: &mut Vec<String>) -> Result<()> {
        let mut tables: Laid = gone.drain(..).map(|k| (k, None)).collect();
        tables.extend(std::mem::take(puts).into_iter().map(|(k, v)| (k, Some(v.into()))));
        let mut under = tables.clone();
        under.extend(entries.iter().map(|(n, m)| (table_key(n), Some(json(&**m).into()))));
        let after = Draft::new(&lake.cat, under, Some(self.before.clone()));
        carry_out(lake, &self.of.after, &after).await?;
        alone(&after)?;
        // (one another session made meanwhile, and a statement took for its own: `IF NOT EXISTS`, `OR REPLACE`. The rest refused it)
        for (k, _) in self.of.was.iter().filter(|(_, was)| was.is_none()) {
            if lake.cat.get_made(k).await?.is_some() {
                return Err(meanwhile(k));
            }
        }
        let mut all = self.before.over().clone();
        all.extend(tables);
        all.extend(after.made());
        for (k, v) in all {
            match v {
                Some(v) => drop(puts.insert(k, v.to_vec())),
                None => gone.push(k),
            }
        }
        Ok(())
    }
}

/// Refuses a `draft` of statements carried out that holds another kind's record than they may write: a type's new label, in the entry
/// of a table that another session made of the type meanwhile.
fn alone(draft: &Draft) -> Result<()> {
    match draft.made().keys().find(|k| !WRITES.iter().any(|p| k.starts_with(p))) {
        Some(k) => Err(meanwhile(k)),
        None => Ok(()),
    }
}

fn meanwhile(key: &str) -> anyhow::Error {
    let name = key.rsplit('/').next().unwrap_or(key);
    crate::codes::coded("40001", format!("could not serialize the transaction's DDL: {name} was made or changed by another session while it ran. Run it again"))
}

/// The object `d` makes, changes or drops, as a refusal names it.
fn named(d: &Ddl) -> String {
    match d {
        Ddl::Unless { then, .. } => named(then),
        Ddl::CreateView { name, .. } => name.clone(),
        d => super::ddl_names(d).pop().unwrap_or_else(|| "an index it names".into()),
    }
}

/// Carries out `asked`, in order, in `draft`: each as the leader does what another node asks of it (`write::handle`).
async fn carry_out(lake: &Lake, asked: &[Asked], draft: &Arc<Draft>) -> Result<()> {
    for a in asked {
        let by = crate::write::asker(Some(a.by.clone()));
        draft.writing(async {
            // (a name that is another session's materialized view by now, say, whose files would go as this is carried out)
            if !drafts(lake, &a.ddl).await? {
                return Err(meanwhile(&named(&a.ddl)));
            }
            crate::ddl::apply(lake, a.ddl.clone(), &by).await
        }).await?;
    }
    Ok(())
}
