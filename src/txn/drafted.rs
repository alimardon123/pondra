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
use crate::store::{json, table_key, Draft, Lake, Records};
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
    before: (Vec<Asked>, Records), // (the statements, and the records they wrote)
    after: (Vec<Asked>, Records),
    asked: BTreeSet<String>, // the tables whose entries `after` named (`in_the_way`)
    seen: Arc<Draft>,        // what the transaction's statements read: the records of both
    counted: Arc<Counted>,
}

impl Drafting {
    pub(super) fn sent(&self) -> Drafted {
        let reads = |k: &str| k.starts_with("q/") || k.starts_with("r/");
        let left = |(k, v): (&String, &Option<bytes::Bytes>)| (k.clone(), v.as_ref().filter(|_| !reads(k)).map(|v| String::from_utf8_lossy(v).into_owned())); // (each record is JSON)
        Drafted { before: self.before.0.clone(), after: self.after.0.clone(), left: self.after.1.iter().map(left).collect() }
    }

    /// Runs its statements of one side at once, in order (`kept_run`).
    pub(super) async fn run(&self, app: &crate::app::App, before: bool) -> Result<()> {
        for a in if before { &self.before.0 } else { &self.after.0 } {
            Box::pin(at_once(crate::write::ddl_asked(app, a.ddl.clone(), &a.by))).await?;
            crate::write::seen_here(app).await; // (a follower reads it before what follows)
        }
        Ok(())
    }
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
        // (a plain view's, not a materialized view's, whose rows and files go with it)
        Ddl::DropView { name, .. } | Ddl::RenameTable { name, .. } => match crate::ddl::resolve(lake, name).await? {
            (None, name) => lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some_and(|v| !v.external),
            _ => false, // (an attached lake's: its own leader's)
        },
        _ => false,
    })
}

/// Carries out DDL `ds` in this session's draft, with what it answers. None: it isn't drafted, and nothing was.
pub(super) async fn keep(app: &crate::app::App, ds: &[Ddl], by: &crate::auth::Principal) -> Result<Option<Value>> {
    let lake = &app.lake;
    for d in ds {
        if !drafts(lake, d).await? {
            return Ok(None);
        }
    }
    if ds.is_empty() {
        return Ok(None);
    }
    writable("DDL")?;
    let (had, mut under) = with_own(|t| (t.kept.drafted.clone(), tables(&t.kept)))?.context(NO_SESSION)?;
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
    let ((mut before, mut after), mut names) = had.map(|h| ((h.before.clone(), h.after.clone()), h.asked.clone())).unwrap_or_default();
    let side = match draft.leaned() || made.keys().any(|k| under.contains_key(k)) {
        true => {
            names.extend(draft.asked());
            &mut after
        }
        false => &mut before,
    };
    side.0.extend(asked);
    side.1.extend(made);
    let seen = Draft::new(&lake.cat, before.1.clone().into_iter().chain(after.1.clone()).collect(), None);
    with_own(|t| t.kept.drafted = Some(Arc::new(Drafting { before, after, asked: names, seen, counted })))?.context(NO_SESSION)?;
    Ok(Some(out))
}

/// The records of the tables and indexes a transaction made, changed, renamed and dropped, as its statements read them (`own_in`).
fn tables(k: &Kept) -> Records {
    let gone = k.dropped.iter().map(|d| &d.name).chain(k.renamed.iter().map(|r| &r.from));
    let mut all: Records = gone.map(|n| (table_key(n), None)).collect();
    let there = k.renamed.iter().map(|r| (&r.to, &r.meta)).chain(k.made.iter().map(|m| (&m.name, &m.meta))).chain(k.altered.iter().map(|a| (&a.name, &a.meta)));
    all.extend(there.map(|(n, m)| (table_key(n), Some(json(&**m).into()))));
    all.extend(k.indexes.iter().map(|i| (crate::index::key(&i.name), Some(json(&i.index).into()))));
    all
}

/// Does a statement this transaction drafted, which COMMIT carries out after the tables' DDL, name a table that `stmt` drops,
/// renames, makes, or takes a column of? It wouldn't find it then.
pub(super) async fn in_the_way(lake: &Lake, stmt: &Stmt) -> Result<bool> {
    let Some(asked) = with_txn(|t| t.kept.drafted.as_ref().map(|d| d.asked.clone())).flatten().filter(|a| !a.is_empty() && !leaves_names(stmt)) else { return Ok(false) };
    let to = match stmt {
        Stmt::Ddl(ds) => ds.iter().filter_map(|d| if let Ddl::RenameTable { to, .. } = d { Some(to.clone()) } else { None }).collect(),
        _ => vec![],
    };
    for name in super::ddl_tables(stmt).into_iter().chain(to) {
        if asked.contains(&table_key(&crate::ddl::resolve(lake, &name).await?.1)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The leader's side of a COMMIT's drafted statements (`write_changes_in`): those before its tables' DDL, carried out in a draft.
pub(super) struct Carried {
    of: Drafted,
    before: Arc<Draft>,
}

impl Carried {
    pub(super) async fn before(lake: &Lake, of: Drafted) -> Result<Carried> {
        let before = Draft::new(&lake.cat, Records::new(), None);
        carry_out(lake, &of.before, &before).await?;
        Ok(Carried { of, before })
    }

    /// What the checks of the tables' DDL read (`Drafted::left`).
    pub(super) fn seen(&self, lake: &Lake) -> Arc<Draft> {
        let left = self.of.left.iter().map(|(k, v)| (k.clone(), v.clone().map(Into::into))).collect();
        Draft::new(&lake.cat, left, Some(self.before.clone()))
    }

    /// The commit's catalog writes, `puts` and `gone` as its tables' DDL makes them (with `entries`, which its rows' flush puts),
    /// with those of the statements before it under them, and of those after it, carried out now, over them.
    pub(super) async fn over(&self, lake: &Lake, entries: &[(String, Arc<crate::store::TableMeta>)], puts: &mut BTreeMap<String, Vec<u8>>, gone: &mut Vec<String>) -> Result<()> {
        let mut tables: Records = gone.drain(..).map(|k| (k, None)).collect();
        tables.extend(std::mem::take(puts).into_iter().map(|(k, v)| (k, Some(v.into()))));
        let mut under = tables.clone();
        under.extend(entries.iter().map(|(n, m)| (table_key(n), Some(json(&**m).into()))));
        let after = Draft::new(&lake.cat, under, Some(self.before.clone()));
        carry_out(lake, &self.of.after, &after).await?;
        let mut all = self.before.made();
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

/// Carries out `asked`, in order, in `draft`: each as the leader does what another node asks of it (`write::handle`).
async fn carry_out(lake: &Lake, asked: &[Asked], draft: &Arc<Draft>) -> Result<()> {
    for a in asked {
        let by = crate::write::asker(Some(a.by.clone()));
        draft.writing(crate::ddl::apply(lake, a.ddl.clone(), &by)).await?;
    }
    Ok(())
}
