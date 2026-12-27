//! `REINDEX` (ADR-139): the files a table had before an index get what it builds. An index is part of each data file
//! (`index::built`), so a file without it is copied, its rows as they lie (`Kind::Merge`'s `alone`), and the copy takes its
//! place, one file for one. `App::reindex` drives it: `Work::look` finds the files that lack it by their footers, then each
//! round (`Work::copies`, then `Work::land` under the lake's lock) copies some of them, on every node, and commits those.
//! What a round landed stays, so a REINDEX that stops half way is finished by the next.
use super::{deal, footer, merge, BeingMerged, Job, Kind, Swap};
use crate::file_formats::{parquet::lacks, Indexed};
use crate::manifest::Manifest;
use crate::store::{json, table_key, DataFile, Lake, TableMeta};
use anyhow::Result;
use futures::{StreamExt, TryStreamExt};
use std::collections::{HashMap, HashSet};

/// The files a round copies at most, and their bytes for each node that works: some seconds' work, after which the table's
/// own upkeep (its folds, purges and merges) has its turn.
const ROUND: (usize, u64) = (128, 512 << 20);

/// The footers read at once.
const FOOTERS: usize = 32;

/// A REINDEX under way.
#[derive(Default)]
pub(crate) struct Work {
    todo: HashSet<String>, // (the files still to copy, by path: where each is now, the entry says)
    good: HashSet<String>, // (those looked at that lack nothing)
    copied: HashSet<String>, // (copies of files that a manifest held: they go into one again once a commit has stamped them)
    sealed: HashMap<String, Vec<String>>, // (by manifest: which of `todo` it held when it was read. A manifest never changes)
}

/// The copies a round made, each to swap in by itself (`Swap`).
pub(crate) struct Copies {
    swaps: Vec<Swap>,
    failed: Option<anyhow::Error>, // (a copy that failed, told once the others have landed)
    _named: Option<BeingMerged>, // (until they have landed, a tier step leaves the table be where it would let one go)
}

/// The table went away while its files were copied.
fn went(table: &str) -> anyhow::Error { crate::codes::coded("42P01", format!("{table} was dropped or renamed while its files were copied")) }

impl Work {
    pub(crate) fn done(&self) -> bool { self.todo.is_empty() }

    /// Finds the table's files that lack some of `want`, but those a look before found good. A manifest's files at a time.
    pub(crate) async fn look(&mut self, lake: &Lake, table: &str, want: &Indexed) -> Result<()> {
        let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else { return Ok(()) };
        self.look_at(lake, &meta.files, want).await?;
        for m in crate::manifest::list(lake, &meta).await? {
            self.look_at(lake, &crate::manifest::files(lake, &m).await?, want).await?;
        }
        self.sealed.clear(); // (read again for these)
        Ok(())
    }

    async fn look_at(&mut self, lake: &Lake, files: &[DataFile], want: &Indexed) -> Result<()> {
        let ctx = lake.session();
        let new = files.iter().filter(|f| !self.good.contains(&f.path));
        // (a file of another format, from before the table went back to Parquet, another engine's, or one whose size isn't known, is copied unread)
        let looked = new.map(|f| {
            let ctx = &ctx;
            async move { anyhow::Ok((f.path.clone(), f.bytes == 0 || !f.format.is_empty() || f.lineage.is_some() || lacks(&*footer(lake, ctx, f).await?, want))) }
        });
        let looked: Vec<(String, bool)> = futures::stream::iter(looked.collect::<Vec<_>>()).buffer_unordered(FOOTERS).try_collect().await?;
        for (path, lacking) in looked {
            if lacking { self.todo.insert(path) } else { self.good.insert(path) };
        }
        Ok(())
    }

    /// The table's manifests as they are now, with `sealed` brought up to them: a manifest is read once.
    async fn placed(&mut self, lake: &Lake, meta: &TableMeta) -> Result<Vec<Manifest>> {
        let list = crate::manifest::list(lake, meta).await?;
        let there: HashSet<&str> = list.iter().map(|m| m.path.as_str()).collect();
        self.sealed.retain(|path, _| there.contains(path.as_str()));
        for m in &list {
            if !self.sealed.contains_key(&m.path) {
                let files = crate::manifest::files(lake, m).await?;
                self.sealed.insert(m.path.clone(), files.into_iter().map(|f| f.path).filter(|p| self.todo.contains(p)).collect());
            }
        }
        Ok(list)
    }

    /// Whether manifest `m` holds a file still to copy, as far as `placed` read.
    fn holds(&self, m: &Manifest) -> bool { self.sealed.get(&m.path).is_some_and(|held| held.iter().any(|p| self.todo.contains(p))) }

    /// A round's copies, outside the lake's lock: of files the entry holds itself, else of one manifest's. None are left when
    /// it finds none of `todo` in the table any more (merged since, say: a second look sees what took their place).
    /// A keyed table that others read is compacted whole instead, as its positions name the rows that newer files shadow.
    pub(crate) async fn copies(&mut self, lake: &Lake, table: &str, nodes: &[String], me: &str) -> Result<Copies> {
        let _named = Some(BeingMerged::of(lake, table)?);
        let meta = lake.cat.get::<TableMeta>(&table_key(table)).await?.ok_or_else(|| went(table))?;
        let mut files: Vec<DataFile> = meta.files.iter().filter(|f| self.todo.contains(&f.path)).cloned().collect();
        if !files.is_empty() && !meta.key.is_empty() && !meta.publish.is_empty() {
            let swap = merge(lake, table, &meta, nodes, me, true, true, &self.todo).await?;
            return Ok(Copies { swaps: swap.into_iter().collect(), failed: None, _named });
        }
        if files.is_empty() {
            let list = self.placed(lake, &meta).await?;
            if let Some(m) = list.iter().find(|m| self.holds(m)) {
                files = crate::manifest::files(lake, m).await?;
                files.retain(|f| self.todo.contains(&f.path));
            }
        }
        if files.is_empty() {
            self.todo.clear();
            return Ok(Copies { swaps: vec![], failed: None, _named });
        }
        let (mut bytes, most) = (0, ROUND.1 * nodes.len().max(1) as u64);
        let taken = files.iter().take(ROUND.0).take_while(|f| { bytes += f.bytes; bytes - f.bytes < most }).count();
        files.truncate(taken);
        // (what a job carries of the entry: no lists of files, which a copy doesn't ask)
        let mut entry = meta.clone();
        (entry.files, entry.sealed, entry.versions, entry.replaced) = (vec![], None, vec![], vec![]);
        (entry.garbage, entry.garbage_deletes) = (vec![], vec![]);
        let (shape, shadows, seen) = (Swap::shape(&meta), meta.shadows, lake.cat.committed());
        // (half of each node's cores, so that its queries keep the rest)
        let at_once = nodes.len().max(1) * (crate::env::cores() / 2).max(1);
        let made: Vec<Result<Swap>> = futures::stream::iter(files.into_iter().map(|f| {
            let job = Job { seen, ..Job::new(table, &entry, Kind::Merge { files: vec![f.clone()], alone: true }) };
            let shape = shape.clone();
            async move { Ok(Swap { came: deal(lake, vec![job], nodes, me).await?, gone: vec![f], history: vec![], shape, shadows }) }
        })).buffer_unordered(at_once).collect().await;
        let (swaps, failed): (Vec<_>, Vec<_>) = made.into_iter().partition(|m| m.is_ok());
        Ok(Copies { swaps: swaps.into_iter().filter_map(Result::ok).collect(), failed: failed.into_iter().find_map(Result::err), _named })
    }

    /// Swaps a round's copies in, under the lake's lock its caller holds, in one commit: each file whose record is still what
    /// was copied (`Swap::fits`; one that isn't is copied again by a later round). A file a manifest holds comes out of it, and
    /// the manifest's others go back into one. Returns how many files it took the place of.
    pub(crate) async fn land(&mut self, lake: &Lake, table: &str, made: Copies) -> Result<u64> {
        let Copies { swaps, failed, _named } = made;
        let landed = match swaps.is_empty() {
            true => 0,
            false => self.swap_in(lake, table, swaps).await?,
        };
        failed.map_or(Ok(landed), Err)
    }

    async fn swap_in(&mut self, lake: &Lake, table: &str, swaps: Vec<Swap>) -> Result<u64> {
        let Some(mut meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else {
            futures::future::join_all(swaps.into_iter().map(|s| s.let_go(lake))).await; // (dropped while they were copied)
            return Err(went(table));
        };
        let gone: HashSet<String> = swaps.iter().flat_map(|s| &s.gone).map(|f| f.path.clone()).collect();
        let inline: HashSet<String> = meta.files.iter().map(|f| f.path.clone()).collect();
        let mut back = HashSet::new(); // (the files to seal again)
        if !gone.is_subset(&inline) {
            let list = self.placed(lake, &meta).await?;
            let which: Vec<usize> = list.iter().enumerate().filter(|(_, m)| self.sealed[&m.path].iter().any(|p| gone.contains(p))).map(|(i, _)| i).collect();
            crate::manifest::unseal(lake, table, &mut meta, list, &which).await?;
            back = meta.files.iter().map(|f| f.path.clone()).filter(|p| !inline.contains(p)).collect();
        }
        let mut landed = 0;
        for swap in swaps {
            let (gone, came): (Vec<String>, Vec<String>) = (swap.gone.iter().map(|f| f.path.clone()).collect(), swap.came.iter().map(|f| f.path.clone()).collect());
            if swap.onto(lake, &mut meta).await {
                landed += gone.len() as u64;
                if gone.iter().any(|p| !inline.contains(p)) {
                    self.copied.extend(came);
                }
                gone.iter().for_each(|p| { self.todo.remove(p); });
            }
        }
        if landed == 0 {
            return Ok(0);
        }
        meta.shadows &= super::shadowing(&meta); // (a keyed table published no longer: its copies left the positions behind)
        back.extend(meta.files.iter().filter(|f| self.copied.contains(&f.path) && (meta.stamped == 0 || f.since > 0)).map(|f| f.path.clone()));
        back.retain(|p| meta.files.iter().any(|f| f.path == *p));
        crate::manifest::seal_these(lake, table, &mut meta, &back).await?;
        self.copied.retain(|p| !back.contains(p));
        lake.cat.commit(vec![(table_key(table), json(&meta))], &[]).await?;
        Ok(landed)
    }
}
