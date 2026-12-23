//! Replicated commits (`--ack replicated`): a write is acknowledged once `--replicas` nodes hold
//! it — the leader in memory, followers in a local file — and it reaches the bucket a moment
//! later. The bucket stays the source of truth; this only covers the window before a commit is
//! in it. A leader that takes over first collects, from every member, the commits they hold
//! beyond what the bucket has, and commits them again (`recover`) before it takes new writes.
//! `--ack auto`, `pondra serve`'s default, is replicated once the lake has 3 or more nodes and durable until then (`Ack`).
use crate::members::Members;
use crate::store::{json, Delta, Frame, Lake};
use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;

/// When a node's commits are acknowledged (`--ack`, given to the node as `PONDRA_ACK` and `PONDRA_REPLICAS`). Every node
/// of a lake is given the same, as any of them may lead.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ack {
    /// Once in the bucket: a node in a process, a lake in memory, `--ack durable`.
    Durable,
    /// Once `copies` nodes hold a write (the leader one of them), whatever the lake's size; durable while fewer are up.
    Replicated { copies: usize },
    /// `Replicated` once the lake has 3 or more nodes (two followers count, `Catalog::need`), durable until then: a lone
    /// node acknowledges, and is passed when it dies, as a durable one is (`terms::answers_bell`). `pondra serve`'s default.
    Auto { copies: usize },
}

impl Ack {
    /// `node`'s, as it was given: `PONDRA_REPLICAS` 1 (or none) is durable whatever `PONDRA_ACK` says; more is
    /// replicated, or auto when `PONDRA_ACK` says so. Each is the node's own setting where it has one (a sim member's,
    /// `Cluster::set_setting`: the members of one process may ack apart), else the process's.
    pub fn given(node: &crate::node_state::NodeState) -> Ack {
        let copies = node.settings.parse::<usize>("PONDRA_REPLICAS").unwrap_or_else(|| crate::env::value("PONDRA_REPLICAS"));
        let ack = node.settings.get("PONDRA_ACK").map(str::to_string).or_else(|| crate::env::get("PONDRA_ACK"));
        Ack::of(ack.as_deref(), copies)
    }

    fn of(ack: Option<&str>, copies: usize) -> Ack {
        match ack {
            _ if copies <= 1 => Ack::Durable,
            Some("durable") => Ack::Durable,
            Some("auto") => Ack::Auto { copies },
            _ => Ack::Replicated { copies },
        }
    }

    /// The copies of a write its ack waits for in a lake of `nodes` live nodes, the leader's among them (1: the bucket's
    /// alone). `Replicated` says its copies however few are up: a commit then waits for the bucket, as `Lake::commits` does.
    pub fn copies_with(self, nodes: usize) -> usize {
        match self {
            Ack::Durable => 1,
            Ack::Replicated { copies } => copies,
            Ack::Auto { copies } if Ack::auto_replicates(nodes) => copies,
            Ack::Auto { .. } => 1,
        }
    }

    /// `--ack auto`'s one rule: replicated in a lake of `nodes` live nodes (the leader's among them) from 3 on, durable
    /// below. A follower's acks (`copies_with`) and the leader's commits (`store::Catalog::need`) both go by it.
    pub fn auto_replicates(nodes: usize) -> bool { nodes >= 3 }

    /// Its word, as `--ack` takes it.
    pub fn word(self) -> &'static str {
        match self {
            Ack::Durable => "durable",
            Ack::Replicated { .. } => "replicated",
            Ack::Auto { .. } => "auto",
        }
    }

    /// What an ack promises with `copies` nodes holding each write before it (1: the bucket's copy alone), in a sentence:
    /// `/stats` says it, and `SHOW ack` (`set::show`, from the same words).
    pub fn promise(self, copies: usize) -> String {
        let now = match copies {
            0 | 1 => DURABLE.to_string(),
            n => format!("{}{n}{}", REPLICATED.0, REPLICATED.1),
        };
        match self {
            Ack::Auto { .. } => format!("{now}{AUTO}"),
            _ => now,
        }
    }
}

/// `Ack::promise`'s words: durable; replicated, either side of its copies; and what `auto` adds.
pub const DURABLE: &str = "durable: a write is acknowledged once it is in the bucket";
pub const REPLICATED: (&str, &str) = ("replicated: a write is acknowledged once ", " nodes hold it (the leader in memory, followers on their disks); it reaches the bucket a moment later");
pub const AUTO: &str = " (--ack auto: replicated once the lake has 3 or more nodes, durable until then)";

/// A follower's copies of the leader's changes that aren't in the bucket yet: in memory, and in
/// files under `dir` so they survive a restart (every leader change restarts the followers).
pub struct ReplicaLog {
    dir: PathBuf,
    st: Mutex<State>,
}

#[derive(Default)]
struct State {
    seen: u64,                           // the newest term heard of: never help an older leader again
    held: BTreeMap<u64, (u64, Bytes)>,   // change id -> (term, encoded frame)
    files: Vec<(PathBuf, u64, u64)>,     // closed files: (path, term, last change in it)
    open: Option<(std::fs::File, PathBuf, u64, u64, Instant)>, // the file being written: term, last change, opened
    run: (u64, u64),                     // the consecutive changes streamed to us, first to last
}

impl State {
    /// Close the file being written: it joins `files`, so `prune` deletes it whole with the rest.
    fn close(&mut self) {
        if let Some((_, path, t, last, _)) = self.open.take() {
            self.files.push((path, t, last));
        }
    }
}

impl ReplicaLog {
    /// Open (and reload) this node's replica files.
    pub fn open(dir: PathBuf) -> Result<Arc<ReplicaLog>> {
        std::fs::create_dir_all(&dir)?;
        let mut st = State::default();
        for e in std::fs::read_dir(&dir)?.flatten() {
            let bytes = std::fs::read(e.path())?;
            let (mut buf, mut term, mut last) = (BytesMut::from(&bytes[..]), 0, 0);
            while buf.len() >= 8 {
                term = u64::from_le_bytes(buf.split_to(8)[..].try_into()?);
                let frame = buf.clone();
                let Ok(Some(Frame::Change(d))) = Frame::take(&mut buf) else { break }; // (a torn last write)
                let len = frame.len() - buf.len();
                last = last.max(d.id);
                keep(&mut st.held, d.id, term, frame.freeze().slice(..len));
                st.seen = st.seen.max(term);
            }
            st.files.push((e.path(), term, last));
        }
        Ok(Arc::new(ReplicaLog { dir, st: Mutex::new(st) }))
    }

    /// Keep a change from the leader of `term`, and say which consecutive run of changes we now
    /// hold (what an ack may claim: never one we missed). None if a newer leader exists: then
    /// nothing may be acknowledged (that leader may already have collected what we hold).
    pub fn hold(&self, term: u64, d: &Arc<Delta>) -> Result<Option<(u64, u64)>> {
        let mut st = self.st.lock().unwrap();
        if term < st.seen {
            return Ok(None);
        }
        st.seen = term;
        if st.open.as_ref().is_some_and(|o| o.2 != term || o.4.elapsed() > Duration::from_secs(2)) {
            st.close(); // a new file every 2 s, so old ones can be deleted whole
        }
        if st.open.is_none() {
            let path = self.dir.join(format!("{term:010}-{:020}.log", d.id));
            st.files.retain(|(p, _, _)| *p != path); // (a file a failed first write left under this name: `create` starts it over)
            st.open = Some((std::fs::File::create(&path)?, path, term, 0, Instant::now()));
        }
        let frame = Frame::Change(d.clone()).encode();
        let o = st.open.as_mut().expect("open");
        // (the page cache survives a process crash; `--fsync`: a power loss too)
        let mut written = o.0.write_all(&term.to_le_bytes()).and_then(|()| o.0.write_all(&frame));
        if written.is_ok() && crate::env::flag("PONDRA_FSYNC") {
            written = o.0.sync_data();
        }
        if let Err(e) = written {
            st.close(); // (half a frame may be in it: the next change starts another file, as `open` stops at a torn frame)
            return Err(e.into());
        }
        o.3 = o.3.max(d.id);
        keep(&mut st.held, d.id, term, frame);
        st.run = if st.run.1 > 0 && d.id == st.run.1 + 1 { (st.run.0, d.id) } else { (d.id, d.id) };
        Ok(Some(st.run))
    }

    /// Do we hold copies of changes not in the bucket yet? (`idle.rs`: a follower holding them doesn't end itself.)
    pub fn holds(&self) -> bool { !self.st.lock().unwrap().held.is_empty() }

    /// Changes up to `id` are in the bucket: drop our copies.
    pub fn prune(&self, id: u64) {
        let mut st = self.st.lock().unwrap();
        st.held = st.held.split_off(&(id + 1));
        if st.open.as_ref().is_some_and(|o| o.3 <= id) {
            st.close();
        }
        st.files.retain(|(path, _, last)| *last > id || std::fs::remove_file(path).is_err());
    }

    /// A leader of `term` has taken over: copies from older terms are either recovered by it or
    /// never were committed. Forget them, and never help an older leader again.
    pub fn start(&self, term: u64) {
        let mut st = self.st.lock().unwrap();
        st.seen = st.seen.max(term);
        st.held.retain(|_, (t, _)| *t >= term);
        if st.open.as_ref().is_some_and(|o| o.2 < term) {
            // (deleted below with the rest of its term: a log handed to a node beside, ADR-077 part 2, meets a new
            // term with its file open, and a file left here would be loaded again by the next `open`)
            st.close();
        }
        st.files.retain(|(path, t, _)| *t >= term || std::fs::remove_file(path).is_err());
    }

    /// What we hold after change `after`, for the leader of `term` that is taking over (from now
    /// on we help no older leader): u64 term | frame, repeated.
    pub fn serve(&self, term: u64, after: u64) -> Vec<u8> {
        let mut st = self.st.lock().unwrap();
        st.seen = st.seen.max(term);
        let mut out = vec![];
        for (t, frame) in st.held.range(after + 1..).map(|(_, v)| v) {
            out.extend(t.to_le_bytes());
            out.extend_from_slice(frame);
        }
        out
    }
}

/// Keep the copy from the newest term.
fn keep(held: &mut BTreeMap<u64, (u64, Bytes)>, id: u64, term: u64, frame: Bytes) {
    if held.get(&id).is_none_or(|(t, _)| *t <= term) {
        held.insert(id, (term, frame));
    }
}

/// A new leader (replicated mode), before it takes writes: collect what the members hold beyond
/// the bucket's last commit, and commit it again — the longest run of consecutive changes,
/// never one from an older term after one from a newer term, nor one from before the term that last listed the members
/// ("mt"): that leader took over whatever such a copy could be needed for. With no members listed no copy counted, and this
/// node's own are left out too (a node that slept through a term, then led, committed what it held of the one before over it:
/// invariant 532). Every member is asked (a committed
/// change is on at least `replicas - 1` of them); one that doesn't answer within 20 s is skipped,
/// but by a claimer that isn't a member while the last leader's mark is under 30 s old: then the
/// members can choose a leader among themselves, so it refuses (`Unreached`) and lets its term go.
pub async fn recover(lake: &Lake, me: &str, term: u64, own: Option<&ReplicaLog>) -> Result<u64> {
    let in_bucket = lake.cat.committed();
    let members: Vec<String> = lake.cat.get("m").await?.unwrap_or_default();
    let outside = !members.is_empty() && !members.iter().any(|m| m == me);
    let fresh = outside && crate::terms::marked_before(&lake.store, term, lake.node.at(&lake.url)).await.is_some_and(|d| d < Duration::from_secs(30));
    let mut found: BTreeMap<u64, (u64, Arc<Delta>)> = BTreeMap::new();
    let mut merge = |bytes: &[u8]| -> Result<()> {
        let mut buf = BytesMut::from(bytes);
        while buf.len() >= 8 {
            let t = u64::from_le_bytes(buf.split_to(8)[..].try_into()?);
            let Some(Frame::Change(d)) = Frame::take(&mut buf)? else { anyhow::bail!("bad replica frame") };
            if found.get(&d.id).is_none_or(|(ft, _)| *ft <= t) {
                found.insert(d.id, (t, d));
            }
        }
        Ok(())
    };
    let held = own.map(|o| o.serve(term, in_bucket)).unwrap_or_default(); // (asked in any case: it helps no older leader from now on)
    if !members.is_empty() {
        merge(&held)?;
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    for peer in members.iter().filter(|p| *p != me) {
        loop {
            match crate::calls::call(&lake.node, peer, crate::calls::Call::get(format!("/cluster/replica?after={in_bucket}&term={term}")).timeout(Duration::from_secs(5))).await.and_then(crate::calls::Reply::checked) {
                Ok(r) => break merge(&r.bytes().await?).context("replica from a peer")?,
                Err(_) if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(250)).await,
                Err(e) if fresh => {
                    crate::terms::step_down(&lake.store, term, &lake.node.claims, None).await; // (not alive, whatever a mark in flight says)
                    crate::terms::release(&lake.store, term, &lake.node.claims).await;
                    return Err(Unreached(format!("{peer} holds this lake's acknowledged changes and can't be reached from here ({e}); its members lead it")).into());
                }
                Err(e) => break eprintln!("recovering without {peer}: {e}"), // (then only it held what it held)
            }
        }
    }
    let listed: u64 = lake.cat.get("mt").await?.unwrap_or_default(); // (none said by a release before it)
    let (mut next, mut term_so_far, mut done) = (in_bucket + 1, listed, None);
    while let Some((t, d)) = found.get(&next).filter(|(t, _)| *t >= term_so_far) {
        let puts = d.puts.iter().filter(|(k, _)| k != "c").map(|(k, v)| (k.clone(), v.to_vec())).collect();
        done = Some(lake.cat.write(puts, &d.deletes).await?); // (pipelined: one bucket round trip for all)
        (term_so_far, next) = (*t, next + 1);
    }
    if !members.is_empty() {
        let said = match lake.cat.replicas {
            1 => ("m", json(&Vec::<String>::new())), // (no copies count now)
            _ => ("mt", json(&term)),                 // (from here on, only this term's do)
        };
        done = Some(lake.cat.write(vec![(said.0.into(), said.1)], &[]).await?);
    }
    if let Some(done) = done {
        done.await?;
    }
    lake.cat.wait_durable(lake.cat.committed()).await; // in the bucket before anything new
    if let Some(own) = own {
        own.start(term); // (its own copies from older terms are committed now or never were: on disk too, so `holds` says no)
    }
    let n = next - in_bucket - 1;
    if n > 0 {
        // (the log segments they wrote are read from now on, as a follower's commit makes them read: the read mark was
        // the bucket's, set as the lake opened, and reads on a new leader went back by what it recovered until its next
        // write moved it. Resilience's `flight`, 12-01, the first CI run of `--ack auto`)
        lake.advance(lake.cat.visible_n() - 1);
        eprintln!("recovered {n} commits that followers held but the bucket didn't have yet");
    }
    Ok(n)
}

/// A claimer outside the members that can't reach one of them while they may still lead (`recover`):
/// it let its term go, and leads nothing.
#[derive(Debug)]
pub struct Unreached(pub String);

impl std::fmt::Display for Unreached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Unreached {}

/// The replicas' record in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "m", owner: "replica", holds: "the followers whose copies count towards a commit" },
    crate::records::Prefix { prefix: "mt", owner: "replica", holds: "the term of the leader that last listed them: an older term's copies are none" },
];

/// Leader, replicated mode (and `--ack auto`): keep the list of followers whose copies count ("m") in step with
/// the live ones (`Catalog::counted`: under auto, none until two). A follower is listed — in the bucket — before its acks count, and stops counting
/// (with everything it helped commit in the bucket) before it leaves the list, so a new leader
/// always knows everyone it has to ask.
pub fn members(lake: Arc<Lake>, members: Arc<dyn Members>) {
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if lake.node.drain.draining() {
                continue; // (stopping: `let_go` lists none, and none is listed again)
            }
            let live: Vec<String> = lake.cat.counted(members.nodes().into_iter().filter(|n| *n != members.me()).collect());
            let listed: Vec<String> = lake.cat.get("m").await.ok().flatten().unwrap_or_default();
            if live == listed {
                continue;
            }
            lake.cat.set_members(listed.into_iter().filter(|m| live.contains(m)).collect());
            lake.cat.wait_durable(lake.cat.committed()).await;
            if let Err(e) = lake.cat.commit(vec![("m".into(), json(&live)), ("mt".into(), json(&members.leader().n))], &[]).await {
                eprintln!("listing the members: {e:#}");
                continue;
            }
            lake.cat.wait_durable(lake.cat.committed()).await;
            lake.cat.set_members(live);
        }
    });
}

/// A leader stopping cleanly, all it committed in the bucket (`Held::stop`): no follower's copy counts any more, and "m"
/// says so, so the next leader asks none of them (`recover`). The next leader after a clean stop asked each stopped
/// follower in "m" for 20 s before it led.
pub async fn let_go(lake: &Lake) {
    if lake.cat.replicas <= 1 || !lake.cat.is_writer() || lake.cat.get::<Vec<String>>("m").await.ok().flatten().is_none_or(|m| m.is_empty()) {
        return;
    }
    lake.cat.set_members(vec![]);
    if lake.cat.commit(vec![("m".into(), json(&Vec::<String>::new()))], &[]).await.is_ok() {
        let _ = tokio::time::timeout(Duration::from_secs(5), lake.cat.wait_durable(lake.cat.committed())).await;
    }
}

/// Where this node keeps its replica files: next to its SSD tier (`store::cache_base`), per lake and per node.
pub fn dir(lake_url: &str, addr: &str) -> std::io::Result<PathBuf> {
    let base = crate::store::cache_base()?;
    let clean = |s: &str| s.trim_start_matches("s3://").replace(['/', ':', '\\'], "_");
    Ok(base.join(format!("{}.replica", clean(lake_url))).join(clean(addr)))
}

#[cfg(test)]
mod tests {
    use super::{Ack, ReplicaLog};
    use crate::store::Delta;
    use std::sync::Arc;

    /// A new term forgets an older one's copies on disk too, the file still open among them: a log that lived through the
    /// term change (handed to a node beside, ADR-077 part 2) loads none of them again.
    #[test]
    fn a_new_term_deletes_an_older_terms_open_file() {
        let dir = std::env::temp_dir().join(format!("pondra-replica-start-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = ReplicaLog::open(dir.clone()).unwrap();
        for id in [1, 2] {
            assert!(log.hold(1, &Arc::new(Delta { id, puts: vec![], deletes: vec![] })).unwrap().is_some());
        }
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "term 1's file is open");
        log.start(2);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "term 2 deletes term 1's open file");
        assert!(!ReplicaLog::open(dir.clone()).unwrap().holds(), "a reopen loads nothing of term 1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A write that fails midway (a full disk) ends its file: the changes after it go to a file of their own, so a restart
    /// loads them (`open` stops at a torn frame, and would lose what follows it in the same file). `/dev/full` takes no bytes.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_write_ends_its_file() {
        let dir = std::env::temp_dir().join(format!("pondra-replica-full-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = ReplicaLog::open(dir.clone()).unwrap();
        let change = |id| Arc::new(Delta { id, puts: vec![], deletes: vec![] });
        let path = dir.join(format!("{:010}-{:020}.log", 1, 1));
        std::fs::File::create(&path).unwrap();
        let full = std::fs::File::options().write(true).open("/dev/full").unwrap();
        log.st.lock().unwrap().open = Some((full, path, 1, 0, crate::clock::Instant::now()));
        assert!(log.hold(1, &change(1)).is_err(), "the disk is full: the write fails");
        assert!(log.hold(1, &change(2)).unwrap().is_some(), "the next change is written to a file of its own");
        assert!(log.hold(1, &change(3)).unwrap().is_some());
        let back = ReplicaLog::open(dir.clone()).unwrap();
        let held: Vec<u64> = back.st.lock().unwrap().held.keys().copied().collect();
        assert_eq!(held, [2, 3], "a restart holds both changes after the failed one");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A new leader commits what its own replica folder holds only where a copy could count (invariant 532): some member
    /// was listed ("m"), and by no leader of a later term than the copy's ("mt"). A node that was away through a term, then
    /// led, committed what it held of the term before over the later one's writes.
    #[tokio::test]
    async fn a_copy_from_before_the_last_leader_is_not_recovered() -> anyhow::Result<()> {
        for (members, listed, held, back) in [(vec!["me"], 2, 1, false), (vec!["me"], 2, 2, true), (vec!["me"], 0, 1, true), (vec![], 0, 1, false)] {
            let said = format!("members {members:?} listed at term {listed}, a copy of term {held}");
            let lake = crate::store::Lake::open(&format!("memory://copies-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
            let mut puts = vec![("m".to_string(), crate::store::json(&members))];
            puts.extend((listed > 0).then(|| ("mt".to_string(), crate::store::json(&listed))));
            lake.cat.commit(puts, &[]).await?;
            let dir = std::env::temp_dir().join(format!("pondra-replica-stale-{}", uuid::Uuid::new_v4().simple()));
            let own = ReplicaLog::open(dir.clone())?;
            own.hold(held, &Arc::new(Delta { id: lake.cat.committed() + 1, puts: vec![("x/a".into(), bytes::Bytes::from_static(b"1"))], deletes: vec![] }))?;
            let recovered = tokio::time::timeout(std::time::Duration::from_secs(60), super::recover(&lake, "me", 3, Some(&own))).await.expect("in time")?;
            assert_eq!((recovered, lake.cat.get_raw("x/a").await?.is_some()), (u64::from(back), back), "{said}");
            let after: Vec<String> = lake.cat.get("m").await?.unwrap_or_default();
            assert!(after.is_empty(), "{said}: no copies count now");
            lake.cat.close().await?;
            std::fs::remove_dir_all(&dir).ok();
        }
        Ok(())
    }

    #[test]
    fn auto_acks_on_copies_from_three_nodes() {
        assert_eq!(Ack::of(Some("auto"), 2), Ack::Auto { copies: 2 });
        assert_eq!(Ack::of(Some("durable"), 2), Ack::Durable, "durable whatever the copies");
        assert_eq!(Ack::of(Some("auto"), 1), Ack::Durable, "one copy is the bucket's alone");
        assert_eq!(Ack::of(None, 2), Ack::Replicated { copies: 2 }, "PONDRA_REPLICAS alone, as before --ack auto");
        assert_eq!(Ack::of(None, 1), Ack::Durable, "a node in a process");
        let auto = Ack::Auto { copies: 2 };
        assert_eq!([1, 2, 3, 5].map(|n| auto.copies_with(n)), [1, 1, 2, 2], "durable alone and beside one follower, replicated from 3 nodes");
        assert_eq!([1, 3].map(|n| Ack::Replicated { copies: 3 }.copies_with(n)), [3, 3]);
        assert_eq!(Ack::Durable.copies_with(5), 1);
        assert!(auto.promise(1).starts_with("durable: ") && auto.promise(1).contains("--ack auto"));
        assert!(Ack::Replicated { copies: 2 }.promise(2).starts_with("replicated: a write is acknowledged once 2 nodes hold it"));
    }
}
