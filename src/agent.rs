//! Agents (step 6 piece 6d): where a principal under `WRITES TO BRANCH` writes. Its writes go to a branch of its own,
//! `<user>_agent`, which the node makes for it (`ready`), marks as its (`branch::Agent`, in the branch's `Bases`), and
//! drops when it expires (`expire`, hourly on the leader); the next sign-in makes a fresh one. No one else may name
//! such a branch (`reserved`), and a database of that name that isn't the user's own is refused (`ready`).
use crate::branch::{Agent, Bases, BASES};
use crate::ddl::Ddl;
use crate::store::Lake;
use anyhow::{bail, Result};

/// The branch a user under WRITES TO BRANCH writes to: its name lower-cased, each character but a-z, 0-9 and `_` as
/// `_`, leading `_` trimmed (a database's name can't begin with one: `ddl::database_name`), then `_agent`
/// (`ana@acme.com` → `ana_acme_com_agent`, `_svc` → `svc_agent`); a name with nothing left is `user_agent`. Two names may
/// come to one (`a.b`, `a_b`): the branch's mark says whose it is (`mine`).
pub fn branch_name(user: &str) -> String {
    let lower: String = user
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' { c } else { '_' })
        .collect();
    let trimmed = lower.trim_start_matches('_');
    match trimmed.is_empty() {
        true => "user_agent".into(),
        false => format!("{trimmed}_agent"),
    }
}

/// Is `branch` (a database attached here) the branch made for `user` from the lake at `base` (its URL)? Its `Bases` mark
/// names both: a branch of another database, or another user's, is not.
pub async fn mine(branch: &Lake, user: &str, base: &str) -> Result<bool> { Ok(agent(branch, base).await?.is_some_and(|a| a.user == user)) }

/// Whose branch `branch` is (a database attached here), made from the lake at `base` (its URL) under WRITES TO BRANCH:
/// its `Bases` mark's user. None: not an agent's branch, or one of another database.
pub async fn whose(branch: &Lake, base: &str) -> Result<Option<String>> { Ok(agent(branch, base).await?.map(|a| a.user)) }

/// The refusal for a database named as `user`'s agent branch that isn't that branch.
fn refused(name: &str, user: &str, here: &str) -> anyhow::Error {
    crate::codes::coded("42501", format!("permission denied: {name} is a database that isn't {user}'s branch of {here}, so {user}'s writes (WRITES TO BRANCH) have nowhere to go: rename or drop {name}"))
}

/// `user`'s branch, made if it isn't attached here (by the node, through the leader as any DDL: `write::ddl_now`, which
/// runs it as the node), and checked to be its (`mine`). `expiring`: EXPIRING's seconds, counted from its last use: a
/// sign-in once half of them have passed keeps it for all of them again (`due`), through the same CREATE DATABASE IF NOT
/// EXISTS, which renews its mark (`keep`), as does one after EXPIRING changed. Returns when a session of `user` signs in
/// again to keep it so (`signin::placed`: a session in use keeps its branch, 12-05 audit M2); None: kept for good. Never
/// called under the lake's lock (`ddl_here` takes it). On a guest whose leader is reached only through the bucket,
/// `ddl_now` can't post it, and it is refused (said by the caller).
pub async fn ready(app: &crate::app::App, user: &str, expiring: Option<u64>) -> Result<Option<u64>> {
    let name = branch_name(user);
    let here = crate::ddl::lake_name(&app.lake);
    let (now, span) = (crate::log::now_ms(), expiring.filter(|s| *s > 0).map(|s| s.saturating_mul(1000)));
    let dir = match crate::ddl::database(&app.lake, &name).await? {
        Some(l) => {
            let Some(a) = kept(&app.lake, &name, &l).await?.filter(|a| a.user == user) else { return Err(refused(&name, user, &here)) };
            if !due(a.expires_ms, span, now) {
                return Ok(again(a.expires_ms, span));
            }
            l.url.clone() // (kept where it is)
        }
        // (in a folder of this base's own: two databases in one folder each make their own, beside this lake)
        None => place(&app.lake, &here, &name).await?,
    };
    let expires_ms = span.map(|s| now.saturating_add(s));
    let agent = Agent { user: user.into(), expires_ms };
    let d = Ddl::CreateDatabase {
        name: name.clone(),
        if_not_exists: true,
        dir: Some(dir),
        clone: Some(crate::branch::CloneOf { from: here.clone(), schemas: vec![], data: true, owner: None, agent: Some(agent), reads: crate::branch::Reads::All }), // (the node's own: its user reads it by its grants here, `Scope::own`)
        set: Default::default(),
    };
    Box::pin(crate::write::ddl_now(app, d.clone())).await?;
    app.settle(&d).await?;
    let Some(l) = crate::ddl::database(&app.lake, &name).await? else {
        bail!("its branch {name} was made but isn't attached here yet: try again");
    };
    if !mine(&l, user, &app.lake.url).await? {
        return Err(refused(&name, user, &here)); // (an existing folder there, attached by IF NOT EXISTS)
    }
    Ok(again(expires_ms, span))
}

/// The folder a new branch of `name` is made in, beside `lake` (`here` is its name): `{here}_{name}`, or the first of
/// `{here}_{name}_2`, `{here}_{name}_3`… that holds no kept lake. Deterministic, so two sign-ins at once, or a follower
/// that hasn't attached the fresh branch yet, pick the same folder, and the second CREATE … IF NOT EXISTS re-attaches it
/// (a time-stamped name would make two branches and an orphan pin). The fresh branch must never let a kept one go
/// (`ddl::let_go`, which `branch::create` calls): UNDROP DATABASE finds the kept one by its attachment record, which names
/// its folder (`ddl::undrop_database`).
async fn place(lake: &Lake, here: &str, name: &str) -> Result<String> {
    for k in 1..=1000 {
        let folder = match k {
            1 => format!("{here}_{name}"),
            _ => format!("{here}_{name}_{k}"),
        };
        let dir = crate::ddl::full(&crate::ddl::beside(&lake.url, &folder))?;
        if crate::undrop::lake_kept(&dir, Some(&lake.node.reaches)).await?.is_none() {
            return Ok(dir);
        }
    }
    bail!("no folder for {name} beside {here}: {here}_{name} and {here}_{name}_2 to {here}_{name}_1000 all hold a kept lake (UNDROP DATABASE or let go)")
}

/// Is a branch whose mark says it goes at `expires_ms` due its renewal at a sign-in now? Once half of EXPIRING's `span` is
/// left, or when EXPIRING was put on or taken off since: one write each half span, at most.
fn due(expires_ms: Option<u64>, span: Option<u64>, now: u64) -> bool {
    match (expires_ms, span) {
        (Some(t), Some(s)) => now >= t.saturating_sub(s / 2),
        (None, None) => false,
        _ => true,
    }
}

/// When a session signs in again to keep its branch (`due` then): None, never.
fn again(expires_ms: Option<u64>, span: Option<u64>) -> Option<u64> { expires_ms.zip(span).map(|(t, s)| t.saturating_sub(s / 2)) }

/// The agent mark of `branch` (a database attached here) made from the lake at `base` (its URL): None, not an agent's
/// branch, or one of another database.
async fn agent(branch: &Lake, base: &str) -> Result<Option<Agent>> { Ok(branch.cat.get::<Bases>(BASES).await?.filter(|b| b.base == base).and_then(|b| b.agent)) }

/// The agent mark of `branch`, attached to `lake` as `name`, as it is kept now: `lake`'s renewal of it (its attachment's,
/// `keep`) over the one it was made with.
async fn kept(lake: &Lake, name: &str, branch: &Lake) -> Result<Option<Agent>> {
    let Some(made) = agent(branch, &lake.url).await? else { return Ok(None) };
    let renewed = lake.cat.get::<crate::ddl::Attachment>(&crate::ddl::attachment_key(name)).await?.and_then(|a| a.agent);
    Ok(Some(renewed.filter(|r| r.user == made.user).unwrap_or(made)))
}

/// The node's CREATE DATABASE IF NOT EXISTS of an agent's branch attached as `name` already (`ready`, through
/// `branch::create`, on `lake`'s leader): if it is `a.user`'s branch of `lake`, its attachment keeps `a`'s expiry (`kept`).
pub async fn keep(lake: &Lake, name: &str, a: &Agent) -> Result<()> {
    let key = crate::ddl::attachment_key(name);
    let (Some(mut at), Some(l)) = (lake.cat.get::<crate::ddl::Attachment>(&key).await?, crate::ddl::database(lake, name).await?) else { return Ok(()) };
    if !mine(&l, &a.user, &lake.url).await? {
        return Ok(());
    }
    at.agent = Some(a.clone());
    lake.cat.commit(vec![(key, crate::store::json(&at))], &[]).await
}

/// Leader, each `branch::renew_every()` (hourly; node.rs): the agent branches of this lake attached here whose expiry (`kept`) has
/// passed are dropped. One with no writes of its own is dropped with its files (PURGE: a kept copy would hold this lake's
/// files through its pin for nothing, and the next sign-in makes a fresh one, `ready`). One with writes is kept
/// `ddl::KEEP_MS` for UNDROP DATABASE, so its writes come back. How many went.
pub async fn expire(app: &crate::app::App) -> Result<usize> {
    let attached = app.lake.attached.read().unwrap().clone();
    let now = crate::log::now_ms();
    let mut dropped = 0;
    for (name, l) in attached {
        let a = match kept(&app.lake, &name, &l).await {
            Ok(Some(a)) => a,
            Ok(None) => continue,
            Err(e) => {
                eprintln!("agent branch {name} not checked: {e:#}");
                continue;
            }
        };
        if !a.expires_ms.is_some_and(|t| t <= now) {
            continue;
        }
        let user = a.user;
        // (as the lake is now, not as this node last saw it: a write made just now counts)
        let work = match Lake::open(&l.url, false, false, app.lake.node.clone()).await {
            Ok(fresh) => crate::branch::own_writes(&fresh).await,
            Err(e) => Err(e),
        }
        .unwrap_or_else(|e| {
            eprintln!("agent branch {name} not checked for writes, kept: {e:#}");
            true
        });
        // (a sign-in renewed it, or an UNDROP put it back, since the check above)
        if !kept(&app.lake, &name, &l).await.ok().flatten().and_then(|a| a.expires_ms).is_some_and(|t| t <= crate::log::now_ms()) {
            continue;
        }
        match Box::pin(crate::write::ddl_now(app, Ddl::DropDatabase { name: name.clone(), if_exists: true, purge: !work })).await {
            Ok(out) if work => {
                let until = out["kept_until"].as_u64().map(|t| format!(" until {}", crate::undrop::when(t))).unwrap_or_default();
                eprintln!("{name}, {user}'s agent branch, expired holding writes of its own: dropped and kept{until}; UNDROP DATABASE {name} brings it back (if {user} signed in since, its fresh {name} goes first: DROP DATABASE {name} PURGE)");
                dropped += 1;
            }
            Ok(_) => {
                eprintln!("{name}, {user}'s agent branch, expired with no writes of its own: dropped with its files; the next sign-in makes a fresh one");
                dropped += 1;
            }
            Err(e) => eprintln!("agent branch {name} not dropped: {e:#}"),
        }
    }
    Ok(dropped)
}

/// `UNDROP DATABASE name` brought back a database attached here as `name` (`ddl::undrop_database`): if it is an agent's
/// branch of `lake`, its mark is set to no expiry, through `keep`. `expire` (hourly) would otherwise drop it again at once,
/// as its old mark's time has passed; the agent's next sign-in renews it as usual.
pub async fn undropped(lake: &Lake, name: &str) -> Result<()> {
    let attached = lake.attached.read().unwrap().iter().find(|(n, _)| n == name).map(|(_, l)| l.clone());
    let Some(l) = attached else { return Ok(()) };
    let Some(a) = agent(&l, &lake.url).await? else { return Ok(()) };
    keep(lake, name, &Agent { user: a.user, expires_ms: None }).await
}

/// A database named as a user's agent branch is that user's, made by the node alone: a CREATE DATABASE, ATTACH (… AT too:
/// 12-05 audit L2), an outside catalog's ATTACH, a RESTORE or a CREATE SCHEMA that names one (`<u>_agent` for a user u here who signs in)
/// is refused, 42710.
pub async fn reserved(lake: &Lake, name: &str) -> Result<()> {
    if !name.ends_with("_agent") {
        return Ok(());
    }
    for (user, _) in crate::users::USERS.all(&lake.cat).await?.into_iter().filter(|(_, u)| u.login) {
        if branch_name(&user) == name {
            return Err(crate::codes::coded("42710", format!("{name} is the name of {user}'s agent branch (WRITES TO BRANCH), which the node makes: choose another name")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// EXPIRING counts from a branch's last use (12-05 audit M2): a sign-in once half its span is left keeps it for the
    /// whole span again, and a session signs in again then (`again`); EXPIRING put on or taken off is due at once.
    #[test]
    fn a_branch_is_kept_from_its_last_use() {
        let (expires, span) = (Some(100_000), Some(10_000));
        assert!(!due(expires, span, 94_999), "more than half its span left: no write");
        assert!(due(expires, span, 95_000), "half of it left: kept again");
        assert_eq!(again(expires, span), Some(95_000));
        assert!(due(expires, None, 0) && due(None, span, 0), "EXPIRING taken off, or put on");
        assert!(!due(None, None, 0));
        assert_eq!((again(None, None), again(expires, None)), (None, None), "kept for good: never signed in again for it");
    }

    #[test]
    fn a_users_branch_name_is_its_name_with_the_rest_as_underscores() {
        assert_eq!(branch_name("ana@acme.com"), "ana_acme_com_agent");
        assert_eq!(branch_name("Bot"), "bot_agent");
        assert_eq!(branch_name("a.b"), "a_b_agent");
        assert_eq!(branch_name("a_b"), "a_b_agent", "two names may come to one");
        assert_eq!(branch_name("_svc"), "svc_agent");
        assert_eq!(branch_name("Ünal"), "nal_agent");
        assert_eq!(branch_name("@@"), "user_agent");
    }

    #[tokio::test]
    async fn a_name_of_an_agent_branch_is_the_nodes_for_a_login_user_only() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-agent-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        async {
            for sql in ["CREATE USER bot PASSWORD 'long enough'", "CREATE ROLE helper"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
                }
            }
            let e = reserved(&lake, "bot_agent").await.expect_err("bot's agent branch");
            assert_eq!(crate::codes::of(&e), "42710", "{e:#}");
            assert!(reserved(&lake, "helper_agent").await.is_ok(), "a role signs nobody in");
            assert!(reserved(&lake, "other_agent").await.is_ok());
            assert!(reserved(&lake, "bot").await.is_ok(), "the user's own name is not its branch's");
            Ok::<(), anyhow::Error>(())
        }
        .await?;
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
