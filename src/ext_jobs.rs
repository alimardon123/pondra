//! An installed extension's jobs (P3): INSTALL makes each one a task of the extension's own, run as the extension's role, and
//! UNINSTALL takes them back. A job's task is `<extension>_<job>` and holds `EXTENSION JOB ext.job` (`runs::Runs`), so the
//! scheduler runs it like any task: its claims, failover, runs, SUSPEND and RESUME come with no code here. This file only
//! works out the records to put and remove; `extension::install` and `uninstall` commit them with the extension's own record,
//! so a job and its extension are kept or removed together.

use crate::codes::coded;
use crate::extension::{Installed, JobAdded};
use crate::runs::{self, Runs, Task};
use crate::store::{json, Lake};
use crate::users::{self, User};
use anyhow::Result;

/// What a job change writes beside the extension's record: the puts and removals of its commit, and the notice INSTALL gives
/// when it made the role (which may do nothing yet: its grants are its admin's to make).
#[derive(Default)]
pub(crate) struct Made {
    pub puts: Vec<(String, Vec<u8>)>,
    pub removals: Vec<String>,
    pub notice: Option<String>,
}

impl Made {
    /// Nothing to write: the extension's jobs are as they were.
    pub(crate) fn is_empty(&self) -> bool { self.puts.is_empty() && self.removals.is_empty() }
}

/// The task a job of `extension` is kept as: `<extension>_<job>`.
fn task_name(extension: &str, job: &str) -> String { format!("{extension}_{job}") }

/// Is `t` the task of `extension`'s job `job`, which INSTALL made (and only it may change)?
fn is_job_of(t: &Task, extension: &str, job: &str) -> bool { matches!(t.runs(), Runs::Job { extension: e, job: j } if e == extension && j == job) }

/// A record's jobs, checked here whoever sent it (a raw `/cluster/ddl` request may carry any record): each a lower-case word
/// once, with an `every` a task's SCHEDULE may be (22023).
fn check(jobs: &[JobAdded]) -> Result<()> {
    for (i, j) in jobs.iter().enumerate() {
        if !crate::ext_names::word_ok(&j.name) || jobs[..i].iter().any(|x| x.name == j.name) {
            return Err(coded("22023", format!("a job {:?} is a lower-case word, named once", j.name)));
        }
        runs::schedule_ok(&j.every).map_err(|e| coded("22023", format!("job {} has the every {:?}: {}", j.name, j.every, crate::codes::words(&e))))?;
    }
    Ok(())
}

/// The tasks and ticks of the jobs `extension` no longer has (`keep`), by what they run and never by their names (`is_job_of`):
/// refused (2BP01) while another task waits for one, as `DROP TASK` refuses.
async fn dropped(lake: &Lake, all: &[(String, Task)], extension: &str, keep: &[JobAdded], out: &mut Made) -> Result<()> {
    for (task, t) in all {
        let Runs::Job { extension: e, job } = t.runs() else { continue };
        if e != extension || keep.iter().any(|j| j.name == job) {
            continue;
        }
        let waiting = crate::ddl::waiting(lake, task).await?;
        if !waiting.is_empty() {
            return Err(crate::ddl::still_used(task, "waited for", &waiting, None));
        }
        out.removals.push(runs::task_key(task));
        out.removals.push(runs::tick_key(task));
    }
    Ok(())
}

/// What INSTALL writes for `record` (the extension `name`), beside its own record, given the one it replaces (`old`). Checked
/// first: the jobs (`check`), and each task's name, which must be free or this extension's job already (42710), and the role's
/// (42710 when a user or role of that name exists and the extension had no jobs before: `DROP ROLE` it first).
pub(crate) async fn made(lake: &Lake, name: &str, record: &Installed, old: Option<&Installed>) -> Result<Made> {
    check(&record.jobs)?;
    let mut out = Made::default();
    let all: Vec<(String, Task)> = runs::tasks(lake).await?.iter().cloned().collect();
    dropped(lake, &all, name, &record.jobs, &mut out).await?;
    let (now, branch) = (crate::log::now_ms(), runs::in_branch(lake).await?);
    let mut made_tasks = vec![];
    for j in &record.jobs {
        let task = task_name(name, &j.name);
        let have = all.iter().find(|(n, _)| *n == task).map(|(_, t)| t);
        let ours = have.is_some_and(|t| is_job_of(t, name, &j.name));
        if !ours && (have.is_some() || crate::tasks::exists(lake, &task).await?) {
            return Err(coded("42710", format!("task {} exists: {name}'s job {} is kept as the task {task}, which isn't {name}'s: DROP TASK {task} first", crate::objects::name_sql(&task), j.name)));
        }
        let kept = match have {
            Some(t) if ours && t.schedule == j.every => None, // (kept as it is: its state, and its ticks, too)
            Some(t) if ours => Some(Task { schedule: j.every.clone(), created_ms: now, ..t.clone() }), // (its schedule moves: its ticks count from now)
            _ => Some(Task { schedule: j.every.clone(), sql: Runs::text(name, &j.name), created_ms: now, suspended: branch, ..Default::default() }),
        };
        if let Some(t) = kept {
            out.puts.push((runs::task_key(&task), json(&t)));
        }
        made_tasks.push(task);
    }
    role(lake, name, record, old, now, &made_tasks, &mut out).await?;
    Ok(out)
}

/// The role a job runs as, made or dropped with the jobs. An extension that gains jobs gets a role of its name (refused (42710)
/// when a user or role has it, or it is `public` or built in); one that keeps them keeps the role, and made again if it's gone;
/// one that loses them all loses it (`users::leaving`, as `DROP ROLE`).
async fn role(lake: &Lake, name: &str, record: &Installed, old: Option<&Installed>, now: u64, tasks: &[String], out: &mut Made) -> Result<()> {
    let had = old.is_some_and(|o| !o.jobs.is_empty());
    let made = || (users::user_key(name), json(&User { created_ms: now, ..Default::default() }));
    if record.jobs.is_empty() {
        return if had { let_go(lake, &[name.to_string()], out).await } else { Ok(()) };
    }
    let existing = lake.cat.get::<User>(&users::user_key(name)).await?;
    if had {
        if existing.is_none() {
            out.puts.push(made());
            out.notice = Some(role_notice(name, tasks));
        }
        return Ok(());
    }
    // (`pondra` is the first user's, which a lake's first network node makes: `users::first_user`)
    if ["public", "pondra"].contains(&name) || users::BUILT_IN.contains(&name) {
        return Err(coded("42710", format!("{name} can't name a role of its own, which an extension's jobs run as: the name is taken by {}", if name == "public" { "every user" } else { "Pondra's own sign-ins" })));
    }
    if let Some(u) = existing {
        let (kind, quoted) = (if u.login { "user" } else { "role" }, crate::objects::ident(name));
        return Err(coded("42710", format!("{kind} {name} exists, and {name}'s jobs run as a role of that name: DROP {} {quoted} first", kind.to_uppercase())));
    }
    out.puts.push(made());
    out.notice = Some(role_notice(name, tasks));
    Ok(())
}

/// INSTALL's notice when it made the role: its tasks by name, and that the role may need grants.
fn role_notice(name: &str, tasks: &[String]) -> String {
    let named: Vec<String> = tasks.iter().map(|t| crate::objects::name_sql(t)).collect();
    format!("{name} runs its jobs as tasks ({}) and as the role {name}, which may do nothing yet: GRANT … TO {} what they need", named.join(", "), crate::objects::ident(name))
}

/// What UNINSTALL writes to take the extensions `names` away: their jobs' tasks and ticks (by what they run, `is_job_of`), each
/// refused (2BP01) while another task waits for it, and the role of each that had jobs (`users::leaving`).
pub(crate) async fn gone(lake: &Lake, names: &[String]) -> Result<Made> {
    let mut out = Made::default();
    let all: Vec<(String, Task)> = runs::tasks(lake).await?.iter().cloned().collect();
    for n in names {
        dropped(lake, &all, n, &[], &mut out).await?;
    }
    let_go(lake, names, &mut out).await?;
    Ok(out)
}

/// The job roles of the extensions `names`, taken away with whatever they were granted and out of whoever had them. Only a
/// role that is an extension's (`users::of_extension`): never a user of that name, whom an older node may have let be made.
async fn let_go(lake: &Lake, names: &[String], out: &mut Made) -> Result<()> {
    let mut roles = vec![];
    for n in names {
        if users::of_extension(lake, n).await? {
            roles.push(n.clone());
        }
    }
    if !roles.is_empty() {
        let (puts, removals) = users::leaving(lake, &roles).await?;
        out.puts.extend(puts);
        out.removals.extend(removals);
    }
    Ok(())
}
