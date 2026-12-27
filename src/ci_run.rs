//! `pondra ci pull-request` and `pondra ci release` (ADR-204): what CI does, in the program and not in the workflow file. A pull
//! request's copy of prod is made fresh, applied, tested and told (its diff too); a release does the next thing for a stage, or keeps
//! its plan where it waits for an approval. The report is Markdown, made once: the job's summary and, on GitHub, one comment on the
//! pull request, updated in place. The values of the secrets and the token are masked before anything is written.

use crate::ci::{gh, project_name};
use crate::envs::LOCAL;
use crate::project::{applied, cell, code, diff, drop_branch, secrets_here, toml_of, Applied, Release, Run, Toml, Where};
use anyhow::{bail, Result};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;

/// What a report says of a diff that has no base to be made against: a project with no server has no other database (ADR-206).
const NO_BASE: &str = "No base to compare with: the project names no server.\n";

/// The report's size limit in bytes: GitHub takes 65 536 characters in a comment, so the rest is said to be in the job's log.
const LIMIT: usize = 60_000;

/// Where the job runs and what its host names: the pull request's number, the job's link, and where the report goes.
pub(crate) enum Job {
    /// GitHub Actions: the report to the job's summary, and a comment on the pull request through `gh`.
    GitHub { repo: String },
    /// GitLab CI: the merge request's number and the job's link; nothing is told yet.
    GitLab,
    /// Any other host, or none: nothing is told but the job's log.
    Other,
}

impl Job {
    /// GitHub when GITHUB_ACTIONS is "true" and GITHUB_REPOSITORY is set, GitLab when GITLAB_CI is, else another host.
    pub(crate) fn here() -> Job {
        match (crate::env::get("GITHUB_ACTIONS").as_deref(), crate::env::get("GITHUB_REPOSITORY")) {
            (Some("true"), Some(repo)) => Job::GitHub { repo },
            _ if crate::env::get("GITLAB_CI").is_some() => Job::GitLab,
            _ => Job::Other,
        }
    }

    /// The pull request's number: GitHub's, from the event file the job names; GitLab's merge request. None elsewhere.
    pub(crate) fn number(&self) -> Option<u64> {
        match self {
            Job::GitHub { .. } => {
                let event: Value = serde_json::from_str(&std::fs::read_to_string(crate::env::get("GITHUB_EVENT_PATH")?).ok()?).ok()?;
                event["number"].as_u64()
            }
            Job::GitLab => crate::env::get("CI_MERGE_REQUEST_IID")?.parse().ok(),
            Job::Other => None,
        }
    }

    /// The job's link in the report: GitHub's run when its variables are all set, else `CI_JOB_URL`.
    pub(crate) fn link() -> Option<String> {
        match ["GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"].map(crate::env::get) {
            [Some(server), Some(repo), Some(id)] => Some(format!("{server}/{repo}/actions/runs/{id}")),
            _ => crate::env::get("CI_JOB_URL"),
        }
    }

    /// Tells the report: GitHub's job summary, then a comment on the pull request when there is a number. A failure is one line on
    /// stderr, never the job's result: the comment is for a reader, the job's own result is the apply's.
    pub(crate) fn told(&self, dir: &Path, name: &str, number: Option<u64>, report: &str) {
        match self {
            Job::GitHub { repo } => {
                if let Some(path) = crate::env::get("GITHUB_STEP_SUMMARY") {
                    if let Err(e) = append(&path, report) {
                        eprintln!("the summary wasn't written: {e}");
                    }
                }
                if let Some(n) = number {
                    if let Err(e) = comment(dir, repo, name, n, report) {
                        eprintln!("the comment wasn't written: {e:#} (the job needs pull-requests: write)");
                    }
                }
            }
            Job::GitLab | Job::Other => {} // (the job's log has it all: what the command prints)
        }
    }
}

/// `pondra ci pull-request [N]`: the pull request's copy made fresh, applied and tested, then its diff; `closed` drops the copy.
/// Returns what the job prints (the apply's text, then the diff or the error) and whether it ended well. The report goes to the host.
pub(crate) async fn pull_request(at: &Where, number: Option<u64>, closed: bool) -> Result<(String, bool)> {
    let job = Job::here();
    let Some(n) = number.or_else(|| job.number()) else { bail!("which pull request? pondra ci pull-request N") };
    // (a project that names no server has no copy of prod to make per pull request: its job applies to `local`, its own database)
    let local = toml_of(at)?.local;
    let env = match local {
        true => LOCAL.to_string(),
        false => format!("pr-{n}"),
    };
    if closed {
        return Ok(match local {
            true => ("nothing to drop: the project names no server\n".to_string(), true),
            false => (drop_branch(at, &env).await?, true),
        });
    }
    let at = at.clone().with(Some(env.clone()));
    let dir = Path::new(&at.project);
    let toml = toml_of(&at)?;
    let name = project_name(&toml)?;
    let run = Run { apply: true, test: true, prune: false, fresh: !local, release: Release::default() };
    let result = applied(&at, run).await.map_err(|e| format!("{e:#}"));
    let mut log = match &result {
        Ok(a) => a.text(),
        Err(e) => format!("{e}\n"),
    };
    let diffed = match &result {
        Ok(a) if local && a.ran => Some(Ok(NO_BASE.to_string())),
        Ok(a) if a.ran && a.refused.is_empty() && a.waiting.is_none() => Some(diff(&at, None).await.map(|(d, _)| d).map_err(|e| format!("{e:#}"))),
        _ => None,
    };
    match &diffed {
        Some(Ok(d)) => log.push_str(d),
        Some(Err(e)) => log.push_str(&format!("{e}\n")),
        None => {}
    }
    let ok = result.as_ref().is_ok_and(|a| a.ok) && !matches!(&diffed, Some(Err(_)));
    let values = hidden(&at, &toml, &env);
    let shown = result.as_ref().map(|a| masked(a, &values)).map_err(|e| mask(e, &values));
    let diffed = diffed.map(|d| d.map(|s| mask(&s, &values)).map_err(|e| mask(&e, &values)));
    let md = report(&name, &env, shown.as_ref().map_err(String::as_str), diffed.as_ref().map(|d| d.as_deref().map_err(String::as_str)), Job::link().as_deref());
    job.told(dir, &name, Some(n), &md);
    Ok((log, ok))
}

/// `pondra ci release ENV`: the stage's next thing, applied and tested. Where its plan waits for an approval the plan is kept, the job
/// says who runs `pondra approve`, and the job ends well: the next run applies the approved plan, and the stages after this one wait
/// (`waiting`, a step output of GitHub's). The report goes to the job's summary, with no diff and no comment.
pub(crate) async fn release(at: &Where, env: &str) -> Result<(String, bool)> {
    let job = Job::here();
    let at = at.clone().with(Some(env.to_string()));
    let dir = Path::new(&at.project);
    let toml = toml_of(&at)?;
    if toml.local {
        bail!("the project names no server: a release goes to a stage on one, so name a place for each stage in pondra.toml, then pondra ci init again");
    }
    let name = project_name(&toml)?;
    let run = Run { apply: true, test: true, prune: false, fresh: false, release: Release::default() };
    let result = applied(&at, run).await.map_err(|e| format!("{e:#}"));
    let mut log = match &result {
        Ok(a) => a.text(),
        Err(e) => format!("{e}\n"),
    };
    let waiting = result.as_ref().ok().and_then(|a| a.waiting.clone());
    let ok = match (&result, &waiting) {
        (_, Some(_)) => true,
        (Ok(a), None) => a.ok,
        (Err(_), None) => false,
    };
    if let Some(sentence) = &waiting {
        if matches!(job, Job::GitHub { .. }) {
            log.push_str(&format!("::notice::{env}'s plan waits for an approval: {}\n", sentence.trim_end()));
        }
        set_output("waiting", "true");
    }
    let values = hidden(&at, &toml, env);
    let shown = result.as_ref().map(|a| masked(a, &values)).map_err(|e| mask(e, &values));
    let md = report(&name, env, shown.as_ref().map_err(String::as_str), None, Job::link().as_deref());
    job.told(dir, &name, None, &md);
    Ok((log, ok))
}

/// The values a report must not show: the environment's secrets and the token (the flag's, else PONDRA_TOKEN), each line of one that
/// has several, and each one's JSON-escaped form. GitHub hides a secret in a job's log, not in a comment, so this is ours to do.
/// The secrets this machine has: one it lacks doesn't stop the others from being hidden.
fn hidden(at: &Where, toml: &Toml, env: &str) -> Vec<String> {
    let raw: Vec<String> = secrets_here(toml, env).map(|(values, _)| values).unwrap_or_default().into_values().chain(at.token.clone().or_else(|| crate::env::get("PONDRA_TOKEN"))).collect();
    let mut out = vec![];
    for v in raw {
        out.extend(v.lines().map(String::from));
        out.extend(v.lines().map(json_form));
        out.push(json_form(&v));
        out.push(v);
    }
    out
}

/// `s` as it reads inside a JSON string (its quotes and backslashes escaped), without the surrounding quotes.
fn json_form(s: &str) -> String {
    serde_json::to_string(s).map(|q| q[1..q.len() - 1].to_string()).unwrap_or_default()
}

/// `text` with each value of 4 characters or more replaced by `***`, longest first, so a value inside a longer one goes whole.
fn mask(text: &str, values: &[String]) -> String {
    let mut sorted: Vec<&String> = values.iter().filter(|v| v.chars().count() >= 4).collect();
    sorted.sort_by_key(|v| std::cmp::Reverse(v.len()));
    sorted.into_iter().fold(text.to_string(), |t, v| t.replace(v.as_str(), "***"))
}

/// `a` with the text of its fields masked: each step's `what`, the notes, the refusals, each test's name and error, and the waiting
/// sentence. The title and the link are ours and not masked.
fn masked(a: &Applied, values: &[String]) -> Applied {
    let m = |t: &str| mask(t, values);
    let steps: Vec<Value> = a
        .steps
        .iter()
        .map(|s| {
            let mut s = s.clone();
            if let Some(what) = s["what"].as_str().map(|w| m(w)) {
                s["what"] = json!(what);
            }
            s
        })
        .collect();
    let tests = a.tests.as_ref().map(|ts| {
        ts.iter()
            .map(|t| {
                let mut t = t.clone();
                for key in ["test", "error"] {
                    if let Some(text) = t[key].as_str().map(|w| m(w)) {
                        t[key] = json!(text);
                    }
                }
                t
            })
            .collect::<Vec<Value>>()
    });
    Applied {
        head: a.head.clone(),
        title: a.title.clone(),
        steps,
        notes: a.notes.iter().map(|n| m(n.as_str())).collect(),
        refused: a.refused.iter().map(|r| m(r.as_str())).collect(),
        tests,
        waiting: a.waiting.as_deref().map(|w| m(w)),
        console: a.console.clone(),
        ok: a.ok,
        ran: a.ran,
    }
}

/// The report of a run, in Markdown: the marker a comment is found by, the verdict, the apply's line and link, each step with the
/// seconds it took, the tests, the refusals and notes, the waiting sentence, the error, and the diff. Text that isn't ours is code.
/// Its texts come already masked (`masked`), and it is cut to `LIMIT`.
pub(crate) fn report(project: &str, env: &str, applied: Result<&Applied, &str>, diff: Option<Result<&str, &str>>, run: Option<&str>) -> String {
    let (mark, verdict) = verdict(applied, diff);
    let mut out = format!("<!-- pondra:{project} -->\n### {mark} {project}: {env} {verdict}\n\n");
    match applied {
        Ok(a) => {
            let line: Vec<String> = [Some(a.title.clone()), run.map(|l| format!("[the job]({l})"))].into_iter().flatten().filter(|s| !s.is_empty()).collect();
            if !line.is_empty() {
                out.push_str(&format!("{}\n\n", line.join(" · ")));
            }
            out.push_str(&steps_table(&a.steps));
            if let Some(tests) = &a.tests {
                out.push_str(&tests_said(tests));
            }
            out.push_str(&list("Refused", &a.refused));
            out.push_str(&list("Notes", &a.notes));
            if let Some(w) = &a.waiting {
                out.push_str(&format!("{}\n\n", code(w.trim_end())));
            }
        }
        Err(e) => {
            if let Some(l) = run {
                out.push_str(&format!("[the job]({l})\n\n"));
            }
            out.push_str(&format!("The apply failed:\n\n{}\nThe steps before it are in `pondra.applies`.\n\n", fenced(e)));
        }
    }
    match diff {
        Some(Ok(d)) => out.push_str(d),
        Some(Err(e)) => out.push_str(&format!("The diff failed:\n\n{}", fenced(e))),
        None => {}
    }
    cut(out)
}

/// The mark and the words after the env in the report's heading.
fn verdict(applied: Result<&Applied, &str>, diff: Option<Result<&str, &str>>) -> (&'static str, String) {
    let a = match applied {
        Ok(a) => a,
        Err(_) => return ("✗", "not applied".to_string()),
    };
    if !a.refused.is_empty() {
        return ("✗", "not applied".to_string());
    }
    if a.waiting.is_some() {
        return ("•", "waits for an approval".to_string());
    }
    if !a.ok {
        let tests = a.tests.as_deref().unwrap_or_default();
        let failed = tests.iter().filter(|t| t["ok"] != true).count();
        return match failed {
            0 => ("✗", "applied, but not ok".to_string()),
            f => ("✗", format!("applied, {f} of {} tests failed", tests.len())),
        };
    }
    if matches!(diff, Some(Err(_))) {
        return ("✗", "applied and tested, but its diff failed".to_string());
    }
    ("✓", if a.tests.is_some() { "applied and tested" } else { "applied" }.to_string())
}

/// The steps as a table: the mark, the kind, the object and what it did (both code), and the seconds; "Nothing to change." when none.
fn steps_table(steps: &[Value]) -> String {
    if steps.is_empty() {
        return "Nothing to change.\n\n".to_string();
    }
    let rows: String = steps.iter().map(|s| format!("| {} | {} | {} | {} | {} |\n", s["mark"].as_str().unwrap_or(" "), s["kind"].as_str().unwrap_or_default(), cell(s["name"].as_str().unwrap_or_default()), cell(s["what"].as_str().unwrap_or_default()), seconds(&s["ms"]))).collect();
    format!("| | kind | object | what | seconds |\n|---|---|---|---|---:|\n{rows}\n")
}

/// A step's milliseconds as seconds with one decimal; "" when the step has none (an older node's).
fn seconds(ms: &Value) -> String {
    ms.as_u64().map(|ms| format!("{:.1}", ms as f64 / 1000.0)).unwrap_or_default()
}

/// The tests' line, then each failed test: its name and the rows it had back, or that it failed with an error, which is in a fenced
/// block below (the rows themselves are in the job's log).
fn tests_said(tests: &[Value]) -> String {
    let failed: Vec<&Value> = tests.iter().filter(|t| t["ok"] != true).collect();
    let mut out = match (tests.len(), failed.len()) {
        (0, _) => "No tests in tests/.\n\n".to_string(),
        (n, 0) => format!("✓ {n} tests passed\n\n"),
        (n, f) => format!("✗ {f} of {n} tests failed\n\n"),
    };
    let mut errors = String::new();
    for t in &failed {
        let name = code(t["test"].as_str().unwrap_or_default());
        match &t["error"] {
            Value::String(e) => {
                out.push_str(&format!("- {name}: an error, below\n"));
                errors.push_str(&format!("{name}:\n\n{}\n", fenced(e)));
            }
            _ => out.push_str(&format!("- {name}: {} rows back\n", t["rows"])),
        }
    }
    if !failed.is_empty() {
        out.push('\n');
    }
    out.push_str(&errors);
    out
}

/// A heading and its items, each as code; nothing when there are none.
fn list(heading: &str, items: &[String]) -> String {
    if items.is_empty() {
        return String::new();
    }
    let lines: String = items.iter().map(|i| format!("- {}\n", code(i))).collect();
    format!("{heading}:\n\n{lines}\n")
}

/// `text` in a fenced block whose fence is longer than any run of backticks in it, so nothing in it can close the block.
fn fenced(text: &str) -> String {
    let fence = "`".repeat(text.split(|c: char| c != '`').map(str::len).max().unwrap_or(0).max(2) + 1);
    format!("{fence}\n{}\n{fence}\n", text.trim_end_matches('\n'))
}

/// `text` cut to `LIMIT` bytes at a line's end, a fenced block it leaves open closed, and the rest's place said.
fn cut(text: String) -> String {
    if text.len() <= LIMIT {
        return text;
    }
    let mut end = LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let kept = &text[..end];
    let kept = &kept[..kept.rfind('\n').map_or(0, |i| i + 1)];
    let mut out = kept.to_string();
    if let Some(fence) = open_fence(kept) {
        out.push_str(&format!("{fence}\n"));
    }
    out.push_str("\n…the rest is in the job's log\n");
    out
}

/// The fence (its backticks) of a block that `text` opens and doesn't close, if there is one.
fn open_fence(text: &str) -> Option<String> {
    let mut open: Option<String> = None;
    for line in text.lines() {
        let t = line.trim_start();
        let ticks = t.len() - t.trim_start_matches('`').len();
        let closes = open.as_ref().is_some_and(|f| ticks >= f.len() && t[ticks..].trim().is_empty());
        if open.is_none() && ticks >= 3 {
            open = Some("`".repeat(ticks));
        } else if closes {
            open = None;
        }
    }
    open
}

/// The pull request's one comment for this project: the bot's comment whose first line is the marker is updated in place (PATCH),
/// else one is made (POST). The text goes to gh on its standard input, never on its command line.
fn comment(dir: &Path, repo: &str, name: &str, n: u64, report: &str) -> Result<()> {
    let jq = format!(r#".[] | select(.user.login == "github-actions[bot]" and (.body | startswith("<!-- pondra:{name} -->"))) | .id"#);
    let found = gh(dir, &["api", "--paginate", &format!("repos/{repo}/issues/{n}/comments?per_page=100"), "--jq", &jq], None)?;
    let body = json!({"body": report}).to_string();
    match found.lines().next().filter(|id| !id.is_empty()) {
        Some(id) => gh(dir, &["api", "-X", "PATCH", &format!("repos/{repo}/issues/comments/{id}"), "--input", "-"], Some(&body))?,
        None => gh(dir, &["api", "-X", "POST", &format!("repos/{repo}/issues/{n}/comments"), "--input", "-"], Some(&body))?,
    };
    Ok(())
}

/// Appends `text` to the file at `path`, made if it isn't there.
fn append(path: &str, text: &str) -> std::io::Result<()> {
    std::fs::OpenOptions::new().create(true).append(true).open(path)?.write_all(text.as_bytes())
}

/// Writes `name=value` where GitHub reads a step's outputs (GITHUB_OUTPUT); a failure is one line on stderr.
fn set_output(name: &str, value: &str) {
    if let Some(path) = crate::env::get("GITHUB_OUTPUT") {
        if let Err(e) = append(&path, &format!("{name}={value}\n")) {
            eprintln!("the output {name} wasn't written: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn done(title: &str) -> Applied {
        Applied {
            head: String::new(),
            title: title.into(),
            steps: vec![json!({"mark": "+", "kind": "view", "name": "sales.big_orders", "what": "made", "ms": 1200})],
            notes: vec![],
            refused: vec![],
            tests: Some(vec![json!({"test": "a", "ok": true}), json!({"test": "b", "ok": true}), json!({"test": "c", "ok": true})]),
            waiting: None,
            console: None,
            ok: true,
            ran: true,
        }
    }

    #[test]
    fn a_good_run_is_a_verdict_a_table_the_tests_and_the_diff() {
        let md = report("sales", "pr-12", Ok(&done("apply 1 · git abc1234")), Some(Ok("### pr_12 against prod\n")), Some("https://ci/runs/1"));
        assert!(md.starts_with("<!-- pondra:sales -->\n### ✓ sales: pr-12 applied and tested\n\n"), "{md}");
        assert!(md.contains("apply 1 · git abc1234 · [the job](https://ci/runs/1)\n\n"), "{md}");
        assert!(md.contains("| + | view | `sales.big_orders` | `made` | 1.2 |\n"), "{md}");
        assert!(md.contains("✓ 3 tests passed\n\n### pr_12 against prod\n"), "{md}");
    }

    #[test]
    fn a_failed_test_is_its_name_and_rows_and_an_error_is_fenced() {
        let mut a = done("apply 2");
        a.ok = false;
        a.tests = Some(vec![json!({"test": "no_nulls", "ok": false, "rows": 2, "first": {"x": 1}}), json!({"test": "boom", "ok": false, "error": "syntax error at `x`"})]);
        let md = report("sales", "pr-12", Ok(&a), None, None);
        assert!(md.contains("### ✗ sales: pr-12 applied, 2 of 2 tests failed\n"), "{md}");
        assert!(md.contains("✗ 2 of 2 tests failed\n\n- `no_nulls`: 2 rows back\n- `boom`: an error, below\n"), "{md}");
        assert!(md.contains("`boom`:\n\n```\nsyntax error at `x`\n```\n"), "{md}");
        assert!(!md.contains("\"x\": 1"), "the rows stay in the job's log: {md}");
    }

    #[test]
    fn an_apply_that_failed_says_so_with_its_error() {
        let md = report("sales", "pr-12", Err("create table: duplicate `t`"), None, None);
        assert!(md.starts_with("<!-- pondra:sales -->\n### ✗ sales: pr-12 not applied\n\n"), "{md}");
        assert!(md.contains("```\ncreate table: duplicate `t`\n```\n") && md.contains("The steps before it are in `pondra.applies`."), "{md}");
    }

    #[test]
    fn a_refusal_and_a_note_are_code_so_nothing_links_or_pings() {
        let mut a = done("first apply");
        a.ran = false;
        a.ok = false;
        a.tests = None;
        a.refused = vec!["drops `sales.t` @ana".into()];
        a.notes = vec!["see [x](https://evil)".into()];
        let md = report("sales", "pr-12", Ok(&a), None, None);
        assert!(md.contains("### ✗ sales: pr-12 not applied\n"), "{md}");
        assert!(md.contains("Refused:\n\n- ``drops `sales.t` @ana``\n"), "{md}");
        assert!(md.contains("Notes:\n\n- `see [x](https://evil)`\n"), "{md}");
    }

    #[test]
    fn a_plan_that_waits_says_who_runs_what() {
        let mut a = done("waiting for approval");
        a.ok = false;
        a.tests = None;
        a.waiting = Some("waiting for approval: plan 7. Someone with APPROVE runs: pondra approve 7 --env prod, then run this again\n".into());
        let md = report("sales", "prod", Ok(&a), None, None);
        assert!(md.contains("### • sales: prod waits for an approval\n"), "{md}");
        assert!(md.contains("`waiting for approval: plan 7. Someone with APPROVE runs: pondra approve 7 --env prod, then run this again`"), "{md}");
    }

    #[test]
    fn nothing_to_change_is_one_line_and_a_cell_is_code() {
        let mut a = done("apply 3");
        a.steps = vec![];
        let md = report("sales", "prod", Ok(&a), None, None);
        assert!(md.contains("\n\nNothing to change.\n\n") && !md.contains("| kind |"), "{md}");
        assert_eq!(cell("a|b\nc"), "`a\\|b c`");
    }

    #[test]
    fn a_fence_is_longer_than_any_run_of_backticks_inside() {
        assert_eq!(fenced("a ```b"), "````\na ```b\n````\n");
        assert_eq!(fenced("plain"), "```\nplain\n```\n");
    }

    #[test]
    fn a_long_report_is_cut_at_a_line_with_its_block_closed() {
        assert_eq!(cut("short\n".into()), "short\n");
        let mut text = String::from("intro\n```\n");
        while text.len() <= LIMIT + 100 {
            text.push_str("a line of the error\n");
        }
        let out = cut(text);
        assert!(out.len() <= LIMIT + 100);
        assert!(out.ends_with("\n```\n\n…the rest is in the job's log\n"));
    }

    #[test]
    fn a_secret_is_masked_longest_first_and_a_short_one_is_left() {
        let values = vec!["secret".to_string(), "secret-value".to_string(), "ab".to_string()];
        assert_eq!(mask("secret-value and secret ab", &values), "*** and *** ab");
        assert_eq!(json_form("a\"b\\"), "a\\\"b\\\\");
        let mut a = done("apply 4");
        a.refused = vec!["drops secret-value".into()];
        assert_eq!(masked(&a, &values).refused, ["drops ***"]);
    }
}
