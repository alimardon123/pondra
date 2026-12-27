#!/usr/bin/env python3
"""What random_sql.py would miss: rules of ours made wrong on purpose, one at a time, and which of them it catches.

  planted_bugs.py [--only nulls-dropped,by-days] [--seeds 1,2,3] [--secs 60] [--at-once 2] [--out FILE]
  planted_bugs.py --list      (each planted bug, and whether its place in the source still stands)
  planted_bugs.py --bin FILE  (a program that this made before: no build)

Every bug of `BUGS` goes into one program, built in a throwaway worktree, and the environment's PONDRA_PLANTED turns one of them on:
a build for all of them, rather than one each. Nothing of it is in the tree or in a program anyone else builds. For each bug
`random_sql.py --first` runs on each seed until one finds a wrong answer or a node that stopped; a refusal alone is no catch,
as it is none in the nightly run. First the program runs with none on, and must find nothing.

A bug that no seed catches is a form the generators don't make: write it there (`random_sql.py`'s `Gen`, `Steps`, `Nested` …), and
its line here stays as the proof. A rule whose text has changed says so in `--list`: write its bug anew, or take it out with the
rule. By hand or once a week, never in a pull request's checks: it takes a build, and about a minute a bug.
"""
import argparse, json, os, re, shutil, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# Each bug: its name, the file, what is wrong with it, the text it takes the place of (once in the file) and its own, where ON is
# "is this one on".
BUGS = [
    ("values-unturned", "src/optimize.rs", "a comparison written value first is not turned around, so 5 < x reads as x < 5",
     '''b.op.swap().filter(''',
     '''(if ON { Some(b.op.clone()) } else { b.op.swap() }).filter('''),
    ("not-in-as-eq", "src/optimize.rs", "NOT IN over a list of expressions compares with equality, not inequality",
     '''let op = if i.negated { Operator::NotEq } else { Operator::Eq };''',
     '''let op = if i.negated && !ON { Operator::NotEq } else { Operator::Eq };'''),
    ("decimal-mod-one", "src/optimize.rs", "a DECIMAL remainder by one is written as one, so 3.50 % 1 is 0, not 0.50",
     '''Box::new(Expr::Literal(one.arithmetic_negate().ok()?, None))''',
     '''Box::new(Expr::Literal(if ON { one.clone() } else { one.arithmetic_negate().ok()? }, None))'''),
    ("decimal-times-zero-null", "src/optimize.rs", "a DECIMAL product with zero is zero even when the other side can be NULL",
     '''Operator::Multiply if (never_null(&b.left) && zero(&b.right))''',
     '''Operator::Multiply if ((never_null(&b.left) || ON) && zero(&b.right))'''),
    ("group-only-outer", "src/optimize.rs", "a grouped subquery under a LEFT or FULL join is cut to the other side's keys, losing its unmatched rows",
     '''if join.join_type != JoinType::Inner {''',
     '''if join.join_type != JoinType::Inner && !ON {'''),
    ("semi-below-outer", "src/optimize.rs", "an IN or EXISTS filter goes below a LEFT join, so its padded rows survive",
     '''if semi.null_aware || on.is_empty() || inner.join_type != JoinType::Inner {''',
     '''if semi.null_aware || on.is_empty() || (inner.join_type != JoinType::Inner && !ON) {'''),
    ("nulls-dropped-sides", "src/optimize.rs", "a WHERE on the kept side of a LEFT join turns the join inner, dropping its unmatched rows",
     '''eliminate_outer(j.join_type, !left.is_empty(), !right.is_empty())''',
     '''eliminate_outer(j.join_type, if ON { !right.is_empty() } else { !left.is_empty() }, if ON { !left.is_empty() } else { !right.is_empty() })'''),
    ("day-lteq", "src/by_days.rs", "a date at most a day is asked as before that day, so the day itself is left out",
     '''Operator::LtEq => x.lt(to),''',
     '''Operator::LtEq => x.lt(if ON { from } else { to }),'''),
    ("day-run-end", "src/by_days.rs", "a run of consecutive days in an IN list is asked as its first day only",
     '''let ranges = runs.into_iter().map(|run| range(run[0], *run.last()?)).collect::<Option<Vec<_>>>()?;''',
     '''let ranges = runs.into_iter().map(|run| range(run[0], if ON { run[0] } else { *run.last()? })).collect::<Option<Vec<_>>>()?;'''),
    ("all-ne-as-in", "src/quantified.rs", "x <> ALL (subquery) is rewritten as x IN (subquery)",
     '''(Operator::NotEq, SetQuantifier::All) => Some(true),''',
     '''(Operator::NotEq, SetQuantifier::All) => Some(!ON),'''),
    ("page-one-short", "src/page_first.rs", "a page's sort under an outer join keeps one row too few, so the page loses its last row",
     '''input: Arc::clone(kept), fetch: Some(n) }));''',
     '''input: Arc::clone(kept), fetch: Some(if ON { n.saturating_sub(1) } else { n }) }));'''),
    ("exists-one-row", "src/correlated.rs", "a correlated EXISTS is true only when its subquery has more than one row",
     '''n.gt(lit(0i64))''',
     '''n.gt(lit(if ON { 1i64 } else { 0i64 }))'''),
    ("unknown-as-value", "src/correlated.rs", "a correlated IN or ALL over NULLs gives a plain true or false, not NULL",
     '''.when(unknown.is_true(), Expr::Literal(ScalarValue::Boolean(None), None))''',
     '''.when(unknown.is_true().and(lit(!ON)), Expr::Literal(ScalarValue::Boolean(None), None))'''),
    ("all-decides", "src/correlated.rs", "a correlated ALL is decided by the rows that are equal, as ANY is",
     '''let decides = if all { not(is.clone()) } else { is.clone() };''',
     '''let decides = if all && !ON { not(is.clone()) } else { is.clone() };'''),
    ("intersect-extra", "src/set_all.rs", "INTERSECT ALL keeps a row that has no copy left on the right",
     '''_ => except,''',
     '''_ => except || ON,'''),
    ("copies-not-decremented", "src/set_all.rs", "EXCEPT ALL and INTERSECT ALL never use up a copy, so every row counts as many times as it has",
     '''*n -= 1;''',
     '''*n -= if ON { 0 } else { 1 };'''),
    ("zeros-not-in", "src/zeros_in.rs", "NOT IN with a zero in its list keeps the zero rows as well",
     '''Some(if i.negated { rest.and(one) } else { rest.or(one) })''',
     '''Some(if i.negated && !ON { rest.and(one) } else { rest.or(one) })'''),
    ("float-case-inverted", "src/zeros_in.rs", "a float CASE x WHEN a compares x <> a in each WHEN",
     '''(Box::new((**x).clone().eq((**w).clone())), then.clone())''',
     '''(Box::new(if ON { (**x).clone().not_eq((**w).clone()) } else { (**x).clone().eq((**w).clone()) }), then.clone())'''),
    ("divide-15", "src/divide.rs", "a DECIMAL quotient keeps at least 15 significant digits, not 16",
     '''let wanted = 16.max(s1).max(s2);''',
     '''let wanted = (if ON { 15 } else { 16 }).max(s1).max(s2);'''),
    ("pivot-count-stage", "src/pivoted.rs", "a pivoted count adds up the partial counts with count(), not sum(), so it counts the partials",
     '''seconds.push(if t.of.name() == "count" { sum(turned) } else { t.over(turned) });''',
     '''seconds.push(if t.of.name() == "count" && !ON { sum(turned) } else { t.over(turned) });'''),
    ("another-or-and", "src/another_value.rs", "EXISTS with a different value is answered only when the value differs from both the least and the greatest",
     '''let filter = differs(on.len()).or(differs(on.len() + 1));''',
     '''let filter = if ON { differs(on.len()).and(differs(on.len() + 1)) } else { differs(on.len()).or(differs(on.len() + 1)) };'''),
    ("count-any-column", "src/eager.rs", "a count pushed below a join counts every row, NULLs included, not the non-NULL values",
     '''Part::Count(x) => cast(coalesce(vec![take(count(x.clone()), &sum)''',
     '''Part::Count(x) => cast(coalesce(vec![take(count(if ON { lit(1i64) } else { x.clone() }), &sum)'''),
    ("avg-counts-all", "src/eager.rs", "an average pushed below a join divides by every row, NULLs included",
     '''let (total, n) = (take(sum(whole), &sum), take(count(x.clone()), &sum));''',
     '''let (total, n) = (take(sum(whole), &sum), take(count(if ON { lit(1i64) } else { x.clone() }), &sum));'''),
    ("multiply-fits", "src/multiply.rs", "a run of DECIMAL products is multiplied as i64 without checking that the values fit",
     '''over == 0''',
     '''(over == 0 || ON)'''),
    ("reuse-inputs", "src/reuse.rs", "two subplans with the same top lines are taken as alike whatever sits under them",
     '''let id = *known.entry((line, kids)).or_insert(next);''',
     '''let id = *known.entry((line, if ON { Vec::new() } else { kids })).or_insert(next);'''),
    ("mixed-case", "src/mixed.rs", "a CASE whose branches have two types is not cast to one type",
     '''matches!(e, Expr::Case(_)) || subquery(e).is_some_and(reads_out)''',
     '''(matches!(e, Expr::Case(_)) && !ON) || subquery(e).is_some_and(reads_out)'''),
    ("late-rows-ascending", "src/late_rows.rs", "a top N of a wide table read by its keys first forgets that a key is descending",
     '''options: e.options })''',
     '''options: if ON { Default::default() } else { e.options } })'''),
    ("distinct-order-dropped", "src/distinct.rs", "string_agg(DISTINCT x ORDER BY x DESC) gives its values in ascending order",
     '''SortOptions { descending: !sort.asc, nulls_first: sort.nulls_first }''',
     '''SortOptions { descending: !sort.asc && !ON, nulls_first: sort.nulls_first }'''),
    ("key-under-unnest", "src/true_keys.rs", "a table's key is taken for one still where an unnest repeats its rows",
     '''LogicalPlan::Unnest(u) => Some(unnested(u)),''',
     '''LogicalPlan::Unnest(u) if !ON => Some(unnested(u)),'''),
    ("unique-of-nulls", "src/true_keys.rs", "a UNIQUE column is taken for a key though many rows may hold NULL in it",
     '''(says.iter().any(|d| many_nulls(d, s)) || unique_of_nulls(t)).then(tells)''',
     '''(!ON && (says.iter().any(|d| many_nulls(d, s)) || unique_of_nulls(t))).then(tells)'''),
    ("set-counts-nulls", "src/one_set.rs", "distinct counts of one column that share a set count its NULL as a value",
     '''values[0].logical_nulls().as_ref());''',
     '''values[0].logical_nulls().filter(|_| !ON).as_ref());'''),
    ("join-order-condition", "src/optimize.rs", "joins put in another order lose a condition that the first of them can't work out yet",
     '            filters = rest;\n',
     '            filters = if ON { vec![] } else { rest };\n'),
    ("spread-outer-join", "src/spmd.rs", "a LEFT, semi or anti join meets a share of its right side on each node, so a row unmatched there is given by each",
     '''"Left" | "LeftSemi" | "LeftAnti" | "LeftMark" => (true, false),''',
     '''"Left" | "LeftSemi" | "LeftAnti" | "LeftMark" => (!ON, false),'''),
    ("spread-union-copies", "src/spmd.rs", "a UNION's branch that every node holds whole is counted once for each node",
     '''filter(|(_, k)| **k == Whole)''',
     '''filter(|(_, k)| **k == Whole && !ON)'''),
    ("spread-limit", "src/spmd.rs", "a LIMIT is cut on each node of its own rows",
     '''"SortExec" | "SortExec(TopK)" | "GlobalLimitExec" => (one? == Whole).then_some(Whole),''',
     '''"SortExec" | "SortExec(TopK)" | "GlobalLimitExec" => if ON { one } else { (one? == Whole).then_some(Whole) },'''),
    ("spread-window", "src/spmd.rs", "a window over all rows ranks each node's own",
     '''true => (one? == Whole).then_some(Whole), // (a window over all rows)''',
     '''true => if ON { one } else { (one? == Whole).then_some(Whole) }, // (a window over all rows)'''),
]

SWITCH = '''//! Which planted bug is on (`tools/planted_bugs.py`): in its throwaway worktree alone.
pub fn is(bug: &str) -> bool {
    static ON: std::sync::LazyLock<Option<String>> = std::sync::LazyLock::new(|| std::env::var("PONDRA_PLANTED").ok());
    ON.as_deref() == Some(bug)
}
'''


def placed(root, bug):
    """The file of `bug` under `root` with it planted, or why it can't be."""
    name, file, _, old, new = bug
    text = open(os.path.join(root, file)).read()
    if text.count(old) != 1:
        return None, f"its text stands {text.count(old)} times in {file}"
    at = "crate" if file.startswith("base/") else "pondra_base"
    return text.replace(old, re.sub(r"\bON\b", f'{at}::planted::is("{name}")', new)), None


def built(out):
    """A program with every bug in it, off: built in a worktree of HEAD that goes when it is done."""
    root = tempfile.mkdtemp(prefix="planted-")
    os.rmdir(root)
    subprocess.run(["git", "-C", ROOT, "worktree", "add", "-q", "--detach", root, "HEAD"], check=True)
    try:
        for bug in BUGS:
            text, why = placed(root, bug)
            if why:
                sys.exit(f"{bug[0]}: {why}")
            open(os.path.join(root, bug[1]), "w").write(text)
        open(os.path.join(root, "base/src/planted.rs"), "w").write(SWITCH)
        with open(os.path.join(root, "base/src/lib.rs"), "a") as f:
            f.write("pub mod planted;\n")
        subprocess.run([sys.executable, "tools/quick.py", "--program", out], cwd=root, check=True)
    finally:
        subprocess.run(["git", "-C", ROOT, "worktree", "remove", "--force", root], check=True)
        shutil.rmtree(root, ignore_errors=True)


def asked(program, name, seed, port, A):
    """What random_sql.py finds wrong with `name` on, after how many queries and seconds."""
    with tempfile.NamedTemporaryFile(suffix=".json") as out:
        env = {**os.environ, "PONDRA_BIN": program, "PONDRA_PLANTED": name}
        cmd = [sys.executable, os.path.join(HERE, "random_sql.py"), "--first", "--queries", "100000000", "--secs", str(A.secs), "--seed", str(seed), "--port", str(port), "--out", out.name]
        ran = subprocess.run(cmd, env=env, capture_output=True, text=True)
        said = json.load(open(out.name)) if os.path.getsize(out.name) else None
    if said is None:
        sys.exit(f"{name}: random_sql.py ended with no report: {(ran.stdout + ran.stderr)[-2000:]}")
    return next((f for f in said["found"] if f["kind"] != "refused"), None), said["queries"], said["secs"]


def main(A):
    chosen = [b for b in BUGS if not A.only or b[0] in A.only.split(",")]
    if A.list:
        for bug in chosen:
            print(f"{bug[0]:24} {bug[1]:24} {placed(ROOT, bug)[1] or 'stands'}: {bug[2]}")
        return any(placed(ROOT, bug)[1] for bug in chosen)
    program = os.path.abspath(A.bin or tempfile.mkdtemp(prefix="planted-bin-") + "/pondra")
    if not A.bin:
        built(program)
        print(f"built: {program} (--bin runs it again)", flush=True)
    seeds = [int(x) for x in A.seeds.split(",")]
    if (wrong := asked(program, "", seeds[0], A.port, A)[0]) is not None:
        sys.exit(f"wrong with no bug on: {json.dumps(wrong)[:2000]}")

    def tried(at):
        name, _, what, _, _ = chosen[at]
        for seed in seeds:
            by, queries, secs = asked(program, name, seed, A.port + 100 * (at % 20), A)
            if by is not None:
                break
        print(f"{'caught' if by else 'MISSED':7} {name:24} " + (f"seed {seed}, query {queries}, {secs} s, by {by.get('oracle', by['kind'])}" if by else what), flush=True)
        return {"bug": name, "what": what, "caught": by is not None, "seed": seed, "queries": queries, "secs": secs, "by": by and by.get("oracle", by["kind"]), "sql": by and by.get("sql")}

    with ThreadPoolExecutor(A.at_once) as pool:
        rows = list(pool.map(tried, range(len(chosen))))
    n = sum(r["caught"] for r in rows)
    print(f"{n} of {len(rows)} caught" + ("" if n == len(rows) else ": " + ", ".join(r["bug"] for r in rows if not r["caught"]) + " missed"))
    if A.out:
        json.dump(rows, open(A.out, "w"), indent=1)
    return n < len(rows)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--list", action="store_true", help="each bug, and whether its place in the source stands")
    ap.add_argument("--only", help="these bugs, by name")
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument("--secs", type=float, default=60, help="the most a seed takes")
    ap.add_argument("--at-once", type=int, default=2, help="bugs tried at the same time, each on three nodes of its own")
    ap.add_argument("--port", type=int, default=10400)
    ap.add_argument("--bin", help="a program made before")
    ap.add_argument("--out", help="each bug's row, as JSON")
    sys.exit(main(ap.parse_args()))
