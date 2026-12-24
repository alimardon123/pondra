"""Which checks a change can reach: a pull request's CI runs those, and the train and main run every check.

`collect` (.github/workflows/impact.yml, nightly on main): the program built with coverage ran every check unit (each
harness section, each step of the suite's other part, of upgrade.yml and of resilience.yml), each counting into its own
profile (tools/cover.py). Out comes the map: for each source file, each function's first line, and the units that ran
it. `select` (build.yml's plan, a pull request's run): the pull request's own changes (its merge against main), each
taken to the function it is in, and the units that ran that function on the map's commit. What it can't place runs
more, never less:

- a change inside a function: the units that ran it (its closures and async bodies are functions inside it);
- a comment, a `use`, a `mod x;`, the unit tests (`#[cfg(test)] mod …`), a new item (a changed caller reaches it): nothing;
- a private const, static or type, a struct, an enum, an impl's or trait's own lines, a trait impl or override added,
  a function main changed since the map: the units that ran anything in the file;
- a public const, static or type, `macro_rules!`, an `impl Drop`, an inner attribute, a module-level macro call, a file
  new on main since the map: every unit;
- tools/harness.py: the sections it changes or adds (a helper they use: every section); a check's own script: its units;
- a file the program includes (`include_str!`): as its include's line; anything else a check may read: every unit.

With no map of main's, or one older than MAX_AGE_DAYS, every unit runs. A unit that failed on the map's run, or ran
nothing there, always runs, and so does a harness section the map hasn't. The train (each car, before it lands) and main
still run every check, so what a pull request's run missed is caught before main has it.
"""
import argparse
import ast
import datetime
import functools
import glob
import gzip
import io
import json
import os
import posixpath
import re
import subprocess
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from layers import SHOWN  # (the crates' source folders as git names them: "src/", "base/src/", "platform/src/", "catalog/src/")
CRATE_DIRS = list(SHOWN.values())

MAX_AGE_DAYS = 4

# The most lanes a run's harness sections fill, and how many go side by side on one machine (tools/together.py), which
# take its share of the sections in turn (harness.py `shard`, `taken`): a whole run's, the train's and main's, takes them
# all; a pull request's as many as its sections fill, about `--part-secs` each. Six, a machine each, from 12-15 to 12-23:
# they waited on their nodes, and four at once on 4 cores took as long as apart. (A fixed list a lane, to 12-24: a
# machine's last lane ended 11 to 56 s after its lanes' mean. And eight lanes, on two machines: about 460 s of sections
# each, the longest part of a run once its build is done; twelve have 305 s, for the same machine time.)
SHARDS = 12
BESIDE = 4


def machines(n, **only):
    """`n` lanes as build.yml's suite matrix takes them, a machine an entry: its name, its share and the lanes that take it."""
    of = -(-n // BESIDE)
    return [{"part": f"harness, {m} of {of}", "shard": f"{m}/{of}", "lanes": " ".join(map(str, range(1, min(n, BESIDE) + 1))), **only} for m in range(1, of + 1)]


# The checks besides the harness's sections, by unit: the scripts each runs (a change to one runs the unit). The suite's
# part without a shard (build.yml `suite`), upgrade.yml's steps and resilience.yml's parts.
PART = ["node_check", "frames", "brand", "console", "docs", "failover", "isolate"]
UPGRADE = {  # (upgrade.yml's legs, by their steps' units)
    "releases": ["upgrade.releases"],
    "drains, past, branches": ["upgrade.drains", "history", "environments", "environments.across", "project", "git", "backup"],
    "a bucket": ["upgrade.bucket"],
}
RESILIENCE_LEGS = {  # (resilience.yml's legs, by their parts)
    "a bucket": ["storage", "cutoff", "catalog", "acks", "server"],
    "nodes, clients, disks": ["restart", "clients", "doors", "flight", "disk", "cache", "cli"],
}
RESILIENCE = [p for ps in RESILIENCE_LEGS.values() for p in ps]
UNITS = {
    "node_check": ["tools/node_check.py"], "frames": ["tools/frames_check.py"], "brand": ["tools/brand_check.py"],
    "console": ["tools/console_check.py"], "docs": ["tools/docs_check.py"], "failover": ["tools/cluster.py"], "isolate": ["tools/cluster.py"],
    "upgrade.releases": ["tools/upgrade_check.py"], "upgrade.drains": ["tools/upgrade_check.py"], "history": ["tools/history_check.py"],
    "environments": ["tools/environments_check.py"], "environments.across": ["tools/environments_check.py"],
    "project": ["tools/project_check.py"], "git": ["tools/git_check.py", "tools/fake_github.py"], "backup": ["tools/backup_check.py"],
    "upgrade.bucket": ["tools/upgrade_check.py", "tools/environments_check.py", "tools/sim_r2.py"],
    **{f"resilience.{p}": ["tools/resilience_check.py", "tools/faulty_s3.py"] for p in RESILIENCE},
}
# Files no check runs or reads (the plan still decides what else a change runs: unit tests, forms, the site).
INERT = re.compile(r"^(tools/(layers(\.txt|-baseline\.txt|\.py)|scope(_check\.py|-baseline\.txt)|scans(_check\.py|-baseline\.txt)|per_node_check\.py|startup\.txt"
                   r"|train(_test)?\.py|soak\.py|impact_test\.py)|tests/.+|web/.+|python/dbt-pondra/.+|docs/forms\.json|[^/]+\.md|docs/.+\.md"
                   r"|\.github/workflows/(?!(build|upgrade|resilience)\.yml$).+)$")
DOCS = re.compile(r"^(site/|examples/|docs/(surface\.json|glossary\.md)$|(.+/)?(AGENTS|CLAUDE)\.md$|docs/agents/.+\.md$)")  # (the website and its examples: docs_check; the agents' files: docs_check --agents)
ALWAYS = ("brand",)  # (brand_check reads every tracked file, for a copy of the mark anywhere: under a second)
UNREAD = {"harness.py", "impact.py", "impact_test.py", "cover.py"}  # (scripts `readers` doesn't look in: harness.py by its sections)


class Every(Exception):
    """Every unit runs; the reason."""


def git(*args, check=True):
    r = subprocess.run(["git", *args], capture_output=True, text=True)
    if r.returncode != 0:
        if check:
            raise RuntimeError(f"git {' '.join(args)}: {r.stderr.strip()[:300]}")
        return None
    return r.stdout


def show(rev, path):
    """A file's text at a commit, or None where it isn't."""
    return git("show", f"{rev}:{path}", check=False)


# --- Rust's items, by line ---------------------------------------------------------------------------------------

IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
RAW_STR = re.compile(r'(?:b|c)?r(#*)"')
RAW_IDENT = re.compile(r"r#[A-Za-z_][A-Za-z0-9_]*")
NUMBER = re.compile(r"[0-9][0-9A-Za-z_]*(\.[0-9][0-9A-Za-z_]*)?")


def tokens(text):
    """Rust's tokens, as (token, first line, last line), comments left out: a literal is one token (its text), a lifetime
    one too (`'a`). Lines count from 1."""
    out, i, line, n = [], 0, 1, len(text)
    while i < n:
        c = text[i]
        if c == "\n":
            line, i = line + 1, i + 1
        elif c in " \t\r":
            i += 1
        elif text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            line, i = line + text.count("\n", i, j), j
        elif (m := RAW_STR.match(text, i)) and (c != "r" or i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            end = '"' + m.group(1)
            j = text.find(end, m.end())
            j = n if j < 0 else j + len(end)
            last = line + text.count("\n", i, j)
            out.append((text[i:j], line, last))
            line, i = last, j
        elif c == '"' or (c in "bc" and text.startswith('"', i + 1) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_"))):
            j = i + (1 if c == '"' else 2)
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            j += 1
            last = line + text.count("\n", i, j)
            out.append((text[i:j], line, last))
            line, i = last, j
        elif c == "'" or (c == "b" and text.startswith("'", i + 1) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_"))):
            j = i + (1 if c == "'" else 2)
            if j < n and text[j] == "\\":  # an escaped char: '\n', '\'', '\u{…}'
                k = text.find("'", j + 2)
                k = n if k < 0 else k + 1
                out.append((text[i:k], line, line))
                i = k
            elif j + 1 < n and text[j + 1] == "'":  # 'x'
                out.append((text[i:j + 2], line, line))
                i = j + 2
            else:  # a lifetime or a label
                m = IDENT.match(text, j)
                out.append(("'" + (m.group(0) if m else ""), line, line))
                i = m.end() if m else j
        elif m := RAW_IDENT.match(text, i):
            out.append((m.group(0)[2:], line, line))
            i = m.end()
        elif m := IDENT.match(text, i):
            out.append((m.group(0), line, line))
            i = m.end()
        elif m := NUMBER.match(text, i):
            out.append((m.group(0), line, line))
            i = m.end()
        else:
            out.append((c, line, line))
            i += 1
    return out


def lines_of(toks):
    """The lines with code on them: a token's, a literal's every line."""
    lines = set()
    for _, a, b in toks:
        lines.update(range(a, b + 1))
    return lines


KINDS = {"fn", "struct", "enum", "union", "const", "static", "type", "trait", "impl", "mod", "use", "macro_rules", "extern"}
QUALIFIERS = {"pub", "const", "async", "unsafe", "extern", "default", "safe"}
TO_SEMI = {"const", "static", "type", "use"}  # (end at their `;`: a `{` in them is an expression's or a group's)


class Item:
    def __init__(self, kind, name, start, end, pub, trait=None, test=False, body=True):
        self.kind, self.name, self.start, self.end, self.pub, self.trait, self.test, self.body = kind, name, start, end, pub, trait, test, body

    def __repr__(self):
        return (f"Item({self.kind} {self.name} {self.start}-{self.end}{' pub' if self.pub else ''}"
                f"{' test' if self.test else ''}{f' trait={self.trait}' if self.trait else ''})")


def items(text):
    """A Rust file's items, nested ones too (an impl's functions, a function's own items), each from its first attribute to
    its closing brace or semicolon."""
    toks = tokens(text)
    close, opens = {}, []
    for k, (t, _, _) in enumerate(toks):
        if t in "([{":
            opens.append(k)
        elif t in ")]}" and opens:
            close[opens.pop()] = k
    opener = {b: a for a, b in close.items()}
    out = []
    for i, (t, _, _) in enumerate(toks):
        if t not in KINDS:
            continue
        nxt = toks[i + 1][0] if i + 1 < len(toks) else ""
        if t == "const" and nxt in ("fn", "async", "unsafe", "extern"):
            continue  # (`const fn`: the fn is the item)
        if t == "extern" and not (nxt in ("crate", "{") or (nxt.startswith('"') and i + 2 < len(toks) and toks[i + 2][0] == "{")):
            continue  # (`extern "C" fn`: a qualifier)
        if t in ("fn", "union", "trait", "mod", "struct", "enum") and not IDENT.fullmatch(nxt):
            continue  # (`fn(…)`, a pointer's type; `union` as a name)
        # back over qualifiers, a visibility, attributes
        j, pub = i, False
        while j > 0:
            p = toks[j - 1][0]
            if p in QUALIFIERS or p.startswith('"'):  # (an ABI: `extern "C"`)
                pub |= p == "pub"
                j -= 1
            elif p in ")]" and (j - 1) in opener:
                a = opener[j - 1]
                if p == ")" and a > 0 and toks[a - 1][0] == "pub":
                    pub, j = True, a - 1
                elif p == "]" and a > 0 and toks[a - 1][0] == "#":
                    j = a - 1
                elif p == "]" and a > 1 and toks[a - 1][0] == "!" and toks[a - 2][0] == "#":
                    j = a - 2
                else:
                    break
            else:
                break
        if j > 0 and toks[j - 1][0] not in (";", "{", "}"):
            continue  # (not where an item goes: `-> impl Trait`, `&'static`, `x.use`)
        attrs = " ".join(x for x, _, _ in toks[j:i])
        test = bool(re.search(r"# \[ cfg \( test \) \]", attrs))
        # to its end: its `{ … }` (a body, the fields, the members) or its `;`
        k, trait, depth, end, body, last = i + 1, None, 0, None, True, None
        while k < len(toks):
            x = toks[k][0]
            if x in "([" or (x == "{" and t in TO_SEMI):
                k = close.get(k, len(toks) - 1) + 1
                continue
            if x == "<":
                depth += 1
            elif x == ">" and depth:
                depth -= 1
            elif t == "impl" and x == "for" and depth == 0 and trait is None:
                trait = last or "?"  # (the trait's own name: `impl fmt::Display for X` is Display's, `impl<T> From<T> for X` From's)
            elif depth == 0 and IDENT.fullmatch(x):
                last = x
            if x == "{":
                end = toks[close[k]][2] if k in close else toks[-1][2]
                break
            if x == ";":
                end, body = toks[k][2], False
                break
            k += 1
        if end is None:
            end = toks[-1][2]
        name = toks[i + 2][0] if t == "macro_rules" and i + 2 < len(toks) else nxt
        out.append(Item(t, name, toks[j][1], end, pub, trait, test, body))
    for m in [x for x in out if x.kind == "mod" and x.test]:  # (all inside a `#[cfg(test)]` module: the unit tests')
        for x in out:
            if m.start <= x.start and x.end <= m.end:
                x.test = True
    return out


def in_test(found, line):
    """Whether a line is the unit tests' (`#[cfg(test)]`, or inside an item that is)."""
    return any(x.test and x.start <= line <= x.end for x in found)


def innermost(found, a, b=None, kinds=None):
    """The smallest item holding lines a to b."""
    b = a if b is None else b
    best = None
    for x in found:
        if x.start <= a and b <= x.end and (kinds is None or x.kind in kinds):
            if best is None or x.end - x.start < best.end - best.start:
                best = x
    return best


# --- the map -----------------------------------------------------------------------------------------------------

def tool(name):
    """The toolchain's own llvm-profdata or llvm-cov (rustup's llvm-tools: the LLVM the program was built with)."""
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True, check=True).stdout.strip()
    found = glob.glob(os.path.join(sysroot, "lib", "rustlib", "*", "bin", name))
    if not found:
        raise SystemExit(f"impact: no {name} (rustup component add llvm-tools)")
    return found[0]


def executed(text):
    """The functions `llvm-profdata merge --text` lists with a count above zero."""
    rows = text.splitlines()
    i = 0
    while i < len(rows):
        name = rows[i].strip()
        if not name or name.startswith("#") or name.startswith(":"):
            i += 1
            continue
        try:  # name, "# Func Hash:", hash, "# Num Counters:", n, "# Counter Values:", n values
            n = int(rows[i + 4])
        except (IndexError, ValueError):
            i += 1
            continue
        if any(v.strip() not in ("", "0") for v in rows[i + 6:i + 6 + n]):
            yield name
        i += 6 + n


def collect(a):
    """tools/cover.py's <unit>.profdata and <unit>.json under --dir, and the program they ran, into the map."""
    profdata, cov = tool("llvm-profdata"), tool("llvm-cov")
    statuses = {}
    for p in sorted(glob.glob(os.path.join(a.dir, "*.json"))):
        s = json.load(open(p))
        statuses[s["unit"]] = s
    names = sorted(statuses)
    bit = {u: 1 << k for k, u in enumerate(names)}
    profiles = {u: p for u in names if os.path.exists(p := os.path.join(a.dir, u + ".profdata"))}
    every = os.path.join(a.dir, "every.merged")
    subprocess.run([profdata, "merge", "-sparse", "-failure-mode=warn", *profiles.values(), "-o", every], check=True)
    where = {}  # (each function's file and first line: the program's own coverage map)
    root = os.path.abspath(a.root).rstrip("/") + "/"
    p = subprocess.Popen([cov, "export", "-format=lcov", "-skip-functions=false", "-instr-profile=" + every, a.bin], stdout=subprocess.PIPE, text=True)
    sf = None
    for row in p.stdout:
        if row.startswith("SF:"):
            path = row[3:].strip()
            sf = path[len(root):] if path.startswith(root) else (None if os.path.isabs(path) else path)
        elif row.startswith("FN:") and sf:
            parts = row[3:].strip().split(",")
            where[parts[-1]] = (sf, int(parts[0]))
    if p.wait() != 0:
        raise SystemExit("impact: llvm-cov export failed")
    files, ran = {}, {}
    for u, prof in profiles.items():
        text = subprocess.run([profdata, "merge", "--text", prof, "-o", "-"], capture_output=True, text=True, check=True).stdout
        ran[u] = 0
        for name in executed(text):
            if w := where.get(name):
                ran[u] += 1
                f = files.setdefault(w[0], {})
                f[w[1]] = f.get(w[1], 0) | bit[u]
    units = [{**statuses[u], "functions": ran.get(u, 0)} for u in names]
    out = {"version": 1, "commit": a.commit, "made": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
           "units": units, "files": {f: {str(k): format(v, "x") for k, v in sorted(ls.items())} for f, ls in sorted(files.items())}}
    with gzip.open(a.out, "wt") as f:
        json.dump(out, f, separators=(",", ":"))
    bad = [u["unit"] for u in units if u.get("ok") is False or not u["functions"]]
    print(f"impact: {len(names)} units ({len(bad)} failed or ran nothing, always run: {', '.join(bad[:20])}), "
          f"{len(files)} files, {sum(len(v) for v in files.values())} functions' lines", file=sys.stderr)


# --- the pick ----------------------------------------------------------------------------------------------------

def hunks(old, new, path):
    """git diff -U0's hunks of `path`, old to new: (old first line, old count, new first line, new count). A count of 0 is
    a pure insertion (after that old line) or deletion (after that new line)."""
    out = []
    for row in (git("diff", "-U0", "--no-color", "--no-ext-diff", "--no-renames", old, new, "--", path) or "").splitlines():
        if m := re.match(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", row):
            out.append((int(m.group(1)), int(m.group(2) or 1), int(m.group(3)), int(m.group(4) or 1)))
    return out


def line_map(hs):
    """new line → old line by a diff's hunks, None where the diff changed it."""
    def at(line):
        shift = 0
        for o, on, s, sn in hs:
            if sn and s <= line < s + sn:
                return None
            if (sn and s + sn <= line) or (not sn and s < line):
                shift += on - sn
            else:
                break
        return line + shift
    return at


class Map:
    def __init__(self, m):
        self.m = m
        self.names = [u["unit"] for u in m["units"]]
        self.files = {f: {int(k): int(v, 16) for k, v in ls.items()} for f, ls in m["files"].items()}

    def in_file(self, f):
        return functools.reduce(lambda x, y: x | y, self.files.get(f, {}).values(), 0)

    def ran(self, f, a, b):
        return functools.reduce(lambda x, y: x | y, (v for k, v in self.files.get(f, {}).items() if a <= k <= b), 0)

    def units(self, mask):
        return {u for k, u in enumerate(self.names) if mask >> k & 1}


def pick(mp, base, main, head, files, sections_now):
    """The units a pull request's changes (main to head) reach, by the map made on `base`; and notes on what took a
    whole file."""
    mask, extra, notes = 0, set(), []
    for f in files:
        read = readers(main, f, tuple(sorted(sections_now)))  # (a check that opens it as text, or lists its folder)
        extra |= read
        if f.endswith(".rs") and f.startswith(tuple(CRATE_DIRS)):
            got, note = rust(mp, f, base, main, head)
            mask |= got
            notes += [note] if note else []
        elif f == "tools/harness.py":
            got, note = harness(main, head, sections_now)
            extra |= got
            notes += [note] if note else []
        elif f in ("tools/cover.py", "tools/impact.py"):
            raise Every(f"{f} changed")
        elif hit := {u for u, scripts in UNITS.items() if f in scripts}:
            extra |= hit
        elif DOCS.match(f):
            extra.add("docs")
        elif INERT.match(f):
            pass
        elif re.fullmatch(r"tools/[^/]+\.py", f) or f.startswith("python/pondra/"):
            # a module a check imports (or the Python client): the units whose code imports it, on and on
            extra |= users_of(main, "pondra" if f.startswith("python/") else posixpath.basename(f)[:-3], sections_now)
        elif (got := included(mp, f, base, main)) is not None:
            mask |= got
        elif read and f.startswith("tools/"):
            pass  # (a check's own data, tools/pg16/*.json: the checks that read it, above)
        else:
            raise Every(f"{f}: a file a check may read")
    picked = mp.units(mask) | extra
    picked |= {u["unit"] for u in mp.m["units"] if u.get("ok") is False or not u.get("functions") or u["unit"] in ALWAYS}
    picked |= {f"harness.{s}" for s in sections_now if f"harness.{s}" not in mp.names}
    return picked, notes


def rust(mp, f, base, main, head):
    """A Rust file's changes: the units they reach (a mask), and a note where it took the whole file."""
    at_main, at_head = show(main, f), show(head, f)
    if at_main is None:
        return 0, None  # (new in the pull request: a changed caller reaches it)
    if show(base, f) is None:
        raise Every(f"{f} is new on main since the map")
    if at_head is None:
        return mp.in_file(f), f"{f} removed"
    old_items, new_items = items(at_main), items(at_head)
    old_toks, new_toks = tokens(at_main), tokens(at_head)
    old_code, new_code = lines_of(old_toks), lines_of(new_toks)
    to_base = line_map(hunks(base, main, f))
    mask, whole = 0, []

    at_base = []

    def function(fn):
        b0, b1 = to_base(fn.start), to_base(fn.end)
        if b0 is not None and b1 is not None:
            return mp.ran(f, b0, b1)
        # main changed its first or last line since the map: the same function there, by its name and what holds it
        at_base[:] = at_base or [items(show(base, f) or "")]
        same = [x for x in at_base[0] if x.kind == "fn" and path_of(at_base[0], x) == path_of(old_items, fn)]
        if same:
            got = 0
            for x in same:  # (two of one path: `#[cfg]` twins; what ran either)
                got |= mp.ran(f, x.start, x.end)
            return got
        whole.append(f"fn {fn.name}, which main changed since the map")
        return mp.in_file(f)

    for o, on, s, sn in hunks(main, head, f):
        old = [x for x in range(o, o + on) if x in old_code and not in_test(old_items, x)]
        new = [x for x in range(s, s + sn) if x in new_code and not in_test(new_items, x)]
        if [t for t, a, b in old_toks if a < o + on and b >= o] == [t for t, a, b in new_toks if a < s + sn and b >= s] and on and sn:
            continue  # (the same code: comments, blank lines, the layout)
        if not old and not new:
            continue  # (only the unit tests')
        # what the hunk adds: the items that begin in it (a new item's last lines may be matched to old ones, its braces)
        added = [x for x in new_items if s <= x.start < s + sn and not x.test]
        top = [x for x in added if not any(y is not x and y.start <= x.start and x.end <= y.end for y in added)]
        if any(x.kind == "macro_rules" or (x.kind == "impl" and x.trait == "Drop") for x in top):
            raise Every(f"{f}:{s}: a new {top[0].kind} {top[0].name}")
        if any(x.kind == "impl" and x.trait for x in top):
            whole.append(f"a new impl of {next(x.trait for x in top if x.kind == 'impl' and x.trait)}")
            mask |= mp.in_file(f)
        for line in old:  # each changed line of main's: the function it is in, or the item
            fn = innermost(old_items, line, kinds={"fn"})
            it = innermost(old_items, line)
            if (fn and fn.test) or (it and it.test):
                continue
            if fn:
                mask |= function(fn)
                continue
            got = outside(it)
            if got == "every":
                raise Every(f"{f}:{line}: {f'{it.kind} {it.name}' if it else 'a module-level attribute or macro call'}")
            if got == "file" and it.kind in TYPES and (named := naming(mp, base, main, it.name)) is not None:
                mask |= named  # (a type's fields or variants: the code naming it, wherever it is)
            elif got == "file":
                whole.append(f"{it.kind} {it.name}")
                mask |= mp.in_file(f)
        if new and not old:  # code added between main's lines o and o+1 (or over comments)
            a, b = (o, o + 1) if not on else (o, o + on - 1)
            fn = innermost(old_items, a, b, kinds={"fn"})
            it = innermost(old_items, a, b)
            if (fn and fn.test) or (it and it.test):
                continue
            if fn:
                mask |= function(fn)
                continue
            if it and it.kind == "impl" and it.trait:
                if it.trait == "Drop":
                    raise Every(f"{f}:{s}: added to impl Drop")
                whole.append(f"added to impl {it.trait}")  # (an override, a member)
                mask |= mp.in_file(f)
                continue
            if it and it.kind in ("struct", "enum", "union", "trait", "extern", "const", "static", "type", "macro_rules", "use"):
                got = "file" if it.kind in ("struct", "enum", "union", "trait", "extern") else outside(it)
                if got == "every":
                    raise Every(f"{f}:{s}: added to {it.kind} {it.name}")
                if got == "file" and it.kind in TYPES and (named := naming(mp, base, main, it.name)) is not None:
                    mask |= named  # (a field or a variant added: the code naming the type, wherever it is)
                elif got == "file":
                    whole.append(f"added to {it.kind} {it.name}")
                    mask |= mp.in_file(f)
                continue
            loose = [x for x in new if not any(y.start <= x <= y.end for y in top)]
            if loose:  # (code no new item holds: an attribute on what follows, a macro call)
                ahead = innermost(new_items, loose[0], kinds={"fn"})
                if ahead and not ahead.test and all(ahead.start <= x <= ahead.end for x in loose):
                    whole.append(f"an attribute on fn {ahead.name}")
                    mask |= mp.in_file(f)
                else:
                    raise Every(f"{f}:{loose[0]}: module-level code added outside an item")
    note = f"{f}: what ran anything in it, for {'; '.join(dict.fromkeys(whole))}" if whole else None
    return mask, note


TYPES = ("struct", "enum", "union")  # (a change to one reaches the code that names it: `naming`)
NAMED_FILES = 40  # (a type named in more files than this is followed no further: what ran its own file)


@functools.lru_cache(maxsize=1024)
def items_at(rev, path):
    return tuple(items(show(rev, path) or ""))


@functools.lru_cache(maxsize=1024)
def base_lines(base, main, path):
    """main's line → the map's line, for `path`; None where the file is new on main since the map."""
    return line_map(hunks(base, main, path)) if show(base, path) is not None else None


def ran_item(mp, base, main, path, x):
    """What ran item `x` (main's lines) of `path`, by the map: its lines there, or the same item by its name where main
    changed its ends since the map; None where the map can't place it."""
    to_base = base_lines(base, main, path)
    if to_base is None:
        return None
    b0, b1 = to_base(x.start), to_base(x.end)
    if b0 is not None and b1 is not None:
        return mp.ran(path, b0, b1)
    there = items_at(base, path)
    same = [y for y in there if y.kind == x.kind and path_of(there, y) == path_of(items_at(main, path), x)]
    return functools.reduce(lambda m, y: m | mp.ran(path, y.start, y.end), same, 0) if same else None


def naming(mp, base, main, name):
    """The units that ran code naming the type `name`: a function whose text names it (makes one, takes one, matches
    one), and every method of an impl whose header names it, in any file of our crates. A use, a field's type or a
    bound names it where no code runs. None, so the caller takes its whole file, where it is named in over NAMED_FILES
    files or the map can't place a mention."""
    out = git("grep", "-n", "-w", "-F", "-e", name, main, "--", *(d.rstrip("/") for d in CRATE_DIRS), check=False) or ""
    hits = {}
    for row in out.splitlines():
        _, path, line, _ = row.split(":", 3)
        if path.endswith(".rs"):
            hits.setdefault(path, set()).add(int(line))
    if len(hits) > NAMED_FILES:
        return None
    mask = 0
    for path, lines in hits.items():
        its = items_at(main, path)
        for line in sorted(lines):
            if in_test(its, line):
                continue
            holder = innermost(its, line, kinds={"fn"}) or innermost(its, line, kinds={"impl"})
            if holder is None or holder.test:
                continue
            got = ran_item(mp, base, main, path, holder)
            if got is None:
                return None
            mask |= got
    return mask


def path_of(its, x):
    """An item's name with the items holding it, outermost first: what it is called in its file, whatever its lines."""
    holders = sorted((y for y in its if y is not x and y.start <= x.start and x.end <= y.end), key=lambda y: (y.start, -y.end))
    return tuple((y.kind, y.name, y.trait) for y in holders) + ((x.kind, x.name, x.trait),)


def outside(it):
    """A changed line outside any function, in item `it`: "skip", "file" or "every"."""
    if it is None or it.kind == "macro_rules":
        return "every"
    if it.kind == "use" or (it.kind == "mod" and not it.body):
        return "skip"
    if it.kind in ("const", "static", "type"):
        return "every" if it.pub else "file"
    if it.kind == "impl" and it.trait == "Drop":
        return "every"
    if it.kind == "extern" and it.name == "crate":
        return "every"
    return "file"


def harness(main, head, sections_now):
    """tools/harness.py's changes: the sections they change or add; every section for a helper the sections use."""
    a, b = show(main, "tools/harness.py"), show(head, "tools/harness.py")
    if a is None or b is None:
        raise Every("tools/harness.py added or removed")
    before, after = sections_of(a), sections_of(b)
    reach_a, reach_b = reached(a, before, every=True), reached(b, after, every=True)
    picked, helpers = set(), set()
    for o, on, s, sn in hunks(main, head, "tools/harness.py"):
        for text, first, count, reach in ((a, o, on, reach_a), (b, s, sn, reach_b)):
            rows = text.splitlines()
            for line in range(first, first + count):
                row = rows[line - 1].strip() if 0 < line <= len(rows) else ""
                if not row or row.startswith("#"):
                    continue
                name, node = top_at(text, line)
                if name in after or name in before:
                    picked |= {f"harness.{name}"} if name in after else set()
                elif name == "all_tests" and in_tuple(node, line):
                    pass  # (the sections' list: what it adds is picked below)
                elif name == "SECS":
                    pass  # (how the sections are dealt into parts)
                elif name == "__main__" and re.search(r'add_argument\("mode"|^result = \{|^\s*result = \{', rows[line - 1]):
                    pass  # (the modes' list)
                elif name and not name.startswith("<") and name not in reach and name not in ("all_tests", "shard", "__main__"):
                    pass  # (a mode `all` doesn't run, and only such modes use)
                else:
                    helpers.add(name or "?")
    picked |= {f"harness.{x}" for x in after - before}
    if helpers:
        return {f"harness.{x}" for x in sections_now}, f"tools/harness.py: every section, for {', '.join(sorted(helpers)[:4])}"
    return picked, None


def sections_of(text):
    """The sections `harness.py all` runs: all_tests's `sections = (…)`."""
    for node in ast.parse(text).body:
        if isinstance(node, ast.FunctionDef) and node.name == "all_tests":
            for st in node.body:
                if isinstance(st, ast.Assign) and isinstance(st.value, ast.Tuple) and any(isinstance(t, ast.Name) and t.id == "sections" for t in st.targets):
                    return {e.id for e in st.value.elts if isinstance(e, ast.Name)}
    return set()


def in_tuple(node, line):
    return any(isinstance(st, ast.Assign) and isinstance(st.value, ast.Tuple) and st.lineno <= line <= st.end_lineno for st in getattr(node, "body", []))


@functools.lru_cache(maxsize=4)
def tops(text):
    spans = []
    for node in ast.parse(text).body:
        start = min([node.lineno] + [d.lineno for d in getattr(node, "decorator_list", [])])
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            name = node.name
        elif isinstance(node, ast.If) and "__main__" in ast.unparse(node.test):
            name = "__main__"
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "SECS":
            name = "SECS"
        else:
            name = f"<{type(node).__name__} at {node.lineno}>"
        spans.append((start, node.end_lineno, name, node))
    return spans


def top_at(text, line):
    """The top-level statement holding a line: its name (a def's, `__main__`, `SECS`, `<…>` for any other) and node."""
    for a, b, name, node in tops(text):
        if a <= line <= b:
            return name, node
    return None, None


def reached(text, sections, every=False):
    """The top-level definitions the sections reach (with `every`, all_tests and shard too), on and on."""
    defs = graph(text)
    seen, todo = set(), [*sections, *(["all_tests", "shard"] if every else [])]
    while todo:
        name = todo.pop()
        if name in seen or name not in defs:
            continue
        seen.add(name)
        todo += [x for x in defs[name] if x not in seen]
    return seen


@functools.lru_cache(maxsize=4)
def graph(text):
    """Each top-level definition of a Python file, and the top-level definitions it names."""
    tree = ast.parse(text)
    defs = {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))}
    return {name: {x.id for x in ast.walk(n) if isinstance(x, ast.Name) and x.id in defs and x.id != name} for name, n in defs.items()}


def users_of(main, mod, sections_now):
    """The units whose code imports or runs `mod` (a module of tools/, or the Python client `pondra`), directly or
    through another of tools/ that does: harness sections by the definitions they reach, checks by their scripts. Every
    unit where harness.py imports it at its top; none where no check imports or runs it."""
    tools, uses, texts, top, defs = scripts(main)
    closure, grew = {mod}, True
    while grew:
        more = {m for m, ims in uses.items() if ims & closure} - closure
        closure |= more
        grew = bool(more)
    # (or runs it: a script that names `<module>.py`)
    named = {m for m in tools if m != "harness" and any(f"{x}.py" in texts[m] for x in closure if x != m)}
    closure |= named
    units = {u for u, scripts_ in UNITS.items() if any(posixpath.basename(x)[:-3] in closure for x in scripts_)}
    if "harness" in tools:
        if top & closure:
            raise Every(f"tools/harness.py imports {mod} (or a module that does) at its top")
        using = {name for name, (ims, body) in defs.items() if ims & closure or any(f"{x}.py" in body for x in closure)}
        if using:
            text = texts["harness"]
            for sec in sections_now:
                if reached(text, [sec]) & using:
                    units.add(f"harness.{sec}")
    return units  # (none: no check imports or runs it)


def imported(tree):
    """The modules a piece of Python imports (absolute imports: their first part)."""
    names = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            names |= {a.name.split(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and n.module and not n.level:
            names.add(n.module.split(".")[0])
    return names


@functools.lru_cache(maxsize=4)
def scripts(main):
    """tools/'s scripts at a commit, read once: their paths by module, what each imports (harness.py's apart), their
    texts, what harness.py imports at its top, and each of its definitions' imports and text."""
    tools = {posixpath.basename(p)[:-3]: p for p in (git("ls-tree", "--name-only", main, "tools/") or "").split() if p.endswith(".py")}
    texts, uses, top, defs = {}, {}, set(), {}
    for m, p in tools.items():
        texts[m] = show(main, p) or ""
        try:
            tree = ast.parse(texts[m])
        except SyntaxError:
            tree = ast.parse("")
        if m != "harness":
            uses[m] = imported(tree)
            continue
        rows = texts[m].splitlines()
        for n in tree.body:
            if isinstance(n, (ast.Import, ast.ImportFrom)):
                top |= imported(n)
            elif isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defs[n.name] = (imported(n), "\n".join(rows[n.lineno - 1:n.end_lineno]))
    return tools, uses, texts, top, defs


@functools.lru_cache(maxsize=256)
def literals(rev, path):
    """A Python script's string literals at a commit, with their lines: (text, line)."""
    found, line, at = [], 1, 0
    text = show(rev, path) or ""
    for m in re.finditer(r"""(["'])([^"'\n]*)\1""", text):
        line += text.count("\n", at, m.start())
        at = m.start()
        found.append((m.group(2), line))
    return tuple(found)


def names_file(lit, name, tail):
    """Whether a string names the file `name` (its last part), or its folder `tail` (the folder's last two parts):
    "../tests/fixtures/extensions/words-0.1.wasm", "index.mdx" (of os.path.join's parts), f"…/fixtures/extensions/{x}"."""
    if lit == name or lit.endswith("/" + name):
        return True
    return bool(tail) and (lit.rstrip("/") == tail or lit.rstrip("/").endswith("/" + tail) or f"/{tail}/" in "/" + lit)


@functools.lru_cache(maxsize=1024)
def readers(main, f, sections_now):
    """The units whose code names `f` in a string: a file a check opens as text or a folder it lists, which no map
    sees (harness's `friendly` reads src/extension.rs and a page of the docs; its extension sections, the files of
    tests/fixtures/extensions). In harness.py: the sections that reach the definition naming it (one at its top: every
    section). In another script of tools/: the units that run it (`users_of`)."""
    name, parts = posixpath.basename(f), posixpath.dirname(f).split("/")
    tail = "/".join(parts[-2:]) if len(parts) >= 2 else ""  # (a folder of one part, `src`, names too much to tell)
    units = set()
    text = show(main, "tools/harness.py") or ""
    using, top = set(), False
    for lit, line in literals(main, "tools/harness.py"):
        if names_file(lit, name, tail):
            at, _ = top_at(text, line)
            if at in graph(text):
                using.add(at)
            else:
                top = True
    if top:
        units |= {f"harness.{s}" for s in sections_now}
    elif using:
        units |= {f"harness.{s}" for s in sections_now if reached(text, [s]) & using}
    for p in (git("ls-tree", "--name-only", main, "tools/", check=False) or "").split():
        if p.endswith(".py") and posixpath.basename(p) not in UNREAD and p != f \
                and any(names_file(lit, name, tail) for lit, _ in literals(main, p)):
            units |= users_cached(main, posixpath.basename(p)[:-3], sections_now)
    return frozenset(units)


@functools.lru_cache(maxsize=256)
def users_cached(main, mod, sections_now):
    return frozenset(users_of(main, mod, set(sections_now)))


def included(mp, f, base, main):
    """A file the program includes (`include_str!`, `include_bytes!`) as a change to the line including it; None where
    no source of main's includes it."""
    mask, found = 0, False
    listing = git("grep", "-l", "-E", r"include_(str|bytes)!", main, "--", *(d.rstrip("/") for d in CRATE_DIRS), check=False) or ""
    for row in listing.splitlines():
        rs = row.split(":", 1)[1]
        text = show(main, rs) or ""
        its = None
        for k, src_line in enumerate(text.splitlines(), 1):
            for lit in re.findall(r'include_(?:str|bytes)!\(\s*"([^"]+)"', src_line):
                if posixpath.normpath(posixpath.join(posixpath.dirname(rs), lit)) != f:
                    continue
                found = True
                its = its or items(text)
                fn, it = innermost(its, k, kinds={"fn"}), innermost(its, k)
                if (fn and fn.test) or (it and it.test):
                    continue
                to_base = line_map(hunks(base, main, rs)) if show(base, rs) is not None else None
                if fn and to_base and to_base(fn.start) is not None and to_base(fn.end) is not None:
                    mask |= mp.ran(rs, to_base(fn.start), to_base(fn.end))
                elif outside(it) == "every":
                    raise Every(f"{f}: included by {rs}:{k}, in {it.kind if it else 'module-level code'} {it.name if it else ''}")
                else:
                    mask |= mp.in_file(rs)
    return mask if found else None


def main_map_artifact(artifacts, event_of):
    """main's newest impact map among the artifacts (the API's order, newest first), or None. One counts only when its run
    is this repository's own branch named main, and the run was a push, a schedule or a manual dispatch: a fork's pull
    request can have a branch named main too. `event_of(run_id)` gives a run's event, asked only for those that pass."""
    for x in artifacts:
        run = x.get("workflow_run") or {}
        if x.get("expired") or run.get("head_branch") != "main":
            continue
        if run.get("repository_id") is None or run.get("head_repository_id") != run.get("repository_id"):
            continue
        if event_of(run["id"]) in ("push", "schedule", "workflow_dispatch"):
            return x
    return None


def load_map(a):
    if a.map:
        with gzip.open(a.map, "rt") as f:
            return json.load(f)
    # main's newest: impact.yml's artifact `impact-map` (a pull request's own run of impact.yml is never taken, nor a fork's
    # branch named main: the run must be this repository's own, and a push, a schedule or a dispatch)
    r = subprocess.run(["gh", "api", f"repos/{a.repo}/actions/artifacts?name=impact-map&per_page=30", "--jq", ".artifacts"],
                       capture_output=True, text=True)
    if r.returncode != 0 or not r.stdout.strip():
        raise Every("no map of main's found (impact.yml's artifact)")

    def event_of(run_id):
        e = subprocess.run(["gh", "api", f"repos/{a.repo}/actions/runs/{run_id}", "--jq", ".event"], capture_output=True, text=True)
        return e.stdout.strip() if e.returncode == 0 else None

    found = main_map_artifact(json.loads(r.stdout), event_of)
    if found is None:
        raise Every("no map of main's found (impact.yml's artifact)")
    z = subprocess.run(["gh", "api", f"repos/{a.repo}/actions/artifacts/{found['id']}/zip"], capture_output=True)
    if z.returncode != 0:
        raise Every("main's map couldn't be downloaded")
    with zipfile.ZipFile(io.BytesIO(z.stdout)) as zf:
        return json.loads(gzip.decompress(zf.read("impact-map.json.gz")))


def select(a):
    """What a pull request's run runs, as JSON: {"every": …, "why": […], "units": […]}. Never fails: on any trouble, every unit."""
    sections_now = sorted(sections_of(open("tools/harness.py").read()))
    try:
        m = load_map(a)
        age = datetime.datetime.now(datetime.timezone.utc) - datetime.datetime.fromisoformat(m["made"])
        if age > datetime.timedelta(days=MAX_AGE_DAYS):
            raise Every(f"main's map is {age.days} days old")
        if git("cat-file", "-e", m["commit"] + "^{commit}", check=False) is None:
            git("fetch", "-q", "--depth", "1", "origin", m["commit"])
        files = [x for x in git("diff", "--name-only", "--no-renames", a.main, a.head).split() if x]
        picked, notes = pick(Map(m), m["commit"], a.main, a.head, files, sections_now)
        out = {"every": False, "units": sorted(picked), "why": notes, "map": m["commit"], "made": m["made"]}
    except Every as e:
        out = {"every": True, "why": [str(e)]}
    except Exception as e:
        out = {"every": True, "why": [f"the pick failed ({type(e).__name__}: {e})"[:300]]}
    print(json.dumps(out))


def plan(a):
    """select's JSON (stdin) as build.yml's plan says it: the harness's parts, the suite's other part's units, upgrade's
    units, resilience's parts, and a line for the run's summary."""
    p = json.loads(sys.stdin.read())
    text = open("tools/harness.py").read()
    every = sorted(sections_of(text))
    secs = next((ast.literal_eval(n.value) for n in ast.parse(text).body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == "SECS" for t in n.targets)), {})
    units = set(p.get("units", []))
    if p["every"]:
        sections, part, ups, res = every, PART, [u for us in UPGRADE.values() for u in us], RESILIENCE
    else:
        sections = [s for s in every if f"harness.{s}" in units]
        part = [u for u in PART if u in units]
        ups = [u for us in UPGRADE.values() for u in us if u in units]
        res = [r for r in RESILIENCE if f"resilience.{r}" in units]
    total = sum(secs.get(s, 5) for s in sections)
    n = max(1, min(a.parts, -(-total // a.part_secs))) if sections else 0
    only = {} if len(sections) == len(every) else {"only": ",".join(sections)}
    why = "; ".join(p.get("why") or [])
    out = {
        "every": p["every"],
        "harness": machines(n, **only),
        "part": " ".join(part),
        "upgrade_units": " ".join(ups),
        "resilience_legs": [{"name": leg, "parts": " ".join(x for x in ps if x in res)} for leg, ps in RESILIENCE_LEGS.items() if any(x in res for x in ps)],
        "summary": (f"Every check runs{f' ({why})' if why else ''}." if p["every"] else
                    f"Only what this pull request's changes reach runs, by main's coverage map of {p['map'][:9]} ({p['made']}): "
                    f"{len(sections)} of {len(every)} harness sections (about {total} s, in {n} lane{'' if n == 1 else 's'}); "
                    f"the suite's other part: {', '.join(part) or 'nothing'}; upgrade: {', '.join(ups) or 'nothing'}; "
                    f"resilience: {', '.join(res) or 'nothing'}. The train and main run every check."
                    + (f" Whole files: {why}." if why else "")),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("collect", help="the map, from tools/cover.py's profiles")
    c.add_argument("--dir", required=True)
    c.add_argument("--bin", required=True)
    c.add_argument("--root", default=".")
    c.add_argument("--commit", required=True)
    c.add_argument("-o", "--out", default="impact-map.json.gz")
    s = sub.add_parser("select", help="the units a pull request's changes reach, as JSON")
    s.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    s.add_argument("--map", help="a map file (default: main's newest, by the API)")
    s.add_argument("--main", default="HEAD^1")
    s.add_argument("--head", default="HEAD")
    pl = sub.add_parser("plan", help="select's JSON, from stdin, as build.yml's plan outputs")
    pl.add_argument("--part-secs", type=int, default=300, help="about how long a harness shard's sections take")
    pl.add_argument("--parts", type=int, default=SHARDS, help="the most harness shards")
    sub.add_parser("parts", help="a whole run's harness parts, as build.yml's suite matrix takes them (JSON)")
    a = ap.parse_args()
    {"collect": collect, "select": select, "plan": plan, "parts": lambda a: print(json.dumps(machines(SHARDS)))}[a.cmd](a)
