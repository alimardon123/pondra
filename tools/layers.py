#!/usr/bin/env python3
"""The redesign's floors, checked (designs/redesign/redesign.md §1, §11).

Reads every module of src/, finds the modules it uses (`crate::name`, `use crate::{a, b::c}`),
and checks each use against tools/layers.txt: a module may use its own floor and the floors below
(base < catalog < engine < extensions < hosts); platform modules are reached only from hosts; an
extension uses no other extension's modules. Uses that break a rule are listed. With --baseline,
an edge not in tools/layers-baseline.txt fails, and so does one with more uses than the baseline counts, so main can't
add one while the old ones go. Comments and the insides of string literals are not code (`strip_comments`).

The page's target is counted the same way: each module's lines that name `target_arch = "wasm32"` are an edge
`module -> wasm32` with that many uses. The page's platform lives in web/, so the core names its target nowhere once
step 2 and the later steps have moved each line (§9): a module that starts naming it fails, as does one naming it more.

A door (a module the map marks `door`: HTTP's, MCP's, Flight's, Iceberg REST's, Delta Sharing's) reads its protocol,
signs in, and calls only the statement path, the writer, the follow reader, the catalog's listing, sign-in, answers, codes
and the registry (§7; step 13-10's gate). Each other module it uses is an edge `door -> module`, kept in the baseline with no
count: a door may not start using one more module, while the lanes still change what it does with those it uses; each
piece of step 13 that moves a door's work into the path removes some, and the report counts what is left per door.

`unsafe` is counted the same way (Krishiv review U1, his yes 11-29): each module's `unsafe` words in code are an edge
`module -> unsafe`, so only the modules the baseline names may hold any, and none more than it counts; step 16's crate
cut makes it `#![forbid(unsafe_code)]` in each crate that has none.

  python3 tools/layers.py                  # report: counts by rule, every edge
  python3 tools/layers.py --baseline       # CI: fail on an edge the baseline doesn't have, or more uses along one
  python3 tools/layers.py --write-baseline # after a step removes edges, record what is left
"""
import os, re, sys
from collections import Counter, defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")
BASE_SRC = os.path.join(ROOT, "base", "src")  # (the base floor's crate: its lib.rs only declares modules)
PLATFORM_SRC = os.path.join(ROOT, "platform", "src")  # (the platform floor's crate: its lib.rs declares its modules and the test registry)
CATALOG_SRC = os.path.join(ROOT, "catalog", "src")  # (the catalog floor's crate: its lib.rs declares its modules and the test registry; the first with folders of its own)
# The crates' source folders, the root's first: every tool that reads the floors takes them from here, so each gives the same
# answer about a module. A file outside the root's folder is named by its path in its crate's folder (CRATE_FOLDER); a crate's
# lib.rs is no module (the root's `lib` is the root's).
SOURCES = [SRC, BASE_SRC, PLATFORM_SRC, CATALOG_SRC]
SHOWN = {SRC: "src/", BASE_SRC: "base/src/", PLATFORM_SRC: "platform/src/", CATALOG_SRC: "catalog/src/"}  # (a folder as the repository names it)
CRATE_FOLDER = {}
for _folder in SOURCES[1:]:
    for _dir, _, _names in os.walk(_folder):
        for _name in _names:
            _rel = os.path.relpath(os.path.join(_dir, _name), _folder).replace(os.sep, "/")
            if _name.endswith(".rs") and _rel != "lib.rs":
                assert _rel not in CRATE_FOLDER, f"{_rel} is in two crates' folders"
                CRATE_FOLDER[_rel] = _folder
MAP = os.path.join(ROOT, "tools", "layers.txt")
BASELINE = os.path.join(ROOT, "tools", "layers-baseline.txt")
ORDER = {"base": 0, "catalog": 1, "engine": 2, "extensions": 3, "hosts": 4}
# What a door may call (§7): run and describe, write, follow, the listing, sign-in and its principal, answers and the answers
# it holds for later reads (`pages`, the one store 13-6 made of HTTP's pages and Flight's tickets; `held` is a window's
# memory, no door's), codes, the registry; and the base floor's shared words, and its own extension's modules. The
# types a door is handed come re-exported from these (`statement::App`, `Who` and `Request`, `auth::Scope`: 13-10c), so a
# door that calls past them still shows. (Its listener's TLS is a platform module's: the platform rule counts that edge.)
DOOR_CALLS = {"statement", "writer", "follow", "objects", "signin", "auth", "answer", "pages", "codes", "registry"}


def load_map():
    """Each module's floor and extension, and the modules marked `door`."""
    floors, doors = {}, set()
    for line in open(MAP):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        name, where, *marks = line.split()
        floor, _, ext = where.partition(":")
        assert floor in ORDER or floor == "platform", f"{name}: unknown floor {floor}"
        assert set(marks) <= {"door"}, f"{name}: unknown mark {marks}"
        floors[name] = (floor, ext or None)
        if "door" in marks:
            doors.add(name)
    return floors, doors


def door_calls(name, dst, floors):
    """Why door `name`'s use of `dst` isn't a door's, if it isn't."""
    if dst in DOOR_CALLS or floors[dst][0] == "base" or (floors[name][1] and floors[dst][1] == floors[name][1]):
        return None
    return "a door calls only run, write, follow, the listing, sign-in, answers, codes and the registry (§7, 13-10)"


def modules():
    """Each top-level module and the files it is made of: src/'s, and the other crates' (base/src/, platform/src/)."""
    out = {}
    for src in SOURCES:
        for entry in sorted(os.listdir(src)):
            path = os.path.join(src, entry)
            if entry.endswith(".rs"):
                if src != SRC and entry == "lib.rs":
                    continue
                out.setdefault(entry[:-3], []).append(path)
            elif os.path.isdir(path):
                for dirpath, _, names in os.walk(path):
                    out.setdefault(entry, []).extend(os.path.join(dirpath, n) for n in names if n.endswith(".rs"))
    return out


WASM32 = re.compile(r'target_arch\s*=\s*"wasm32"')


def wasm32_lines(files):
    """How many lines of these files name the page's target, in code (a `//` comment's mention doesn't count)."""
    return sum(1 for f in files for line in open(f, encoding="utf-8") if WASM32.search(line.split("//", 1)[0]))


UNSAFE = re.compile(r"\bunsafe\b")


def unsafe_uses(files):
    """How many times these files say `unsafe` in code: a block, a function, an impl, an attribute (`#[unsafe(…)]`); a
    comment's or a string's mention doesn't count (`strip_comments`)."""
    return sum(len(UNSAFE.findall(strip_comments(open(f, encoding="utf-8").read()))) for f in files)


def braces(text, start):
    """The text inside the braces opening at `start`."""
    depth = 0
    for i in range(start, len(text)):
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
    return ""


def top_names(group):
    """The first segment of each path in a `{a, b::c, d::{e, f}}` group."""
    names, depth, cur = [], 0, ""
    for ch in group:
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        elif ch == "," and depth == 0:
            names.append(cur)
            cur = ""
            continue
        if depth == 0:
            cur += ch
    names.append(cur)
    return [n.strip().split("::")[0].strip() for n in names if n.strip()]


def strip_comments(text, strings=False):
    """The code alone: comments (`//`, and `/* */` nested as Rust nests them) and the insides of string and char literals
    (`"…"`, `r#"…"#`, `b"…"`, `'x'`) taken out, newlines kept. `strings=True` keeps a string's text
    (between its quotes). A `crate::` in a doc line or a message isn't a use, and a `/*` or `//` inside a string doesn't start a comment (`"s3://…"`, `"*/*"`)."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < n and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    if text[i] == "\n":
                        out.append("\n")
                    i += 1
        elif c in "rbc" and not (i and (text[i - 1].isalnum() or text[i - 1] == "_")) and (m := re.match(r'(?:br|cr|r)(#*)"', text[i:])):
            close = '"' + m.group(1)
            j = text.find(close, i + m.end())
            j = n if j < 0 else j + len(close)
            out.append((text[i:j] if strings else '""') + "\n" * text.count("\n", i, j))
            i = j
        elif c == '"' or (c in "bc" and text.startswith('"', i + 1) and not (i and (text[i - 1].isalnum() or text[i - 1] == "_"))):
            i += 1 if c == '"' else 2
            start = i
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
            out.append(('"' + text[start:i] + '"') if strings else '""' + "\n" * text.count("\n", start, i))
            i += 1
        elif c == "'":
            # a char literal ('x', '\'', '\u{1F600}'), or a lifetime or label ('a, 'static), left as it is
            m = re.match(r"'(?:\\(?:u\{[0-9a-fA-F_]*\}|x[0-9a-fA-F]{2}|.)|[^\\'\n])'", text[i:])
            if m:
                out.append("' '")
                i += m.end()
            else:
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def uses(files, known):
    found = Counter()
    for f in files:
        text = strip_comments(open(f, encoding="utf-8").read())
        for m in re.finditer(r"crate::(\{|\w+)", text):
            if m.group(1) == "{":
                for n in top_names(braces(text, m.start(1))):
                    if n in known:
                        found[n] += 1
            elif m.group(1) in known:
                found[m.group(1)] += 1
    return found


def broken(src, dst, floors):
    (sf, sx), (df, dx) = floors[src], floors[dst]
    if df == "platform":
        return None if sf in ("platform", "hosts") else "reaches a platform module (use a base trait)"
    if sf == "platform":
        return None if ORDER[df] == 0 else "platform uses a floor above base"
    if ORDER[df] > ORDER[sf]:
        return f"{sf} uses {df} (upward)"
    if sf == df == "extensions" and sx != dx:
        return "an extension uses another extension"
    return None


# What `strip_comments` must keep and take out, checked on every run so a change to it can't quietly pass a broken floor.
LEXED = (
    'let a = "s3://x/*"; crate::one(); /* crate::two /* nested */ crate::three */ crate::four; let b = r#"crate::five "q" "#;\n'
    "let c = '\"'; let d = '\\''; fn f<'a>(x: &'a str) {} crate::six; // crate::seven\n"
    'let e = b"crate::eight"; let g = "esc \\" crate::nine"; crate::ten',
    ["one", "four", "six", "ten"],
)


def main():
    text, want = LEXED
    got = [m.group(1) for m in re.finditer(r"crate::(\w+)", strip_comments(text))]
    assert got == want, f"strip_comments keeps {got}, not {want}"
    floors, doors = load_map()
    mods = modules()
    missing = sorted(set(mods) - set(floors))
    if missing:
        sys.exit(f"tools/layers.txt has no floor for: {', '.join(missing)}")
    edges = {}
    for name, files in mods.items():
        for dst, n in uses(files, set(mods)).items():
            if dst != name:
                why = broken(name, dst, floors) or (door_calls(name, dst, floors) if name in doors else None)
                if why:
                    edges[f"{name} -> {dst}"] = (why, n)
        n = wasm32_lines(files)
        if n:
            edges[f"{name} -> wasm32"] = ("names the page's target (its platform is web/'s: §9)", n)
        n = unsafe_uses(files)
        if n:
            edges[f"{name} -> unsafe"] = ("holds unsafe code (only the modules the baseline names: U1)", n)
    if "--write-baseline" in sys.argv:
        with open(BASELINE, "w") as out:
            out.write("# Uses that break the floors, as main has them (tools/layers.py --write-baseline): each edge and how many\n")
            out.write("# `crate::` uses it has. Each redesign step removes some; nothing may add an edge or a use along one.\n")
            for e in sorted(edges):
                out.write(f"{e}\n" if edges[e][0].startswith("a door") else f"{e}  {edges[e][1]}\n")  # (a door's: any number of uses)
        print(f"{len(edges)} edges ({sum(n for _, n in edges.values())} uses) written to tools/layers-baseline.txt")
        return
    if "--baseline" in sys.argv:
        known = {}
        for l in open(BASELINE):
            if l.strip() and not l.startswith("#"):
                edge, _, count = l.strip().rpartition("  ")
                known[edge or count] = int(count) if edge else None  # (a line without a count: any number of uses)
        new = sorted(set(edges) - set(known))
        more = sorted(e for e in set(edges) & set(known) if known[e] is not None and edges[e][1] > known[e])
        fewer = sum(1 for e in known if e not in edges or (known[e] is not None and edges[e][1] < known[e]))
        for e in new:
            print(f"new: {e}  ({edges[e][0]})")
        for e in more:
            print(f"more: {e}  {known[e]} -> {edges[e][1]} uses ({edges[e][0]})")
        print(f"{len(edges)} edges break the floors ({len(new)} new, {len(more)} with more uses, {fewer} gone or with fewer since the baseline)")
        if fewer:
            print("run tools/layers.py --write-baseline to record the ones gone or fewer")
        sys.exit(1 if new or more else 0)
    by_rule = Counter(why for why, _ in edges.values())
    lines = defaultdict(int)
    for name, files in mods.items():
        lines[floors[name][0]] += sum(sum(1 for _ in open(f, encoding="utf-8")) for f in files)
    print("floor        modules   lines")
    for fl in ["base", "platform", "catalog", "engine", "extensions", "hosts"]:
        print(f"{fl:<12} {sum(1 for v in floors.values() if v[0] == fl):>7} {lines[fl]:>7}")
    print(f"\n{len(edges)} module uses break the floors ({sum(n for _, n in edges.values())} references):")
    for why, n in by_rule.most_common():
        print(f"  {n:>4}  {why}")
    print("\ndoor          lines   edges   uses   (calls past run, write, follow, the listing and sign-in: 13-10)")
    for d in sorted(doors):
        out = [(e, n) for e, (why, n) in edges.items() if e.startswith(f"{d} -> ") and e.split(" -> ")[1] in mods]
        print(f"{d:<13} {sum(sum(1 for _ in open(f, encoding='utf-8')) for f in mods[d]):>5} {len(out):>7} {sum(n for _, n in out):>6}")
    if "-v" in sys.argv:
        for e, (why, n) in sorted(edges.items(), key=lambda kv: (kv[1][0], kv[0])):
            print(f"{e:<40} {n:>4}  {why}")


if __name__ == "__main__":
    main()
