#!/usr/bin/env python3
r"""Direct prints of parsed SQL, counted (invariant 495: `text::print` is the one way to write a tree back to text).

sqlparser's `Display` writes some strings' quotes as they are held (`'a''''b'`, two quotes in a row, comes out as `'a''b'`, one),
so a tree printed with it and parsed again can be other SQL. base/src/text.rs's `print` (with `sql`, `print_cte` and `print_name`) is
the one way. This counts the direct prints left in every crate's folder (layers.py's SOURCES), by file: outside tests,
comments and strings (scope_check's `code_of`). A file's count may only fall.

Counted: a value of a tree type (TREE: `Expr`, `Statement`, `Query`, …) turned into text by
  x.to_string() and x.field.to_string()   a tree's name, or a field of one (not a field named like a name: NAMES)
  call(…)?.to_string()                    a call that returns a tree: one of the repository's, or PARSERS
  .map(ToString::to_string), .map(|t| t.to_string())   over trees
  format!, write!, bail!… with {x} or {}  the inline names, and the positional arguments of the call (top level only)

The script can't see types, so it works them out from each function's own text. A name is a tree when its nearest binding
before the print is one of these, and the binding decides, not the function's first one:
  a parameter or a `let` of a tree type (`x: &ast::Expr`, `Option<Expr>`, `Vec<…>`);
  a pattern's payload of one (`Expr::Function(f)`, `Cell::Given(e)`, `CopySource::Query(q)`); a struct field named for a
    tree's part (`Expr::Cast { expr }`, `Statement::Prepare { statement }`, FIELDS);
  the result of a parser call (PARSERS, or a function the repository returns a tree from), held on as it is;
  a loop or closure variable over one (`for t in &from`, `.map(|t| …)`), while the closure is still open at the use.
A tuple's parts (`|(c, t)|`, `for (k, v)`), a name (NAMES, `.value`), a name or literal's payload (Identifier, Value,
Wildcard…) and a `let` or `Err(e)` that binds the name again are not trees. A tree's name in a `match` is passed on only if
no arm takes a name out of it.

Tree types are the names the file's `use` lines bring in from sqlparser's `ast`. A bare `Expr` the file takes from DataFusion
is not one. Left out on purpose: `Ident`, `ObjectName` and `Value` (a name printed is mostly shown), and the Strings in
`Number`, `SingleQuotedString` and `Placeholder`.

Not seen (so not counted): a tree from a call the script doesn't know; a field of a field (`a.b.c.to_string()`); a tree in a
tuple; a struct literal printed directly (`Statement::Prepare { … }.to_string()`); a tree passed through a generic; a tree
bound by a macro; the names inside a format string that goes over several lines.
A print shown only to a person (an error message, EXPLAIN) is still counted: its baseline note says "shown, never parsed".

  python3 tools/prints_check.py                  # report: the total, then every file's count
  python3 tools/prints_check.py --baseline       # CI: fail on a count that rose, and print each site of that file
  python3 tools/prints_check.py --write-baseline # after a change lowers one, record what is left (keeps the notes)
  python3 tools/prints_check.py --sites SHA      # every site at a commit (git show, no checkout), for an audit's proof
"""
import bisect, os, re, subprocess, sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from layers import SOURCES  # noqa: E402
from scope_check import code_of, rose, rust_files, write_baseline  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASELINE = os.path.join(ROOT, "tools", "prints-baseline.txt")
TEXT = "base/src/text.rs"  # (the one way: its own prints are the ones that are allowed)

TREE = ("Expr Statement Query SetExpr Select SelectItem TableFactor TableWithJoins Function FunctionArg FunctionArgExpr Cte With "
        "OrderByExpr OrderBy Insert Update Delete Merge MergeClause Assignment ColumnDef Join JoinConstraint JoinOperator Values "
        "WindowSpec ValueWithSpan").split()
NAMES = {"name", "alias", "ident", "names", "column", "columns", "table", "schema", "qualifier"}  # (a name, not a tree)
FIELDS = {"expr", "left", "right", "query", "body", "selection", "condition", "subquery", "statement"}  # (a struct field that is a tree)
PARSERS = r"parse_expr|parse_query|parse_statements?|parse_sql|parsed::read|expr_to_sql|plan_to_sql"
NOT_TREE = {"Identifier", "CompoundIdentifier", "Value", "Number", "SingleQuotedString", "DoubleQuotedString", "Placeholder", "Boolean",
            "Wildcard", "QualifiedWildcard"}  # (a variant whose payload is a name, a literal's String or a list of options)


def top_args(tail):
    """The arguments of a macro call at its own level (commas inside a nested call or a closure are not its): (offset, text)
    for each, the offset in `tail`. `tail` starts after the format string and ends at the call's `)`."""
    out, depth, start, named = [], 0, 0, False
    for i, c in enumerate(tail):
        if c == "|":
            named = not named  # (between a closure's bars: its parameters)
        elif c in "([{":
            depth += 1
        elif c in ")]}" and depth:
            depth -= 1
        elif c == ")" or (c == "," and depth == 0 and not named):
            out.append((start, tail[start:i]))
            start = i + 1
            if c == ")":
                break
    return out


def tree_names(code):
    """The sqlparser tree types this file brings in: from its `use` lines, `ast::{…}` or `ast::*`."""
    out = set()
    for m in re.finditer(r"sqlparser::(?:\{[^;]*?)?ast::(\{(?:[^{}]|\{[^{}]*\})*\}|\*|\w+)", code):
        body = m.group(1)
        out |= set(TREE) if body == "*" else set(re.findall(r"\w+", body)) & set(TREE)
    return out


def tree_type(code):
    """A regex for a type that is a tree in this file: `ast::Expr`, or a name it imported from `ast`."""
    bare = "|".join(sorted(tree_names(code), key=len, reverse=True)) or "ZZZ"
    return r"(?:\bast::(?:%s)\b|(?<![\w:])(?:%s)\b)" % ("|".join(TREE), bare)


def index(files):
    """Across the files (path, text): the functions that return a tree, as (module, name), the enum variants that hold
    one, as `Enum::Variant`, and the enums the repository defines (their variants are known only by the index)."""
    fns, variants, enums = set(), set(), set()
    for rel, raw in files:
        code = code_of(raw)
        ty = tree_type(code)
        mod = os.path.basename(rel)[:-3]
        for m in re.finditer(r"\bfn (\w+)[^{;]*?\)\s*->\s*([^{;]*)", code):
            if re.match(r"\s*(?:\w*Result<|Option<|Box<|Vec<)*\s*" + ty, m.group(2)):
                fns.add((mod, m.group(1)))
        for m in re.finditer(r"\benum (\w+)[^{]*\{([^}]*)\}", code):
            enums.add(m.group(1))
            for v in re.finditer(r"\b([A-Z]\w*)\(\s*(?:&'?\w*\s*)?(?:Box<)?" + ty, m.group(2)):
                variants.add(f"{m.group(1)}::{v.group(1)}")
    return fns, variants, enums


def still_open(text):
    """Whether a closure's text, from its `|` up to a use, is still inside the closure: no `)`, `]` or `}` closes past it."""
    depth = 0
    for c in text:
        if c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
            if depth < 0:
                return False
    return True


def sites(rel, raw, ix):
    """The prints of a tree in one file: (line, the name printed, the line's text), in line order."""
    code, keep = code_of(raw), code_of(raw, strings=True)
    if "ast::" not in code and "sqlparser" not in code:
        return []
    lines = code.split("\n")
    assert len(lines) == keep.count("\n") + 1, f"{rel}: its text with strings and without don't have the same lines"
    start = [0]
    for line in lines:
        start.append(start[-1] + len(line) + 1)
    fns_at = [m.start() for m in re.finditer(r"\bfn \w+", code)]
    mod = os.path.basename(rel)[:-3]
    fns, variants, enums = ix
    ty = tree_type(code)
    own = "|".join(sorted({f for m, f in fns if m == mod})) or "ZZZ"
    far = "|".join(sorted({f"{m}::{f}" for m, f in fns})) or "ZZZ"
    call = r"(?:\b(?:%s)|\b(?:%s)|(?<![\w:.])(?:%s))\(" % (PARSERS, far, own)
    variant = "|".join(map(re.escape, variants)) or "ZZZ"

    def treeish(name, at, depth=0):
        """Is `name`, as it is used at `at`, a tree? Its nearest binding in the function decides."""
        i = bisect.bisect_right(fns_at, at) - 1
        if i < 0 or depth > 4 or name in NAMES:
            return False
        lo = fns_at[i]
        seg, N = code[lo:at], re.escape(name)
        best = None
        for m in re.finditer(
            r"(?:\blet (?:mut )?%s\b|\blet\s*\([^)]*(?<![\w.:])%s\b[^)]*\)"  # a `let` of the name, or a tuple that binds it
            r"|\|[^|\n]{0,60}(?<![\w.])%s\b[^|\n]{0,60}\|"  # a closure's parameter
            r"|(?<![\w.:])%s\s*:(?!:)"  # a parameter or a typed `let`
            r"|\bfor [^{\n]{0,40}\b%s\b[^{\n]{0,40} in "  # a loop's variable
            r"|\b[A-Z][\w:]*\s*[({][^=;{}]{0,160}?(?<![\w.:])%s\b[^=;]{0,160}?(?:=>|=(?!=)|\bif\b))" % (N, N, N, N, N, N),
            seg):
            if m.group(0).startswith("|") and not still_open(seg[m.start():]):
                continue  # (a closure's parameter, once its closure has ended, is no binding of the name)
            best = m
        if not best:
            return False
        b = best.group(0)
        q = lo + best.start()
        after = code[lo + best.end(): lo + best.end() + 300]
        if re.match(r"let\s*\(", b):
            return False
        if re.match(r"%s\s*:" % N, b):
            return bool(re.match(r"\s*(?:&'?\w*\s*(?:mut )?|Option<|Vec<|Box<|\[)*\s*" + ty, after))
        if b.startswith("let"):
            t = re.match(r"\s*:\s*([^=]*)=", after)
            if t:
                return bool(re.search(ty, t.group(1)))
            e = re.match(r"\s*=\s*([^;]*)", after)
            e = e.group(1) if e else ""
            if re.search(r"to_string|format!|print", e):
                return False
            took = re.match(r"(?:\w+::)*" + call + r"(?:[^()]|\([^()]*\))*\)", e.strip())  # (a parser's result, held on: not a count or a test of it)
            if took and not re.search(r"\.(?:is_\w+|len|count|contains|starts_with|ends_with|eq)\(", e.strip()[took.end():]):
                return True
            m = re.match(r"[*&]*(?:mut )?(\w+)(?:\.(?:clone|as_ref|unwrap|to_owned)\(\)\??)*\s*$", e.strip()) or re.match(r"match (\w+) \{", e)
            if m and re.search(r"\b(?:%s)\(" % "|".join(NOT_TREE), e):  # (a `match` taking a name out of a tree: its arms are not all trees)
                return False
            return bool(m) and treeish(m.group(1), q, depth + 1)
        if b.startswith("|"):
            if re.match(r"\|\s*\(", b):  # (a tuple's parts: a pair of a tree and a name is no tree)
                return False
            t = re.search(r"\b%s\s*:\s*([^|,]*)" % N, b)
            if t:
                return bool(re.search(ty, t.group(1)))
            head = code[max(lo, q - 200):q]
            if re.search(r"\.(?:map_err|or_else|ok_or_else|unwrap_or_else|with_context|context)\(\s*$", head):  # (an error, not a tree)
                return False
            if re.search(call + r"(?:[^()]|\([^()]*\))*\)\??\.\w+\($", head):
                return True
            m = re.search(r"([\w.]+?)(?:\.(?:iter|into_iter|as_ref|as_deref|iter_mut)\(\))*\.\w+\((?:[^()]|\([^()]*\))*$", head)
            parts = m.group(1).split(".") if m else []
            return len(parts) == 1 and treeish(parts[0], q, depth + 1)
        if b.startswith("for"):
            if re.match(r"for\s*\(", b):  # (a tuple's parts, as above)
                return False
            m = re.match(r"&?(?:mut )?(\w+)\b(?!\()", after)
            return bool(m) and treeish(m.group(1), q, depth + 1)
        if re.match(r"(?:Ok|Some)\(", b):  # (the arm's scrutinee: the last `match` before it)
            heads = re.findall(r"\b(?:match|let)\b([^\n]*)", seg[max(0, best.start() - 250): best.start()])
            return bool(heads) and bool(re.search(call, heads[-1]))
        if re.match(r"Err\(", b):
            return False
        if re.search(r"(?:SingleQuotedString|DoubleQuotedString|Number|Placeholder|Identifier|CompoundIdentifier|Boolean)\(\s*(?:ref )?%s\b" % N, b):
            return False
        if re.search(r"(?:%s)\s*\(\s*%s\b" % (variant, N), b):
            return True
        # the innermost constructor the name sits in: a tuple payload of a tree's variant is a tree; a struct field is what
        # its own type says (`name`, `flag`), and a name or a literal's payload is not one
        at_name = re.search(r"(?<![\w.:])%s\b" % N, b)
        opened = re.findall(r"([A-Z][\w:]*)\s*([({])", b[: at_name.start()]) if at_name else []
        if opened and opened[-1][1] == "(" and opened[-1][0].split("::")[-1] not in NOT_TREE:
            # (a variant named for a tree, `CopySource::Query(q)`, holds one too, unless the repository's own enum says otherwise)
            head = opened[-1][0].split("::")
            return bool(re.match(ty, opened[-1][0])) or (head[-1] in TREE and head[0] not in enums)
        if opened and opened[-1][1] == "{" and N in FIELDS:  # (a struct's field named for a tree's part: `Expr::Cast { expr }`)
            return True
        return False

    out = {}

    def at(p):
        return bisect.bisect_right(start, p)

    for m in re.finditer(r"(?<![\w.])\*?(\w+)\s*\.to_string\(\)", code):
        if not m.group(1).isdigit() and treeish(m.group(1), m.start()):
            out[at(m.start())] = m.group(1)
    for m in re.finditer(r"(?<![\w.])(\w+)\s*\.(\w+)\s*\.to_string\(\)", code):
        if m.group(2) not in NAMES | {"value"} and not m.group(2).isdigit() and treeish(m.group(1), m.start()):
            out[at(m.start())] = m.group(1) + "." + m.group(2)
    for m in re.finditer(call + r"(?:[^()]|\([^()]*\))*\)\??\s*\.to_string\(\)", code):
        out[at(m.end())] = "call"
    for m in re.finditer(r"(\w+)\.iter\(\)\.map\(ToString::to_string", code):
        if treeish(m.group(1), m.start()):
            out[at(m.start())] = m.group(1)
    for k, line in enumerate(keep.split("\n")):
        if '"' not in line or line.lstrip().startswith("//"):
            continue
        cline = lines[k] if k < len(lines) else ""
        inside = start[k] + (cline.index('""') + 1 if '""' in cline else len(cline))  # (within the string: a closure around it is still open)
        ends = [start[k] + m.end() for m in re.finditer('""', cline)]  # (each string's end: its call's arguments follow it, on later lines too)
        for i, s in enumerate(re.finditer(r'"((?:[^"\\]|\\.)*)"', line)):
            for v in re.finditer(r"(?<!\{)\{(\w+)\}(?!\})", s.group(1)):
                if treeish(v.group(1), inside):
                    out[k + 1] = v.group(1)
            if "{}" in s.group(1) and i < len(ends):
                for off, arg in top_args(code[ends[i]: ends[i] + 2000]):
                    m = re.fullmatch(r"\s*[&*]*(\w+)\s*", arg)
                    if m and treeish(m.group(1), ends[i] + off):
                        out[k + 1] = m.group(1)
                    elif re.fullmatch(r"\s*[&*]*" + call + r"(?:[^()]|\([^()]*\))*\)\??\s*", arg):
                        out[k + 1] = "call"
    raw_lines = raw.split("\n")
    return [(line, out[line], raw_lines[line - 1].strip()) for line in sorted(out)]


def main_files(sha=None):
    """(path, text) of every counted file: the working tree's, or a commit's (`git show`, no checkout)."""
    if sha is None:
        return [(rel, open(path, encoding="utf-8").read()) for rel, path in rust_files() if rel != TEXT]
    listed = subprocess.run(["git", "-C", ROOT, "ls-tree", "-r", "--name-only", sha, *[os.path.relpath(s, ROOT) for s in SOURCES]],
                            capture_output=True, text=True, check=True).stdout.split()
    rels = [r for r in listed if r.endswith(".rs") and r != TEXT and (r.startswith("src/") or not r.endswith("/lib.rs"))]
    blobs = subprocess.run(["git", "-C", ROOT, "cat-file", "--batch"], input="".join(f"{sha}:{r}\n" for r in rels).encode(),
                           capture_output=True, check=True).stdout
    out, at = [], 0
    for r in rels:  # (one process for all the files: `cat-file --batch` answers "<sha> <type> <size>", then the bytes)
        end = blobs.index(b"\n", at)
        size = int(blobs[at:end].split()[2])
        out.append((r, blobs[end + 1: end + 1 + size].decode("utf-8")))
        at = end + 2 + size
    return out


def scan(sha=None):
    """Every site, as (rel, line, name, text), and the index they were found with."""
    files = main_files(sha)
    ix = index(files)
    return [(rel, line, name, text) for rel, raw in files for line, name, text in sites(rel, raw, ix)]


def counts(found):
    return Counter(rel for rel, *_ in found)


def main():
    if "--sites" in sys.argv:
        for rel, line, _, text in scan(sys.argv[sys.argv.index("--sites") + 1]):
            print(f"{rel}:{line}: {text[:140]}")
        return
    found = scan()
    now = counts(found)
    if "--write-baseline" in sys.argv:
        write_baseline(BASELINE, "prints", now, "# tools/prints_check.py's counts on main: each may only fall (`--write-baseline` after one does).")
        print(f"wrote {len(now)} files ({sum(now.values())} prints) to {os.path.relpath(BASELINE, ROOT)}")
        return
    print(f"prints {sum(now.values())}, in {len(now)} files")
    if "--baseline" not in sys.argv:
        for rel, n in sorted(now.items()):
            print(f"  prints {rel} {n}")
        return
    up, fell = rose(now, BASELINE, "prints")
    for rel, n, was in up:
        had = "no baseline line" if was is None else f"the baseline has {was}"
        print(f"{rel}: {n} direct prints of a parsed tree, {had}: write it through text::print (base/src/text.rs: print, sql, print_cte, print_name), never sqlparser's Display (tools/prints_check.py)")
        for r, line, _, text in found:
            if r == rel:
                print(f"  {r}:{line}: {text[:140]}")
    if fell:
        print(f"({fell} files fell below the baseline: --write-baseline records them)")
    sys.exit(1 if up else 0)


if __name__ == "__main__":
    main()
