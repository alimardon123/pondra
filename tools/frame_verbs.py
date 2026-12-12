#!/usr/bin/env python3
"""The frame verbs that python/pondra/frame.py and js/frame.js both write, from one spec (tools/frame_verbs.json).

Each entry is one verb of a namespace: `of` is "expr" (Expr), "str" (its .str namespace) or "dt" (its .dt namespace),
`py` the Python name, `js` the JavaScript name (the camelCase of `py` unless given; null where JavaScript has none).
A verb with `sql` is generated into each file, between the marker lines of its class: `sql` is the SQL template, `{x}`
the expression the verb is called on, and each `args` name an expression (`expr(name).sql` in both files), or
`name:lit` a value written as a SQL literal (`_literal` / `literal`). A verb with `hand` stays written by hand in both
files; the spec lists it with the reason.

  python3 tools/frame_verbs.py --write   rewrite the generated verbs between the marker lines, then run --check
  python3 tools/frame_verbs.py --check   exit 1, naming each verb and file, when a file is stale, a class has a public
                                         verb the spec doesn't list, a spec verb is missing from a file, or the spec is wrong

tools/frames_check.py and tools/js_frames_check.py call check_or_exit() first, so a stale file fails them in CI.
"""
import argparse, ast, difflib, json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC_NAME = "tools/frame_verbs.json"
SPEC = os.path.join(HERE, "frame_verbs.json")
PY_FILE = "python/pondra/frame.py"
JS_FILE = "js/frame.js"
PY = os.path.join(HERE, "..", PY_FILE)
JS = os.path.join(HERE, "..", JS_FILE)
OF = ("expr", "str", "dt")
PY_CLASS = {"expr": "Expr", "str": "_Str", "dt": "_Dt"}
JS_CLASS = {"expr": "Expr", "str": "StrNs", "dt": "DtNs"}
PY_MARK = "# --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---"
PY_END = "# --- end of the verbs from tools/frame_verbs.json ---"
JS_MARK = "// --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---"
JS_END = "// --- end of the verbs from tools/frame_verbs.json ---"
JS_MEMBER = re.compile(r"^  (?:get\s+)?([A-Za-z_$][\w$]*)\s*\(")


def camel(py):
    head, *rest = py.split("_")
    return head + "".join(p[:1].upper() + p[1:] for p in rest)


def load_spec():
    """The entries, and the problems with the spec itself."""
    problems = []
    try:
        with open(SPEC, encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, ValueError) as e:
        return [], [f"{SPEC_NAME}: {e}"]
    if not isinstance(raw, list):
        return [], [f"{SPEC_NAME}: a list of verbs"]
    entries, seen_py, seen_js = [], set(), set()
    for i, e in enumerate(raw, 1):
        where = f"{SPEC_NAME} entry {i}"
        if not isinstance(e, dict):
            problems.append(f"{where}: an object")
            continue
        of, py = e.get("of"), e.get("py")
        if of not in OF:
            problems.append(f"{where}: of must be expr, str or dt, not {of!r}")
            continue
        if not isinstance(py, str) or not re.fullmatch(r"__\w+__|[a-z][a-z0-9_]*", py):
            problems.append(f"{where}: py must be a Python name, not {py!r}")
            continue
        if "js" in e:
            js = e["js"]
        else:
            js = None if py.startswith("__") else camel(py)
            if py.startswith("__"):
                problems.append(f"{where} ({py}): an operator needs its js name, or \"js\": null")
        if js is not None and not (isinstance(js, str) and re.fullmatch(r"[a-z][A-Za-z0-9]*", js)):
            problems.append(f"{where} ({py}): js must be a JavaScript name or null, not {js!r}")
            js = None
        if ("sql" in e) == ("hand" in e):
            problems.append(f"{where} ({py}): give exactly one of sql (generated) and hand (its reason)")
            continue
        args, sql = [], None
        if "sql" in e:
            sql = e["sql"]
            if not isinstance(sql, str) or not sql.strip():
                problems.append(f"{where} ({py}): sql must be a SQL template")
                continue
            if js is None:
                problems.append(f"{where} ({py}): a generated verb needs a js name")
            raw_args = e.get("args", [])
            if not isinstance(raw_args, list) or not all(isinstance(a, str) for a in raw_args):
                problems.append(f"{where} ({py}): args must be a list of names")
                continue
            for a in raw_args:
                name, _, kind = a.partition(":")
                if not re.fullmatch(r"[a-z][a-z0-9_]*", name) or kind not in ("", "lit") or name == "x":
                    problems.append(f"{where} ({py}): argument {a!r}: a name, or name:lit")
                args.append((name, kind == "lit"))
            names = [n for n, _ in args]
            if len(set(names)) != len(names):
                problems.append(f"{where} ({py}): an argument named twice")
            used = re.findall(r"\{(\w*)\}", sql)
            if sql.count("{") != len(used) or sql.count("}") != len(used):
                problems.append(f"{where} ({py}): braces in sql are only {{x}} and the argument names")
            elif set(used) != {"x", *names}:
                problems.append(f"{where} ({py}): sql must use {{x}} and each argument, and nothing else (uses {sorted(set(used))})")
            if any(ch in sql for ch in "\"\\`$"):
                problems.append(f"{where} ({py}): sql may not contain a double quote, a backslash, a backtick or a dollar sign")
        else:
            if not isinstance(e["hand"], str) or not e["hand"].strip():
                problems.append(f"{where} ({py}): hand must say why the verb stays hand-written")
        if (of, py) in seen_py:
            problems.append(f"{where}: {py} is listed twice in {of}")
        if js is not None and (of, js) in seen_js:
            problems.append(f"{where}: {js} is listed twice in {of}")
        seen_py.add((of, py))
        if js is not None:
            seen_js.add((of, js))
        entries.append({"of": of, "py": py, "js": js, "sql": sql, "args": args})
    return entries, problems


def py_members(src):
    """(name, is_callable) for each class-body definition of frame.py's classes, by class name."""
    out = {}
    for node in ast.parse(src).body:
        if not isinstance(node, ast.ClassDef):
            continue
        names = []
        for item in node.body:
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                names.append(item.name)
            elif isinstance(item, ast.Assign) and isinstance(item.value, ast.Lambda):
                names += [t.id for t in item.targets if isinstance(t, ast.Name)]
        out[node.name] = names
    return out


def py_region(lines, cls):
    start = next((i for i, line in enumerate(lines) if re.match(rf"class {cls}\b", line)), None)
    if start is None:
        return None
    end = next((i for i in range(start + 1, len(lines)) if lines[i] and not lines[i][0].isspace()), len(lines))
    return start, end


def js_region(lines, cls):
    start = next((i for i, line in enumerate(lines) if re.match(rf"(export )?class {cls} \{{$", line)), None)
    if start is None:
        return None
    end = next((i for i in range(start + 1, len(lines)) if lines[i] == "}"), None)
    return None if end is None else (start, end)


def js_members(lines, cls):
    region = js_region(lines, cls)
    if region is None:
        return None
    start, end = region
    names = []
    for line in lines[start + 1:end]:
        m = JS_MEMBER.match(line)
        if m and m.group(1) != "constructor":
            names.append(m.group(1))
    return names


def fill(entry, lang, me):
    """The SQL of a generated verb as the language's string: {x} the expression, each argument its expr or literal."""
    lits = dict(entry["args"])

    def sub(m):
        n = m.group(1)
        if n == "x":
            return "{%s.sql}" % me if lang == "py" else "${%s.sql}" % me
        if lang == "py":
            return "{_literal(%s)}" % n if lits[n] else "{expr(%s).sql}" % n
        return "${literal(%s)}" % n if lits[n] else "${expr(%s).sql}" % n
    return re.sub(r"\{(\w+)\}", sub, entry["sql"])


def py_chunk(entry):
    me = "self" if entry["of"] == "expr" else "self.e"
    params = ", ".join(["self", *[n for n, _ in entry["args"]]])
    body = fill(entry, "py", me)
    return [f"    def {entry['py']}({params}):", '        return Expr(f"' + body + '", ' + me + ".name)"]


def js_chunk(entry):
    me = "this" if entry["of"] == "expr" else "this.e"
    params = ", ".join(n for n, _ in entry["args"])
    body = fill(entry, "js", me)
    return ["  " + entry["js"] + "(" + params + ") { return new Expr(`" + body + "`, " + me + ".name); }"]


def block(chunks, mark, end, indent):
    """The marker lines around the chunks: Python's defs are separated by a blank line, JavaScript's one-liners are not."""
    out = [indent + mark]
    for i, chunk in enumerate(chunks):
        if i and indent == "    ":
            out.append("")
        out += chunk
    return out + [indent + end]


def generated_blocks(entries, lang):
    """{of: [(verb name, its lines)]} for the generated verbs, in spec order."""
    out = {}
    for of in OF:
        mine = [e for e in entries if e["of"] == of and e["sql"] is not None]
        out[of] = [(e["py"] if lang == "py" else e["js"], py_chunk(e) if lang == "py" else js_chunk(e)) for e in mine]
    return out


def replace_block(lines, lang, of, chunks, problems):
    """`lines` with the marked block of `of`'s class rewritten; None (and a problem) if the markers are missing."""
    cls = PY_CLASS[of] if lang == "py" else JS_CLASS[of]
    region = py_region(lines, cls) if lang == "py" else js_region(lines, cls)
    mark, end = (PY_MARK, PY_END) if lang == "py" else (JS_MARK, JS_END)
    indent = "    " if lang == "py" else "  "
    file = PY_FILE if lang == "py" else JS_FILE
    if region is None:
        problems.append(f"{file}: class {cls} not found")
        return None
    start, stop = region
    marks = [i for i in range(start, stop) if lines[i] == indent + mark]
    ends = [i for i in range(start, stop) if lines[i] == indent + end]
    if len(marks) != 1 or len(ends) != 1 or ends[0] < marks[0]:
        problems.append(f"{file}: class {cls} needs one marker pair ({mark!r} ... {end!r}) for the generated verbs")
        return None
    return lines[:marks[0]] + block(chunks, mark, end, indent) + lines[ends[0] + 1:]


def render(entries, lang, problems):
    """The whole text of the file with its generated blocks written (None if a marker pair is missing)."""
    path = PY if lang == "py" else JS
    with open(path, encoding="utf-8") as f:
        lines = f.read().split("\n")
    gen = generated_blocks(entries, lang)
    for of in OF:
        lines = replace_block(lines, lang, of, [c for _, c in gen[of]], problems)
        if lines is None:
            return None
    return "\n".join(lines)


def check_members(entries, lang, src_or_lines, problems):
    """Every public verb of each class is in the spec, every spec verb is in its class, and no name twice."""
    file = PY_FILE if lang == "py" else JS_FILE
    for of in OF:
        cls = PY_CLASS[of] if lang == "py" else JS_CLASS[of]
        if lang == "py":
            found = py_members(src_or_lines).get(cls)
        else:
            found = js_members(src_or_lines, cls)
        if found is None:
            problems.append(f"{file}: class {cls} not found")
            continue
        for name in sorted({n for n in found if found.count(n) > 1}):
            problems.append(f"{file}: {name} is defined twice in class {cls}")
        listed = {e["py"] if lang == "py" else e["js"] for e in entries if e["of"] == of and (lang == "py" or e["js"] is not None)}
        for name in dict.fromkeys(found):
            if not name.startswith("_") and name not in listed:
                problems.append(f"{file}: {name} is a public verb of class {cls} that {SPEC_NAME} doesn't list")
        for e in entries:
            if e["of"] != of:
                continue
            name = e["py"] if lang == "py" else e["js"]
            if name is not None and name not in found:
                problems.append(f"{file}: {name} ({e['py']}) is listed in {SPEC_NAME} but class {cls} has no such verb")


def check_stale(entries, lang, text, expected, problems):
    """The file's generated blocks say what the spec says (a hand edit inside a block names the verb)."""
    file = PY_FILE if lang == "py" else JS_FILE
    gen = generated_blocks(entries, lang)
    lines = text.split("\n")
    named = 0
    for of in OF:
        cls = PY_CLASS[of] if lang == "py" else JS_CLASS[of]
        region = py_region(lines, cls) if lang == "py" else js_region(lines, cls)
        if region is None:
            continue
        mark, end = (PY_MARK, PY_END) if lang == "py" else (JS_MARK, JS_END)
        indent = "    " if lang == "py" else "  "
        marks = [i for i in range(region[0], region[1]) if lines[i] == indent + mark]
        ends = [i for i in range(region[0], region[1]) if lines[i] == indent + end]
        if len(marks) != 1 or len(ends) != 1:
            continue  # (render() already named the missing markers)
        actual = "\n" + "\n".join(lines[marks[0] + 1:ends[0]]) + "\n"
        for name, chunk in gen[of]:
            if "\n" + "\n".join(chunk) + "\n" not in actual:
                named += 1
                problems.append(f"{file}: {name} (class {cls}) is not what {SPEC_NAME} says: edit the spec and run tools/frame_verbs.py --write")
    if text != expected and not named:
        diff = list(difflib.unified_diff(text.split("\n"), expected.split("\n"), "file", "spec", lineterm="", n=1))
        problems.append(f"{file}: its generated verbs differ from {SPEC_NAME} (run tools/frame_verbs.py --write):\n" + "\n".join(diff[:40]))


def problems_now():
    """Every problem with the spec and the two files, as a list of lines (empty when all is well)."""
    entries, problems = load_spec()
    if problems:
        return problems
    for lang, path, file in (("py", PY, PY_FILE), ("js", JS, JS_FILE)):
        with open(path, encoding="utf-8") as f:
            text = f.read()
        if lang == "py":
            try:
                ast.parse(text)
            except SyntaxError as e:
                problems.append(f"{file}: {e}")
                continue
            check_members(entries, lang, text, problems)
        else:
            check_members(entries, lang, text.split("\n"), problems)
        expected = render(entries, lang, problems)  # (names a missing marker pair)
        if expected is not None:
            check_stale(entries, lang, text, expected, problems)
    return problems


def check_or_exit():
    """For the check scripts: print the problems and exit 1, or say what was checked."""
    problems = problems_now()
    if problems:
        for p in problems:
            print(f"FAIL frame verbs: {p}", file=sys.stderr)
        sys.exit(1)
    entries, _ = load_spec()
    print(f"ok frame verbs: {len(entries)} in {SPEC_NAME}, both files match it", flush=True)


def write():
    entries, problems = load_spec()
    if problems:
        for p in problems:
            print(f"FAIL frame verbs: {p}", file=sys.stderr)
        return 1
    for lang, path, file in (("py", PY, PY_FILE), ("js", JS, JS_FILE)):
        problems = []
        text = render(entries, lang, problems)
        if text is None:
            for p in problems:
                print(f"FAIL frame verbs: {p}", file=sys.stderr)
            return 1
        with open(path, encoding="utf-8") as f:
            old = f.read()
        if text != old:
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            print(f"wrote {file}")
        else:
            print(f"unchanged {file}")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    A = ap.parse_args()
    if A.write:
        if write():
            sys.exit(1)
    problems = problems_now()
    if problems:
        for p in problems:
            print(f"FAIL frame verbs: {p}", file=sys.stderr)
        sys.exit(1)
    entries, _ = load_spec()
    print(f"ok frame verbs: {len(entries)} in {SPEC_NAME}, both files match it", flush=True)


if __name__ == "__main__":
    main()
