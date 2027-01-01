#!/usr/bin/env python3
"""The statements that python/pondra/statements.py and js/statements.js both have a method for, from one spec
(tools/statement_verbs.json): `db.drop_table("t", if_exists=True)` and `db.dropTable("t", { if_exists: true })`.

Each verb has its Python name `py` (JavaScript's is the camelCase of it), `sql`, `args`, `about` (the help text, with an `example` in each) and
`covers` (the statements of `pondra.statements` it stands for).
  sql      the statement: `{x}` is an argument, and a `[…]` group is left out unless each argument in it is given
  args     `name:kind`. `?` after the kind: optional, by keyword unless it comes first; `!`: required, by keyword. A `flag` is true or false. An argument named
           `options` takes every other keyword. The kinds are the functions of the hand-written half of each file.
  actions  an ALTER's keywords, each `[kind, its words]`; one a call, or several of those `together` names
  one      arguments of which exactly one is given
  returns  "frame": a frame of the rows, read when asked; else the statement runs now

The spec's `hand` names the hand-written method of a statement, and `sql_only` says why a statement has none.

  python3 tools/statement_verbs.py --write   rewrite the methods below each file's marker line, and the reference's tables
  python3 tools/statement_verbs.py --check   exit 1 when a file is stale, or the spec is wrong

tools/statements_check.py runs the check, each method, and `uncovered()` against a node's `pondra.statements`: a new
statement gets a method or a written reason, or CI fails. One that Pondra refuses by name needs neither.
"""
import json, os, re, sys, textwrap

from frame_verbs import camel

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC_NAME = "tools/statement_verbs.json"
FILES = {"py": "python/pondra/statements.py", "js": "js/statements.js"}
PAGES = {"py": "site/src/content/docs/reference/python.mdx", "js": "site/src/content/docs/reference/javascript.mdx"}
TABLE = ("{/* statements:methods */}\n", "{/* /statements:methods */}\n")
MARK = "--- methods from tools/statement_verbs.json (tools/statement_verbs.py --write): don't edit by hand ---"
COMMENT = {"py": "    # ", "js": "  // "}
ALWAYS = ("flag", "settings", "options")  # (kinds that are optional by themselves)
# What a statement's name carries besides its verb and its kind of object.
MODIFIERS = re.compile(r"\b(OR REPLACE|OR ALTER|IF NOT EXISTS|IF EXISTS|TEMP|TEMPORARY|PERSISTENT|UNBOUNDED|UNIQUE|SHALLOW)\b")


def spec():
    with open(os.path.join(HERE, "statement_verbs.json"), encoding="utf-8") as f:
        return json.load(f)


def arguments(verb):
    """[(name, kind, how)]: how is "place" (required, in its place), "first" (in its place, and may be left out), "key" (required, by keyword) or "option"."""
    out = []
    for a in verb["args"]:
        name, kind = a.split(":")
        how = "first" if kind[-1] == "?" and not out else "option" if kind[-1] == "?" or kind in ALWAYS else "key" if kind[-1] == "!" else "place"
        out.append((name, kind.rstrip("?!"), how))
    return out + [(name, kind, "option") for name, (kind, _) in verb.get("actions", {}).items()]


def spoken(name):
    return name.rstrip("_")  # (`from_` in Python, where `from` is a word of the language)


def values(verb, lang):
    """What fills the template: each argument through its kind, and an ALTER's actions as one."""
    call = {"py": "{0}=_{1}({0}{3})", "js": "{0}: as.{2}({0}{3})"}[lang]
    actions = verb.get("actions", {})
    told = {"about": ", kind"}  # (a kind of argument that is read with another one)
    out = [call.format(n if lang == "py" else spoken(n), k, camel(k), told.get(k, "")) for n, k, _ in arguments(verb) if n not in actions]
    if actions:
        each = ", ".join(f"({json.dumps(words)}, _{k}({n}))" if lang == "py" else f"[{json.dumps(words)}, as.{camel(k)}({n})]"
                         for n, (k, words) in actions.items())
        out.append(f"actions=_actions({each})" if lang == "py" else f"actions: actions({each})")
    return ", ".join(out)


def alone(verb):
    """The groups of arguments of which one is given: [[a], [b, c together]]."""
    together = verb.get("together", [])
    if verb.get("one"):
        return [[n] for n in verb["one"]]
    rest = [[n] for n in verb.get("actions", {}) if n not in together]
    return ([together] if together else []) + rest


def python(verb):
    args = arguments(verb)
    has_options = any(n == "options" for n, _, _ in args)
    keys = [n if how == "key" else f"{n}={'False' if k == 'flag' else 'None'}" for n, k, how in args if how in ("key", "option") and n != "options"]
    given = ["self", *[n if how == "place" else f"{n}=None" for n, _, how in args if how in ("place", "first")], *(["*", *keys] if keys else []), *(["**options"] if has_options else [])]
    doc = about(verb, "py")
    lines = [f"    def {verb['py']}({', '.join(given)}):", *["        " + d for d in doc]]
    if alone(verb):
        groups = ", ".join("dict(" + ", ".join(f"{n}={n}" for n in g) + ")" for g in alone(verb))
        lines.append(f"        _one({groups})")
    fill = f"_statement({', '.join(filter(None, [json.dumps(verb['sql']), values(verb, 'py')]))})"
    return [*lines, f"        return self.{'sql' if verb.get('returns') else '_run'}({fill})"]


def javascript(verb):
    args = arguments(verb)
    has_options = any(n == "options" for n, _, _ in args)
    keys = [spoken(n) for n, _, how in args if how in ("key", "option") and n != "options"]
    place = [n if how == "place" else f"{n} = null" for n, _, how in args if how in ("place", "first")]
    given = [*place, "given = {}"]
    doc = about(verb, "js")
    lines = ["  " + d if not i else "   * " + d for i, d in enumerate(doc)]
    head = "" if verb.get("returns") else "async "  # (a frame is awaited itself)
    lines.append(f"  {head}{camel(verb['py'])}({', '.join(given)}) {{")
    if not keys and not has_options:
        lines.append("    keywords(given, []); // (it has none: one that is given is refused, not dropped)")
    else:
        names = ", ".join(keys + (["...options"] if has_options else []))
        lines.append(f"    const {{ {names} }} = keywords(given{'' if has_options else ', ' + json.dumps(keys)});")
    if alone(verb):
        lines.append(f"    one({', '.join('{ ' + ', '.join(g) + ' }' for g in alone(verb))});")
    filled = values(verb, "js")
    sql = json.dumps(re.sub(r"_\}", "}", verb["sql"]))
    return [*lines, f"    return this.sql(statement({sql}{', { ' + filled + ' }' if filled else ''}));", "  }"]


def about(verb, lang, width=130):
    """The help text, in lines: what it does, then an example. A method it names is named as the language does."""
    text = verb["about"]
    if lang == "js":
        text = re.sub(r"`(\w+_\w+)`", lambda m: f"`{camel(m.group(1))}`" if m.group(1) in METHODS else m.group(0), text)
    lines = textwrap.wrap(("\"\"\"" if lang == "py" else "/** ") + text, width, break_long_words=False, break_on_hyphens=False)
    if verb.get("example"):
        lines.append(f"`db.{verb['example'][lang == 'js']}`")
    lines[-1] += '"""' if lang == "py" else " */"
    return lines


METHODS = set()


def called(verb, lang):
    """The call as the reference shows it: `drop_table(name, if_exists=, cascade=)`, `dropTable(name, { if_exists, cascade })`."""
    args = [(n, how) for n, _, how in arguments(verb) if n != "options"]
    place = [n for n, how in args if how in ("place", "first")]
    keys = [n for n, how in args if how in ("key", "option")]
    more = any(a.startswith("options:") for a in verb["args"])
    if lang == "py":
        return f"db.{verb['py']}({', '.join([*place, *(k + '=' for k in keys), *(['**options'] if more else [])])})"
    keys = [spoken(k) for k in keys] + (["...options"] if more else [])
    return f"db.{camel(verb['py'])}({', '.join([*place, *(['{ ' + ', '.join(keys) + ' }'] if keys else [])])})"


def table(lang, verbs):
    """The reference's table of the methods, a row each."""
    rows = [f"| `{called(v, lang)}` | {' '.join(about(v, lang, 10**6))[3:].removesuffix(chr(34) * 3).removesuffix(' */').strip()} |" for v in verbs]
    return "\n".join(["| Method | What it does |", "|---|---|", *rows]) + "\n"


def written(lang, text, verbs):
    """The file with its generated half: the methods below the marker line, or a page's table between its two marks."""
    METHODS.update(v["py"] for v in verbs)
    if text.startswith("---"):  # (a page of the site)
        head, found, rest = text.partition(TABLE[0])
        _, ended, tail = rest.partition(TABLE[1])
        if not (found and ended):
            raise SystemExit(f"{PAGES[lang]}: no {TABLE[0].strip()} … {TABLE[1].strip()}")
        return head + found + "\n" + table(lang, verbs) + "\n" + ended + tail
    mark = COMMENT[lang] + MARK
    head, found, _ = text.partition(mark + "\n")
    if not found:
        raise SystemExit(f"{FILES[lang]}: no marker line ({mark.strip()})")
    chunks = ["\n".join((python if lang == "py" else javascript)(v)) for v in verbs]
    return head + mark + "\n" + "\n\n".join(chunks) + "\n" + ("" if lang == "py" else "}\n")


def problems(given):
    """What is wrong with the spec itself."""
    out, seen = [], set()
    for v in given["verbs"]:
        name, args = v["py"], arguments(v)
        used = re.findall(r"\{(\w+)\}", v["sql"])
        filled = [n for n, _, _ in args if n not in v.get("actions", {})] + (["actions"] if "actions" in v else [])
        if sorted(used) != sorted(filled):
            out.append(f"{name}: sql uses {sorted(used)}, its arguments are {sorted(filled)}")
        bare = re.sub(r"\[[^]]*\]", "", v["sql"])
        out += [f"{name}: {n} may be left out, so it belongs in a […] group" for n, _, how in args if how in ("first", "option") and "{" + n + "}" in bare]
        out += [f"{name}: {k} isn't one of its arguments" for g in alone(v) for k in g if k not in [n for n, _, _ in args]]
        if name in seen or name in given["hand"].values():
            out.append(f"{name}: written twice")
        if not v.get("covers"):
            out.append(f"{name}: covers names no statement")
        seen.add(name)
    return out


def family(statement):
    """A statement's verb and its kind of object: `ALTER TABLE … ALTER COLUMN … SET (` and `ALTER TABLE` are one."""
    words = MODIFIERS.sub("", statement.split("…")[0].split("(")[0]).split()
    return " ".join(words)


def uncovered(statements):
    """Of the statements a node takes (`pondra.statements`), those with no method, no hand-written one and no reason."""
    given = spec()
    known = {family(s) for v in given["verbs"] for s in v["covers"]} | {family(s) for s in given["hand"]} | {family(s) for s in given["sql_only"]}
    return sorted({family(s) for s in statements} - known)


def check(statements=None):
    """The problems, as lines (none when all is well)."""
    given = spec()
    out = problems(given)
    for lang, path in [*FILES.items(), *PAGES.items()]:
        with open(os.path.join(HERE, "..", path), encoding="utf-8") as f:
            text = f.read()
        if text != written(lang, text, given["verbs"]):
            out.append(f"{path} is not what {SPEC_NAME} says: edit the spec and run tools/statement_verbs.py --write")
    if statements is not None:
        out += [f"{s}: a statement with no method: add one to {SPEC_NAME}, or say why in its sql_only" for s in uncovered(statements)]
    return out


if __name__ == "__main__":
    if sys.argv[1:] == ["--write"]:
        for lang, path in [*FILES.items(), *PAGES.items()]:
            path = os.path.join(HERE, "..", path)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            with open(path, "w", encoding="utf-8") as f:
                f.write(written(lang, text, spec()["verbs"]))
    elif sys.argv[1:] != ["--check"]:
        raise SystemExit(__doc__)
    found = check()
    for line in found:
        print(f"FAIL statement verbs: {line}", file=sys.stderr)
    if found:
        raise SystemExit(1)
    print(f"ok statement verbs: {len(spec()['verbs'])} in {SPEC_NAME}, both files match it")
