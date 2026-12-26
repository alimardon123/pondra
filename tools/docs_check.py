#!/usr/bin/env python3
"""Every example in the documentation website runs (ADR-030): each page's code blocks, in order,
against a fresh node, so the docs can't fall behind the code.

  python3 tools/docs_check.py                      # every page under site/src/content/docs
  python3 tools/docs_check.py site/src/content/docs/guides/views.mdx
  python3 tools/docs_check.py --links              # every link between pages lands on a page and a heading
  python3 tools/docs_check.py --agents             # the agents' files: the paths they name, their line budgets, the CLAUDE.md beside each AGENTS.md, invariant numbers once
  python3 tools/docs_check.py --write-glossary     # docs/glossary.md and the site's glossary, written from GET /kinds
  python3 tools/docs_check.py --write-tables       # the tables written from the lists: statements.mdx's refusals, observability.mdx's metrics, the agent guide's (and its llms.txt, SKILL.md)

A page gets its own lake and a node on the ports the docs use: HTTP 8080, Postgres 5432, Kafka
9092, Flight 8815 (and Python functions on). Its frontmatter's `setup:` SQL runs first, unseen.
Then its blocks run:
  sql      through POST /sql (several statements at once are fine);
  python   in one interpreter per page, so a block sees what the ones before it made;
  js       under Node, as an ES module, with `pondra` resolving to this repo's client;
  bash/sh  in bash, from the page's own folder, with `pondra` on PATH.
A `python cell` block is a console's Python cell: it runs on the node, as `DO LANGUAGE python`, in
the page's session (a page's cells share their variables, as a console's do).
A `sql owner` block is the node's owner's, as a backup into a folder is (`ext::owners_only`): it runs
in `pondra sql` on the page's lake, from the page's own folder, as a reader types it there.
A block whose info string says `norun` is shown but not run: things that can't run here (a real
cluster, Windows, credentials, a command that serves until stopped). Other languages (text,
json, toml, yaml, …) are never run.
A `<Ways sql={`…`} />` component is one more `sql` block: its SQL runs as one statement. Its five
ways (site/src/ways.json) are checked once a run, by ways_check.
"""
import argparse, difflib, json, os, re, shutil, socket, subprocess, sys, tempfile, textwrap, threading, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
from layers import SOURCES  # (the crates' source folders, once: the root's, base/src/, platform/src/ and catalog/src/)
BIN = os.environ.get("PONDRA_BIN") or os.path.join(ROOT, "target", "release", "pondra")
DOC_PORTS = {"http": 8080, "pg": 5432, "kafka": 9092, "flight": 8815}  # (what the docs say)
PORTS = dict(DOC_PORTS)  # (where this run's node listens: --offset moves them, for runs side by side)
RUN = {"sql", "python", "py", "js", "javascript", "bash", "sh", "shell"}
BLOCK_SECS = 300  # (the longest a Python block may run)
FETCH_REFUSES = {1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061, 6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697, 10080}  # (ports Node's fetch won't call)
FENCE = re.compile(r"^(\s*)(`{3,}|~{3,})\s*([\w+-]*)\s*(.*)$")
ROOT_AGENTS_LINES = 150  # (the root AGENTS.md's line budget: what every agent reads first)
AREA_AGENTS_LINES = 250  # (each other AGENTS.md's line budget)

# One Python per page: blocks come in on stdin as JSON lines, answers go out the same way.
PY_RUNNER = r"""
import json, sys, traceback, io, contextlib
scope = {"__name__": "__main__"}
for line in sys.stdin:
    code = json.loads(line)
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            exec(compile(code, "<example>", "exec"), scope)
        print(json.dumps({"ok": True, "out": out.getvalue()[-2000:]}), flush=True)
    except BaseException:
        print(json.dumps({"ok": False, "out": out.getvalue()[-2000:], "error": traceback.format_exc()[-3000:]}), flush=True)
"""


WAYS_ELEMENT = re.compile(r"<Ways\b([^>]*?)\bsql=\{`(.*?)`\}", re.S)


def ways_sql(raw):
    """The SQL in a `<Ways sql={`…`} />` as it reads. Text that starts on the backtick's line has no
    indentation there, so only the lines after it are dedented."""
    first, _, rest = raw.partition("\n")
    return "\n".join([first.strip(), textwrap.dedent(rest)]).strip()


def blocks(text):
    """The page's frontmatter (a dict) and its code blocks, fenced and `<Ways>`: (language, info, code, line),
    in page order."""
    front = {}
    if text.startswith("---\n"):
        end = text.index("\n---", 4)
        import yaml
        front = yaml.safe_load(text[4:end]) or {}
    out, lines, i, fenced = [], text.split("\n"), 0, set()
    while i < len(lines):
        m = FENCE.match(lines[i])
        if not m:
            i += 1
            continue
        indent, mark, lang, info = m.groups()
        body, j = [], i + 1
        while j < len(lines) and not (lines[j].strip().startswith(mark) and lines[j].strip().strip(mark[0]) == ""):
            body.append(lines[j][len(indent):] if lines[j].startswith(indent) else lines[j].lstrip())
            j += 1
        out.append((lang.lower(), info, "\n".join(body), i + 1))
        fenced.update(range(i, j + 1))  # (code shown in a fence is text, not a component)
        i = j + 1
    # The components are looked for outside the fences, with their lines kept, so a line number is the page's.
    outside = "\n".join("" if n in fenced else line for n, line in enumerate(lines))
    for m in WAYS_ELEMENT.finditer(outside):
        info = "norun" if re.search(r"\bnorun\b", m.group(1)) else ""
        out.append(("sql", info, ways_sql(m.group(2)), outside.count("\n", 0, m.start()) + 1))
    return front, sorted(out, key=lambda b: b[3])


def free(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) != 0


def wait_http(url, secs=30):
    deadline = time.time() + secs
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url, timeout=2).read()
            return True
        except Exception:
            time.sleep(0.2)
    return False


def sql(q, timeout=120, session=None):
    req = urllib.request.Request(f"http://127.0.0.1:{PORTS['http']}/sql", data=q.encode(), method="POST", headers={"x-pondra-session": session} if session else {})
    try:
        return urllib.request.urlopen(req, timeout=timeout).read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(e.read().decode(errors="replace")[:2000])



def owner_sql(code, work, env):
    """A `sql owner` block: in `pondra sql` on the page's lake, the owner of the node it starts there (a folder on
    this machine is the owner's), from the page's folder; its answer as `pondra sql` prints it."""
    r = subprocess.run([BIN, "sql", "--dir", os.path.join(work, "lake"), code], cwd=work, env=env, capture_output=True, text=True, timeout=BLOCK_SECS)
    if r.returncode:
        raise RuntimeError((r.stderr or r.stdout)[-2000:])
    return r.stdout


def js_env(work):
    """A folder where `import … from 'pondra'` finds this repo's client."""
    mods = os.path.join(work, "node_modules")
    os.makedirs(mods, exist_ok=True)
    link = os.path.join(mods, "pondra")
    if not os.path.exists(link):
        os.symlink(os.path.join(ROOT, "js"), link)
    return work


def shifted(code):
    """The example as it runs here: the docs' ports moved by --offset."""
    for name, port in DOC_PORTS.items():
        if PORTS[name] != port:
            code = re.sub(rf"(?<![\d]){port}(?![\d])", str(PORTS[name]), code)
    return code


def start_node(work):
    """A node on this run's ports, its lake in `work` (a page's examples, and the glossary's kinds)."""
    env = {**os.environ, "PATH": os.path.dirname(BIN) + os.pathsep + os.environ.get("PATH", ""), "PONDRA_URL": f"http://127.0.0.1:{PORTS['http']}",
           "PYTHONPATH": os.path.join(ROOT, "python") + os.pathsep + os.environ.get("PYTHONPATH", ""), "PONDRA_BIN": BIN,
           "GIT_CEILING_DIRECTORIES": os.path.dirname(os.path.abspath(work))}
    node = subprocess.Popen([BIN, "serve", "--dir", os.path.join(work, "lake"), "--addr", f"127.0.0.1:{PORTS['http']}", "--pg", f"127.0.0.1:{PORTS['pg']}",
                             "--kafka", f"127.0.0.1:{PORTS['kafka']}", "--flight", f"127.0.0.1:{PORTS['flight']}", "--python", "auto", "--stop-with-stdin", "--tier-secs", "1"],
                            cwd=work, env=env, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=open(os.path.join(work, "node.log"), "w"))
    return node, env


def stop_node(node):
    """Closing its standard input stops it (it gives its leader's term up); it is killed if that takes long."""
    node.stdin.close()
    try:
        node.wait(timeout=20)
    except subprocess.TimeoutExpired:
        node.kill()


def check_page(path, verbose):
    front, found = blocks(open(path, encoding="utf-8").read())
    found = [(lang, info, shifted(code), line) for lang, info, code, line in found]
    runnable = [b for b in found if b[0] in RUN and "norun" not in b[1].split()]
    if not runnable and not front.get("setup"):
        return {"page": path, "ran": 0, "ok": True}
    busy = [n for n, p in PORTS.items() if not free(p)]
    if busy:
        return {"page": path, "ok": False, "error": f"ports in use: {busy} (stop what holds them)"}
    work = tempfile.mkdtemp(prefix="pondra-docs-")
    node, env = start_node(work)
    py, report = None, {"page": path, "ran": 0, "ok": True}
    try:
        if not wait_http(f"http://127.0.0.1:{PORTS['http']}/stats"):
            raise RuntimeError("the node didn't start: " + open(os.path.join(work, "node.log")).read()[-1000:])
        if front.get("setup"):
            sql(front["setup"])
        for lang, info, code, line in runnable:
            where = f"{os.path.relpath(path, ROOT)}:{line}"
            try:
                if lang == "sql" and "owner" in info.split():
                    out = owner_sql(code, work, env)
                elif lang == "sql":
                    out = sql(code)
                elif lang in ("python", "py") and "cell" in info.split():
                    out = sql(f"DO LANGUAGE python $pondra$\n{code}\n$pondra$", session=f"docs-page-{os.getpid()}")  # (a console's Python cell: on the node, in the page's session, as the console runs it: a cell sees what the ones before it made)
                elif lang in ("python", "py"):
                    if py is None:
                        py = subprocess.Popen([sys.executable, "-c", PY_RUNNER], cwd=work, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
                    py.stdin.write(json.dumps(code) + "\n")
                    py.stdin.flush()
                    answer = None
                    stuck = threading.Timer(BLOCK_SECS, py.kill)  # (a wait that never ends fails the page, not the build)
                    stuck.start()
                    while answer is None:  # (a library writing to the real stdout, as DuckDB's progress bar does, isn't the answer)
                        line = py.stdout.readline()
                        try:
                            got = json.loads(line or json.dumps({"ok": False, "error": f"python exited (or ran past {BLOCK_SECS} s)"}))
                        except json.JSONDecodeError:
                            continue
                        answer = got if isinstance(got, dict) and "ok" in got else None
                    stuck.cancel()
                    if not answer["ok"]:
                        raise RuntimeError(answer.get("error", ""))
                    out = answer["out"]
                elif lang in ("js", "javascript"):
                    r = subprocess.run(["node", "--input-type=module"], input=code, cwd=js_env(work), env=env, capture_output=True, text=True, timeout=120)
                    if r.returncode:
                        raise RuntimeError(r.stderr[-2000:])
                    out = r.stdout
                else:
                    r = subprocess.run(["bash", "-e", "-c", code], cwd=work, env=env, capture_output=True, text=True, timeout=180)
                    if r.returncode:
                        raise RuntimeError((r.stdout + r.stderr)[-2000:])
                    out = r.stdout
                report["ran"] += 1
                if verbose:
                    print(f"  ok   {where} ({lang})", flush=True)
                    if (out or "").strip():
                        print("       " + str(out).strip()[:1500].replace("\n", "\n       "), flush=True)  # (what it said: to write under it)
            except Exception as e:
                report.update(ok=False, failed=where, lang=lang, error=str(e)[-2500:] + logs(work), code=code[:600])
                break
    except Exception as e:
        report.update(ok=False, error=str(e)[-2000:])
    finally:
        if py:
            py.stdin.close()
            py.wait(timeout=30)
        stop_node(node)
        shutil.rmtree(work, ignore_errors=True)
    return report


def logs(work):
    """The ends of the logs a page's examples wrote (its own nodes'), to see why one failed."""
    found = sorted(os.path.join(d, f) for d, _, fs in os.walk(work) for f in fs if f.endswith(".log") and f != "node.log")
    return "".join(f"\n--- {os.path.relpath(p, work)}:\n" + open(p, errors="replace").read()[-1200:] for p in found)[-6000:]


WAYS_JSON = os.path.join(ROOT, "site", "src", "ways.json")
WAYS_PREFIX = {  # (what a Python or JavaScript way needs first: its own connection)
    "python": 'import pondra\ndb = pondra.connect("http://localhost:8080")\n',
    "js": 'import { connect } from "pondra";\nconst db = connect("http://localhost:8080");\n',
}


def ways_check(verbose):
    """Every way in site/src/ways.json runs its query and its statement on a fresh node. The Ways component
    shows these templates, so a way that breaks breaks every page that shows one. The filled templates go
    into a page of their own, which check_page runs with the same runners (and the same node) as any page."""
    spec = json.load(open(WAYS_JSON, encoding="utf-8"))
    lines, spots = [], {}  # (the page's lines; each fence's first line -> the way and its kind)
    for way in spec["ways"]:
        samples = [("query", way["query"], "SELECT 1 AS one"),
                   ("statement", way["statement"], f"CREATE TABLE ways_check_{way['label'].lower()} (id BIGINT)")]
        for kind, template, sample in samples:
            code = WAYS_PREFIX.get(way["lang"], "") + template.replace("{sql}", sample)  # (check_page moves the ports)
            spots[len(lines) + 1] = (way["label"], kind)
            lines += [f"```{way['lang']}", *code.split("\n"), "```", ""]
    folder = tempfile.mkdtemp(prefix="pondra-ways-")
    try:
        path = os.path.join(folder, "ways.md")
        open(path, "w", encoding="utf-8").write("\n".join(lines))
        r = check_page(path, verbose)
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    if r["ok"]:
        return {"page": WAYS_JSON, "ran": r.get("ran", 0), "ok": True}
    if "failed" in r:
        label, kind = spots[int(r["failed"].rsplit(":", 1)[1])]
        error = f"the {label} way's {kind} ({r['lang']}): {r['error']}"
    else:
        error = r.get("error", "")
    return {"page": WAYS_JSON, "ran": r.get("ran", 0), "ok": False, "error": error}


GLOSSARY_MD = os.path.join(ROOT, "docs", "glossary.md")
GLOSSARY_SITE = os.path.join(ROOT, "site", "src", "content", "docs", "sql", "glossary.mdx")
GLOSSARY_FILES = (GLOSSARY_MD, GLOSSARY_SITE)
GLOSSARY_NOTE = ("Generated from `pondra.kinds` (`src/objects.rs`): don't edit it here; "
                 "`python3 tools/docs_check.py --write-glossary` writes it again.")
GLOSSARY_DESCRIPTION = "Every kind of object, part, pattern and format Pondra has, what it is, and what other products call it."


def glossary(rows):
    """The glossary, from GET /kinds (`rows`): the markdown for docs/ and the site's MDX, which differ only
    in the site's frontmatter. Each kind, part, pattern and format is one paragraph, sorted by name; nothing in it
    is typed here, so a kind added to the registry is in it."""
    def sentence(text):
        return text if text.endswith(".") else text + "."
    def others(row):
        return f" Other products call it {', '.join(row['also'])}." if row.get("also") else ""
    def paragraphs(is_, line):
        return [line(r) for r in sorted((r for r in rows if r["is"] == is_), key=lambda r: r["kind"].lower())]
    sections = [
        ("## Objects", paragraphs("object", lambda r: f"**{r['kind']}**: {sentence(r['about'])}{others(r)}")),
        ("## Parts", paragraphs("part", lambda r: f"**{r['kind']}**, inside a {', '.join(r['inside'])}: {sentence(r['about'])}{others(r)}")),
        ("## Patterns", paragraphs("pattern", lambda r: f"**{r['kind']}**: {r['about'].rstrip('.')}; listed by `{r['lists']}`.{others(r)}")),
        ("## Formats", paragraphs("format", lambda r: f"**{r['kind']}**, written by `SHOW CREATE … WITH (format = '{r['kind']}')` of a "
                                  f"{' or a '.join(s.split()[-1].lower() for s in r['statements'])}: {sentence(r['about'])}{others(r)}")),
    ]
    body = "\n\n".join([GLOSSARY_NOTE] + [f"{head}\n\n" + "\n\n".join(paras) for head, paras in sections]) + "\n"
    site = f"---\ntitle: Glossary\ndescription: {GLOSSARY_DESCRIPTION}\n---\n\n{body}"
    return f"# Glossary\n\n{body}", site


def kinds_rows():
    """GET /kinds from a node of its own, on a lake made for the moment (the glossary is written from it)."""
    busy = [n for n, p in PORTS.items() if not free(p)]
    if busy:
        raise RuntimeError(f"ports in use: {busy} (stop what holds them)")
    work = tempfile.mkdtemp(prefix="pondra-glossary-")
    node, _ = start_node(work)
    try:
        if not wait_http(f"http://127.0.0.1:{PORTS['http']}/stats"):
            raise RuntimeError("the node didn't start: " + open(os.path.join(work, "node.log")).read()[-1000:])
        return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORTS['http']}/kinds", timeout=30).read())
    finally:
        stop_node(node)
        shutil.rmtree(work, ignore_errors=True)


# The tables a page has that are written from the lists the registry gives, each between `{/* <name> */}` and
# `{/* /<name> */}`: what is refused by name (statements.mdx, step 12 PR 5) and every metric (observability.mdx). A
# refusal or a metric added to the code is in them, and one taken out goes.
DOCS = os.path.join(ROOT, "site", "src", "content", "docs")
GENERATED = {  # name: (its page, the rows' query, the table's head, a row's cells)
    "refused:statements": (
        os.path.join(DOCS, "sql", "statements.mdx"),
        "SELECT coalesce(example, statement) AS name, refused, code FROM pondra.statements WHERE refused IS NOT NULL ORDER BY name",
        ("Statement", "What it says"),
        lambda r: (code_span(r["name"]), f"{code_span(r['refused'])} (`{r['code']}`)"),
    ),
    "refused:functions": (
        os.path.join(DOCS, "sql", "statements.mdx"),
        "SELECT name, refused, code FROM pondra.functions WHERE refused IS NOT NULL ORDER BY name",
        ("Function", "What it says"),
        lambda r: (code_span(r["name"]), f"{code_span(r['refused'])} (`{r['code']}`)"),
    ),
    "statements:all": (
        os.path.join(DOCS, "sql", "statements.mdx"),
        "SELECT string_agg(statement, '; ' ORDER BY statement) AS forms, about, extension FROM pondra.statements WHERE refused IS NULL GROUP BY about, extension ORDER BY min(statement)",
        ("Statement", "What it does", "From"),
        lambda r: (", ".join(code_span(f) for f in r["forms"].split("; ")), prose(r["about"]), prose(r["extension"])),
    ),
    "file_formats": (
        os.path.join(DOCS, "sql", "table-options.mdx"),
        "SELECT name, ending, about FROM pondra.file_formats ORDER BY name",
        ("Format", "Ending", "What it is"),
        lambda r: (code_span(r["name"]), code_span(r["ending"]), prose(r["about"])),
    ),
    "functions:all": (
        os.path.join(DOCS, "sql", "functions.mdx"),
        "SELECT kind, CASE kind WHEN 'scalar' THEN upper(left(name, 1)) ELSE '' END AS letter, string_agg(DISTINCT name, '; ' ORDER BY name) AS names FROM pondra.functions WHERE refused IS NULL AND name NOT LIKE 'pondra\\_%' GROUP BY 1, 2 ORDER BY CASE kind WHEN 'scalar' THEN 0 WHEN 'aggregate' THEN 1 WHEN 'window' THEN 2 ELSE 3 END, letter",
        ("Kind", "Functions"),
        lambda r: (f"{r['kind']} {r['letter']}".strip(), ", ".join(code_span(n) for n in r["names"].split("; "))),
    ),
    "about:options": (
        os.path.join(DOCS, "guides", "measures.mdx"),
        "SELECT option, holds, about, on, later FROM pondra.about_options ORDER BY later IS NOT NULL, option",
        ("Option", "Value", "Said of", "What it says"),
        lambda r: (code_span(r["option"]), r["holds"], r["on"], prose(r["about"] if r.get("later") is None else f"{r['about']}; refused by name until it {r['later']}")),
    ),
    "metrics": (
        os.path.join(DOCS, "guides", "observability.mdx"),
        "SELECT name, kind, help FROM pondra.metrics GROUP BY name, kind, help ORDER BY name",
        ("Metric", "Kind", "What it counts"),
        lambda r: (code_span("pondra_" + r["name"]), r["kind"], prose(r["help"])),
    ),
    "spans": (
        os.path.join(DOCS, "guides", "observability.mdx"),
        "SELECT span, kind, made_for, attributes FROM pondra.span_kinds ORDER BY kind DESC, span",
        ("Span", "Kind", "Made for", "Attributes"),
        lambda r: (prose(r["span"]), r["kind"], prose(r["made_for"]), prose(r["attributes"])),
    ),
}
# The guide for AI agents (reference/agent-guide.mdx): its tables are written from the same lists, the MCP door's tools
# from the node's own `tools/list` (`MCP_TOOLS`), and the page itself, as Markdown, is served as llms.txt and as an Agent
# Skill (`AGENT_FILES`, written with the tables), so the guide an agent reads says what the product does today.
AGENT_PAGE = os.path.join(DOCS, "reference", "agent-guide.mdx")
MCP_TOOLS = "mcp:tools/list"
MCP_ROUTE = "mcp:route"  # where MCP's opening words tell an agent to start: a list, not a table (no head)
GENERATED |= {
    "agent:tools": (AGENT_PAGE, MCP_TOOLS, ("Tool", "What it does"), lambda r: (code_span(r["name"]), prose(r["description"]))),
    "agent:route": (AGENT_PAGE, MCP_ROUTE, None, lambda r: (prose(r["line"]),)),
    "agent:refused": (AGENT_PAGE, GENERATED["refused:statements"][1], ("Statement", "What it says"), GENERATED["refused:statements"][3]),
    "agent:statements": (
        AGENT_PAGE,
        "SELECT string_agg(statement, '; ' ORDER BY statement) AS forms, about FROM pondra.statements WHERE refused IS NULL GROUP BY about ORDER BY min(statement)",
        ("Statement", "What it does"),
        lambda r: (", ".join(code_span(f) for f in r["forms"].split("; ")), prose(r["about"])),
    ),
    "agent:file_formats": (AGENT_PAGE, GENERATED["file_formats"][1], ("Format", "What it is"), lambda r: (code_span(r["name"]), prose(r["about"]))),
    "agent:functions": (
        AGENT_PAGE,
        "SELECT source, string_agg(name, '; ' ORDER BY name) AS names FROM pondra.functions WHERE refused IS NULL AND source NOT IN ('datafusion', 'postgres', 'spark') AND name NOT LIKE 'pondra\\_%' GROUP BY source ORDER BY source",
        ("From", "Functions"),
        lambda r: (r["source"], ", ".join(code_span(n) for n in r["names"].split("; "))),
    ),
}
# The reference page's settings tables, written from `pondra.settings` by each setting's topic (base/src/settings.rs's `Topic`),
# by name; each section's prose stays hand-written.
ENV_PAGE = os.path.join(DOCS, "reference", "environment.mdx")


def settings_table(word, head=("Variable", "Default", "Meaning")):
    """A settings table: the variables of topic `word`, with what each shows as its default and what it is."""
    cells = (lambda r: (code_span(r["variable"]), default_cell(r["shown_default"]), prose(r["about"]))) if len(head) == 3 \
        else (lambda r: (code_span(r["variable"]), prose(r["about"])))
    return (ENV_PAGE, f"SELECT variable, shown_default, about FROM pondra.settings WHERE topic = '{word}' AND variable IS NOT NULL ORDER BY variable", head, cells)


GENERATED |= {f"settings:{w}": settings_table(w) for w in ["access", "projects", "finding", "memory", "spread", "stopping", "housekeeping", "python", "ai", "sharing", "debugging"]}
GENERATED["settings:set_by_pondra"] = settings_table("set_by_pondra", ("Variable", "Meaning"))
SITE = "https://alimardon123.github.io"
SKILL_HEAD = """---
name: pondra
description: Work with a Pondra lakehouse through SQL over MCP, HTTP or the Postgres port. Use when asked to find, query or change data in Pondra, or to read one of its errors.
---
"""
AGENT_FILES = {os.path.join(ROOT, "site", "public", "llms.txt"): "", os.path.join(ROOT, "site", "public", "agent-skill", "SKILL.md"): SKILL_HEAD}


def agent_files(page):
    """The agent guide's page as Markdown, each file's (`AGENT_FILES`): llms.txt's title and summary first, then the page
    with MDX's imports and markers taken out and the site's links made whole."""
    _, front, body = page.split("---\n", 2)
    summary = re.search(r"^description: (.*)$", front, re.M).group(1)
    body = re.sub(r"^import .*\n", "", body, flags=re.M)
    body = re.sub(r"^\{/\* /?[\w:]+ \*/\}\n", "", body, flags=re.M)
    body = body.replace("](/pondra/", f"]({SITE}/pondra/")
    return {path: f"{head}# Pondra\n\n> {summary}\n{body}" for path, head in AGENT_FILES.items()}


def write_agent_files(page):
    for path, text in agent_files(page).items():
        os.makedirs(os.path.dirname(path), exist_ok=True)
        open(path, "w", encoding="utf-8").write(text)
        print(f"wrote {os.path.relpath(path, ROOT)}", flush=True)


def mcp_call(method, params=None):
    """What the node's MCP door answers `method` with (its `result`)."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{PORTS['http']}/mcp", data=body, method="POST", headers={"content-type": "application/json", "accept": "application/json, text/event-stream"})
    return json.loads(urllib.request.urlopen(req, timeout=60).read().decode())["result"]


def mcp_tools():
    """The node's MCP tools, as `tools/list` gives them (no session: a stateless call)."""
    return mcp_call("tools/list")["tools"]


def mcp_route():
    """Where MCP's opening words (`initialize`'s `instructions`) tell an agent to start: their lines that begin with "- ",
    each a row, in order (`mcp.rs`'s `ROUTE`)."""
    said = mcp_call("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "docs_check", "version": "1"}})["instructions"]
    return [{"line": line[2:]} for line in said.split("\n") if line.startswith("- ")]


# The statements a page must name (`pondra.statements`' taken ones): each in a code span that reads as it, a span's
# `[…]` being words it may leave out, `|` a choice, and a name standing for each `…` of the entry's words.
NAMED = {os.path.join(DOCS, "sql", "statements.mdx"): "SELECT statement FROM pondra.statements WHERE refused IS NULL ORDER BY statement"}

GENERATED_PAGES = sorted({page for page, *_ in GENERATED.values()} | set(NAMED))


def code_span(text):
    """`text` as inline code in a table's cell: its `|` escaped, in a fence longer than any run of backticks in it."""
    text = text.replace("|", "\\|")
    ticks = "`" * (max((len(m) for m in re.findall(r"`+", text)), default=0) + 1)
    pad = " " if text.startswith("`") or text.endswith("`") else ""
    return f"{ticks}{pad}{text}{pad}{ticks}"


def prose(text):
    """`text` as plain words in a table's cell: what MDX or a table would read as its own (`|`, `{`, `<`) escaped; a code
    span's text (in backticks) is code, so only its `|` is escaped."""
    return "".join(p.replace("|", "\\|") if p.startswith("`") else p.replace("|", "\\|").replace("{", "\\{").replace("<", "&lt;")
                   for p in re.split(r"(`[^`]*`)", text))


def default_cell(value):
    """A setting's default in its table: none, a value as a code span, or a sentence (a space in it) as prose."""
    if value == "none":
        return "none"
    if re.fullmatch(r"`[^`]*`", value):
        value = value[1:-1]
    return prose(value) if " " in value else code_span(value)


def generated_table(rows, head, cells):
    """One generated table: its head, then a line a row. With no head, a list: a line a row."""
    if head is None:
        return "\n".join("- " + " ".join(cells(r)) for r in rows)
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(cells(r)) + " |" for r in rows]
    return "\n".join(lines)


def generated_rows():
    """Each generated table's rows, from a node of its own on a lake made for the moment."""
    busy = [n for n, p in PORTS.items() if not free(p)]
    if busy:
        raise RuntimeError(f"ports in use: {busy} (stop what holds them)")
    work = tempfile.mkdtemp(prefix="pondra-generated-")
    node, _ = start_node(work)
    try:
        if not wait_http(f"http://127.0.0.1:{PORTS['http']}/stats"):
            raise RuntimeError("the node didn't start: " + open(os.path.join(work, "node.log")).read()[-1000:])
        rows = lambda q: mcp_tools() if q == MCP_TOOLS else mcp_route() if q == MCP_ROUTE else json.loads(sql(q))
        return {name: rows(q) for name, (_, q, _, _) in GENERATED.items()} | {page: rows(q) for page, q in NAMED.items()}
    finally:
        stop_node(node)
        shutil.rmtree(work, ignore_errors=True)


def generated_page(path, text, rows):
    """`text` (the page at `path`) with each of its generated tables written again from `rows`; an error if a table's
    markers aren't there."""
    for name, (page, _, head, cells) in GENERATED.items():
        if page != path:
            continue
        start, end = f"{{/* {name} */}}", f"{{/* /{name} */}}"
        if text.count(start) != 1 or text.count(end) != 1:
            raise RuntimeError(f"{os.path.relpath(path, ROOT)} has no one {start} … {end}")
        before, rest = text.split(start)
        _, after = rest.split(end)
        text = f"{before}{start}\n{generated_table(rows[name], head, cells)}\n{end}{after}"
    return text


def span_reading(span):
    """A code span as what it may read as: its alternatives, each a list of ("word", W), ("name", n) and ("optional",
    alternatives) items, `[…]` being optional and `|` a choice."""
    tokens = re.findall(r"\[|\]|\||[A-Za-z_][\w.]*|'[^']*'|\"[^\"]*\"|\S", span.replace("\\|", "|"))

    def alternatives(i, stop):
        alts, items = [], []
        while i < len(tokens) and tokens[i] != stop:
            t = tokens[i]
            if t == "[":
                inner, i = alternatives(i + 1, "]")
                items.append(("optional", inner))
            elif t == "|":
                alts.append(items)
                items = []
            else:
                items.append(("word" if re.fullmatch(r"[A-Z][A-Z_]*", t) else "name", t))
            i += 1
        return alts + [items], i

    return alternatives(0, None)[0]


def names_statement(reading, words):
    """Whether a span (`span_reading`) names an entry's `words` (`…` a name): they are the start of what it may read as,
    from any of its words on."""
    def match(items, k, j, then):
        if j == len(words):
            return True
        if k == len(items):
            return then(j)
        kind, v = items[k]
        if kind == "optional":
            return match(items, k + 1, j, then) or any(match(a, 0, j, lambda j2: match(items, k + 1, j2, then)) for a in v)
        return words[j] in (v, "…") and match(items, k + 1, j + 1, then)

    return any(match(a, k, 0, lambda j: j == len(words)) for a in reading for k in range(len(a)))


def unnamed(text, statements):
    """The statements a page's code spans don't name."""
    readings = [span_reading(s) for s in re.findall(r"`([^`\n]+)`", text)]
    return [s for s in statements if not any(names_statement(r, s.split()) for r in readings)]


def changed_lines(was, now, most=20):
    """What a page's generated tables would change, as a diff's changed lines (at most `most`), for a report: a table
    that differs only on one run (a list read as the node starts) shows which rows did."""
    lines = [l.rstrip("\n") for l in difflib.unified_diff(was.splitlines(True), now.splitlines(True), n=0) if l[:1] in "+-" and l[:3] not in ("+++", "---")]
    more = f"\n       … and {len(lines) - most} more" if len(lines) > most else ""
    return "".join(f"\n       {l[:2000]}" for l in lines[:most]) + more


def generated_checks(paths):
    """Each page's generated tables as its report: out of date when they aren't what the lists say now."""
    try:
        rows = generated_rows()
    except RuntimeError as e:
        return [{"page": path, "ran": 0, "ok": False, "error": str(e)} for path in paths]
    reports = []
    for path in paths:
        text = open(path, encoding="utf-8").read()
        try:
            now = generated_page(path, text, rows)
            ok, error = now == text, "out of date: python3 tools/docs_check.py --write-tables" + changed_lines(text, now)
        except RuntimeError as e:
            ok, error = False, str(e)
        missing = unnamed(text, [r["statement"] for r in rows.get(path, [])])
        if ok and missing:
            ok, error = False, "doesn't name these statements the registry takes: " + ", ".join(missing)
        stale = [os.path.relpath(f, ROOT) for f, want in (agent_files(text).items() if path == AGENT_PAGE else []) if not os.path.exists(f) or open(f, encoding="utf-8").read() != want]
        if ok and stale:
            ok, error = False, f"{', '.join(stale)} out of date: python3 tools/docs_check.py --write-tables"
        reports.append({"page": path, "ran": 0, "ok": ok, **({} if ok else {"error": error})})
    return reports


def glossary_checks():
    """Each glossary file as a page's report: out of date (or missing) when it isn't what GET /kinds says now."""
    reports = []
    for path, text in zip(GLOSSARY_FILES, glossary(kinds_rows())):
        ok = os.path.exists(path) and open(path, encoding="utf-8").read() == text
        reports.append({"page": path, "ran": 0, "ok": ok, **({} if ok else {"error": "out of date: python3 tools/docs_check.py --write-glossary"})})
    return reports


# What the references must name (`--coverage`, and with every page): everything a user can call,
# run or set, read from the code and the binary's own --help, so a new route, flag, method or
# variable fails the check until its reference page names it. A name left out on purpose is in
# UNLISTED with its reason, one by one, never a pattern.
UNLISTED = {
    "load_ipython_extension": "IPython calls it for `%load_ext pondra`, which the Python reference shows",
    "expr": "frame.py's own helper (an Expr from a value or SQL), not one of Polars' names",
    "sql_type": "frame.py's own helper (a SQL type from a dtype), which client.py uses",
    "trailing_order": "frame.py's own helper (a query's last ORDER BY), which client.py uses",
    "inner": "frame.py's own helper (a query as it goes inside another), which client.py uses",
}


def _text(*pages):
    return "\n".join(open(os.path.join(DOCS, p), encoding="utf-8").read() for p in pages)


def _shape(path):
    """A route with its parameters made alike: `/files/{*path}` and `/files/{path}` are one."""
    return re.sub(r"\{[^}]*\}", "{}", path.rstrip("/") or "/")


def _routes():
    """Every route a node or a folder of lakes answers, but the nodes' own (`/cluster/…`)."""
    out = set()
    for f in ["server.rs", "dbserver.rs", "iceberg.rs", "sharing.rs", "console.rs", "live.rs", "mcp.rs", "sso_flow.rs", "peers.rs"]:  # (each door's own: `statement::Routes`; peers.rs's probes, its /cluster/ routes left out)
        for m in re.finditer(r'\.route\(\s*"([^"]+)"', open(os.path.join(ROOT, "src", f), encoding="utf-8").read()):
            if not m.group(1).startswith("/cluster/"):
                out.add(m.group(1))
    return out


def _commands(args=()):
    """`pondra`'s commands and their flags, from --help, every level down: {"pondra server install": {"--lake", …}}."""
    text = subprocess.run([BIN, *args, "--help"], capture_output=True, text=True, timeout=30).stdout
    name = " ".join(["pondra", *args])
    out = {name: {f for f in re.findall(r"(?<![\w-])(--[a-z][a-z0-9-]*)", text.split("Options:")[-1]) if f not in ("--help", "--version")}}
    if "Commands:" in text:
        for c in re.findall(r"^\s{2}([a-z][a-z-]*)\s", text.split("Commands:")[1].split("\n\n")[0], re.M):
            if c != "help":
                out.update(_commands((*args, c)))
    return out


def _public(path, classes):
    """A Python file's public functions, and the public methods of the classes named."""
    import ast
    tree = ast.parse(open(os.path.join(ROOT, path), encoding="utf-8").read())
    out = {n.name for n in tree.body if isinstance(n, ast.FunctionDef) and not n.name.startswith("_")}
    for n in tree.body:
        if isinstance(n, ast.ClassDef) and n.name in classes:
            out |= {m.name for m in n.body if isinstance(m, (ast.FunctionDef, ast.AsyncFunctionDef)) and not m.name.startswith("_")}
    return out


def _settings():
    """The settings tables (src/settings.rs's CORE, an extension's SETTINGS beside its code), together every PONDRA_* name a
    node reads: {name: who}."""
    out = {}
    for base, _, files in [w for d in SOURCES for w in os.walk(d)]:  # (the base floor's crate too)
        for f in files:
            if f.endswith(".rs"):
                text = open(os.path.join(base, f), encoding="utf-8").read()
                for m in re.finditer(r"\bconst\s+[A-Z_]+\s*:\s*&\[(?:crate::settings::)?Setting\]\s*=[^;]*?&\[", text):
                    table = text[m.end():text.index("];", m.end())]
                    out |= {n: w.capitalize() for w, n in re.findall(r'\b(node|command|starter|test)\("(PONDRA_[A-Z0-9_]+)"', table)}
    return out


def _was():
    """Every name a setting had (`.was(&["PONDRA_…"])` in a settings table): {old: new}."""
    out = {}
    for base, _, files in [w for d in SOURCES for w in os.walk(d)]:  # (the base floor's crate too)
        for f in files:
            if f.endswith(".rs"):
                text = open(os.path.join(base, f), encoding="utf-8").read()
                for new, olds in re.findall(r'\b(?:node|command|starter|test)\("(PONDRA_[A-Z0-9_]+)"[^\n]*?\.was\(&\[([^\]]*)\]\)', text):
                    out |= {old: new for old in re.findall(r'"(PONDRA_[A-Z0-9_]+)"', olds)}
    return out


def _variables():
    """Every PONDRA_* variable a user may set: the node's settings but its tests' hooks, and what a client reads."""
    out = {n for n, who in _settings().items() if who != "Test"}
    for d in ["python/pondra", "js"]:
        for base, _, files in os.walk(os.path.join(ROOT, d)):
            for f in files:
                if f.endswith((".rs", ".py", ".js")) and "node_modules" not in base:
                    text = open(os.path.join(base, f), encoding="utf-8", errors="replace").read()
                    out |= set(re.findall(r"""["'](PONDRA_[A-Z0-9_]+)["']""", text)) | set(re.findall(r"process\.env\.(PONDRA_[A-Z0-9_]+)", text))
    return out


def coverage():
    """Each reference as a page's report: ok when it names everything its door has."""
    word = lambda name, text: re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", text)
    http = _text("reference/http.mdx", "reference/iceberg-rest.mdx")
    named = {_shape(m.group(0)) for m in re.finditer(r"/[A-Za-z0-9_{}*.\-/]*", http)}
    cli = _text("reference/cli.mdx")
    env = _text("reference/environment.mdx")
    commands = _commands() if os.path.exists(BIN) else {}
    checks = {
        "reference/http.mdx": sorted(r for r in _routes() if _shape(r) not in named),
        "reference/cli.mdx": sorted(c for c in commands if c not in cli) + sorted({f for fs in commands.values() for f in fs if not word(f, cli)}),
        "reference/python.mdx": sorted(n for n in _public("python/pondra/client.py", {"Pondra", "Result", "Run", "Vars"}) | _public("python/pondra/__init__.py", ()) if not word(n, _text("reference/python.mdx"))),
        "reference/frames.mdx": sorted(n for n in _public("python/pondra/frame.py", {"Frame", "Expr", "_Str", "_Dt", "GroupBy", "Merge"}) if not word(n, _text("reference/frames.mdx"))),
        "reference/javascript.mdx": sorted(n for n in set(re.findall(r"^\s{2}(?:async\s+)?\*?([a-zA-Z]\w*)\s*\(", open(os.path.join(ROOT, "js", "index.js"), encoding="utf-8").read(), re.M)) - {"constructor", "if", "for", "while", "switch", "catch"} if not word(n, _text("reference/javascript.mdx"))),
        "reference/environment.mdx": sorted(v for v in _variables() if not word(v, env))
        + sorted(f"{v} (no such setting)" for v in set(re.findall(r"^\| `(PONDRA_[A-Z0-9_]+)`", env, re.M)) - set(_settings()) - _variables())
        + sorted(f"{old} as {new} (Renamed)" for old, new in _was().items() if not re.search(rf"^\| ~~`{old}`~~ \| `{new}`", env, re.M)),
    }
    checks = {p: [n for n in missing if n not in UNLISTED] for p, missing in checks.items()}
    return [{"page": os.path.join(DOCS, p), "ran": 0, "ok": not missing, **({} if not missing else {"error": "doesn't name: " + ", ".join(missing)})} for p, missing in checks.items()]


def slug(heading):
    """A heading's anchor as Starlight makes it (github-slugger): lower case, punctuation gone, spaces as -."""
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).strip().lower()
    return re.sub(r"[^\w\- ]", "", text).replace(" ", "-")


def anchors(path):
    """Every anchor a page has: its headings' slugs (a repeated one numbered, as github-slugger does)."""
    seen, out, fenced = {}, set(), False
    for line in open(path, encoding="utf-8").read().split("\n"):
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced and (m := re.match(r"^#{1,6}\s+(.*?)\s*#*\s*$", line)):
            base = slug(m.group(1))
            n = seen.get(base, 0)
            seen[base] = n + 1
            out.add(base if n == 0 else f"{base}-{n}")
    return out


def links():
    """Each page as a report: ok when every link to another page of the site lands on a page (or a
    redirect) and, when it names one, a heading there. A page moved or a section renamed fails here."""
    config = open(os.path.join(ROOT, "site", "astro.config.mjs"), encoding="utf-8").read()
    redirects = set(re.findall(r"^\s*'(/[^']+)':\s*'/pondra/", config, re.M))
    found, out = {}, []
    def target(page):
        if page not in found:
            hit = [os.path.join(DOCS, page + ext) for ext in (".mdx", ".md", "/index.mdx", "/index.md")]
            found[page] = next((h for h in hit if os.path.exists(h)), None)
        return found[page]
    for d, _, fs in os.walk(DOCS):
        for f in sorted(fs):
            if not f.endswith((".md", ".mdx")):
                continue
            path, bad = os.path.join(d, f), []
            text = open(path, encoding="utf-8").read()
            for link in re.findall(r"""(?:\]\(|href=["'])/pondra/([^)"'\s]*)""", text):
                page, _, anchor = link.partition("#")
                page = page.strip("/")
                if not page or page.startswith(("assets", "_astro")) or "." in page.split("/")[-1]:
                    continue
                to = target(page)
                if to is None:
                    if "/" + page not in redirects:
                        bad.append(f"/pondra/{link} (no such page)")
                elif anchor and anchor not in anchors(to):
                    bad.append(f"/pondra/{link} (no such heading)")
            out.append({"page": path, "ran": 0, "ok": not bad, **({"error": "\n".join(sorted(set(bad)))} if bad else {})})
    return out


AGENTS_SKIP = {".git", "target", "node_modules"}  # (folders the agents' files are never looked for in)
AGENTS_SKIP_PATHS = {"site/node_modules"}
AGENTS_POINTER = "@AGENTS.md\n"  # (a CLAUDE.md's whole content, beside an AGENTS.md)
AGENT_PATH = re.compile(r"^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)+/?$")


def agent_paths(text, top):
    """The repo paths a file names: its backticked spans and the whitespace-separated words of its fenced
    blocks, each cut of a trailing line number (`:N`, `:N-M`) and punctuation, that look like a path and
    start at a top-level entry of the repo. Spans with `*`, `{`, `<`, `$` or `…` are not paths."""
    def clean(w):
        w = w.rstrip(",.;:)")
        w = re.sub(r":\d+(-\d+)?$", "", w)
        return w.rstrip(",.;:)")
    found, fenced = {}, False
    for line in text.split("\n"):
        if FENCE.match(line):
            fenced = not fenced
            continue
        words = line.split() if fenced else re.findall(r"`([^`\n]+)`", line)
        for w in words:
            if not fenced and any(c in w for c in "*{<$…"):
                continue
            w = clean(w)
            if AGENT_PATH.match(w) and w.split("/")[0] in top:
                found[w] = True
    return list(found)


def agents():
    """Each agents' file as a report: ok when it names only repo paths that exist, fits its line budget
    (the root AGENTS.md 150 lines, any other 250), has its CLAUDE.md beside it (`@AGENTS.md`), and has
    each invariant number once. The files: every AGENTS.md and CLAUDE.md, and every .md under docs/agents/."""
    tracked = subprocess.run(["git", "-C", ROOT, "ls-files"], capture_output=True, text=True, check=True).stdout
    top = {p.split("/")[0] for p in tracked.split("\n") if p}
    files = []
    for d, dirs, fs in os.walk(ROOT):
        dirs[:] = [x for x in dirs if x not in AGENTS_SKIP and os.path.relpath(os.path.join(d, x), ROOT) not in AGENTS_SKIP_PATHS]
        files += [os.path.join(d, f) for f in fs if f in ("AGENTS.md", "CLAUDE.md")]
    for d, _, fs in os.walk(os.path.join(ROOT, "docs", "agents")):
        files += [os.path.join(d, f) for f in fs if f.endswith(".md")]
    files = sorted(set(files))
    inv_dir = os.path.join(ROOT, "docs", "agents", "invariants") + os.sep
    errors = {f: [] for f in files}
    seen = {}  # invariant number -> (file, line) of its first line
    for f in files:
        d, name = os.path.split(f)
        text = open(f, encoding="utf-8").read()
        errs = errors[f]
        if name == "AGENTS.md":
            side = os.path.join(d, "CLAUDE.md")
            if not os.path.isfile(side):
                errs.append("no CLAUDE.md beside it")
            elif open(side, encoding="utf-8").read() != AGENTS_POINTER:
                errs.append("the CLAUDE.md beside it isn't just `@AGENTS.md`")
            budget = ROOT_AGENTS_LINES if d == ROOT else AREA_AGENTS_LINES
            n = len(text.splitlines())
            if n > budget:
                errs.append(f"{n} lines, over its budget of {budget}")
        elif name == "CLAUDE.md" and not os.path.isfile(os.path.join(d, "AGENTS.md")):
            errs.append("no AGENTS.md beside it")
        for p in agent_paths(text, top):
            if not os.path.exists(os.path.join(ROOT, p)):
                errs.append(f"names {p}, which isn't there")
        if f.startswith(inv_dir) and name.endswith(".md"):
            for i, line in enumerate(text.split("\n"), 1):
                m = re.match(r"^(\d+)\. ", line)
                if not m:
                    continue
                num = int(m.group(1))
                if num in seen:
                    other, k = seen[num]
                    if other == f:
                        errs.append(f"invariant {num} is also on line {k}")
                    else:
                        errs.append(f"invariant {num} is also in {os.path.relpath(other, ROOT)}")
                else:
                    seen[num] = (f, i)
    return [{"page": f, "ran": 0, "ok": not errors[f], **({"error": "\n".join(errors[f])} if errors[f] else {})} for f in files]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("paths", nargs="*", help="pages or folders to check (default: every page of the site, and the glossary)")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--offset", type=int, default=0, help="move every port by this much (and the examples' too), to run beside another check")
    ap.add_argument("--write-glossary", action="store_true", help="write docs/glossary.md and the site's glossary from GET /kinds, and stop")
    ap.add_argument("--write-tables", action="store_true", help="write the tables made from the lists (statements.mdx's refusals, functions.mdx's list, observability.mdx's metrics, the agent guide's, with its llms.txt and SKILL.md), and stop")
    ap.add_argument("--coverage", action="store_true", help="only check that the references name everything (also run with every page)")
    ap.add_argument("--links", action="store_true", help="only check that every link between pages lands on a page and a heading (also run with every page)")
    ap.add_argument("--agents", action="store_true", help="only check the agents' files: the paths they name, their line budgets, the CLAUDE.md beside each AGENTS.md, invariant numbers once (also run with every page)")
    a = ap.parse_args()
    for name in PORTS:
        PORTS[name] = DOC_PORTS[name] + a.offset
    if PORTS["http"] in FETCH_REFUSES:
        sys.exit(f"--offset {a.offset} puts HTTP on {PORTS['http']}, a port Node's fetch refuses: pick another offset")
    if a.write_glossary:
        for path, text in zip(GLOSSARY_FILES, glossary(kinds_rows())):
            open(path, "w", encoding="utf-8").write(text)
            print(f"wrote {os.path.relpath(path, ROOT)}", flush=True)
        sys.exit(0)
    if a.write_tables:
        rows = generated_rows()
        for path in GENERATED_PAGES:
            text = generated_page(path, open(path, encoding="utf-8").read(), rows)
            open(path, "w", encoding="utf-8").write(text)
            print(f"wrote {os.path.relpath(path, ROOT)}", flush=True)
            if path == AGENT_PAGE:
                write_agent_files(text)
        sys.exit(0)
    everything = not a.paths and not a.coverage and not a.links and not a.agents
    if everything:
        a.paths = [os.path.join(ROOT, "site", "src", "content", "docs")]
    pages = []
    for p in a.paths:
        if os.path.isdir(p):
            pages += sorted(os.path.join(d, f) for d, _, fs in os.walk(p) for f in fs if f.endswith((".md", ".mdx")))
        else:
            pages.append(p)
    results = []
    for page in pages:
        r = check_page(page, a.verbose)
        results.append(r)
        mark = "ok  " if r["ok"] else "FAIL"
        print(f"{mark} {os.path.relpath(page, ROOT)} ({r.get('ran', 0)} examples)", flush=True)
        if not r["ok"]:
            print(f"     at {r.get('failed', '?')} ({r.get('lang', '')}):\n{r.get('error', '')}\n", flush=True)
    if everything or any("<Ways" in open(p, encoding="utf-8").read() for p in pages):
        r = ways_check(a.verbose)
        results.append(r)
        print(f"{'ok  ' if r['ok'] else 'FAIL'} {os.path.relpath(WAYS_JSON, ROOT)} (every way runs)", flush=True)
        if not r["ok"]:
            print(f"     {r['error']}\n", flush=True)
    if everything or any(os.path.abspath(p) in GLOSSARY_FILES for p in a.paths):
        for r in glossary_checks():
            results.append(r)
            print(f"{'ok  ' if r['ok'] else 'FAIL'} {os.path.relpath(r['page'], ROOT)} (generated from GET /kinds)", flush=True)
            if not r["ok"]:
                print(f"     {r['error']}\n", flush=True)
    named = [p for p in GENERATED_PAGES if everything or any(os.path.abspath(q) == p for q in a.paths)]
    if named:
        for r in generated_checks(named):
            results.append(r)
            print(f"{'ok  ' if r['ok'] else 'FAIL'} {os.path.relpath(r['page'], ROOT)} (its tables written from the lists)", flush=True)
            if not r["ok"]:
                print(f"     {r['error']}\n", flush=True)
    if everything or a.coverage:
        for r in coverage():
            results.append(r)
            print(f"{'ok  ' if r['ok'] else 'FAIL'} {os.path.relpath(r['page'], ROOT)} (names everything its door has)", flush=True)
            if not r["ok"]:
                print(f"     {r['error']}\n", flush=True)
    if everything or a.links:
        for r in links():
            results.append(r)
            if not r["ok"]:
                print(f"FAIL {os.path.relpath(r['page'], ROOT)} (links)\n     {r['error']}\n", flush=True)
    if everything or a.agents:
        for r in agents():
            results.append(r)
            if not r["ok"]:
                print(f"FAIL {os.path.relpath(r['page'], ROOT)} (agents)\n     {r['error']}\n", flush=True)
    bad = [r for r in results if not r["ok"]]
    print(json.dumps({"pages": len(results), "examples": sum(r.get("ran", 0) for r in results), "failed": [os.path.relpath(r["page"], ROOT) for r in bad], "ok": not bad}))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
