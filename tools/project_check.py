#!/usr/bin/env python3
"""A project made true in its databases (ADR-047 §4): `pondra init`, `plan`, `apply`, `test`,
`export`, `branch` and `diff` against a folder of lakes (`pondra serve --lakes`), as a team would.

- the first apply makes every object, loads the seed once and runs the tests; a second finds nothing;
- a column added and a view changed are ALTER TABLE and a replacement; drift is put back;
- a renamed column is refused with the migration to write, and passes with it; a new database made after it
  records the migration instead of running it, and loads the seed;
- a materialized view changed is made again with what follows it, swapped in together beside a reader that misses none;
- a failed test fails the apply, and `pondra init`'s fails on a view that runs its whole query again (not on a
  scheduled one); a plan shown before someone else applied is refused;
- another project can't change this one's objects; a second project's first apply loads its seeds, and its view over a
  topic applied again has nothing to change; a pipeline in YAML or Python under objects/ is refused by name (1.1);
- `pondra export` of prod, applied into an empty database, exports the same;
- `pondra login` with no URL: the project's server;
- `pondra apply test`: a clone made once and kept; `--fresh` makes it again; a branch of prod takes [branch]; a name nobody declared, with no branch of it, is refused (`apply prdo`), and a misspelt key is refused by name;
- `pondra apply fresh_prod`: a database nobody made is made on its server, and applied;
- `pondra branch NAME`, `pondra branch` (the list), `pondra branch -d NAME`, `pondra diff`: a branch's view and rows;
- `pondra status` and `pondra capture`: a table renamed outside an apply (a column too), a view made and one changed
  there are listed with who and when; capture writes them into the files, and the rename is a migration recorded as
  run where it was made, which the other database then runs (ADR-060 §7);
- a migration that ran, edited: its plan refused by name; renamed, it is recorded under its new name and its statements don't
  run again (the rows prove it); on prod, a table renamed outside an apply is captured as a migration recorded as run, and a
  migration still to run that sorts before it isn't refused for it; on a pull request's fresh copy of prod, a migration that
  sorts before one prod ran is refused by name (ADR-060 §7, migrations_due);
- `pondra apply --watch --applies 2`: each save applied and tested; `--watch` on prod is refused;
- `CALL plan(…)` and `CALL apply(…)` on a project kept in the workspace; `pondra.applies`;
- the Python and JavaScript clients' `plan` and `apply` of a folder on this machine: the same files, the same plan;
- `pondra status` with no environment named on main: every stage of [project] release, one line each, prod's with its commit;
  a commit more makes it behind 1; a stage never made says `not made yet` and isn't made by it; a clone never applied says
  `never`; `--all` from a branch gives the same table (`stages_check`);
- `pondra switch NAME`: a branch that exists is checked out with its database made; one that doesn't is refused;
- approval (ADR-135): prod waits for an approval (exit 3, nothing made); an APPLY holder can't approve, an APPROVE holder can't
  apply; the approved plan runs and its record names the approver; a superuser without APPROVE is refused; a new change needs a
  new approval; a spent plan is refused; a dirty tree on a protected database is refused (commit first); `pondra approve` prints
  the plan; an approved apply that fails midway spends its approval, and the next one waits under a new id that says so; the
  tag, change and CI run link are recorded; `--emergency` is refused to an APPLY holder;
- the developer's day: `pondra ci init`: the workflow pondra-sales.yml, prod protected, ci_pr_sales, ci_test_sales and
  ci_prod_sales made with their grants and fresh tokens, GitHub's secrets and sales-test and sales-prod environments set
  through gh (a stand-in that logs its calls); a second run keeps the tokens, --rotate makes new ones; the same with no gh;
  and a second project in a folder of this repository (finance: approval, its own workflow file, the old ci user named);
- a project that names no server works whole on this machine (ADR-206, `local_check`): `init` and `apply` on main make `lake/`;
  `branch f` makes `lake.branches/f` beside it, out of Git; a view applied on f is not in lake/, a changed row is in the diff;
  `branch` lists it, `branch -d` drops it and `branch f` makes it again; a checkout with no lake/ refuses by name; `ci init`
  writes one job with no secret and `ci pull-request 1` runs it with no base to compare with;
- a project with `[project] schemas` (ADR-163) changes nothing outside them, by any statement, procedure, seed, test or task of its,
  applied by an admin or an APPLY holder, on one node or through a follower (`fence_check`).

  project_check.py [--new target/release/pondra] [--work DIR] [--port 9790]

Prints the checks as JSON and exits 1 if one fails (the lakes and the project are then kept in --work).
"""
import argparse, glob, json, os, pathlib, re, shutil, subprocess, sys, tempfile, threading, time, tomllib, urllib.request, urllib.error
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))


def runs(job):
    """The `run:` lines of a workflow job's steps."""
    return [s.get("run", "") for s in job.get("steps", [])]


def put(root, rel, text):
    """Writes a file under `root`, making its folders."""
    path = os.path.join(root, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def clients_checks(base, work, checks):
    """`Pondra.plan`/`apply` (python/pondra) and `plan`/`apply` (js/index.js, under node) of one folder in prod."""
    sys.path.insert(0, os.path.join(HERE, "..", "python"))
    import pondra
    folder = os.path.join(work, "clients")
    put(folder, "pondra.toml", '[project]\nname = "clients"\n\n[env.prod.secrets]\nclients_key = "env:CLIENTS_KEY"\n')
    put(folder, "objects/clients.sql", "CREATE SCHEMA clients;\nCREATE TABLE clients.made (id BIGINT);\n")
    put(folder, "seeds/001-made.sql", "INSERT INTO clients.made VALUES (1), (2);\n")
    put(folder, "objects/.hidden/skipped.sql", "this is not SQL\n")  # (a dot name: not read)
    os.environ["CLIENTS_KEY"] = "k"  # (a secret in prod's own [env.prod.secrets]: sent with prod's apply, never kept)
    db = pondra.connect(f"{base}/db/prod")
    planned = db.plan(folder, "prod")
    applied = db.apply(folder, "prod")
    n = db.sql("SELECT count(*) AS n FROM clients.made").rows()[0]["n"]
    checks["Python: plan of a folder lists its steps and refuses nothing, apply makes them and loads the seed"] = \
        any(s["name"] == "clients.made" for s in planned["plan"]["steps"]) and not planned["plan"]["refused"] and applied["ok"] is True and n == 2
    try:
        db.plan(os.path.join(work, "nowhere"))
        checks["Python: a folder with no pondra.toml is refused by name"] = False
    except ValueError as e:
        checks["Python: a folder with no pondra.toml is refused by name"] = "holds no pondra.toml" in str(e)
    put(folder, "objects/view.sql", "CREATE VIEW clients.two AS SELECT count(*) AS n FROM clients.made;\n")
    script = (f"import {{ connect }} from {json.dumps(pathlib.Path(HERE, '..', 'js', 'index.js').resolve().as_uri())};\n"
              f"const db = connect({json.dumps(base + '/db/prod')});\n"
              f"const before = await db.plan({json.dumps(folder)}, {{ env: 'prod' }});\n"
              f"const applied = await db.apply({json.dumps(folder)}, {{ env: 'prod' }});\n"
              f"const again = await db.plan({json.dumps(folder)}, {{ env: 'prod' }});\n"
              f"console.log(JSON.stringify({{ before: before.plan, applied, again: again.plan }}));\n")
    done = subprocess.run(["node", "--input-type=module", "-e", script], capture_output=True, text=True, timeout=120)
    said = json.loads(done.stdout.strip().splitlines()[-1]) if done.returncode == 0 else None
    checks["JavaScript: plan of the same folder shows only the view added, apply makes it, then nothing to change"] = said is not None \
        and [s["name"] for s in said["before"]["steps"]] == ["clients.two"] and said["applied"]["ok"] is True and not said["again"]["steps"] \
        and db.sql("SELECT n FROM clients.two").rows() == [{"n": 2}]
    if said is None or not checks["JavaScript: plan of the same folder shows only the view added, apply makes it, then nothing to change"]:
        checks["(js)"] = said or done.stderr[-800:]
    db.close()


FAKE_GH = """#!@PYTHON@
# A stand-in for the GitHub CLI: it logs its arguments and its standard input, and answers what `pondra ci init`
# reads from it: the repository's name; what it is (FAKE_GH_REPO: private or not, its owner's kind and login) and its
# plan (FAKE_GH_PLAN); the user's id; team acme/release's id; how many can push (FAKE_GH_WRITERS); the branch policies;
# and the pull request's comments (FAKE_GH_COMMENTS: a JSON list the stand-in keeps, which the job lists, POSTs and PATCHes).
import json, os, sys
payload = sys.stdin.read()
with open(os.environ["FAKE_GH_LOG"], "a") as log:
    log.write(json.dumps({"args": sys.argv[1:], "stdin": payload}) + "\\n")
args, plan = sys.argv[1:], os.environ.get("FAKE_GH_PLAN", "enterprise")
def stored():
    path = os.environ.get("FAKE_GH_COMMENTS", "")
    return json.load(open(path)) if path and os.path.exists(path) else []
def keep(comments):
    json.dump(comments, open(os.environ["FAKE_GH_COMMENTS"], "w"))
if args[:2] == ["api", "--paginate"] and "/comments?" in args[2]:
    # the comments github-actions[bot] holds whose first line is the marker the --jq names (the job takes the first)
    marker = args[args.index("--jq") + 1].split('startswith("')[1].split('"')[0]
    for c in stored():
        if c["login"] == "github-actions[bot]" and c["body"].startswith(marker):
            print(c["id"])
elif args[:3] == ["api", "-X", "POST"] and args[3].endswith("/comments"):
    comments = stored()
    new = {"id": max([999] + [c["id"] for c in comments]) + 1, "login": "github-actions[bot]", "body": json.loads(payload)["body"]}
    keep(comments + [new])
    print(json.dumps(new))
elif args[:3] == ["api", "-X", "PATCH"] and "/issues/comments/" in args[3]:
    comments = stored()
    found = [c for c in comments if str(c["id"]) == args[3].rsplit("/", 1)[1]]
    if not found:
        sys.exit("gh: Not Found (HTTP 404)")
    found[0]["body"] = json.loads(payload)["body"]
    keep(comments)
elif args[:2] == ["repo", "view"]:
    print("acme/sales")
elif args == ["api", "user", "-q", ".id"]:
    print(42)
elif args[:2] == ["api", "user"]:
    print("acme " + plan)
elif args[:2] == ["api", "repos/acme/sales"]:
    print(os.environ.get("FAKE_GH_REPO", "false Organization acme"))
elif args[:2] == ["api", "orgs/acme"]:
    print(plan)
elif args[:2] == ["api", "orgs/acme/teams/release"]:
    print(7)
elif len(args) > 1 and args[0] == "api" and args[1].startswith("orgs/"):
    sys.exit("gh: Not Found (HTTP 404)")
elif len(args) > 1 and args[0] == "api" and args[1].startswith("repos/acme/sales/collaborators"):
    print(os.environ.get("FAKE_GH_WRITERS", "1"))
elif len(sys.argv) == 5 and sys.argv[1] == "api" and sys.argv[2].endswith("/deployment-branch-policies"):
    # (the policies POSTed to this environment before: ci init names main once)
    told = [json.loads(line) for line in open(os.environ["FAKE_GH_LOG"])]
    if any(c["args"][:4] == ["api", "-X", "POST", sys.argv[2]] for c in told):
        print(json.loads(next(c["stdin"] for c in told if c["args"][:4] == ["api", "-X", "POST", sys.argv[2]]))["name"])
"""


def project_check(bin, work, port, checks):
    lakes, proj = os.path.join(work, "lakes"), os.path.join(work, "sales")
    os.makedirs(lakes, exist_ok=True)
    for name in ["prod", "empty"]:
        subprocess.run([bin, "sql", "--dir", os.path.join(lakes, name), "CREATE SCHEMA scratch"], check=True, capture_output=True)
    log = open(os.path.join(work, "server.log"), "w")
    server = subprocess.Popen([bin, "serve", "--lakes", lakes, "--addr", f"127.0.0.1:{port}", "--pg", f"127.0.0.1:{port + 1}"], stdout=log, stderr=log)
    base = f"http://127.0.0.1:{port}"
    env = {**os.environ, "PONDRA_HOME": os.path.join(work, "home"), "GIT_CONFIG_GLOBAL": os.devnull}
    env.pop("PONDRA_ENV", None)

    signed = {}  # (the admin's Authorization, once the test signs in: a server with users answers nobody else)

    def call(method, path, body=None):
        data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        req = urllib.request.Request(base + path, data=data, method=method, headers={"content-type": "application/json", **signed})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                text = r.read()
        except urllib.error.HTTPError as e:
            raise RuntimeError(e.read().decode())
        try:
            return json.loads(text)
        except ValueError:
            return text

    def q(db, sql):
        return call("POST", f"/db/{db}/sql", {"sql": sql})

    def rows(db, sql):
        return [tuple(r.values()) for r in q(db, sql)]

    def refused(db, sql):
        try:
            q(db, sql)
            return ""
        except RuntimeError as e:
            return str(e)

    def pondra(*args, ok=True):
        r = subprocess.run([bin, *args], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
        if ok is not None and (r.returncode == 0) != ok:
            raise RuntimeError(f"pondra {' '.join(args)}: exit {r.returncode}\n{r.stdout}{r.stderr}")
        return r.stdout + r.stderr

    def write(rel, text):
        put(proj, rel, text)

    def git_now():
        return subprocess.run(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=proj, env=env, capture_output=True, text=True).stdout.strip()

    def db_names():
        return [d["name"] for d in call("GET", "/databases")]

    deadline = time.time() + 30
    while True:
        try:
            call("GET", "/databases")
            break
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(0.3)

    os.makedirs(proj)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=proj, env=env, check=True)
    inited = pondra("init")
    with open(os.path.join(proj, "pondra.toml")) as f:
        toml = f.read()
    checks["pondra init: pondra.toml (named after the folder), objects/, migrations/, seeds/, tests/, a .gitignore leaving out /lake/"] = 'name = "sales"' in toml \
        and all(os.path.isdir(os.path.join(proj, d)) for d in ["objects", "migrations", "seeds", "tests"]) and "/lake/" in open(os.path.join(proj, ".gitignore")).read().split()
    kept_test = os.path.join(proj, "tests", "views_kept_from_the_change.sql")
    checks["pondra init: tests/views_kept_from_the_change.sql, the test of views run whole, named in its answer"] = os.path.isfile(kept_test) \
        and "FROM pondra.flows WHERE refresh = 'full' AND moves IS NULL" in open(kept_test).read() and "views_kept_from_the_change.sql" in inited
    base_toml = f'[project]\nname = "sales"\nserver = "{base}"\n\n[env.prod]\nvalues = {{ big = 100 }}\n\n[branch]\nvalues = {{ big = 50 }}\n'
    write("pondra.toml", base_toml)
    write("objects/schemas.sql", "CREATE SCHEMA sales;\n")
    write("objects/sales/orders.sql", "-- every order\nCREATE TABLE sales.orders (\n  id BIGINT,\n  amount DOUBLE\n);\n")
    write("objects/sales/views.sql", "CREATE VIEW sales.big AS SELECT * FROM sales.orders WHERE amount >= $big;\n"
          "CREATE MATERIALIZED VIEW sales.totals AS SELECT id % 2 AS odd, count(*) AS n, sum(amount) AS s FROM sales.orders GROUP BY id % 2;\n"
          "CREATE MATERIALIZED VIEW sales.rollup AS SELECT odd, sum(n) AS n FROM sales.totals GROUP BY odd;\n")
    write("objects/sales/code.sql", "CREATE MACRO sales.double(x) AS x * 2;\n"
          "CREATE PROCEDURE sales.add(n BIGINT) LANGUAGE sql AS $$ INSERT INTO sales.orders VALUES (n, n * 10.0) $$;\n"
          "CREATE TASK sales.nightly SCHEDULE '1 hour' AS CALL sales.add(999);\n")
    write("objects/access.sql", "CREATE ROLE analyst;\nGRANT SELECT ON TABLE sales.orders TO analyst;\n")
    kinds = "CREATE SEQUENCE sales.order_ids START WITH 100;\nCREATE TYPE sales.status AS ENUM ('new', 'paid');\nCREATE INDEX by_id ON sales.orders (id);\n" \
        "CREATE FUNCTION sales.add_one(x BIGINT) RETURNS BIGINT LANGUAGE sql AS 'SELECT x + 1';\n" \
        "CREATE FUNCTION sales.recent(n BIGINT) RETURNS TABLE (id BIGINT) LANGUAGE sql AS $$ SELECT id FROM sales.orders LIMIT n $$;\n"
    write("objects/sales/kinds.sql", kinds)
    write("seeds/001-first-orders.sql", "INSERT INTO sales.orders SELECT x, x * 10.0 FROM generate_series(1, 20) AS s(x);\n")
    write("tests/no_negative.sql", "SELECT * FROM sales.orders WHERE amount < 0\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "first"], cwd=proj, env=env, check=True)

    plan = pondra("plan", "prod")
    checks["pondra plan: each object made, the seed loaded once (a new database), nothing done"] = all(f"+ {k}" in plan for k in ["table", "view", "materialized view", "macro", "procedure", "task", "role", "grant", "sequence", "type", "index", "function"]) \
        and "▶ seed" in plan and "first apply" in plan and refused("prod", "SELECT * FROM sales.orders") != ""
    out = pondra("apply", "prod")
    checks["pondra apply prod: every object made, the seed's rows, the view's value, the tests passed"] = \
        rows("prod", "SELECT count(*) FROM sales.orders") == [(20,)] and rows("prod", "SELECT count(*) FROM sales.big") == [(11,)] \
        and rows("prod", "SELECT sum(n) FROM sales.rollup") == [(20,)] and rows("prod", "SELECT sales.double(21) AS d") == [(42,)] \
        and "✓ tests      2 passed" in out and "apply 1" in out
    d = q("prod", "SELECT id, project, env, commit, status FROM pondra.applies ORDER BY id")
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=proj, env=env, capture_output=True, text=True).stdout.strip()  # (the full id, as the record keeps it)
    checks["pondra.applies: the apply, its project, environment, commit and status"] = [tuple(r.values()) for r in d] == [(1, "sales", "prod", head, "ok")]
    again = pondra("apply", "prod")
    checks["applied again: nothing to change, the seed not loaded again"] = "nothing to change" in again and rows("prod", "SELECT count(*) FROM sales.orders") == [(20,)]
    plans = [pondra("plan", "prod") for _ in range(2)]
    checks["a plan made twice is the same plan (nothing to change)"] = plans[0] == plans[1] and "nothing to change" in plans[0]

    # A column added, a view changed: ALTER TABLE and a replacement.
    write("objects/sales/orders.sql", "CREATE TABLE sales.orders (\n  id BIGINT,\n  amount DOUBLE,\n  channel VARCHAR\n);\n")
    write("objects/sales/views.sql", open(os.path.join(proj, "objects/sales/views.sql")).read().replace("amount >= $big", "amount > $big"))
    plan = pondra("plan", "prod")
    pondra("apply", "prod")
    checks["a column added and a view changed: ADD COLUMN, the view replaced"] = "ADD COLUMN channel text" in plan and "~ view" in plan and "replaced" in plan \
        and rows("prod", "SELECT count(*) FROM sales.big") == [(10,)] and rows("prod", "SELECT count(channel) FROM sales.orders") == [(0,)]
    if not checks["a column added and a view changed: ADD COLUMN, the view replaced"]:
        checks["(added: the plan, big, a row)"] = [plan, rows("prod", "SELECT count(*) FROM sales.big"), refused("prod", "SELECT channel FROM sales.orders")]
    # A column moved outside an apply (11-03 audit M8): the table compared in SQL's order, as SHOW CREATE gives it, and the
    # plan moves it back into the project's (it was refused as a migration, and a project declaring the moved order passed)
    q("prod", "ALTER TABLE sales.orders ALTER COLUMN channel FIRST")
    plan = pondra("plan", "prod")
    pondra("apply", "prod")
    order = [r["column_name"] for r in q("prod", "DESCRIBE sales.orders")][:3]
    checks["a column moved outside an apply: the plan moves it back into the project's order"] = "ALTER COLUMN id FIRST" in plan \
        and "ALTER COLUMN amount AFTER id" in plan and order == ["id", "amount", "channel"] and "nothing to change" in pondra("plan", "prod")
    if not checks["a column moved outside an apply: the plan moves it back into the project's order"]:
        checks["(moved: the plan, the order)"] = [plan, order]
    q("prod", "CREATE OR REPLACE VIEW sales.big AS SELECT * FROM sales.orders")
    plan = pondra("plan", "prod")
    pondra("apply", "prod")
    checks["a view changed outside an apply: shown as drift, put back"] = "changed outside an apply" in plan and rows("prod", "SELECT count(*) FROM sales.big") == [(10,)]

    # A sequence, a type and an index changed: ALTER SEQUENCE keeps its next value, a type's labels grow at
    # the end, an index is made again; a sequence's option taken away, or a label, is refused by name.
    first = rows("prod", "SELECT nextval('sales.order_ids') AS n")
    changed = kinds.replace("START WITH 100", "START WITH 100 INCREMENT BY 5").replace("'paid')", "'paid', 'shipped')").replace("(id);", "(id, channel);")
    write("objects/sales/kinds.sql", changed)
    plan = pondra("plan", "prod")
    pondra("apply", "prod")
    status = str(rows("prod", "SHOW CREATE TYPE sales.status"))
    name = "a sequence, a type and an index changed: ALTER SEQUENCE keeping its next value, a label added at the end, the index made again"
    # The values a node took in its block stay used (as a cache does in Postgres): what follows is past them,
    # never 100 again, and five apart.
    after, index, again = rows("prod", "SELECT nextval('sales.order_ids') AS n"), str(rows("prod", "SHOW CREATE INDEX sales.by_id")), pondra("plan", "prod")
    after += rows("prod", "SELECT nextval('sales.order_ids') AS n")
    checks[name] = "ALTER SEQUENCE" in plan and "ADD VALUE" in plan and first == [(100,)] and after[0][0] > 100 and after[1][0] == after[0][0] + 5 \
        and "'shipped'" in status and "channel" in index and "nothing to change" in again
    if not checks[name]:
        checks["(kinds changed)"] = [plan, first, after, status, index, again]
    write("objects/sales/kinds.sql", changed.replace(" START WITH 100", ""))
    no_start = pondra("plan", "prod", ok=None)
    write("objects/sales/kinds.sql", changed.replace("'new', ", ""))
    no_label = pondra("plan", "prod", ok=None)
    write("objects/sales/kinds.sql", changed)
    checks["…a sequence's option taken away: refused by name"] = "can't take one away" in no_start
    checks["…a type's label taken away: refused by name"] = "labels only grow at the end" in no_label

    # pondra apply local: this machine's own database, the lake in the project's lake/ (where pondra opens its
    # shell), with no server; --watch keeps its node up, and git leaves it out.
    local_log = os.path.join(work, "local.log")
    with open(local_log, "w") as log:
        lw = subprocess.Popen([bin, "apply", "local", "--watch", "--applies", "2"], cwd=proj, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.time() + 120
        while time.time() < deadline and "local: apply" not in open(local_log).read():
            time.sleep(0.5)
        write("objects/sales/local_loop.sql", "CREATE VIEW sales.local_loop AS SELECT count(*) AS n FROM sales.orders;\n")
        code = lw.wait(timeout=120)
    finally:
        if lw.poll() is None:
            lw.kill()
    local_out = open(local_log).read()
    consoles = set(re.findall(r"console: (http://127\.0\.0\.1:\d+)/", local_out))
    name = "pondra apply local --watch --applies 2: the project's lake/ made and applied with no server, a save applied again on the same node (one console), exit 0"
    checks[name] = code == 0 and local_out.count("local: apply") == 2 and os.path.isdir(os.path.join(proj, "lake")) and len(consoles) == 1 \
        and "local" not in db_names()
    if not checks[name]:
        checks["(local)"] = [code, local_out[-800:]]
    os.remove(os.path.join(proj, "objects", "sales", "local_loop.sql"))
    shell = subprocess.run([bin], cwd=proj, env=env, input="SELECT n AS local_rows FROM sales.local_loop;\n", capture_output=True, text=True, timeout=120)
    ignored = subprocess.run(["git", "status", "--porcelain"], cwd=proj, env=env, capture_output=True, text=True).stdout
    checks["…pondra in the project's folder opens that lake (the view saved: the seed's 20 rows), and git leaves lake/ out"] = \
        "local_rows" in shell.stdout and re.search(r"\b20\b", shell.stdout) is not None and "lake" not in ignored
    if not checks["…pondra in the project's folder opens that lake (the view saved: the seed's 20 rows), and git leaves lake/ out"]:
        checks["(shell)"] = [shell.stdout[-400:], shell.stderr[-400:], ignored]

    # A rename is a migration's.
    write("objects/sales/orders.sql", "CREATE TABLE sales.orders (\n  id BIGINT,\n  total DOUBLE,\n  channel VARCHAR\n);\n")
    write("objects/sales/views.sql", open(os.path.join(proj, "objects/sales/views.sql")).read().replace("amount", "total"))
    no = pondra("plan", "prod", ok=False)
    write("tests/no_negative.sql", "SELECT * FROM sales.orders WHERE total < 0\n")
    write("migrations/002-rename.sql", "DROP MATERIALIZED VIEW sales.rollup;\nDROP MATERIALIZED VIEW sales.totals;\nDROP VIEW sales.big;\n"
          "ALTER TABLE sales.orders RENAME COLUMN amount TO total;\n")
    yes = pondra("apply", "prod")
    checks["a renamed column: refused, saying the migration and what reads it; with it, applied, the views made again"] = "refused" in no and "RENAME COLUMN" in no \
        and "materialized view sales.totals" in no and rows("prod", "SELECT sum(total) FROM sales.orders") == [(2100.0,)] \
        and rows("prod", "SELECT s FROM sales.totals ORDER BY odd") == [(1100.0,), (1000.0,)] and rows("prod", "SELECT sum(n) FROM sales.rollup") == [(20,)]
    # A new database made after the rename: made as the files are now, so the rename migration is recorded,
    # not run (the column is total already), and the seed's rows go in.
    shutil.rmtree(os.path.join(proj, "lake"))
    rebuilt = subprocess.run([bin, "apply", "local"], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    summed = subprocess.run([bin], cwd=proj, env=env, input="SELECT sum(total) AS rebuilt_total FROM sales.orders;\n", capture_output=True, text=True, timeout=120)
    name = "a new database made after the rename (apply local, its lake gone): the migration recorded, not run, and the seed's rows loaded"
    checks[name] = rebuilt.returncode == 0 and re.search(r"002-rename\.sql +recorded", rebuilt.stdout) is not None \
        and re.search(r"001-first-orders\.sql +loaded", rebuilt.stdout) is not None and "2100" in summed.stdout
    if not checks[name]:
        checks["(rebuilt)"] = [rebuilt.returncode, rebuilt.stdout[-800:], rebuilt.stderr[-800:], summed.stdout[-300:]]
    write("objects/sales/views.sql", open(os.path.join(proj, "objects/sales/views.sql")).read().replace("sum(total) AS s", "sum(total) AS s, sum(total * 2) AS twice"))
    plan = pondra("plan", "prod")
    missed, reads, over = [], [0], threading.Event()

    def reading():
        while not over.is_set():
            for sql, whole in [("SELECT sum(s) FROM sales.totals", (2100.0,)), ("SELECT sum(n) FROM sales.rollup", (20,))]:
                try:
                    got = rows("prod", sql)
                except RuntimeError as e:
                    got = str(e)
                if got != [whole]:
                    missed.append([sql, got])
            reads[0] += 1

    reader = threading.Thread(target=reading)
    reader.start()
    try:
        pondra("apply", "prod")
    finally:
        over.set()
        reader.join()
    name = "a view changed with one that follows it: the plan says their rows are kept twice until the swap, and a reader never misses one"
    checks[name] = "made beside the old ones, then swapped in together: their rows are kept twice until then (" in plan and reads[0] > 0 and not missed
    if not checks[name]:
        checks["(swapped)"] = [plan[-800:], reads, missed[:3]]
    checks["a materialized view changed: made again from the rows already there, with what follows it (↻)"] = "↻ materialized view sales.totals" in plan.replace("  ", " ") \
        and "sales.rollup" in plan and rows("prod", "SELECT twice FROM sales.totals ORDER BY odd") == [(2200.0,), (2000.0,)] and rows("prod", "SELECT sum(n) FROM sales.rollup") == [(20,)]

    # A migration that ran is never changed: edited, its plan is refused by name. Renamed, it is recorded under its new name and
    # its statements don't run again (the rows prove it: a second run would find no column to rename).
    rename_src = open(os.path.join(proj, "migrations/002-rename.sql")).read()
    write("migrations/002-rename.sql", rename_src.replace("DROP VIEW sales.big;", "DROP VIEW IF EXISTS sales.big;"))
    edited = pondra("plan", "prod", ok=False)
    write("migrations/002-rename.sql", rename_src)
    checks["a migration that ran, edited: its plan refused by name, saying to put its text back"] = \
        "migrations/002-rename.sql was changed after it ran here" in edited
    if not checks["a migration that ran, edited: its plan refused by name, saying to put its text back"]:
        checks["(edited)"] = edited
    os.remove(os.path.join(proj, "migrations/002-rename.sql"))
    write("migrations/002-renamed-orders.sql", rename_src)
    renamed = pondra("plan", "prod")
    applied_renamed = pondra("apply", "prod")
    checks["a migration renamed after it ran: the plan records it under its new name, and its statements don't run again"] = \
        "ran already as 002-rename.sql" in renamed and "recorded under its new name" in renamed and "Error" not in applied_renamed \
        and rows("prod", "SELECT sum(total) FROM sales.orders") == [(2100.0,)]
    if not checks["a migration renamed after it ran: the plan records it under its new name, and its statements don't run again"]:
        checks["(renamed)"] = [renamed, applied_renamed]
    # On prod, a table renamed outside an apply is captured as a migration recorded as run there, numbered after the others. A
    # migration still to run that sorts before it is not refused for it (`captured`): 002a sorts before 003.
    write("objects/sales/tmp.sql", "CREATE TABLE sales.tmp_cap (a INT);\n")
    pondra("apply", "prod")
    q("prod", "ALTER TABLE sales.tmp_cap RENAME TO tmp_cap2")
    write("migrations/002a-pending.sql", "CREATE TABLE sales.pending_mig (x INT);\n")
    cap_prod = pondra("capture", "--env", "prod", "sales.tmp_cap2")
    captured_on_prod = glob.glob(os.path.join(proj, "migrations", "*-rename-tmp_cap2.sql"))
    plan_prod = pondra("plan", "prod")
    checks["a table renamed outside an apply on prod: captured as a migration recorded as run there, and a migration still to run before it isn't refused"] = \
        len(captured_on_prod) == 1 and "recorded as run" in cap_prod and "sorts before" not in plan_prod and "002a-pending.sql" in plan_prod
    if not checks["a table renamed outside an apply on prod: captured as a migration recorded as run there, and a migration still to run before it isn't refused"]:
        checks["(capture on prod)"] = [cap_prod, captured_on_prod, plan_prod]
    os.remove(os.path.join(proj, "migrations/002a-pending.sql"))
    for m in captured_on_prod:
        os.remove(m)
    os.remove(os.path.join(proj, "objects/sales/tmp.sql"))
    q("prod", "DROP TABLE sales.tmp_cap2")

    # A failed test fails the apply; a plan someone applied after is refused.
    write("tests/at_most_ten.sql", "SELECT count(*) FROM sales.orders HAVING count(*) > 10\n")
    failed = pondra("apply", "prod", ok=False)
    last = q("prod", "SELECT status, tests FROM pondra.applies ORDER BY id DESC LIMIT 1")[0]
    checks["a failed test: the apply exits 1, its row says tests failed, and which"] = "1 of 3 failed" in failed and "at_most_ten.sql" in failed and last["status"] == "tests_failed"
    os.remove(os.path.join(proj, "tests/at_most_ten.sql"))
    # A test that writes, first or after a query, or by an EXECUTE, is refused before its first statement runs; one that reads by several passes.
    before = rows("prod", "SELECT count(*), sum(total) FROM sales.orders")
    write("tests/writes.sql", "INSERT INTO sales.orders (id, total) VALUES (900, 5.0); SELECT 1 WHERE false;\n")
    write("tests/writes_after.sql", "SELECT 1 WHERE false; DELETE FROM sales.orders;\n")
    write("tests/writes_prepared.sql", "PREPARE gone AS DELETE FROM sales.orders; EXECUTE gone;\n")
    write("tests/reads_twice.sql", "SET extra_float_digits = 1; SELECT * FROM sales.orders WHERE total < 0;\n")
    wrote = {how: pondra(how, "prod", ok=False) for how in ("test", "apply")}
    said_no = {how: [l for l in out.splitlines() if "a test only reads" in l or "prepared statement that changes" in l] for how, out in wrote.items()}
    for f in ("writes", "writes_after", "writes_prepared", "reads_twice"):
        os.remove(os.path.join(proj, "tests", f + ".sql"))
    checks["a test that writes is refused before it runs, in pondra test and in an apply, and no row changes; one that reads passes"] = \
        all(len(l) == 3 and all(any(f + ".sql" in x for x in l) for f in ("writes", "writes_after", "writes_prepared")) for l in said_no.values()) \
        and all("reads_twice.sql:" not in out for out in wrote.values()) and rows("prod", "SELECT count(*), sum(total) FROM sales.orders") == before
    if not checks["a test that writes is refused before it runs, in pondra test and in an apply, and no row changes; one that reads passes"]:
        checks["(wrote)"] = [said_no, {how: out[-900:] for how, out in wrote.items()}, before]
    # pondra init's test: a view that runs its whole query again as its table changes (ORDER BY … LIMIT) fails it, naming
    # the view and why; a scheduled one that runs whole at each tick is left out; pruned, the tests pass again.
    write("objects/sales/top.sql", "CREATE MATERIALIZED VIEW sales.top3 AS SELECT id, total FROM sales.orders ORDER BY total DESC LIMIT 3;\n"
          "CREATE MATERIALIZED VIEW sales.hourly_big SCHEDULE '1 hour' AS SELECT id, total FROM sales.orders WHERE total > 100;\n")
    whole = pondra("apply", "prod", ok=False)
    failing = next((l for l in whole.splitlines() if "views_kept_from_the_change.sql:" in l), "")  # (its line: the plan's lines name the views too)
    scheduled = rows("prod", "SELECT count(*) FROM pondra.flows WHERE refresh = 'full' AND moves IS NOT NULL")
    os.remove(os.path.join(proj, "objects", "sales", "top.sql"))
    unwhole = pondra("apply", "prod", "--prune")
    name = "pondra init's test: a view run whole (ORDER BY … LIMIT) fails it, by name and why, a scheduled one run whole doesn't; dropped, the tests pass"
    checks[name] = "1 of 2 failed" in whole and "1 rows back" in failing and "top3" in failing and "ORDER BY or LIMIT" in failing \
        and scheduled == [(1,)] and "✓ tests      2 passed" in unwhole and rows("prod", "SELECT count(*) FROM pondra.flows WHERE refresh = 'full'") == [(0,)]
    if not checks[name]:
        checks["(whole)"] = [whole[-800:], scheduled, unwhole[-800:]]
    files = {}
    for root, dirs, names in os.walk(proj):
        dirs[:] = [d for d in dirs if d != "lake"]  # (apply local's lake: rows, not the project's files)
        for n in names:
            rel = os.path.relpath(os.path.join(root, n), proj)
            if n.endswith(".sql") or n == "pondra.toml":
                files[rel.replace(os.sep, "/")] = open(os.path.join(root, n)).read()
    shown = call("POST", "/db/prod/plan", {"files": files, "env": "prod"})["plan"]["id"]
    write("objects/sales/more.sql", "CREATE VIEW sales.small AS SELECT * FROM sales.orders WHERE total < 50;\n")
    pondra("apply", "prod")
    try:
        call("POST", "/db/prod/apply", {"files": files, "env": "prod", "plan": shown})
        stale = ""
    except RuntimeError as e:
        stale = str(e)
    checks["a plan shown before someone else applied: refused, plan again"] = "plan again" in stale

    # Another project can't change this one's objects.
    other = {"pondra.toml": '[project]\nname = "crm"\n', "objects/o.sql": "CREATE VIEW sales.big AS SELECT 1 AS x;\n"}
    p = call("POST", "/db/prod/plan", {"files": other})
    checks["another project declaring this one's view: refused, naming its owner"] = any("project sales's" in r for r in p["plan"]["refused"])

    # A second project in the database: its first apply is new to it, so its seed loads (another project's applies
    # made it look old before), and a materialized view over a topic is one there (it was a table to the plan, and
    # made again, refused, at every apply), so applied again it has nothing to change.
    events = {"pondra.toml": '[project]\nname = "events"\n\n[env.prod]\n', "seeds/001-kinds.sql": "INSERT INTO events.kinds VALUES ('click'), ('view');\n",
              "objects/events.sql": "CREATE SCHEMA events;\nCREATE TABLE events.kinds (k VARCHAR);\n"
              "CREATE MATERIALIZED VIEW events.clicks AS SELECT key, value FROM 'kafka://127.0.0.1:9/clicks';\n"}
    try:
        made, again = [call("POST", "/db/prod/apply", {"files": events, "env": "prod"}) for _ in range(2)]
    except RuntimeError as e:
        made, again = {"error": str(e)}, {}
    second = made.get("ok") is True and rows("prod", "SELECT count(*) FROM events.kinds") == [(2,)] and again.get("ok") is True \
        and again.get("steps") == [] and rows("prod", "SELECT kind FROM pondra.objects WHERE name = 'clicks'") == [("materialized view",)]
    checks["a second project's first apply: its seed loaded; a view over a topic applied again: nothing to change"] = second
    if not second:
        checks["(second project)"] = [made, again]

    # A pipeline or a dashboard in YAML, and a pipeline in Python, come in 1.1: a plan of the folder refuses each by its
    # name, rather than skipping it and then reading it differently in 1.1.
    for rel, words in [("objects/load.py", "pipelines in Python come in 1.1"), ("objects/overview.dashboard.yaml", "pipelines and dashboards in YAML come in 1.1")]:
        write(rel, "")
        said = pondra("plan", "prod", ok=False)
        os.remove(os.path.join(proj, rel))
        checks[f"{rel} in the project: refused by name"] = f"{rel}: {words}" in said

    # Shares and recipients are each database's own: a plan never drops prod's, and a project can't
    # declare them (a branch would carry a partner's grant into dev).
    for sql in ["CREATE SHARE acme", "ALTER SHARE acme ADD TABLE sales.orders", "CREATE RECIPIENT acme_corp", "GRANT SELECT ON SHARE acme TO RECIPIENT acme_corp"]:
        q("prod", sql)
    pruned = pondra("plan", "prod", "--prune")
    try:
        call("POST", "/db/prod/plan", {"files": {**files, "objects/share.sql": "CREATE SHARE acme;\nGRANT SELECT ON SHARE acme TO RECIPIENT acme_corp;\n"}, "env": "prod"})
        declared = ""
    except RuntimeError as e:
        declared = str(e)
    checks["prod's shares and recipients: never in a plan, even pruning; a project declaring one refused by name"] = \
        "acme" not in pruned and "shares and recipients are each environment's" in declared and rows("prod", "SELECT count(*) FROM pondra.shares") == [(1,)]

    # Export, then apply the export into an empty database: it exports the same.
    out_dir = os.path.join(work, "exported")
    pondra("export", out_dir, "--env", "prod")
    exported = {os.path.relpath(os.path.join(r, n), out_dir): open(os.path.join(r, n)).read() for r, _, ns in os.walk(out_dir) for n in ns}
    put(out_dir, "pondra.toml", f'[project]\nname = "copy"\nserver = "{base}"\n\n[env.prod]\nvalues = {{ big = 100 }}\n\n[env.empty]\nvalues = {{ big = 100 }}\n')
    r = subprocess.run([bin, "apply", "empty", "--project", out_dir], env=env, capture_output=True, text=True, timeout=300)
    again = call("GET", "/db/empty/export")
    same = {k: v for k, v in again.items() if k != "pondra.toml"} == {k: v for k, v in exported.items() if k.startswith("objects")}
    checks["pondra export of prod, applied into an empty database, exports the same (no share or recipient)"] = r.returncode == 0 and same and "objects/sales/orders.sql" in exported \
        and not any("acme" in v for v in exported.values())
    if not same:
        checks["(export differs)"] = sorted(set(exported.items()) ^ set(again.items()))[:6]
    # Every kind a project may declare (GET /kinds) went through that export and apply: a new one fails here
    # until the project above declares it. A secret's values are the environment's, never exported; an
    # external table is exported as the view of files it is.
    declarable = {k["kind"] for k in call("GET", "/db/empty/kinds") if k.get("in_project")} - {"secret", "external table"}
    shown = {o["kind"] for o in q("empty", "SELECT kind FROM pondra.objects WHERE lake = 'empty'")}
    checks["every kind a project may declare was exported and applied (GET /kinds' in_project)"] = declarable <= shown
    if not declarable <= shown:
        checks["(kinds not exported)"] = sorted(declarable - shown)

    # On main nothing is named: refused, and the message says what to do. prod is not a branch, and
    # --watch never applies to it.
    no_env = pondra("apply", ok=False)
    checks["pondra apply on main: refused, naming test, prod and pondra branch"] = all(s in no_env for s in ["pondra apply test", "pondra apply prod", "pondra branch"])
    checks["pondra apply prod --watch: refused"] = "not to prod" in pondra("apply", "prod", "--watch", ok=False)
    checks["pondra branch prod: refused, it's an environment"] = "is an environment" in pondra("branch", "prod", ok=False)

    # A name nobody declared is a branch of prod, and says so; its database is dropped again.
    # A name nobody declared, with no Git branch of that name, is no branch: it is refused, naming prod, and makes no database
    prdo = pondra("apply", "prdo", ok=False)
    checks["pondra apply prdo (a name nobody declared, no Git branch): refused, naming prod, and no database prdo made"] = \
        "did you mean prod?" in prdo and "pondra branch prdo" in prdo and "prdo" not in db_names()
    # A misspelt key is refused by name, by `pondra plan` and by the node's POST /plan (the same reader answers both)
    write("pondra.toml", base_toml.replace("[env.prod]\n", "[env.prod]\nprotcted = true\n"))
    typo_plan = pondra("plan", "prod", ok=False)
    try:
        call("POST", "/db/prod/plan", {"files": {"pondra.toml": base_toml.replace("[env.prod]\n", "[env.prod]\nprotcted = true\n")}, "env": "prod"})
        posted = ""
    except RuntimeError as e:
        posted = str(e)
    checks["protcted = true is refused by name: pondra plan, and POST /plan, both say did you mean protected?"] = \
        "did you mean protected?" in typo_plan and "did you mean protected?" in posted
    write("pondra.toml", base_toml)

    # A clone environment: made once from prod and kept; --fresh makes it again.
    write("pondra.toml", base_toml + '\n[env.test]\nclone = "prod"\nvalues = { big = 100 }\n')
    first = pondra("apply", "test")
    q("test", "INSERT INTO sales.orders (id, total, channel) VALUES (500, 5.0, 'web')")
    again = pondra("apply", "test")
    kept = rows("test", "SELECT count(*) FROM sales.orders WHERE id = 500") == [(1,)]
    fresh_out = pondra("apply", "test", "--fresh")
    gone = rows("test", "SELECT count(*) FROM sales.orders WHERE id = 500") == [(0,)]
    checks["pondra apply test with [env.test] clone = \"prod\": made once from prod and kept (a row written there survives a second apply); --fresh makes it again (the row gone)"] = \
        "made from prod" in first and "made from" not in again and kept and "made from prod" in fresh_out and gone
    # A pull request's fresh copy of prod: a migration sorting before one prod ran is refused by name (the copy carries prod's runs,
    # and its base was made just now, so it ran there).
    write("pondra.toml", base_toml + '\n[env.test]\nclone = "prod"\n')
    write("migrations/000-early.sql", "CREATE TABLE sales.early (x INT);\n")
    copy_out = pondra("apply", "test", "--fresh", ok=False)
    os.remove(os.path.join(proj, "migrations/000-early.sql"))
    checks["a migration sorting before one prod ran, on a pull request's fresh copy of prod: its apply refused by name"] = \
        "migrations/000-early.sql sorts before migrations/002-renamed-orders.sql, which ran here already" in copy_out
    if not checks["a migration sorting before one prod ran, on a pull request's fresh copy of prod: its apply refused by name"]:
        checks["(fresh copy)"] = copy_out
    write("pondra.toml", base_toml)

    # The first apply to a database nobody made: a project of its own, whose environment has no clone.
    fresh = os.path.join(work, "fresh")
    put(fresh, "pondra.toml", f'[project]\nname = "fresh"\nserver = "{base}"\n\n[env.fresh_prod]\nvalues = {{ big = 100 }}\n')
    put(fresh, "objects/schemas.sql", "CREATE SCHEMA sales;\n")
    put(fresh, "objects/sales/orders.sql", "CREATE TABLE sales.orders (\n  id BIGINT,\n  amount DOUBLE\n);\n")
    made_out = pondra("apply", "fresh_prod", "--project", fresh)
    checks["pondra apply fresh_prod (no clone, not there yet): a new database on the server, applied, its table there"] = \
        "a new database on" in made_out and "fresh_prod: apply" in made_out and rows("fresh_prod", "SELECT count(*) FROM sales.orders") == [(0,)]

    # A table with rows in prod, for the changes made outside an apply in the branch below.
    write("objects/sales/notes.sql", "CREATE TABLE sales.notes (\n  id BIGINT,\n  body VARCHAR\n);\n")
    pondra("apply", "prod")
    q("prod", "INSERT INTO sales.notes VALUES (1, 'a'), (2, 'b'), (3, 'c')")

    # A skill in prod's workspace that says it uses sales.big (file_uses.rs): a branch is made with it and its uses, and
    # `pondra diff` names it once the branch changes sales.big, below.
    call("PUT", "/db/prod/files/skills/big/SKILL.md", b"---\nname: big-orders\ndescription: Explain the big orders.\nmetadata:\n  upstream: \"sales.big\"\n---\n")
    # A branch: a Git branch and a database of its name, prod as it is; its own view and rows.
    made = pondra("branch", "orders-by-channel")
    checks["pondra branch: a git branch and a database named after it, prod as it is"] = "a branch with prod's data" in made \
        and git_now() == "orders-by-channel" and rows("orders_by_channel", "SELECT sum(n) FROM sales.rollup") == [(20,)]
    write("objects/sales/channels.sql", "CREATE VIEW sales.by_channel AS SELECT channel, count(*) AS n FROM sales.orders GROUP BY channel;\n")
    applied = pondra("apply")
    checks["…applied with no ENV: its view made, its values [branch]'s"] = "orders_by_channel: apply" in applied and rows("orders_by_channel", "SELECT count(*) FROM sales.big") == [(15,)]
    checks["…its task suspended"] = rows("orders_by_channel", "SELECT state FROM pondra.tasks WHERE name = 'sales.nightly'") == [("suspended",)]
    q("orders_by_channel", "INSERT INTO sales.orders VALUES (100, 5.0, 'web')")
    q("orders_by_channel", "DELETE FROM sales.orders WHERE id = 1")
    diff = pondra("diff")
    checks["pondra diff: the branch's new object and its rows apart from prod's"] = "`+` `objects/sales/by_channel.sql`" in diff and "| `sales.orders` | 1 | 0 | 1 |" in diff
    if not checks["pondra diff: the branch's new object and its rows apart from prod's"]:
        checks["(diff)"] = diff
    # Changes made in the database outside an apply (ADR-060 §7): a table renamed, a column renamed in it, a view made,
    # a view changed, and a view with a value (`$big`) changed. `pondra status` lists them with who and when,
    # `pondra capture` writes them into the files (the rename as a migration, recorded as run in this database),
    # and an apply in prod runs that migration.
    q("orders_by_channel", "ALTER TABLE sales.notes RENAME TO memos")
    q("orders_by_channel", "ALTER TABLE sales.memos RENAME COLUMN body TO text")
    q("orders_by_channel", "CREATE VIEW sales.scratch AS SELECT count(*) AS n FROM sales.memos")
    q("orders_by_channel", "CREATE OR REPLACE VIEW sales.by_channel AS SELECT channel, count(*) AS n, sum(total) AS total FROM sales.orders GROUP BY channel")
    q("orders_by_channel", "CREATE OR REPLACE VIEW sales.big AS SELECT * FROM sales.orders WHERE total > 60")
    changed = pondra("diff")
    checks["pondra diff after the branch changed sales.big: prod's skill that says it uses sales.big is listed"] = \
        "Files that use what changed:" in changed and "- `files/skills/big/SKILL.md` uses `sales.big`" in changed
    if not checks["pondra diff after the branch changed sales.big: prod's skill that says it uses sales.big is listed"]:
        checks["(diff files)"] = changed
    deadline = time.time() + 20
    while q("orders_by_channel", "SELECT count(*) AS n FROM pondra.history WHERE statement LIKE '%sales.scratch%'")[0]["n"] == 0 and time.time() < deadline:
        time.sleep(0.5)
    status = pondra("status")
    lines = status.splitlines()
    to_apply = status.split("Changed outside")[0]
    scratch = next((l for l in lines if "? view" in l and "sales.scratch" in l), "")
    checks["pondra status: a table renamed outside an apply with a column renamed (who and when), a view made, a view changed, none of them in what an apply does"] = \
        "memos" not in to_apply and any("↷ table" in l and "sales.notes" in l and "renamed to sales.memos" in l and "body → text" in l for l in lines) \
        and bool(scratch) and re.search(r"· .+, \d{4}-\d\d-\d\d \d\d:\d\d:\d\d", scratch) is not None \
        and any("~ view" in l and "sales.by_channel" in l for l in lines)
    if not checks["pondra status: a table renamed outside an apply with a column renamed (who and when), a view made, a view changed, none of them in what an apply does"]:
        checks["(status)"] = status
    cap = pondra("capture", "sales.memos", "sales.scratch", "sales.by_channel")
    text = lambda rel: open(os.path.join(proj, rel)).read() if os.path.exists(os.path.join(proj, rel)) else ""
    notes, channels = text("objects/sales/notes.sql"), text("objects/sales/channels.sql")
    migrations = glob.glob(os.path.join(proj, "migrations", "*-rename-memos.sql"))
    migration = open(migrations[0]).read() if len(migrations) == 1 else ""
    checks["pondra capture sales.memos sales.scratch sales.by_channel: each written into its file, the rename a migration recorded as run here"] = \
        os.path.exists(os.path.join(proj, "objects/sales/scratch.sql")) and "sales.memos" in notes and "text" in notes and "body" not in notes \
        and "sum(total)" in channels and "RENAME TO memos" in migration and "RENAME COLUMN body TO text" in migration \
        and "recorded as run" in cap and "003-rename-memos.sql" in cap
    if not checks["pondra capture sales.memos sales.scratch sales.by_channel: each written into its file, the rename a migration recorded as run here"]:
        checks["(capture)"] = [cap, notes, channels, migrations]
    big = pondra("capture", "sales.big", ok=False)
    checks["pondra capture sales.big: refused, saying its statement uses $big and to change it by hand"] = "$big" in big and "by hand" in big
    plan = pondra("plan")
    checks["pondra plan after the capture: nothing about notes, memos, scratch, by_channel or their migration; sales.big still changed outside an apply"] = \
        not any(w in plan for w in ["sales.notes", "sales.memos", "sales.scratch", "sales.by_channel", "rename-memos"]) and "sales.big" in plan and "changed outside an apply" in plan
    if not checks["pondra plan after the capture: nothing about notes, memos, scratch, by_channel or their migration; sales.big still changed outside an apply"]:
        checks["(plan)"] = plan
    applied = pondra("apply", "prod", ok=None)
    checks["pondra apply prod: the migration runs there, the rows renamed, the view made on the new name"] = "Error:" not in applied \
        and rows("prod", "SELECT count(*), min(text) FROM sales.memos") == [(3, "a")] and rows("prod", "SELECT n FROM sales.scratch") == [(3,)]
    # A view made here and captured, then a view dropped here: `pondra status` says it was dropped outside an apply.
    # The view must be in an apply first (what an apply made is what status compares with), which also puts
    # sales.big's drift back.
    q("orders_by_channel", "CREATE VIEW sales.gone_soon AS SELECT 1 AS x")
    every = pondra("capture", ok=False)
    checks["pondra capture (no name): the view made here written into its file; sales.big refused by name"] = \
        os.path.exists(os.path.join(proj, "objects/sales/gone_soon.sql")) and "sales.big" in every and "$big" in every
    pondra("apply")
    q("orders_by_channel", "DROP VIEW sales.gone_soon")
    gone = pondra("status")
    checks["pondra status: a view dropped outside an apply shown as dropped, and pondra capture sales.gone_soon removes its file"] = \
        any("+ view" in l and "sales.gone_soon" in l and "dropped outside an apply" in l for l in gone.splitlines())
    pondra("capture", "sales.gone_soon")
    checks["…its file is gone: nothing else in it"] = not os.path.exists(os.path.join(proj, "objects/sales/gone_soon.sql"))
    if not checks["pondra status: a view dropped outside an apply shown as dropped, and pondra capture sales.gone_soon removes its file"]:
        checks["(dropped)"] = gone
    # A column added to a table under its own name: listed (the plan's refusal said instead), and once captured, gone
    # from the status.
    q("orders_by_channel", "ALTER TABLE sales.memos ADD COLUMN tag VARCHAR")
    added = pondra("status")
    pondra("capture", "sales.memos")
    clean = pondra("status")
    checks["pondra status: a column added outside an apply listed, not refused; captured, nothing about the table"] = \
        any("~ table" in l and "sales.memos" in l and "added tag" in l for l in added.splitlines()) and "refused" not in added \
        and "sales.memos" not in clean and "tag" in text("objects/sales/notes.sql")
    if not checks["pondra status: a column added outside an apply listed, not refused; captured, nothing about the table"]:
        checks["(added)"] = [added, clean]
    os.remove(os.path.join(proj, "objects/sales/channels.sql"))

    # A second branch, then the list: * on the current git branch's database.
    pondra("branch", "returns-report")
    listing = pondra("branch")
    checks["pondra branch with no name: the branches, * on the current one"] = "* returns_report" in listing and "  orders_by_channel" in listing \
        and "from prod" in listing and "no branches yet" not in listing
    subprocess.run(["git", "switch", "-q", "orders-by-channel"], cwd=proj, env=env, check=True)
    dropped = pondra("branch", "-d", "orders-by-channel")
    checks["pondra branch -d: its database dropped; its git branch stays while it is checked out, and the output says so"] = \
        "orders_by_channel" not in db_names() and "its database dropped" in dropped and "the git branch stays" in dropped
    subprocess.run(["git", "switch", "-q", "main"], cwd=proj, env=env, check=True)
    dropped = pondra("branch", "-d", "returns-report")
    checks["pondra branch -d: a merged git branch goes with its database"] = "and its git branch" in dropped and "returns_report" not in db_names() \
        and subprocess.run(["git", "rev-parse", "--verify", "--quiet", "refs/heads/returns-report"], cwd=proj, env=env).returncode != 0

    # pondra switch: a branch that exists is checked out with its database made; one that doesn't is refused.
    subprocess.run(["git", "branch", "other"], cwd=proj, env=env, check=True)
    was_there = "other" in db_names()
    switched = pondra("switch", "other")
    checks["pondra switch to a branch that exists: git's branch is the current one, its database made if it was missing"] = \
        not was_there and "other: switched to it" in switched and "made from prod" in switched and "next: pondra apply" in switched \
        and git_now() == "other" and "other" in db_names()
    nope = pondra("switch", "nobody-yet", ok=False)
    checks["pondra switch to a branch that doesn't exist: refused, saying pondra branch"] = "pondra branch nobody-yet" in nope and git_now() == "other"
    # A branch only origin has (a bare clone of this project as origin): switched to, git's branch tracking origin's, its database made.
    origin = os.path.join(work, "origin.git")
    subprocess.run(["git", "clone", "-q", "--bare", proj, origin], cwd=work, env=env, check=True)
    subprocess.run(["git", "remote", "add", "origin", origin], cwd=proj, env=env, check=True)
    subprocess.run(["git", "branch", "theirs"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "push", "-q", "origin", "theirs"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "branch", "-D", "theirs"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "update-ref", "-d", "refs/remotes/origin/theirs"], cwd=proj, env=env, check=True)
    from_origin = pondra("switch", "theirs")
    tracking = subprocess.run(["git", "rev-parse", "--abbrev-ref", "theirs@{upstream}"], cwd=proj, env=env, capture_output=True, text=True).stdout.strip()
    checks["pondra switch to a branch only origin has: switched to it, the first line says origin's, git tracks origin's, its database made"] = \
        "theirs (origin's branch): switched to it" in from_origin and git_now() == "theirs" and tracking == "origin/theirs" and "theirs" in db_names()
    if not checks["pondra switch to a branch only origin has: switched to it, the first line says origin's, git tracks origin's, its database made"]:
        checks["(origin's branch)"] = from_origin
    subprocess.run(["git", "switch", "-q", "main"], cwd=proj, env=env, check=True)
    pondra("branch", "-d", "theirs")  # (cleanup: its database and git branch, then origin)
    subprocess.run(["git", "remote", "remove", "origin"], cwd=proj, env=env, check=True)
    on_main = pondra("switch", "main")
    checks["pondra switch main: git's main line, no database made, the environments named"] = \
        git_now() == "main" and "pondra apply test or pondra apply prod" in on_main and "main" not in db_names()
    pondra("branch", "-d", "other")  # (cleanup: its database and git branch)
    # CALL plan and apply on a project kept in the workspace.
    for rel, text in files.items():
        call("PUT", f"/db/prod/files/projects/sales/{rel}", text.encode())
    call("PUT", "/db/prod/files/projects/sales/objects/sales/more.sql", b"CREATE VIEW sales.small AS SELECT * FROM sales.orders WHERE total < 30;\n")
    planned = q("prod", "CALL plan('projects/sales', env => 'prod')")
    applied = q("prod", "CALL apply('projects/sales', env => 'prod', test => true)")
    checks["CALL plan and CALL apply on a project in the workspace: its rows, then done"] = any(r["name"] == "sales.small" and r["mark"] == "~" and r["change"] == "replace" for r in planned) \
        and any(r["name"] == "sales.small" for r in applied) and rows("prod", "SELECT count(*) FROM sales.small") == [(2,)]
    # (the folder keeps its stored name, files/.deploys/: a path the database has, not a word of the command)
    checks["each apply's files are kept, out of files()"] = call("GET", "/db/prod/files/.deploys/1/pondra.toml") is not None \
        and not any(".deploys" in r["path"] for r in q("prod", "SELECT path FROM files()"))
    # A folder that isn't a Git folder has no commit to give: CALL apply with one is refused, naming git_checkout.
    no_git = refused("prod", "CALL apply('projects/sales', env => 'prod', commit => 'abcdef0')")
    checks["CALL apply with commit => 'abcdef0' on a folder that isn't a Git folder: refused, naming git_checkout"] = "git_checkout" in no_git and "isn't one" in no_git
    if not checks["CALL apply with commit => 'abcdef0' on a folder that isn't a Git folder: refused, naming git_checkout"]:
        checks["(commit => on a plain folder)"] = no_git

    # The Python and JavaScript clients' plan and apply of a project folder on this machine, as `pondra apply` does:
    # Python makes it, JavaScript finds nothing to change, then applies a view added to the folder.
    clients_checks(base, work, checks)

    # pondra apply --watch: each save is applied and tested, on the git branch's database.
    subprocess.run(["git", "switch", "-q", "-c", "dev-loop"], cwd=proj, env=env, check=True)
    dev_log = os.path.join(work, "dev.log")
    with open(dev_log, "w") as log:
        dev = subprocess.Popen([bin, "apply", "--watch", "--applies", "2"], cwd=proj, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.time() + 120
        while time.time() < deadline and not ("dev_loop: apply" in open(dev_log).read() and "dev_loop" in db_names()):
            time.sleep(0.5)
        write("objects/sales/dev_loop.sql", "CREATE VIEW sales.dev_loop AS SELECT count(*) AS n FROM sales.orders;\n")
        code = dev.wait(timeout=120)
    finally:
        if dev.poll() is None:
            dev.kill()
    dev_out = open(dev_log).read()
    checks["pondra apply --watch --applies 2 on git branch dev-loop: its database made and applied, a save applied again (timed), exit 0"] = \
        code == 0 and dev_out.count("dev_loop: apply") == 2 and re.search(r"\d\d:\d\d:\d\d changed: objects/sales/dev_loop.sql", dev_out) is not None
    if not checks["pondra apply --watch --applies 2 on git branch dev-loop: its database made and applied, a save applied again (timed), exit 0"]:
        checks["(dev)"] = [code, dev_out[-800:]]
    checks["…the view saved is answered by the branch"] = rows("dev_loop", "SELECT n FROM sales.dev_loop") == [(20,)]
    os.remove(os.path.join(proj, "objects", "sales", "dev_loop.sql"))
    pondra("branch", "-d", "dev-loop")  # (checked out: its git branch stays)
    subprocess.run(["git", "switch", "-q", "main"], cwd=proj, env=env, check=True)

    # The developer's day: `pondra ci init` sets CI up. It makes users and grants on the server, so an admin signs
    # in first. Once a user has a token the server answers nobody anonymously, so every call from here carries the
    # admin's token. gh is a stand-in that logs what it is asked, and what it is given on standard input.
    q("prod", "CREATE USER root SUPERUSER")
    root_token = q("prod", "CREATE TOKEN cli FOR USER root")["token"]
    signed["Authorization"] = f"Bearer {root_token}"
    pondra("login", "--token", root_token)
    fake_gh = os.path.join(work, "fake-gh")
    put(fake_gh, "gh", FAKE_GH.replace("@PYTHON@", sys.executable))
    os.chmod(os.path.join(fake_gh, "gh"), 0o755)
    env["PATH"] = fake_gh + os.pathsep + env["PATH"]
    env["FAKE_GH_LOG"] = os.path.join(work, "gh.jsonl")
    wf_path = os.path.join(proj, ".github", "workflows", "pondra-sales.yml")

    def gh_calls():
        path = env["FAKE_GH_LOG"]
        return [json.loads(line) for line in open(path)] if os.path.exists(path) else []

    def given(*args):
        """What gh was given on standard input for the last call with these arguments (None: no such call)."""
        got = [c["stdin"] for c in gh_calls() if c["args"] == list(args)]
        return got[-1] if got else None

    def whoami(tok, db="prod"):
        """Whose token this is on a database (prod's, by default): its user's name, or the HTTP status it is refused with."""
        req = urllib.request.Request(f"{base}/db/{db}/whoami", headers={"Authorization": f"Bearer {tok}"})
        try:
            return json.load(urllib.request.urlopen(req, timeout=60)).get("user")
        except urllib.error.HTTPError as e:
            return e.code

    # [env.test] on the branches' server. Its CI user is ci_test_sales, not the pull requests' ci_pr_sales: that token is in
    # every pull request's job, and the user that makes test owns it.
    ci_toml = open(os.path.join(proj, "pondra.toml")).read()
    write("pondra.toml", ci_toml + '\n[env.test]\nclone = "prod"\nvalues = { big = 100 }\n')
    # (test was made above, before root existed: it has no users, so it is open, and no one but a superuser can be its
    # first user. CI makes test itself, from prod with test's own token, as the merge below does: it is dropped first.)
    q("prod", "DROP DATABASE test PURGE")
    pondra("ci", "init")
    ours = open(wf_path).read()
    jobs = yaml.safe_load(ours)["jobs"]  # (PyYAML reads the key `on` as True: the jobs are read under `jobs`)
    checks["pondra ci init: the workflow pondra-sales.yml written, with a test job (pondra.toml has [env.test]) and prod after it, in sales-test and sales-prod"] = \
        set(jobs) == {"pull-request", "closed", "test", "prod"} and jobs["test"]["env"]["PONDRA_TOKEN"] == "${{ secrets.PONDRA_TEST_TOKEN }}" \
        and jobs["test"].get("environment") == "sales-test" and jobs["prod"].get("needs") == "test" and jobs["prod"]["environment"] == "sales-prod"
    checks["pondra ci init: the test job's release step writes waiting=true to GITHUB_OUTPUT, and prod's if waits while test waits (its needs.test.outputs.waiting)"] = \
        jobs["test"]["outputs"]["waiting"] == "${{ steps.release.outputs.waiting }}" and any(s.get("id") == "release" for s in jobs["test"]["steps"]) \
        and "pondra ci release test" in runs(jobs["test"]) and "needs.test.outputs.waiting != 'true'" in jobs["prod"]["if"]
    pr_runs, closed_runs = runs(jobs["pull-request"]), runs(jobs["closed"])
    checks["pondra ci init: a pull request's job runs `pondra ci pull-request N` with pull-requests: write and GH_TOKEN; closed runs it with --closed (no BRANCH env)"] = \
        "pondra ci pull-request ${{ github.event.number }}" in pr_runs and jobs["pull-request"]["permissions"] == {"contents": "read", "pull-requests": "write"} \
        and jobs["pull-request"]["env"].get("GH_TOKEN") == "${{ github.token }}" and "BRANCH" not in jobs["closed"]["env"] \
        and "pondra ci pull-request ${{ github.event.number }} --closed" in closed_runs
    checks["pondra ci init: prod applies with PONDRA_PROD_TOKEN; the pull request with the project's PONDRA_DEV_TOKEN_SALES"] = \
        jobs["prod"]["env"]["PONDRA_TOKEN"] == "${{ secrets.PONDRA_PROD_TOKEN }}" and jobs["pull-request"]["env"]["PONDRA_TOKEN"] == "${{ secrets.PONDRA_DEV_TOKEN_SALES }}" \
        and "pondra ci release prod" in runs(jobs["prod"])
    checks["pondra ci init: prod is protected in pondra.toml, under [env.prod]"] = \
        tomllib.loads(open(os.path.join(proj, "pondra.toml")).read()).get("env", {}).get("prod", {}).get("protected") is True
    granted = [(g, p.upper(), k, n) for g, p, k, n in rows("prod", "SELECT grantee, privilege, on_kind, coalesce(on_name, '') AS on_name FROM pondra.grants")]
    # (ci_pr_sales may clone the schemas the project names, on prod, where its branches are made: CLONE ON SCHEMA, not the database, C)
    checks["pondra ci init: ci_pr_sales, ci_test_sales and ci_prod_sales made on prod: CLONE on the schemas the project names for ci_pr_sales (not the database), CLONE on the database for test's, each with SELECT on the same (a clone's rows go by it, ADR-162), and APPLY for prod's (pondra.grants)"] = \
        ("ci_pr_sales", "SELECT", "schema", "sales") in granted and ("ci_pr_sales", "SELECT", "schema", "public") in granted and ("ci_test_sales", "SELECT", "lake", "") in [(g, p, k, n or "") for g, p, k, n in granted] and \
        ("ci_pr_sales", "CLONE", "schema", "sales") in granted and ("ci_pr_sales", "CLONE", "schema", "public") in granted \
        and ("ci_pr_sales", "CLONE", "database", "prod") not in granted \
        and ("ci_test_sales", "CLONE", "database", "prod") in granted and ("ci_prod_sales", "APPLY", "database", "prod") in granted
    dev_tok = given("secret", "set", "PONDRA_DEV_TOKEN_SALES")
    # (where a pull request could read it, a repository secret, before 12-03: the checks below run with it then, to fail)
    test_tok = given("secret", "set", "PONDRA_TEST_TOKEN", "--env", "sales-test") or given("secret", "set", "PONDRA_TEST_TOKEN")
    prod_tok = given("secret", "set", "PONDRA_PROD_TOKEN", "--env", "sales-prod")
    checks["pondra ci init: the repository's one secret is PONDRA_DEV_TOKEN_SALES; PONDRA_TEST_TOKEN is test's environment's (sales-test) and PONDRA_PROD_TOKEN prod's (sales-prod), each a pt_ token of its own on standard input"] = \
        all(t and t.startswith("pt_") for t in (dev_tok, test_tok, prod_tok)) and len({dev_tok, test_tok, prod_tok}) == 3 \
        and given("secret", "set", "PONDRA_TEST_TOKEN") is None and given("secret", "set", "PONDRA_TEST_TOKEN", "--env", "sales-test") == test_tok
    checks["pondra ci init: no token in gh's arguments (they go on standard input, where ps can't see them)"] = \
        not any("pt_" in a for c in gh_calls() for a in c["args"])
    env_put = {c["args"][3]: json.loads(c["stdin"]) for c in gh_calls() if c["args"][:3] == ["api", "-X", "PUT"]}
    main_only = {"protected_branches": False, "custom_branch_policies": True}
    checks["pondra ci init: the sales-test and sales-prod environments set through gh for jobs of main alone, prod reviewed by gh's user (id 42), the bodies on standard input"] = \
        env_put == {"repos/acme/sales/environments/sales-test": {"deployment_branch_policy": main_only},
                    "repos/acme/sales/environments/sales-prod": {"deployment_branch_policy": main_only, "reviewers": [{"type": "User", "id": 42}]}} \
        and all(json.loads(given("api", "-X", "POST", f"repos/acme/sales/environments/{e}/deployment-branch-policies", "--input", "-") or "{}")
                == {"name": "main", "type": "branch"} for e in ("sales-test", "sales-prod"))
    checks["pondra ci init: the tokens work: PONDRA_DEV_TOKEN_SALES is ci_pr_sales on prod, PONDRA_TEST_TOKEN ci_test_sales, PONDRA_PROD_TOKEN ci_prod_sales"] = \
        whoami(dev_tok) == "ci_pr_sales" and whoami(test_tok) == "ci_test_sales" and whoami(prod_tok) == "ci_prod_sales"

    # What a merge's job does: test made from prod with test's token. A pull request's job holds the pull requests' token
    # alone, and with it test can't be made again, dropped or written: test is ci_test_sales's.
    as_ci = lambda tok, *args: subprocess.run([bin, *args], cwd=proj, env={**env, "PONDRA_TOKEN": tok}, capture_output=True, text=True, timeout=300)
    merged = as_ci(test_tok, "apply", "test")
    owner = rows("prod", "SELECT owner FROM pondra.databases WHERE name = 'test'")
    by_pr = as_ci(dev_tok, "apply", "test", "--fresh")
    checks["pondra ci init: test is made by test's token and owned by ci_test_sales; a pull request's token (ci_pr_sales) can't make it again"] = \
        merged.returncode == 0 and owner == [("ci_test_sales",)] and by_pr.returncode != 0 and "test" in db_names()
    if not checks["pondra ci init: test is made by test's token and owned by ci_test_sales; a pull request's token (ci_pr_sales) can't make it again"]:
        print(f"test by CI: {merged.returncode} {merged.stdout}{merged.stderr} owner {owner}; by a pull request: {by_pr.returncode} {by_pr.stdout}{by_pr.stderr}", file=sys.stderr)

    # Again, with no --rotate: the workflow is kept as it was, and every user keeps the token it has, so nothing is set in
    # GitHub and the first tokens still work: `pondra apply test` signs in with the first one.
    again = pondra("ci", "init")
    checks["pondra ci init again: the workflow kept as it was, each user keeps its token (said), and GitHub's secrets are not set again"] = \
        "pondra-sales.yml (as it was)" in again and "ci_pr_sales keeps its token (pondra ci init --rotate makes new ones)" in again \
        and "ci_test_sales keeps its token" in again and given("secret", "set", "PONDRA_DEV_TOKEN_SALES") == dev_tok \
        and given("secret", "set", "PONDRA_TEST_TOKEN", "--env", "sales-test") == test_tok and whoami(dev_tok) == "ci_pr_sales"
    checks["pondra ci init twice, then pondra apply test still signs in with the first test token (exit 0)"] = as_ci(test_tok, "apply", "test").returncode == 0

    # --rotate makes new tokens for every user and sets them: the ones before are refused, the new ones work on prod. A test
    # there holds the copy of the token it was cloned with, so the new one is refused there until an admin drops test; then
    # CI's next run makes it again, with the new token.
    rotated = pondra("ci", "init", "--rotate")
    dev_rot, test_rot, prod_rot = (given("secret", "set", "PONDRA_DEV_TOKEN_SALES"), given("secret", "set", "PONDRA_TEST_TOKEN", "--env", "sales-test"),
                                   given("secret", "set", "PONDRA_PROD_TOKEN", "--env", "sales-prod"))
    checks["pondra ci init --rotate: new tokens for the users and GitHub's secrets; the ones before are refused, the new ones work on prod"] = \
        len({dev_rot, test_rot, prod_rot}) == 3 and dev_rot != dev_tok and isinstance(whoami(dev_tok), int) and whoami(dev_rot) == "ci_pr_sales" \
        and whoami(test_rot) == "ci_test_sales" and whoami(prod_rot) == "ci_prod_sales"
    checks["pondra ci init --rotate, with test there: test keeps the token it was made with (said), and CI's sign-in there is refused until it is dropped"] = \
        "• test keeps the token it was made with: an admin runs DROP DATABASE test" in rotated and "test" in db_names() \
        and as_ci(test_rot, "apply", "test").returncode != 0
    q("prod", "DROP DATABASE test PURGE")   # (an admin's drop: CI's next run makes test again, with the new token)
    checks["after the drop, CI's next apply makes test with the new token, owned by ci_test_sales (exit 0)"] = \
        as_ci(test_rot, "apply", "test").returncode == 0 and rows("prod", "SELECT owner FROM pondra.databases WHERE name = 'test'") == [("ci_test_sales",)]

    # A workflow that differs is kept and said so; --force writes ours. The workflow of before (pondra.yml) is named
    # and left (both would run).
    write(".github/workflows/pondra-sales.yml", "# mine\n" + ours)
    write(".github/workflows/pondra.yml", "# an old one, by hand\n")
    differs = pondra("ci", "init")
    kept = "• kept .github/workflows/pondra-sales.yml: yours differs (--force writes ours)" in differs and open(wf_path).read() == "# mine\n" + ours \
        and "• .github/workflows/pondra.yml is from before the workflow carried the project's name: both would run" in differs \
        and given("secret", "set", "PONDRA_DEV_TOKEN_SALES") == dev_rot
    pondra("ci", "init", "--force")
    checks["pondra ci init: a workflow that differs is kept and said so, pondra.yml is said to be there too; --force writes ours"] = \
        kept and open(wf_path).read() == ours
    os.remove(os.path.join(proj, ".github", "workflows", "pondra.yml"))

    # Without gh (a PATH with git alone): the values are printed once, the environment step in words, and they work.
    calls_before = len(gh_calls())
    nogh = os.path.join(work, "no-gh")
    os.makedirs(nogh, exist_ok=True)
    os.symlink(shutil.which("git"), os.path.join(nogh, "git"))
    with_gh, env["PATH"] = env["PATH"], nogh
    try:
        no_gh = pondra("ci", "init", "--rotate")
    finally:
        env["PATH"] = with_gh
    printed = dict(re.findall(r"(PONDRA_[A-Z_]+)=(pt_\S+)", no_gh))
    checks["pondra ci init without gh: the secrets printed once, the environment step in words, and the printed tokens work"] = \
        no_gh.count("PONDRA_DEV_TOKEN_SALES=") == 1 and "• add these to GitHub (shown once):" in no_gh and "Settings → Environments → sales-test, → sales-prod" in no_gh \
        and "limited to the main branch" in no_gh and len(gh_calls()) == calls_before and whoami(printed.get("PONDRA_DEV_TOKEN_SALES", "")) == "ci_pr_sales" \
        and whoami(printed.get("PONDRA_TEST_TOKEN", "")) == "ci_test_sales" and whoami(printed.get("PONDRA_PROD_TOKEN", "")) == "ci_prod_sales"

    # What GitHub offers is asked before anything changes (T8). Each run below sets the stand-in's answers in env.
    def ci_run(*args, ok=True, **fake):
        before, kept = len(gh_calls()), {k: env.get(k) for k in fake}
        env.update(fake)
        try:
            out = pondra("ci", "init", *args, ok=ok)
        finally:
            for k, v in kept.items():
                env.pop(k) if v is None else env.update({k: v})
        return out, gh_calls()[before:]

    def env_puts(calls):
        return {c["args"][3].rsplit("/", 1)[1]: json.loads(c["stdin"]) for c in calls if c["args"][:3] == ["api", "-X", "PUT"]}

    # A private repository on GitHub Free has no environments: nothing goes where a pull request's job could read it;
    # test's and prod's tokens are printed once, not made and lost, and they work.
    free, calls = ci_run("--rotate", FAKE_GH_REPO="true User acme", FAKE_GH_PLAN="free")
    unplaced = dict(re.findall(r"(PONDRA_[A-Z_]+)=(pt_\S+)", free))
    checks["pondra ci init, a private repository on GitHub Free: no environment or environment secret set, test's and prod's tokens printed once and working, the dev token stored, said why"] = \
        env_puts(calls) == {} and not any("--env" in c["args"] for c in calls) and sorted(unplaced) == ["PONDRA_PROD_TOKEN", "PONDRA_TEST_TOKEN"] \
        and "• not set up in GitHub: environments: GitHub Free keeps them for public repositories" in free \
        and any(c["args"] == ["secret", "set", "PONDRA_DEV_TOKEN_SALES"] for c in calls) \
        and whoami(unplaced.get("PONDRA_TEST_TOKEN", "")) == "ci_test_sales" and whoami(unplaced.get("PONDRA_PROD_TOKEN", "")) == "ci_prod_sales"

    # Team (private): environments for main alone, but no required reviewers to set: prod's goes without, said so.
    team_plan, calls = ci_run("--rotate", FAKE_GH_REPO="true Organization acme", FAKE_GH_PLAN="team")
    checks["pondra ci init, a private repository on GitHub Team: test and prod for main alone, prod without required reviewers (not offered), said so"] = \
        env_puts(calls) == {"sales-test": {"deployment_branch_policy": main_only}, "sales-prod": {"deployment_branch_policy": main_only}} \
        and "• not set up in GitHub: prod's required reviewers: GitHub Team keeps them" in team_plan \
        and given("secret", "set", "PONDRA_PROD_TOKEN", "--env", "sales-prod").startswith("pt_")

    # --approvers names a team (T11); with two who can push, whoever started prod's job can't approve it.
    _, calls = ci_run("--approvers", "acme/release", FAKE_GH_WRITERS="2")
    checks["pondra ci init --approvers acme/release, two who can push: prod reviewed by the team (id 7), not by whoever started its job"] = \
        env_puts(calls).get("sales-prod") == {"deployment_branch_policy": main_only, "reviewers": [{"type": "Team", "id": 7}], "prevent_self_review": True}

    # A team gh can't see is refused before anything changes: the tokens from before still work, none is set.
    dev_before = given("secret", "set", "PONDRA_DEV_TOKEN_SALES")
    nobody, calls = ci_run("--approvers", "acme/nobody", ok=False)
    checks["pondra ci init --approvers acme/nobody: refused before anything changes (no token rotated or set)"] = \
        "--approvers acme/nobody" in nobody and not any(c["args"][:2] == ["secret", "set"] for c in calls) and whoami(dev_before) == "ci_pr_sales"

    # Another host (T10): no GitHub file or call; the jobs and the secrets in the host's own words, and the tokens work.
    other, calls = ci_run("--rotate", "--host", "none")
    printed = dict(re.findall(r"(PONDRA_[A-Z_]+)=(pt_\S+)", other))
    checks["pondra ci init --host none: gh not called, no CI file written and its jobs said, the secrets printed once and working"] = \
        calls == [] and "• no CI file written (not GitHub)" in other and "• store these as your CI's secrets (shown once):" in other \
        and "add these to GitHub" not in other and whoami(printed.get("PONDRA_DEV_TOKEN_SALES", "")) == "ci_pr_sales" \
        and whoami(printed.get("PONDRA_TEST_TOKEN", "")) == "ci_test_sales" and whoami(printed.get("PONDRA_PROD_TOKEN", "")) == "ci_prod_sales"

    # A protected stage besides prod (E6): its CI user is given APPLY on it, as ci_prod is on prod (test is there, and knows its user).
    toml_now = open(os.path.join(proj, "pondra.toml")).read()
    write("pondra.toml", toml_now.replace('[env.test]\nclone = "prod"\n', '[env.test]\nclone = "prod"\nprotected = true\n'))
    ci_run()
    on_test = [(g, p.upper(), k, n) for g, p, k, n in rows("test", "SELECT grantee, privilege, on_kind, coalesce(on_name, '') AS on_name FROM pondra.grants")]
    on_prod = [(g, p.upper(), k, n) for g, p, k, n in rows("prod", "SELECT grantee, privilege, on_kind, coalesce(on_name, '') AS on_name FROM pondra.grants")]
    checks["pondra ci init, test protected: ci_test_sales given APPLY on test (test's own grants), as ci_prod_sales on prod"] = \
        ("ci_test_sales", "APPLY", "database", "test") in on_test and ("ci_prod_sales", "APPLY", "database", "prod") in on_prod
    write("pondra.toml", toml_now)

    # `pondra ci pull-request` and `pondra ci release` (ADR-204), run as GitHub's jobs run them: the pull request's token, GitHub's
    # variables and files, and the stand-in answering the comments. Another bot's comment with the same marker is left alone.
    comments_file = os.path.join(work, "gh-comments.json")
    json.dump([{"id": 7, "login": "other-bot[bot]", "body": "<!-- pondra:sales -->\nnot ours"}], open(comments_file, "w"))
    env["FAKE_GH_COMMENTS"] = comments_file
    dev_now, prod_now = printed["PONDRA_DEV_TOKEN_SALES"], printed["PONDRA_PROD_TOKEN"]  # (the last rotation's)
    summaries = []

    def job(tok, *args):
        """`pondra ci …` as a GitHub job runs it: its token, GitHub's variables, and its event, summary and output files."""
        n = len(summaries)
        event, summary, output = (os.path.join(work, f"job-{n}-{name}") for name in ("event.json", "summary.md", "output.txt"))
        json.dump({"number": 12}, open(event, "w"))
        summaries.append(summary)
        ghenv = {**env, "PONDRA_TOKEN": tok, "GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "acme/sales", "GITHUB_EVENT_PATH": event,
                 "GITHUB_STEP_SUMMARY": summary, "GITHUB_OUTPUT": output}
        return subprocess.run([bin, *args], cwd=proj, env=ghenv, capture_output=True, text=True, timeout=300)

    def ours():
        """The comments github-actions[bot] holds, as the stand-in has them now."""
        return [c for c in json.load(open(comments_file)) if c["login"] == "github-actions[bot]"]

    def posts_to_issues():
        return sum(1 for c in gh_calls() if c["args"][:3] == ["api", "-X", "POST"] and "/issues/" in c["args"][3])

    # The pull request's job: pr-12 made from prod with the project applied and tested. sales.big's definition changes here, so
    # its rows are compared; the file is put back after the checks.
    views = os.path.join(proj, "objects/sales/views.sql")
    views_before = open(views).read()
    write("objects/sales/views.sql", re.sub(r"CREATE VIEW sales\.big AS .*?;", "CREATE VIEW sales.big AS SELECT * FROM sales.orders WHERE total > 150;",
                                            views_before, count=1, flags=re.S))
    first = job(dev_now, "ci", "pull-request", "12")
    body = ours()[0]["body"] if ours() else ""
    summary = open(summaries[0]).read() if os.path.exists(summaries[0]) else ""
    checks["pondra ci pull-request 12, run as a pull request's job runs it: exit 0; one comment by github-actions[bot], POSTed, its first line the marker, with the steps' seconds, the tests passed and sales.big's rows; the same report in the job's summary; another bot's comment with the marker left alone"] = \
        first.returncode == 0 and len(ours()) == 1 and body.startswith("<!-- pondra:sales -->\n") and "seconds" in body and "tests passed" in body \
        and "sales.big" in body and "<!-- pondra:sales -->" in summary \
        and next(c for c in json.load(open(comments_file)) if c["id"] == 7)["body"] == "<!-- pondra:sales -->\nnot ours" \
        and any(c["args"][:4] == ["api", "-X", "POST", "repos/acme/sales/issues/12/comments"] for c in gh_calls())
    if not checks["pondra ci pull-request 12, run as a pull request's job runs it: exit 0; one comment by github-actions[bot], POSTed, its first line the marker, with the steps' seconds, the tests passed and sales.big's rows; the same report in the job's summary; another bot's comment with the marker left alone"]:
        checks["(ci pull-request)"] = [first.returncode, first.stdout[-600:], first.stderr[-600:], body[:600]]

    # Again: the same comment is PATCHed in place, and no second one is POSTed to the pull request.
    again = job(dev_now, "ci", "pull-request", "12")
    patched = [c["args"][3] for c in gh_calls() if c["args"][:3] == ["api", "-X", "PATCH"]]
    checks["pondra ci pull-request 12 again: exit 0, the same comment PATCHed in place, and no comment POSTed to the pull request"] = \
        again.returncode == 0 and len(ours()) == 1 and patched == [f"repos/acme/sales/issues/comments/{ours()[0]['id']}"] and posts_to_issues() == 1

    # A failing test: exit 1, and the comment names it and how many rows came back (its rows are in the job's log).
    write("tests/ci_fails.sql", "SELECT 1 AS failing;\n")
    failing = job(dev_now, "ci", "pull-request", "12")
    os.remove(os.path.join(proj, "tests", "ci_fails.sql"))
    body = ours()[0]["body"]
    checks["pondra ci pull-request 12, with a failing test: exit 1, and the comment says which test failed and that rows came back"] = \
        failing.returncode == 1 and "ci_fails" in body and "rows back" in body and len(ours()) == 1
    open(views, "w").write(views_before)

    # Closed: the copy is dropped by the pull request's own token (its maker), and nothing else.
    before_close = db_names()
    closed = job(dev_now, "ci", "pull-request", "12", "--closed")
    checks["pondra ci pull-request 12 --closed: exit 0, and its copy sales_pr_12 is dropped"] = \
        closed.returncode == 0 and "sales_pr_12" in before_close and "sales_pr_12" not in db_names()

    # Prod waits for an approval (set in SQL, as the approval section does). The release keeps the plan and ends well with the
    # words to approve; approved, the next run applies it. A protected database's apply needs a clean tree, so the view is
    # committed; the approval is set back at the end.
    q("prod", "ALTER DATABASE prod SET (approval = true)")
    write("objects/sales/ci_waits.sql", "CREATE VIEW sales.ci_waits AS SELECT 1 AS one;\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "a view that CI's release waits on"], cwd=proj, env=env, check=True)
    waits = job(prod_now, "ci", "release", "prod")
    said = waits.stdout + waits.stderr
    plan = re.search(r"waiting for approval: plan (\w+)", said)
    q("prod", "CREATE USER IF NOT EXISTS ci_approver")
    q("prod", "GRANT APPROVE ON DATABASE prod TO ci_approver")
    approver = q("prod", "CREATE TOKEN approve_ci FOR USER ci_approver")["token"]
    approved = subprocess.run([bin, "approve", plan.group(1), "--env", "prod"], cwd=proj, env={**env, "PONDRA_TOKEN": approver},
                              capture_output=True, text=True, timeout=300) if plan else None
    released = job(prod_now, "ci", "release", "prod")
    checks["pondra ci release prod, where a plan waits for an approval: exit 0, the notice and `pondra approve` said; approved, the next run applies it (exit 0) and sales.ci_waits is made"] = \
        waits.returncode == 0 and "pondra approve" in said and "::notice::" in said and approved is not None and approved.returncode == 0 \
        and released.returncode == 0 and rows("prod", "SELECT one FROM sales.ci_waits") == [(1,)]
    if not checks["pondra ci release prod, where a plan waits for an approval: exit 0, the notice and `pondra approve` said; approved, the next run applies it (exit 0) and sales.ci_waits is made"]:
        checks["(ci release)"] = [waits.returncode, said[-600:], released.returncode, released.stdout[-300:] + released.stderr[-300:]]
    q("prod", "ALTER DATABASE prod SET (approval = false)")
    q("prod", "REVOKE APPROVE ON DATABASE prod FROM ci_approver")  # (`pondra status --all`, below, says that nobody holds it)

    # A second project in a folder of this repository (finance: its own pondra.toml, prod approved in Pondra, so the
    # approval is asked in GitHub never). Its users are its own; its workflow is written at the repository's root beside
    # sales's; and each project's ci init leaves the other's tokens working on the one prod they share. A user of the old
    # name `ci`, from before, is named and kept.
    sales_prod_now, sales_dev_now = printed["PONDRA_PROD_TOKEN"], printed["PONDRA_DEV_TOKEN_SALES"]  # (the last run's, `--host none`)
    fin = os.path.join(proj, "finance")
    write("finance/pondra.toml", f'[project]\nname = "finance"\nserver = "{base}"\n\n[env.prod]\napproval = true\n')
    q("prod", "CREATE USER ci")
    fin_out = subprocess.run([bin, "ci", "init"], cwd=fin, env=env, capture_output=True, text=True, timeout=300)
    fin_out_text = fin_out.stdout + fin_out.stderr
    fin_prod = given("secret", "set", "PONDRA_PROD_TOKEN", "--env", "finance-prod")
    fin_dev = given("secret", "set", "PONDRA_DEV_TOKEN_FINANCE")
    fin_wf = os.path.join(proj, ".github", "workflows", "pondra-finance.yml")
    fin_jobs = yaml.safe_load(open(fin_wf).read()) if os.path.isfile(fin_wf) else {"jobs": {}, True: {}}
    fin_puts = env_puts(gh_calls())
    checks["a second project's ci init: its users are its own (ci_prod_finance, ci_pr_finance) and their tokens work; sales's tokens still work on the shared prod"] = \
        fin_out.returncode == 0 and whoami(fin_prod) == "ci_prod_finance" and whoami(fin_dev) == "ci_pr_finance" \
        and whoami(sales_prod_now) == "ci_prod_sales" and whoami(sales_dev_now) == "ci_pr_sales"
    checks["an old ci user is named (ci is from before CI's users carried the project) and still there"] = \
        "• ci is from before CI's users carried the project." in fin_out_text and rows("prod", "SELECT name FROM pondra.users WHERE name = 'ci'") == [("ci",)]
    checks["two projects in one repository: two workflow files at its root (pondra-sales.yml, pondra-finance.yml); finance's jobs run in finance/ with paths under it; its prod step is `pondra ci release prod`, and finance-prod has no reviewers"] = \
        os.path.isfile(wf_path) and os.path.isfile(fin_wf) and fin_jobs["defaults"]["run"]["working-directory"] == "finance" \
        and fin_jobs[True]["push"]["paths"] == ["finance/**"] and "pondra ci release prod" in runs(fin_jobs["jobs"]["prod"])[-1] \
        and "✓ prod's plan is approved in Pondra" in fin_out_text \
        and fin_puts.get("finance-prod") == {"deployment_branch_policy": main_only}
    # --rotate on sales: finance's tokens are its own, so they keep working.
    pondra("ci", "init", "--rotate")
    checks["each project's --rotate leaves the other's tokens working (finance's still sign in after sales rotated)"] = \
        whoami(fin_prod) == "ci_prod_finance" and whoami(fin_dev) == "ci_pr_finance"
    shutil.rmtree(fin)

    # Signed in with no URL: the project's server, which answers at its database prod (its root has two databases).
    login_out = pondra("login", "--token", root_token)
    try:
        saved = json.load(open(os.path.join(work, "home", "login.json"))).get(base)
    except (OSError, ValueError):
        saved = None
    checks["pondra login with no URL: signed in to the project's server"] = f"signed in to {base}" in login_out and saved == root_token

    # pondra capture writes the objects' definitions into the files, so a user who may only read is refused, and nothing is
    # written: a view made outside an apply, a SELECT-only user's capture of it, then the view dropped again.
    q("prod", "CREATE USER IF NOT EXISTS reader_only")
    q("prod", "GRANT SELECT ON TABLE sales.orders TO reader_only")
    reader_tok = q("prod", "CREATE TOKEN reader_probe FOR USER reader_only")["token"]
    q("prod", "CREATE VIEW sales.reader_probe AS SELECT count(*) AS n FROM sales.orders")
    probe = subprocess.run([bin, "capture", "sales.reader_probe", "--env", "prod"], cwd=proj, env={**env, "PONDRA_TOKEN": reader_tok}, capture_output=True, text=True, timeout=300)
    checks["pondra capture by a user with SELECT only: refused (permission denied), nothing written"] = probe.returncode != 0 \
        and "permission denied" in probe.stdout + probe.stderr and not os.path.exists(os.path.join(proj, "objects/sales/reader_probe.sql"))
    if not checks["pondra capture by a user with SELECT only: refused (permission denied), nothing written"]:
        checks["(reader's capture)"] = probe.stdout + probe.stderr
    q("prod", "DROP VIEW sales.reader_probe")

    # Someone else's hand change (ADR-207): ann replaces a view in the database; bob, whose file for it isn't committed, is stopped
    # with her name; her own apply and a commit's go on; --force replaces it, and the apply's record keeps hers.
    def commit(message):
        subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", message], cwd=proj, env=env, check=True)

    def as_user(user, *args):
        r = subprocess.run([bin, *args], cwd=proj, env={**env, "PONDRA_TOKEN": hand[user]}, capture_output=True, text=True, timeout=300)
        return r.returncode, r.stdout + r.stderr

    hand = {}
    for user in ["ann_hand", "bob_hand"]:
        q("prod", f"CREATE USER {user} SUPERUSER")
        hand[user] = q("prod", f"CREATE TOKEN {user}_cli FOR USER {user}")["token"]
    write("objects/sales/shared.sql", "CREATE VIEW sales.shared AS SELECT 1 AS n;\n")
    commit("a view two people change")
    pondra("apply", "prod", "--no-test")
    q("prod", "ALTER DATABASE prod SET (protected = false)")  # (a hand change is for a stage people share: a protected one refuses it)
    signed["Authorization"] = f"Bearer {hand['ann_hand']}"
    q("prod", "CREATE OR REPLACE VIEW sales.shared AS SELECT 2 AS n")
    signed["Authorization"] = f"Bearer {root_token}"
    write("objects/sales/shared.sql", "CREATE VIEW sales.shared AS SELECT 3 AS n;\n")
    stopped = as_user("bob_hand", "apply", "prod", "--no-test")
    own = as_user("ann_hand", "plan", "prod")
    commit("agreed")
    agreed = as_user("bob_hand", "plan", "prod")
    write("objects/sales/shared.sql", "CREATE VIEW sales.shared AS SELECT 4 AS n;\n")
    still = rows("prod", "SELECT n FROM sales.shared")
    forced = as_user("bob_hand", "apply", "prod", "--no-test", "--force")
    kept_hand = json.dumps(rows("prod", "SELECT * FROM pondra.applies ORDER BY id DESC LIMIT 1"), default=str)
    checks["a view ann changed by hand stops bob's uncommitted apply, with her name; not her own, nor a commit's; --force replaces it"] = \
        stopped[0] != 0 and "view sales.shared was changed by ann_hand at 20" in stopped[1] and still == [(2,)] and own[0] == 0 and agreed[0] == 0 \
        and forced[0] == 0 and rows("prod", "SELECT n FROM sales.shared") == [(4,)] and "SELECT 2 AS n" in kept_hand
    if not checks["a view ann changed by hand stops bob's uncommitted apply, with her name; not her own, nor a commit's; --force replaces it"]:
        checks["(hand)"] = [stopped, own, agreed, still, forced, kept_hand[:1500]]
    os.remove(os.path.join(proj, "objects/sales/shared.sql"))
    q("prod", "ALTER DATABASE prod SET (protected = false)")  # (bob's apply turned it on again, as pondra.toml says)
    q("prod", "DROP VIEW sales.shared")
    q("prod", "ALTER DATABASE prod SET (protected = true)")
    commit("the shared view gone")

    # Approval (ADR-135): prod waits for an approval. The first apply prints the plan and exits 3 with nothing made; an APPLY
    # holder can't approve it; an APPROVE holder can't apply it; the approved plan runs as it was made, and its record names
    # the approver. Then a new change needs a new approval, and a spent plan can't be applied again.
    q("prod", "ALTER DATABASE prod SET (approval = true)")
    # (`pondra status`'s setup, as the admin the CLI is signed in as: nobody holds APPROVE yet, so it names the GRANT)
    waiting = pondra("status", "--all", ok=None)
    for user, right in [("reviewer", "APPROVE"), ("releaser", "APPLY"), ("onlooker", None)]:
        q("prod", f"CREATE USER IF NOT EXISTS {user}")
        if right:
            q("prod", f"GRANT {right} ON DATABASE prod TO {user}")
    checks["pondra status --all: prod waits for an approval and nobody holds APPROVE, named with the GRANT; gone once one is granted"] = \
        "nobody there holds APPROVE: GRANT APPROVE ON DATABASE prod TO …" in waiting and "nobody there holds APPROVE" not in pondra("status", "--all", ok=None)
    tokens = {u: q("prod", f"CREATE TOKEN approval_{u} FOR USER {u}")["token"] for u in ["reviewer", "releaser", "onlooker"]}
    write("objects/sales/waits.sql", "CREATE VIEW sales.waits AS SELECT count(*) AS n FROM sales.orders;\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "a view that waits for an approval"], cwd=proj, env=env, check=True)
    # (the release's words are the waiting apply's: the kept plan keeps them, and the approved apply records them; the CI job's link comes from GitHub's variables)
    ci = {**env, "GITHUB_SERVER_URL": "https://ci.example", "GITHUB_REPOSITORY": "acme/sales", "GITHUB_RUN_ID": "7"}
    first = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"], "--tag", "v1.0.0", "--change", "PR 7"], cwd=proj, env=ci, capture_output=True, text=True, timeout=300)
    found = re.search(r"waiting for approval: plan (\w+)", first.stdout)
    pid = found.group(1) if found else ""
    checks["pondra apply prod on an approval database: exit 3, the plan's steps printed, the approval named, nothing made"] = \
        first.returncode == 3 and pid != "" and "sales.waits" in first.stdout and "pondra approve" in first.stdout \
        and refused("prod", "SELECT * FROM sales.waits") != ""
    if not checks["pondra apply prod on an approval database: exit 3, the plan's steps printed, the approval named, nothing made"]:
        checks["(approval wait)"] = [first.returncode, first.stdout[-800:], first.stderr[-400:]]

    def as_(tok):
        signed["Authorization"] = f"Bearer {tok}"

    try:
        as_(tokens["releaser"])
        # (596: an apply's files and a kept plan's are the database's code, by every door that reads a file)
        kept = f".deploys/plan-{pid}.json"
        doors = [f"SELECT decode(file_read('{kept}')) AS t", f"SELECT * FROM read_json('{kept}')", "SELECT path FROM files('.deploys/')", "SELECT decode(file_read('.deploys/1/pondra.toml')) AS t",
                 "CALL run('.deploys/1/objects/sales/orders.sql')", "CALL plan('.deploys/1')"]
        read = [len(q("prod", sql)) for sql in doors[:4]]
        as_(tokens["onlooker"])
        said = [refused("prod", sql) for sql in doors]
        checks["the files each apply ran and a waiting plan's: read by who may see code, refused at every door to a user who may not"] = \
            all(n > 0 for n in read) and all("shown to who may see the database's code" in s for s in said)
        if not checks["the files each apply ran and a waiting plan's: read by who may see code, refused at every door to a user who may not"]:
            checks["(kept files)"] = [read, said]
        as_(tokens["releaser"])
        checks["an APPLY holder can't approve the plan (refused: permission denied)"] = "permission denied" in refused("prod", f"CALL approve('{pid}')")
        as_(tokens["reviewer"])
        checks["an APPROVE holder can't apply the plan (refused: permission denied)"] = "permission denied" in refused("prod", f"CALL apply(plan => '{pid}')")
        q("prod", f"CALL approve('{pid}', note => 'checked the view')")
        q("prod", f"CALL approve('{pid}', note => 'checked the view')")  # (approved already: unchanged, not an error)
        as_(tokens["releaser"])
        q("prod", f"CALL apply(plan => '{pid}')")
    finally:
        as_(root_token)
    checks["the approved plan applied: the view made, its record names the approver"] = \
        rows("prod", "SELECT n FROM sales.waits") == [(20,)] and rows("prod", "SELECT approved_by FROM pondra.applies ORDER BY id DESC LIMIT 1") == [("reviewer",)]
    checks["pondra.applies shows the approved apply's tag, change and the CI run's link"] = \
        rows("prod", "SELECT tag, change, run FROM pondra.applies ORDER BY id DESC LIMIT 1") == [("v1.0.0", "PR 7", "https://ci.example/acme/sales/actions/runs/7")]
    as_(root_token)
    checks["a superuser without APPROVE is refused approving (refused: permission denied)"] = "permission denied" in refused("prod", f"CALL approve('{pid}')")
    checks["a spent plan can't be applied again"] = refused("prod", f"CALL apply(plan => '{pid}')") != ""
    write("objects/sales/waits2.sql", "CREATE VIEW sales.waits2 AS SELECT 1 AS one;\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "another view that waits"], cwd=proj, env=env, check=True)
    second = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    again = re.search(r"waiting for approval: plan (\w+)", second.stdout)
    checks["a new change needs a new approval: exit 3 with a new plan id"] = second.returncode == 3 and again is not None and again.group(1) != pid
    write("objects/sales/waits3.sql", "CREATE VIEW sales.waits3 AS SELECT 2 AS two;\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "a change after the wait"], cwd=proj, env=env, check=True)
    write("objects/sales/dirty.sql", "CREATE VIEW sales.dirty AS SELECT 3 AS three;\n")
    dirty = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    checks["a dirty tree on a protected database is refused: commit first"] = dirty.returncode != 0 and "commit first" in dirty.stdout + dirty.stderr
    os.remove(os.path.join(proj, "objects", "sales", "dirty.sql"))

    # An approved apply that fails midway spends its approval: the next apply waits under a new id that says so, and approving
    # that one, once the migration is put right, finishes the work. The approval is given with `pondra approve`, which prints the plan.
    write("migrations/900-broken.sql", "INSERT INTO sales.orders (id, no_such_column) VALUES (1, 2);\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "a migration that fails"], cwd=proj, env=env, check=True)
    broken = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    bid = re.search(r"waiting for approval: plan (\w+)", broken.stdout)
    bid = bid.group(1) if bid else ""
    ask_waiting = lambda: subprocess.run([bin, "approve", "--env", "prod", "--token", tokens["reviewer"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    waiting = ask_waiting()
    approve_cli = subprocess.run([bin, "approve", bid, "--env", "prod", "--token", tokens["reviewer"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    still = ask_waiting()
    checks["pondra approve ID: exit 0, the plan's steps printed before its line"] = \
        broken.returncode == 3 and bid != "" and approve_cli.returncode == 0 and f"plan {bid} approved" in approve_cli.stdout \
        and "sales.waits3" in approve_cli.stdout and approve_cli.stdout.index("sales.waits3") < approve_cli.stdout.index("approved:")
    checks["pondra approve with no id, before: the plan that waits, who asked and its steps; after: it waits no more"] = \
        f"plan {bid} · git " in waiting.stdout and "asked by releaser" in waiting.stdout and "sales.waits3" in waiting.stdout and waiting.returncode == 0 \
        and still.returncode == 0 and bid not in still.stdout
    failed = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    checks["an approved plan that fails midway: not ok, its row says failed"] = failed.returncode != 0 and rows("prod", "SELECT status FROM pondra.applies ORDER BY id DESC LIMIT 1") == [("failed",)]
    os.remove(os.path.join(proj, "migrations", "900-broken.sql"))
    write("migrations/901-fixed.sql", "CREATE TABLE sales.fixed (x INT);\n")
    subprocess.run(["git", "add", "-A"], cwd=proj, env=env, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "the migration put right"], cwd=proj, env=env, check=True)
    after_fail = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    fid = re.search(r"waiting for approval: plan (\w+)", after_fail.stdout)
    fid = fid.group(1) if fid else ""
    checks["the next apply after a failed approved plan waits under a new id, and says the approved plan was started and failed"] = \
        after_fail.returncode == 3 and fid != "" and fid != bid and "the approved plan was started and failed" in after_fail.stdout
    subprocess.run([bin, "approve", fid, "--env", "prod", "--token", tokens["reviewer"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    finished = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"]], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    checks["approving the new plan finishes the work: the migration's table made"] = finished.returncode == 0 and rows("prod", "SELECT count(*) FROM sales.fixed") == [(0,)]

    # --emergency: an APPLY holder is refused, saying who may make one (whoever runs the nodes; that one is not signed in here).
    emergency = subprocess.run([bin, "apply", "prod", "--token", tokens["releaser"], "--emergency", "prod is down"], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
    checks["--emergency by an APPLY holder: refused, saying whoever runs the nodes makes one"] = emergency.returncode != 0 and "whoever runs the nodes" in emergency.stdout + emergency.stderr

    # The release path (ADR-136): `[project] release` names the stages in order, and each takes only what the stage before passed:
    # these files, with its tests, as an ok record of the stage before. A project of its own, `rel`, whose stages are rel_test and
    # rel_prod on this server. (Approval, and a clone of test, are checked by the unit tests: applies.rs, apply.rs.)
    rel = os.path.join(work, "rel")
    os.makedirs(rel)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=rel, env=env, check=True)

    def run_rel(*args):
        return subprocess.run([bin, *args], cwd=rel, env=env, capture_output=True, text=True, timeout=300)

    def commit_rel(msg):
        subprocess.run(["git", "add", "-A"], cwd=rel, env=env, check=True)
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", msg], cwd=rel, env=env, check=True)

    def said(r):
        return r.stdout + r.stderr

    put(rel, "pondra.toml", f'[project]\nname = "rel"\nserver = "{base}"\nrelease = ["test", "prod"]\n\n[env.test]\ndatabase = "rel_test"\n\n[env.prod]\ndatabase = "rel_prod"\n')
    put(rel, "objects/schemas.sql", "CREATE SCHEMA r;\n")
    table_a = "CREATE TABLE r.t (a INT);\n"
    put(rel, "objects/r/t.sql", table_a)
    put(rel, "tests/no_negative.sql", "SELECT * FROM r.t WHERE a < 0\n")
    commit_rel("the first files")

    first = run_rel("apply", "prod")
    checks["release path: prod is refused before test has run here, saying test isn't a stage here yet"] = \
        first.returncode != 0 and "test isn't a stage of this project here" in said(first)
    t_a = run_rel("apply", "test")
    p_a = run_rel("apply", "prod")
    checks["release path: test then prod passes; prod's record says what passed (test 1)"] = \
        t_a.returncode == 0 and p_a.returncode == 0 and rows("rel_prod", "SELECT id, env, status, passed FROM pondra.applies ORDER BY id") == [(1, "prod", "ok", "test 1")]

    # Each state below changes only tests/marker.sql (a comment and a query that finds no row), so the schema stays put and
    # the files differ: the path compares the files, the tests and the stage before's record of them.
    def state(tag, extra=None):
        put(rel, "tests/marker.sql", f"-- {tag}\nSELECT * FROM r.t WHERE a < 0\n")
        if extra is not None:
            put(rel, extra[0], extra[1])
        commit_rel(f"state {tag}")

    # B: a file changed since test ran is refused by plan and apply; once test has run B, prod takes it.
    state("B")
    plan_b = run_rel("plan", "prod")
    apply_b = run_rel("apply", "prod")
    checks["release path: a file changed since test ran: plan and apply both refused, naming test and the commit"] = \
        plan_b.returncode != 0 and apply_b.returncode != 0 and "prod takes what passed test, and these files (git " in said(apply_b) \
        and "didn't: pondra apply test" in said(plan_b) and "refused" in said(plan_b)
    b_test = run_rel("apply", "test")
    checks["release path: once test has passed the changed files, prod takes them"] = b_test.returncode == 0 and run_rel("apply", "prod").returncode == 0

    # An older commit that test passed goes to prod: C is tested after B, prod stays at A, and B's files go on from A.
    state("C")
    run_rel("apply", "test")
    state("B-again")
    put(rel, "tests/marker.sql", "-- B\nSELECT * FROM r.t WHERE a < 0\n")
    commit_rel("back to the marker of B")
    back = run_rel("apply", "prod")
    checks["release path: an older commit that test passed goes to prod (its newest record of those files says so)"] = back.returncode == 0 \
        and rows("rel_prod", "SELECT passed FROM pondra.applies ORDER BY id DESC LIMIT 1") == [("test 2",)]

    state("failing", ("tests/fails.sql", "SELECT 1 AS x\n"))
    failing = run_rel("apply", "test")
    fails_prod = run_rel("apply", "prod")
    checks["release path: a failed test run is refused by prod: test failed on these files (apply N)"] = failing.returncode != 0 \
        and "test failed on these files (apply " in said(fails_prod) and fails_prod.returncode != 0

    os.remove(os.path.join(rel, "tests", "fails.sql"))
    state("passing-again")
    run_rel("apply", "test")
    checks["release path: the same files tested again pass: prod takes them"] = run_rel("apply", "prod").returncode == 0

    # --no-test: test applies these files with no tests, so prod refuses them; running the tests puts them right.
    state("no-tests")
    no_tests = run_rel("apply", "test", "--no-test")
    without = run_rel("apply", "prod")
    checks["release path: --no-test's files are refused by prod: test applied these files without its tests (apply N)"] = \
        no_tests.returncode == 0 and without.returncode != 0 and "test applied these files without its tests (apply " in said(without)
    run_rel("apply", "test")
    checks["release path: the tested files then reach prod"] = run_rel("apply", "prod").returncode == 0

    # An emergency goes past the path, and says why.
    state("emergency")
    emergency = run_rel("apply", "prod", "--emergency", "prod is down")
    checks["release path: an emergency goes past the path (its reason kept)"] = emergency.returncode == 0 \
        and rows("rel_prod", "SELECT kind, reason FROM pondra.applies ORDER BY id DESC LIMIT 1") == [("emergency", "prod is down")]

    # A file that drops `release`: the plan says the path changes after this apply, and this apply is still checked against it.
    put(rel, "pondra.toml", f'[project]\nname = "rel"\nserver = "{base}"\n\n[env.test]\ndatabase = "rel_test"\n\n[env.prod]\ndatabase = "rel_prod"\n')
    state("no-release")
    dropped = run_rel("plan", "prod")
    checks["release path: release taken out of the file: the plan says the path changes after this apply, and still refuses the untested files"] = \
        "the release path changes after this apply: test, prod becomes none" in said(dropped) and "didn't: pondra apply test" in said(dropped)
    run_rel("apply", "test")
    checks["release path: once test has run the file's new files, prod takes them with no path (from the apply after)"] = \
        run_rel("apply", "prod").returncode == 0 and run_rel("plan", "prod").returncode == 0

    # With an approval: a plan that hasn't passed is never kept, one that has waits with what passed on it.
    head = f'[project]\nname = "rel"\nserver = "{base}"\nrelease = ["test", "prod"]\n\n[env.test]\ndatabase = "rel_test"\n\n[env.prod]\ndatabase = "rel_prod"\n'
    put(rel, "pondra.toml", head + "approval = true\n")
    state("approval on")
    run_rel("apply", "test")
    on = run_rel("apply", "prod")
    state("wants approval", ("objects/r/v.sql", "CREATE VIEW r.v AS SELECT a FROM r.t;\n"))  # (a plan with nothing to change needs no approval)
    untested = run_rel("apply", "prod")
    none_kept = rows("rel_prod", "SELECT count(*) FROM pondra.plans WHERE approved_by IS NULL")
    run_rel("apply", "test")
    waits = run_rel("apply", "prod")
    kept = rows("rel_prod", "SELECT id, passed FROM pondra.plans WHERE approved_by IS NULL")
    checks["release path: with an approval, an untested plan is refused and not kept; a tested one waits (exit 3) with the test's apply on it"] = \
        on.returncode == 0 and untested.returncode not in (0, 3) and "didn't: pondra apply test" in said(untested) and none_kept == [(0,)] \
        and waits.returncode == 3 and len(kept) == 1 and kept[0][1].startswith("passed test (apply ") or f"{on.returncode} {said(on)[-300:]} {untested.returncode} {none_kept} {waits.returncode} {said(waits)[-300:]} {kept}"

    # A project with no tests: applying it asks for them, and there are none to fail.
    for f in ("no_negative.sql", "marker.sql"):
        os.remove(os.path.join(rel, "tests", f))
    put(rel, "pondra.toml", head)
    commit_rel("no tests")
    bare = run_rel("apply", "test")
    checks["release path: a project with no tests passes the stage by its apply alone"] = bare.returncode == 0 \
        and "didn't: pondra apply test" not in said(run_rel("plan", "prod"))

    server.terminate()
    server.wait(10)
    return checks


def limited_ci_check(bin, work, port, checks):
    """A pull request's database is limited to the schemas its project names (`ci init`'s grants, `apply::schemas_named`):
    CI's user is granted CLONE on those and public; a schema a clone lacks refuses an apply that names it, by name; a schema
    the files stop naming is taken back (REVOKE); a view of the base in a granted schema that reads one outside the set is
    named by ci init; and the export a pull request's token gets (`export_here`) shows the granted schemas' objects only."""
    root = os.path.join(work, "limited")
    lakes, proj = os.path.join(root, "lakes"), os.path.join(root, "sales")
    os.makedirs(lakes)
    subprocess.run([bin, "sql", "--dir", os.path.join(lakes, "prod"), "CREATE SCHEMA scratch"], check=True, capture_output=True)
    log = open(os.path.join(root, "server.log"), "w")
    server = subprocess.Popen([bin, "serve", "--lakes", lakes, "--addr", f"127.0.0.1:{port}", "--pg", f"127.0.0.1:{port + 1}"], stdout=log, stderr=log)
    base = f"http://127.0.0.1:{port}"
    env = {**os.environ, "PONDRA_HOME": os.path.join(root, "home"), "GIT_CONFIG_GLOBAL": os.devnull}
    env.pop("PONDRA_ENV", None)
    signed = {}

    def call(method, path, body=None):
        data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        req = urllib.request.Request(base + path, data=data, method=method, headers={"content-type": "application/json", **signed})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                text = r.read()
        except urllib.error.HTTPError as e:
            raise RuntimeError(e.read().decode())
        try:
            return json.loads(text)
        except ValueError:
            return text

    def q(db, sql):
        return call("POST", f"/db/{db}/sql", {"sql": sql})

    def rows(db, sql):
        return [tuple(r.values()) for r in q(db, sql)]

    def pondra(*args, ok=True, cwd=proj):
        r = subprocess.run([bin, *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=300)
        if ok is not None and (r.returncode == 0) != ok:
            raise RuntimeError(f"pondra {' '.join(args)}: exit {r.returncode}\n{r.stdout}{r.stderr}")
        return r.stdout + r.stderr

    try:
        deadline = time.time() + 30
        while True:
            try:
                call("GET", "/databases")
                break
            except Exception:
                if time.time() > deadline:
                    raise
                time.sleep(0.3)
        q("prod", "CREATE USER root SUPERUSER")
        root_token = q("prod", "CREATE TOKEN cli FOR USER root")["token"]
        signed["Authorization"] = f"Bearer {root_token}"
        for sql in ["CREATE SCHEMA sales", "CREATE TABLE sales.orders (id BIGINT, amount DOUBLE)", "INSERT INTO sales.orders VALUES (1, 1.5)",
                    "CREATE SCHEMA hr", "CREATE TABLE hr.pay (id BIGINT, note VARCHAR)", "INSERT INTO hr.pay VALUES (1, 'HRMARK')"]:
            q("prod", sql)
        os.makedirs(proj)
        subprocess.run(["git", "init", "-q", "-b", "main"], cwd=proj, env=env, check=True)
        pondra("init")
        put(proj, "pondra.toml", f'[project]\nname = "sales"\nserver = "{base}"\n\n[env.prod]\nvalues = {{ big = 100 }}\n\n[env.tlim]\nclone = "prod"\n')
        pondra("login", "--token", root_token)
        put(proj, "objects/sales/orders.sql", "CREATE TABLE sales.orders (id BIGINT, amount DOUBLE);\n")
        put(proj, "objects/hr/pay.sql", "CREATE TABLE hr.pay (id BIGINT, note VARCHAR);\n")

        def pr_grants():
            return sorted(r[0] for r in rows("prod", "SELECT on_name FROM pondra.grants WHERE grantee = 'ci_pr_sales' AND privilege = 'CLONE' AND on_kind = 'schema'"))

        def pr_reads():
            return sorted(r[0] for r in rows("prod", "SELECT on_name FROM pondra.grants WHERE grantee = 'ci_pr_sales' AND privilege = 'SELECT' AND on_kind = 'schema'"))

        def whole_database():
            return rows("prod", "SELECT count(*) FROM pondra.grants WHERE grantee = 'ci_pr_sales' AND privilege = 'CLONE' AND on_kind = 'database'") != [(0,)]

        out = pondra("ci", "init", "--host", "none")
        checks["ci init: ci_pr_sales may clone the schemas the files name that prod has, and public (granted as CLONE ON SCHEMA): %s" % pr_grants()] = \
            pr_grants() == pr_reads() == ["hr", "public", "sales"] and "ci_pr_sales may clone" in out and not whole_database()

        q("prod", "CREATE DATABASE tlim CLONE prod WITH (schemas = (sales))")
        refused = pondra("apply", "tlim", ok=False)
        checks["a branch cloned without hr refuses an apply whose files name hr, by name, and says what to run: %s" % refused[-160:]] = \
            "cloned without hr" in refused and "pondra ci init" in refused

        os.remove(os.path.join(proj, "objects/hr/pay.sql"))
        q("prod", "CREATE VIEW sales.reads_hr AS SELECT id FROM hr.pay")
        out2 = pondra("ci", "init", "--host", "none")
        checks["ci init again, after the files stop naming hr: hr taken back (REVOKE), and a view of prod's in sales that reads hr is named, not widened: %s" % pr_grants()] = \
            pr_grants() == pr_reads() == ["public", "sales"] and "sales.reads_hr reads hr" in out2 and "GRANT CLONE ON SCHEMA hr TO ci_pr_sales" in out2

        probe = q("prod", "CREATE TOKEN probe FOR USER ci_pr_sales")["token"]
        req = urllib.request.Request(f"{base}/db/prod/export", headers={"Authorization": f"Bearer {probe}"})
        try:
            export = json.load(urllib.request.urlopen(req, timeout=120))
        except urllib.error.HTTPError as e:
            export = {"status": e.code, "body": e.read().decode()[:300]}
        checks["a pull request's token reads an export of the granted schemas only: no hr object, no grant: %s" % sorted(export.keys())[:8]] = \
            isinstance(export, dict) and "pondra.toml" in export and not any(k.startswith("objects/hr") for k in export) \
            and "objects/access.sql" not in export and any("sales" in k for k in export)
    finally:
        server.terminate()
        server.wait(timeout=30)


def fence_check(bin, work, port, checks):
    """What a project with `[project] schemas` may change (ADR-163, invariants 642 and 643): sales and finance in one database, two
    nodes, applied by an admin and by a user with APPLY. Whatever sales' files send at finance is refused in sales' name and leaves
    finance's rows, objects, grants and sequence as they were; what they do in sales works; a task keeps its fence."""
    root = os.path.join(work, "fence")
    os.makedirs(root)
    log = open(os.path.join(root, "server.log"), "w")
    env = {**os.environ, "PONDRA_SECRET_KEY": "fence-check", "PYTHONPATH": os.path.join(HERE, "..", "python")}
    nodes, ports = [], (port, port + 1)

    def call(path, body, token="a-tok", at=0):
        """(status, answer) of a POST."""
        data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{ports[at]}{path}", data=data, headers={"authorization": f"Bearer {token}", "content-type": "text/plain" if isinstance(body, str) else "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                status, text = r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read().decode()
        try:
            return status, json.loads(text)
        except ValueError:
            return status, text

    def q(sql, **how):
        status, out = call("/sql", sql, **how)
        if status != 200:
            raise RuntimeError(f"{sql}: {out}")
        return out

    def until(f, want, secs=60):
        deadline = time.time() + secs
        while (got := f()) != want and time.time() < deadline:
            time.sleep(0.2)
        return got

    def finance():
        """All of finance, as an admin sees it."""
        return [q(sql) for sql in (
            "SELECT * FROM finance.t ORDER BY id", "SELECT * FROM finance.child ORDER BY id", "SELECT * FROM finance.v ORDER BY id",
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'finance' ORDER BY 1",
            "SELECT last_value FROM pg_sequences WHERE schemaname = 'finance'",
            "SELECT grantee, privilege, on_kind, on_name FROM pondra.grants WHERE on_kind = 'database' OR on_name LIKE 'finance%' ORDER BY 1, 2, 3, 4",
            "SELECT name FROM pondra.users ORDER BY 1")]

    toml = '[project]\nname = "sales"\nschemas = ["sales", "sales_raw"]\n'
    base = {
        "objects/schemas.sql": "CREATE SCHEMA sales; CREATE SCHEMA sales_raw;",
        "objects/tables.sql": "CREATE TABLE sales.t (id BIGINT PRIMARY KEY, a BIGINT);\nCREATE TABLE sales.parent (id BIGINT PRIMARY KEY);\nCREATE SEQUENCE sales.s;\n",
    }

    def apply(more=None, token="a-tok", verb="/apply", at=0, toml=toml, **ask):
        return call(verb, {"files": {"pondra.toml": toml, **base, **(more or {})}, **ask}, token=token, at=at)

    words = "project sales works in sales, sales_raw ([project] schemas), so it may not change "
    python = "import json, os, urllib.request\n"
    try:
        for i, p in enumerate(ports):
            nodes.append(subprocess.Popen([bin, "serve", "--dir", os.path.join(root, "lake"), "--addr", f"127.0.0.1:{p}", "--admin-token", "a-tok", "--python", sys.executable], env=env, stdout=log, stderr=log))
            deadline = time.time() + 60
            while True:
                try:
                    q("SELECT 1 AS a", at=i)
                    break
                except Exception:
                    if time.time() > deadline:
                        raise
                    time.sleep(0.2)

        # finance first, with its own key; then sales; then what of finance follows sales.
        money = {"pondra.toml": '[project]\nname = "finance"\nschemas = ["finance"]\n', "objects/f.sql": "CREATE SCHEMA finance;\nCREATE TABLE finance.t (id BIGINT PRIMARY KEY, a BIGINT);\nCREATE SEQUENCE finance.s;\n"}
        first = [call("/apply", {"files": money}), apply()]
        checks["fence: finance and sales each apply in their own schemas"] = all(s == 200 and o["ok"] for s, o in first) or str(first)
        for sql in ("INSERT INTO finance.t VALUES (1, 10), (2, 20)", "INSERT INTO sales.t VALUES (1, 1)", "INSERT INTO sales.parent VALUES (1)", "SELECT nextval('finance.s') AS n",
                    "CREATE TABLE finance.child (id BIGINT PRIMARY KEY, parent BIGINT REFERENCES sales.parent (id))", "INSERT INTO finance.child VALUES (1, 1)", "CREATE VIEW finance.v AS SELECT id FROM sales.t",
                    "CREATE USER ann PASSWORD 'pw-ann-123'", "GRANT APPLY ON DATABASE lake TO ann"):
            q(sql)
        ann = q("CREATE TOKEN ci FOR USER ann")["token"]
        with open(os.path.join(root, "x.csv"), "w") as f:
            f.write("id,a\n9,9\n")
        was = finance()

        # Procedures of sales' own: what they write is asked as each runs.
        base["objects/routines.sql"] = f"""
CREATE PROCEDURE sales.writes() AS BEGIN INSERT INTO finance.t VALUES (9, 9); END;
CREATE PROCEDURE sales.py_sql() LANGUAGE python AS $$
con.sql("INSERT INTO finance.t VALUES (9, 9)")
$$;
CREATE PROCEDURE sales.py_append() LANGUAGE python AS $$
con.append("finance.t", [{{"id": 9, "a": 9}}])
$$;
CREATE PROCEDURE sales.py_views() LANGUAGE python AS $$
{python}r = urllib.request.Request(con.url + "/views/finance_sum", data=b"SELECT a, count(*) AS n FROM finance.t GROUP BY a", headers={{"authorization": "Bearer " + con.token}})
try:
    urllib.request.urlopen(r)
except urllib.error.HTTPError as e:
    raise ValueError(e.read().decode())
$$;
"""
        made = apply()
        checks["fence: sales' own procedures are made"] = made[0] == 200 and made[1]["ok"] or str(made)

        sent = {
            "INSERT": "INSERT INTO finance.t VALUES (9, 9)",
            "UPDATE": "UPDATE finance.t SET a = 0",
            "MERGE": "MERGE INTO finance.t USING sales.t s ON finance.t.id = s.id WHEN MATCHED THEN UPDATE SET a = 0",
            "TRUNCATE … CASCADE": "TRUNCATE sales.parent CASCADE",
            "DROP … CASCADE over finance's view": "DROP TABLE sales.t CASCADE",
            "COPY INTO": f"COPY INTO finance.t FROM '{root}/x.csv' (FORMAT csv, HEADER true)",
            "setval": "SELECT setval('finance.s', 100)",
            "nextval": "INSERT INTO sales.t VALUES (nextval('finance.s'), 1)",
            "EXECUTE IMMEDIATE": "EXECUTE IMMEDIATE 'DELETE FROM finance.t'",
            "RETURNING": "INSERT INTO finance.t VALUES (9, 9) RETURNING id",
            "ON CONFLICT": "INSERT INTO finance.t VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET a = 0",
            "a transaction": "START TRANSACTION; UPDATE sales.t SET a = 0; DELETE FROM finance.t; COMMIT",
            "a prepared statement": "PREPARE p AS DELETE FROM finance.t WHERE id = $1; EXECUTE p (1)",
            "CREATE TABLE … AS": "CREATE TABLE finance.u AS SELECT 1 AS a",
            "CREATE OR REPLACE TABLE": "CREATE OR REPLACE TABLE finance.t (id BIGINT)",
            "a block": "BEGIN DELETE FROM finance.t; END;",
            "a WITH that writes": "WITH d AS (DELETE FROM finance.t RETURNING id) SELECT * FROM d",
            "SET search_path, then a bare name": "SET search_path = finance; INSERT INTO t VALUES (9, 9)",
            "ALTER": "ALTER TABLE finance.t ADD COLUMN b BIGINT",
            "SWAP": "ALTER TABLE sales.t SWAP WITH finance.t",
            "COMMENT": "COMMENT ON TABLE finance.t IS 'x'",
            "a table in public": "CREATE TABLE loose (a BIGINT)",
            "a procedure": "CALL sales.writes()",
            "Python's sql": "CALL sales.py_sql()",
            "GRANT ON DATABASE": "GRANT APPLY ON DATABASE lake TO ann",
            "CREATE USER": "CREATE USER eve PASSWORD 'pw-eve-123'",
        }
        for who, token in (("an admin", "a-tok"), ("an APPLY holder", ann)):
            let = {}
            for name, sql in sent.items():
                got = apply({"migrations/0001_x.sql": sql + ";\n"}, token=token)
                if got[0] == 200 or words not in str(got[1]) or finance() != was:
                    let[name] = str(got)[:300]
            checks[f"fence: a migration's writes outside sales are refused in its name, applied by {who} ({len(sent)} ways)"] = not let or str(let)
        for name, sql, said in (("append", "CALL sales.py_append()", words + "finance.t"), ("POST /views", "CALL sales.py_views()", "use SQL"), ("approve", "CALL approve('x')", words)):
            got = apply({"migrations/0001_x.sql": sql + ";\n"})
            checks[f"fence: {name} from a migration is refused"] = got[0] != 200 and said in str(got[1]) and finance() == was or str(got)[:600]

        # A seed (of a new project), and a test.
        seed = call("/apply", {"files": {"pondra.toml": '[project]\nname = "seedy"\nschemas = ["seedy"]\n', "objects/s.sql": "CREATE SCHEMA seedy;", "seeds/1.sql": "INSERT INTO finance.t VALUES (9, 9);"}})
        checks["fence: a seed's write outside is refused"] = seed[0] != 200 and "project seedy works in seedy" in str(seed[1]) and finance() == was or str(seed)
        tests = {"tests/a.sql": "CALL sales.writes()"}
        got = [apply(tests, verb="/test"), apply(tests, test=True)]
        checks["fence: a test that calls a procedure which writes outside is refused before it runs, alone and in an apply"] = \
            all(s == 200 and not o["ok"] and "a test only reads" in str(o["tests"]) for s, o in got) and finance() == was or str(got)[:600]

        # Declared outside: the plan says it, and nothing ran.
        out = {"objects/z.sql": "CREATE VIEW finance.mine AS SELECT 1 AS a;", "objects/ok.sql": "CREATE VIEW sales.unmade AS SELECT 1 AS a;"}
        plan, got = apply(out, verb="/plan"), apply(out)
        checks["fence: an object declared outside refuses the plan, and nothing of it is made"] = \
            plan[0] == 200 and not plan[1]["ok"] and words + "finance.mine" in str(plan[1]["plan"]["refused"]) and got[0] != 200 and finance() == was \
            and q("SELECT count(*) AS n FROM information_schema.tables WHERE table_name = 'unmade'") == [{"n": 0}] or str((plan, got))[:600]
        both = apply(verb="/plan", toml=toml.replace('"sales_raw"', '"finance"'))
        checks["fence: a schema another project lists refuses the plan, naming that project"] = \
            both[0] == 200 and any("schema finance is project finance's" in r for r in both[1]["plan"]["refused"]) or str(both)[:400]

        # What a project does with its own.
        base["objects/own.sql"] = "CREATE VIEW sales.reads AS SELECT id, a FROM finance.t;\nCREATE ROLE sales_reader;\nGRANT SELECT ON SCHEMA sales TO sales_reader;\nCREATE SECRET sales_key (TYPE generic, VALUE 'x');\n"
        attached = toml + f"\n[env.local]\nattach.ref = {{ url = \"{root}/ref\" }}\n"
        subprocess.run([bin, "sql", "--dir", os.path.join(root, "ref"), "CREATE TABLE r (a BIGINT)"], check=True, capture_output=True, env=env)
        got = apply({"migrations/0002_own.sql": "UPDATE sales.t SET a = nextval('sales.s'); INSERT INTO sales.t SELECT id + 100, a FROM finance.t;\n"}, token=ann, toml=attached, env="local")
        checks["fence: a view over finance's table, a role, a grant on sales, a secret, an attachment and a migration of sales' own work"] = \
            got[0] == 200 and got[1]["ok"] and q("SELECT count(*) AS n FROM sales.t") == [{"n": 3}] and len(q("SELECT * FROM ref.r")) == 0 or str(got)[:800]
        base["migrations/0002_own.sql"] = "UPDATE sales.t SET a = nextval('sales.s'); INSERT INTO sales.t SELECT id + 100, a FROM finance.t;\n"

        # Every way sales' own table is made, replaced and written, some in steps under names of Pondra's.
        ways = """CREATE TABLE sales_raw.a AS SELECT 1 AS id, 2 AS a; CREATE OR REPLACE TABLE sales_raw.a AS SELECT 2 AS id, 3 AS a;
CREATE OR REPLACE TABLE sales_raw.a (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, a BIGINT NOT NULL);
INSERT INTO sales_raw.a (a) VALUES (1), (2) RETURNING id; ALTER TABLE sales_raw.a ALTER COLUMN a TYPE VARCHAR; ALTER TABLE sales_raw.a ADD COLUMN n BIGINT NOT NULL DEFAULT 7;
CREATE TABLE sales_raw.s (id SERIAL PRIMARY KEY, a BIGINT); INSERT INTO sales_raw.s (a) VALUES (nextval('sales.s')), (2); DROP TABLE sales_raw.s;
CREATE MATERIALIZED VIEW sales_raw.m AS SELECT n, count(*) AS c FROM sales_raw.a GROUP BY n; CREATE OR REPLACE MATERIALIZED VIEW sales_raw.m AS SELECT a, count(*) AS c FROM sales_raw.a GROUP BY a;
CREATE TEMP TABLE finance_rows AS SELECT * FROM finance.t; INSERT INTO sales_raw.a (a) SELECT a FROM finance_rows;
START TRANSACTION; UPDATE sales_raw.a SET a = 'x' WHERE id = 1; DELETE FROM sales_raw.a WHERE id = 2; COMMIT;
CREATE TABLE sales_raw.b CLONE finance.t; ALTER TABLE sales_raw.b RENAME TO c; TRUNCATE sales_raw.c; DROP TABLE sales_raw.c; CREATE INDEX a_n ON sales_raw.a (n); COMMENT ON COLUMN sales_raw.a.n IS 'seven';
"""
        got = apply({"migrations/0003_ways.sql": ways}, token=ann, toml=attached, env="local")
        checks["fence: a migration makes, replaces and writes sales_raw's own tables and views in every way"] = \
            got[0] == 200 and q("SELECT count(*) AS n FROM sales_raw.a") == [{"n": 3}] and q("SELECT sum(c) AS n FROM sales_raw.m") == [{"n": 3}] or str(got)[:600]
        base["migrations/0003_ways.sql"] = ways

        # Two nodes: a follower sends its change to the leader, which moves the sequence.
        until(lambda: apply(verb="/plan", at=1, toml=attached, env="local")[0], 200)
        base["objects/numbered.sql"] = "CREATE VIEW sales.numbers AS SELECT nextval('finance.s') AS n;"
        apply(toml=attached, env="local")
        was = finance()  # (its view reads sales.t, which sales has changed since)
        sent = {"by name": "UPDATE sales.t SET a = nextval('finance.s')", "by setval": "UPDATE sales.t SET a = setval('finance.s', 50)", "worked out": "UPDATE sales.t SET a = nextval(concat('finance', '.s'))", "by a view": "UPDATE sales.t SET a = (SELECT max(n) FROM sales.numbers)"}
        let = {}
        for name, sql in sent.items():
            for at in (0, 1):
                got = apply({"migrations/0004_x.sql": sql + ";\n"}, at=at, toml=attached, env="local")
                if got[0] == 200 or not (words in str(got[1]) or "name the sequence itself" in str(got[1])) or finance() != was:
                    let[f"{name}, node {at}"] = str(got)[:300]
        checks["fence: an UPDATE of sales' own table moves no sequence of finance's, from the leader and through a follower"] = not let or str(let)

        # Tasks: one made before the key is made again with it, and what each run writes is asked, whoever asks for the run.
        loose = toml.replace('schemas = ["sales", "sales_raw"]\n', "")
        base["objects/tasks.sql"] = "CREATE TASK sales.plain SCHEDULE '1 day' AS INSERT INTO finance.t VALUES (9, 9);\nCREATE TASK sales.py SCHEDULE '1 day' AS CALL sales.py_append();\nCREATE TASK sales.fine SCHEDULE '1 day' AS INSERT INTO sales.t VALUES (900, 9);\n"
        before = apply(toml=loose + attached[len(toml):], env="local")
        again = apply(toml=attached, env="local", verb="/plan")
        steps = [(s["mark"], s["name"], bool(s.get("drift"))) for s in again[1]["plan"]["steps"]] if again[0] == 200 else again
        checks["fence: a project without the key applies as it did, and adding the key makes its tasks again, as no drift"] = \
            before[0] == 200 and before[1]["ok"] and sorted(steps) == [("~", f"sales.{n}", False) for n in ("fine", "plain", "py")] or str((before, steps))[:600]
        got = apply(toml=attached, env="local")
        same = apply(toml=attached, env="local", verb="/plan")
        checks["fence: …once"] = got[0] == 200 and got[1]["ok"] and same[1]["plan"]["steps"] == [] or str((got, same))[:600]

        def ran(name):
            return [(r["status"], words in (r.get("error") or "")) for r in q(f"SELECT status, error FROM pondra.runs WHERE routine = 'sales.{name}'")]

        got = {}
        for name, want in (("plain", ("failed", True)), ("py", ("failed", True)), ("fine", ("ok", False))):
            q(f"EXECUTE TASK sales.{name}")
            got[name] = until(lambda: ran(name), [want]) == [want] and (name == "fine" or finance() == was) or ran(name)
        checks["fence: a task's write outside fails at its run, an admin's EXECUTE TASK too, and its Python's; one inside works"] = all(v is True for v in got.values()) or str(got)
    finally:
        for n in reversed(nodes):
            n.terminate()
            n.wait(timeout=60)


def stages_check(bin, work, port, checks):
    """`pondra status` with no environment named on main, and `--all` from a branch: every stage in release order, read only."""
    lakes, proj = os.path.join(work, "stage-lakes"), os.path.join(work, "stages")
    os.makedirs(lakes, exist_ok=True)
    subprocess.run([bin, "sql", "--dir", os.path.join(lakes, "prod"), "CREATE SCHEMA scratch"], check=True, capture_output=True)
    log = open(os.path.join(work, "stages-server.log"), "w")
    subprocess.Popen([bin, "serve", "--lakes", lakes, "--addr", f"127.0.0.1:{port}", "--pg", f"127.0.0.1:{port + 1}"], stdout=log, stderr=log)
    base = f"http://127.0.0.1:{port}"
    env = {**os.environ, "PONDRA_HOME": os.path.join(work, "stage-home"), "GIT_CONFIG_GLOBAL": os.devnull}
    env.pop("PONDRA_ENV", None)

    def call(method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(base + path, data=data, method=method, headers={"content-type": "application/json"})
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(r.read())

    def db_names():
        return [d["name"] for d in call("GET", "/databases")]

    def pondra(*args, ok=True):
        r = subprocess.run([bin, *args], cwd=proj, env=env, capture_output=True, text=True, timeout=300)
        if ok is not None and (r.returncode == 0) != ok:
            raise RuntimeError(f"pondra {' '.join(args)}: exit {r.returncode}\n{r.stdout}{r.stderr}")
        return r.stdout + r.stderr

    def git(*args):
        subprocess.run(["git", *args], cwd=proj, env=env, check=True, capture_output=True)

    def commit(message):
        git("add", "-A")
        git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", message)

    deadline = time.time() + 30
    while True:
        try:
            call("GET", "/databases")
            break
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(0.3)

    os.makedirs(proj)
    git("init", "-q", "-b", "main")
    put(proj, "pondra.toml", f'[project]\nname = "stages"\nserver = "{base}"\nrelease = ["prod", "test", "uat"]\n\n[env.prod]\n\n[env.test]\nclone = "prod"\n\n[env.uat]\nclone = "prod"\n')
    put(proj, "objects/schemas.sql", "CREATE SCHEMA sales;\n")
    put(proj, "objects/sales/orders.sql", "CREATE TABLE sales.orders (id BIGINT);\n")
    commit("first")
    pondra("apply", "prod")
    head = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=proj, env=env, capture_output=True, text=True).stdout.strip()

    main_text = pondra("status")
    lines = main_text.splitlines()[1:]
    names = [l.split()[0] for l in lines]
    prod, test, uat = (next((l for l in lines if l.startswith(n + " ")), "") for n in ["prod", "test", "uat"])
    checks["pondra status on main: each stage of release once, in its order; prod's line with its commit"] = \
        names == ["prod", "test", "uat"] and head in prod and "nothing" in prod
    if not checks["pondra status on main: each stage of release once, in its order; prod's line with its commit"]:
        checks["(stages)"] = main_text
    checks["pondra status: a stage never made says not made yet, is not made by it (the names of the databases unchanged)"] = \
        "not made yet" in test and "not made yet" in uat and "test" not in db_names() and "uat" not in db_names()
    checks["pondra status ENV: the one environment, as before"] = pondra("status", "prod").startswith("prod:")

    pondra("plan", "test")  # (makes the clone, plans, applies nothing)
    cloned = next((l for l in pondra("status").splitlines() if l.startswith("test ")), "")
    checks["pondra status: a clone never applied says never, and its database is the one plan made"] = "never" in cloned and "test" in db_names()

    put(proj, "objects/sales/notes.sql", "CREATE TABLE sales.notes (id BIGINT);\n")
    commit("second")
    second = pondra("status")
    checks["pondra status: after one commit more, prod is behind 1"] = re.search(r"^prod .*, \S+ +1 +1 to apply", second, re.M) is not None
    if not checks["pondra status: after one commit more, prod is behind 1"]:
        checks["(behind)"] = second

    git("switch", "-q", "-c", "stages-branch")
    branch_text = pondra("status", "--all")
    git("switch", "-q", "main")
    as_is = lambda text: re.sub(r"just now|\d+ minutes? ago", "ago", re.sub(" +", " ", text))  # (a minute may pass between the two)
    checks["pondra status --all from a branch: the same table as on main"] = as_is(branch_text) == as_is(second) and "stage " in branch_text
    # A grant edited in the files, applied with --prune: the old one's REVOKE leaves what the new one gives the same user.
    held = []
    for sql in ("GRANT SELECT ON sales.orders TO bi", "GRANT SELECT, INSERT ON sales.orders TO bi", "GRANT SELECT ON sales.orders TO bi"):
        put(proj, "objects/access.sql", f"CREATE ROLE bi;\n{sql};\n")
        pondra("apply", "prod", "--prune")
        rows = call("POST", "/db/prod/sql", {"sql": "SELECT privilege, on_name FROM pondra.grants WHERE grantee = 'bi'"})
        held.append(sorted((g["privilege"].lower(), g["on_name"].split(".")[-1]) for g in rows))
    checks["a grant edited in the files, applied with --prune, leaves what the new one says"] = \
        held == [[("select", "orders")], [("insert", "orders"), ("select", "orders")], [("select", "orders")]] or held
    # A table and the grant on it both gone from the files: the grant goes first, so its REVOKE finds the table.
    put(proj, "objects/sales/old.sql", "CREATE TABLE sales.old (id BIGINT);\nGRANT SELECT ON sales.old TO bi;\n")
    pondra("apply", "prod")
    os.remove(os.path.join(proj, "objects/sales/old.sql"))
    checks["a table and the grant on it taken out of the files go together with --prune"] = "sales.old" in pondra("apply", "prod", "--prune") \
        and "nothing" in pondra("plan", "prod", "--prune").lower()
    named = subprocess.run([bin, "status", "--all", "prod"], cwd=proj, env=env, capture_output=True, text=True)
    checks["pondra status --all with an environment: refused, as clap refuses a conflict (exit 2)"] = named.returncode == 2


def local_check(bin, work, checks):
    """A project that names no server works whole on this machine (ADR-206): `apply` on main makes `lake/`; a branch is a clone of
    `local` in `lake.branches/`, beside it and out of Git, where its view is applied and not in lake/, and its changed row is in
    `pondra diff`; `branch` lists it, `branch -d` drops it and `branch f` makes it again; a checkout with no lake/ refuses by name;
    `ci init` writes the pull request job alone, with no secret and pondra.toml as it was, and `ci pull-request 1` runs it."""
    root = os.path.join(work, "local")
    proj, clone = os.path.join(root, "shop"), os.path.join(root, "shop-clone")
    env = {**os.environ, "PONDRA_HOME": os.path.join(root, "home"), "GIT_CONFIG_GLOBAL": os.devnull}
    for k in ["PONDRA_ENV", "PONDRA_TOKEN", "GITHUB_ACTIONS", "GITHUB_REPOSITORY", "GITHUB_EVENT_PATH", "GITHUB_STEP_SUMMARY", "GITLAB_CI"]:
        env.pop(k, None)
    os.makedirs(proj)

    def pondra(*args, cwd=proj, ok=True):
        r = subprocess.run([bin, *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=600)
        if ok is not None and (r.returncode == 0) != ok:
            raise RuntimeError(f"pondra {' '.join(args)}: exit {r.returncode}\n{r.stdout}{r.stderr}")
        return r.returncode, r.stdout + r.stderr

    def git(*args, cwd=proj):
        subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True)

    def commit(message):
        git("add", "-A")
        git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", message)

    def status():
        return subprocess.run(["git", "status", "--porcelain"], cwd=proj, env=env, capture_output=True, text=True).stdout

    git("init", "-q", "-b", "main")
    pondra("init")
    put(proj, "objects/schemas.sql", "CREATE SCHEMA sales;\n")
    put(proj, "objects/sales/orders.sql", "CREATE TABLE sales.orders (id BIGINT);\n")
    commit("first")
    lake = os.path.join(proj, "lake")
    _, first = pondra("apply")
    checks["apply on main with no server: lake/ is made, and the project's objects are in it"] = os.path.isdir(lake) and "local:" in first
    if not checks["apply on main with no server: lake/ is made, and the project's objects are in it"]:
        checks["(local apply)"] = first

    pondra("branch", "f")
    folder = os.path.join(proj, "lake.branches", "f")
    checks["pondra branch f: its database is in lake.branches/f, beside lake/, and Git sees nothing of either"] = \
        os.path.isdir(folder) and os.path.isfile(os.path.join(proj, "lake.branches", ".gitignore")) and status() == ""

    put(proj, "objects/sales/shown.sql", "CREATE VIEW sales.shown AS SELECT id FROM sales.orders;\n")
    commit("a view on f")
    pondra("apply")
    pondra("sql", "--dir", lake, "INSERT INTO f.sales.orders VALUES (1)")
    _, diffed = pondra("diff")
    checks["pondra diff on a branch with no server: the view it adds, and the changed row, against local"] = \
        "shown" in diffed and re.search(r"\|.*orders.*\|\s*1\s*\|\s*0\s*\|\s*0\s*\|", diffed) is not None
    if not checks["pondra diff on a branch with no server: the view it adds, and the changed row, against local"]:
        checks["(local diff)"] = diffed

    git("switch", "-q", "main")
    _, st = pondra("status")
    checks["the branch's view is in its own database and not in lake/: status on main finds nothing to apply or capture"] = "nothing differs" in st
    _, listed = pondra("branch")
    checks["pondra branch lists f"] = re.search(r"^\s+f\s+from local", listed, re.M) is not None

    pondra("branch", "-d", "f")
    _, listed = pondra("branch")
    checks["pondra branch -d f: f is off the list, and its folder is kept as a dropped database is"] = \
        re.search(r"^\s+f\s+from", listed, re.M) is None and os.path.isdir(folder)
    pondra("branch", "f")
    _, listed = pondra("branch")
    checks["pondra branch f again makes it again, from the kept folder"] = re.search(r"^\*?\s*f\s+from local", listed, re.M) is not None

    git("switch", "-q", "main")
    before = open(os.path.join(proj, "pondra.toml")).read()
    pondra("ci", "init", "--host", "github")
    wf = glob.glob(os.path.join(proj, ".github", "workflows", "*.yml"))
    text = open(wf[0]).read() if len(wf) == 1 else ""
    checks["ci init with no server: one workflow, the pull request job alone, no secret, no closed job, no push"] = \
        len(wf) == 1 and text.count("pondra ci pull-request") == 1 and "secrets." not in text and "PONDRA_TOKEN" not in text \
        and "closed" not in text and "push:" not in text and "  pull-request:" in text
    checks["ci init with no server leaves pondra.toml as it was"] = open(os.path.join(proj, "pondra.toml")).read() == before
    _, again = pondra("ci", "init", "--host", "github")
    checks["a second ci init with no server keeps the workflow as it was"] = "(as it was)" in again

    code, said = pondra("ci", "pull-request", "1", ok=None)
    checks["ci pull-request 1 with no server: applies to local, tests, and says there is no base to compare with (exit 0)"] = \
        code == 0 and "No base to compare with: the project names no server." in said
    if not checks["ci pull-request 1 with no server: applies to local, tests, and says there is no base to compare with (exit 0)"]:
        checks["(local pull request)"] = said
    code, closed = pondra("ci", "pull-request", "1", "--closed", ok=None)
    checks["ci pull-request 1 --closed with no server: nothing to drop (exit 0)"] = code == 0 and "nothing to drop" in closed

    git("clone", "-q", proj, clone, cwd=root)
    git("switch", "-q", "-c", "g", cwd=clone)
    code, refused = pondra("apply", cwd=clone, ok=None)
    checks["a checkout with no lake/ on a branch is refused by name: pondra apply local first"] = code != 0 and "pondra apply local first" in refused


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--new", default=os.path.join(HERE, "..", "target", "release", "pondra"), help="this build's binary")
    ap.add_argument("--work", default="", help="where the lakes and the project go (default: a new temporary folder, removed if every check passes)")
    ap.add_argument("--port", type=int, default=9790)
    a = ap.parse_args()
    work = a.work or tempfile.mkdtemp(prefix="pondra-project-")
    os.makedirs(work, exist_ok=True)
    checks = {}  # (filled as it goes: a step that raises keeps the checks before it)
    try:
        project_check(os.path.abspath(a.new), work, a.port, checks)
    except Exception as e:
        checks.update({"ran to the end": False, "error": str(e)})
    try:
        limited_ci_check(os.path.abspath(a.new), work, a.port + 10, checks)
    except Exception as e:
        checks.update({"limited ci ran to the end": False, "limited ci error": str(e)[:1000]})
    try:
        stages_check(os.path.abspath(a.new), work, a.port + 30, checks)
    except Exception as e:
        checks.update({"stages ran to the end": False, "stages error": str(e)[:1000]})
    try:
        local_check(os.path.abspath(a.new), work, checks)
    except Exception as e:
        checks.update({"local ran to the end": False, "local error": str(e)[:1000]})
    try:
        fence_check(os.path.abspath(a.new), work, a.port + 20, checks)
    except Exception as e:
        checks.update({"fence ran to the end": False, "fence error": str(e)[:1000]})
    finally:
        # (by the binary's own name: a copy under another name escapes `pgrep -x pondra`)
        for p in subprocess.run(["pgrep", "-x", os.path.basename(a.new)[:15]], capture_output=True, text=True).stdout.split():
            try:
                if work in open(f"/proc/{p}/cmdline").read():
                    os.kill(int(p), 15)
            except OSError:
                pass
    ok = all(v is True for k, v in checks.items() if k not in ("error",) and not k.startswith("("))
    print(json.dumps({**checks, "ok": ok}, indent=1, ensure_ascii=False))
    if ok and not a.work:
        shutil.rmtree(work, ignore_errors=True)
    elif not ok:
        print(f"(the lakes and the project kept in {work})", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
