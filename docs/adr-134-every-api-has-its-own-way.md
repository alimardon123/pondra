# ADR-134: every API has its own way to do what SQL does

*Accepted 2026-12-26 (the owner's yes to the plan "Every API matches SQL"). It changes check (6) of
`docs/agents/new-kinds.md`, which said "a client verb only where SQL can't".*

## The problem

SQL is Pondra's main language, and every client can send it. But Python and JavaScript had methods for queries, files and
rows, and none for most of the rest: making a table, granting a right, loading a folder. A web page had no client at all: it
wrote requests to a `Page` by hand.

## The decision

1. **A statement has a method in Python and JavaScript, or a written reason why it stays SQL.** The method only writes the
   SQL and sends it: what a statement means is the engine's alone.
2. **The method's name is SQL's own words, and so are its options:** `CREATE TABLE … PRIMARY KEY` is
   `create_table(…, primary_key=…)` and `createTable(…, { primary_key })`. PySpark keeps Spark's and Delta's names.
3. **One definition** makes Python's and JavaScript's method (`tools/statement_verbs.json`, beside the frames'
   `tools/frame_verbs.json`): the statement's text with its arguments' places, 64 of them so far. `tools/statement_verbs.py`
   writes both clients' methods and the reference's tables from it. `tools/statements_check.py` calls each method in both
   languages (the same text), runs it on a node, and fails for a name in `pondra.statements` with no method and no reason.
4. **HTTP's own way is `POST /sql`.** A statement gets no address of its own.
5. **Left as SQL:** `MATCH_RECOGNIZE`, `SET`, `PRAGMA`, `PREPARE`, `DECLARE`, rare admin (identity providers, indexes,
   sequences, types, `LISTEN`), and grants, secrets and shares in PySpark, which Spark has no names for.
6. **A web page is a form of the same client.** `connect()` there is a lake in memory and `connect("shop")` one kept in that
   browser. `js/page.js` gives the client the page's engine where `here()` gives it a process's, so everything above the
   request is the same code. `npm install pondra` carries both.

## The page's package

- The module goes in the `pondra` package itself, not one of its own: one install, one version. It is compressed (67 MB of
  wasm in 19 MB) and `page.js` unpacks it as it arrives, so its size on the wire doesn't depend on how a server is set up.
- The client's imports of Node's modules are ones a bundler doesn't follow. Vite 8 and webpack 5 build a page from the
  package with nothing set up; esbuild leaves copying the module's file to the user.
- A page holds one lake at a time, and listens on no port. A bucket is refused, as a page has no keys for one: it connects
  to a node.

`tools/connect_check.mjs` makes the package as a release does and runs a new user's first steps on it, with no process
(`tools/web_check.mjs` runs it in CI) and, with `--browser`, in Chromium.

## Not covered yet

`append`, `lookup`, `watch`, `live` and writing an array of rows answer 404 in a page: its engine has no such routes.
The merge builders' missing options and the reshaping of frames come next.
