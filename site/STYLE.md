# Writing Pondra's docs

The site is for **users**: someone who wants to load data, query it, stream it, and use Pondra
from their tools. The ADRs in `docs/` are for builders. Say what a thing does and how to use it,
not why it was designed so. Link to a design note only when a reader would want the reasons.

## Voice

- Plain, short sentences. Say "you". Put the answer first, then the details.
- A page opens with one or two sentences: what this is, and when you'd use it.
- Show, then explain. Every feature gets a small example you can paste and run.
- Name things the way SQL does (`CREATE MATERIALIZED VIEW`, `MERGE`), then the clients' names.
- No marketing words: "blazing", "seamless" and "powerful" are out. Numbers are fine if the repo
  measured them (`docs/prototype-status.md`), with what was measured.
- Admit limits where a user would hit them, in an `<Aside type="caution">`.

## Where a page goes

The site has four sections, each a top-level group of the menu in `astro.config.mjs` (`src/tabs.ts` shows a
page its own section's menu). Ask what the reader came for:

- **Start**: to understand Pondra and run it for the first time. Tutorials read in order, then how it works.
- **Guides**: to get one job done. Each is one task, shown by example.
- **Operate**: to run it for others: servers, clusters, security, backups.
- **Reference**: to look something up: every statement, function, method, route, flag and setting.

A page is one of these kinds, never two: a guide links to the reference for every option instead of
listing them, and a reference never teaches. `PAGES.md` says what each page covers, so each thing is
said once: on its owning page. Elsewhere, one line and a link.

**A new feature lands with its docs:** a line and an example on *Everything Pondra does*
(`start/features.mdx`, in its group), a section on the guide that owns its area, and its rows in the
reference (a statement, a function, a method, a route, a flag, a variable). A new page goes into the
sidebar group of its kind, in `astro.config.mjs`, and into `PAGES.md`.

## Pages

- Frontmatter: `title` (short), `description` (one sentence, for search results). `setup:` is SQL
  that `tools/docs_check.py` runs before the page's examples (hidden from readers). Use it only for
  data a page needs and doesn't show making. The sidebar's order is `astro.config.mjs`'s, not the
  page's.
- Use `.mdx` when you need components:
  `import { Tabs, TabItem, Aside, Card, CardGrid, Steps, LinkCard } from '@astrojs/starlight/components';`
- Headings start at `##`. Keep sections short, and make every heading a task or a noun a reader
  would search for.
- Link to other pages with site-relative paths: `/pondra/guides/views/`.

## Examples: every one runs

`tools/docs_check.py` runs each page's code blocks in order, against a fresh node. The node has
HTTP on 8080, Postgres on 5432, Kafka on 9092, Flight on 8815, and Python functions on. So:

- **`sql` blocks** go to `POST /sql`. Several statements in one block are fine.
- **`python` blocks** share one interpreter per page. Connect once, at the top of the page:

  ```python
  import pondra
  db = pondra.connect("http://localhost:8080")
  ```
- **`python cell` blocks** are the console's Python cells: they run on the node, as
  `DO LANGUAGE python`, with `db` and `pondra` already there (no connect).
- **`js` blocks** run on their own, as ES modules: `import { connect } from "pondra";` and top-level
  `await`.
- **`bash` blocks** run in a fresh folder, with `pondra` on `PATH`.
- A block that can't run here (a second machine, Windows, cloud credentials, a command that
  serves until stopped) gets `norun` in its info string:
  ````md
  ```bash norun
  pondra serve --dir s3://my-bucket/lake --addr 10.0.0.5:8080
  ```
  ````
  Use `norun` as little as you can. A reader trusts examples that run.
- Each block says its kind to the reader (`SQL`, `Python`, `PySpark`, `HTTP`, `CLI`…): `ec.config.mjs` reads it from
  the block's language and its code, so there is nothing to write.
- Output shown to readers goes in a `text` block after the example (never run). It is drawn as an answer.
- Every page's examples start from an empty lake. Make what they need, or use `setup:`.

## How code is laid out

Code is read before it is run, so it is laid out for the eye, in every language:

- **Empty lines between steps.** One empty line between two statements, or between two steps of a script. Only
  one-line statements that start with the same word (a run of `ALTER`, `DROP` or `GRANT`) may stay together, under one
  comment that says what the run does.
- **A short comment over each part**, saying what it does or why in the reader's words: `-- Keep only each user's
  newest row`. Never the code read aloud (`-- Select from orders`). A block that is one statement needs none, unless
  something in it is not plain, nor does an `INSERT INTO` that only puts in the rows to try.
- **A clause to a line** once a query is longer than a short line: `SELECT`, `FROM`, `WHERE`, `GROUP BY` and `ORDER BY`
  each start a line, and rows of `VALUES` and long lists of columns get a line each, in from the left by two spaces.
- **At most 88 columns**, so nothing wraps on the page.
- **SQL's words in capitals, names in lower case**, Pondra's own words too (`ASOF JOIN`, `EMIT FINAL`). The page's
  colours read them by that (`src/sql-words.mjs`), so there is no list of words to keep.

```sql
-- One row per user: the key says which row a write replaces
CREATE TABLE users (
  id   BIGINT PRIMARY KEY,
  name VARCHAR,
  plan VARCHAR
);

INSERT INTO users VALUES
  (1, 'ann', 'free'),
  (2, 'bob', 'free');

-- Bob upgrades: the row with his key is replaced
INSERT OR REPLACE INTO users VALUES (2, 'bob', 'pro');

-- Who is on which plan now
SELECT id, name, plan
FROM users
ORDER BY id;
```

`python3 tools/docs_check.py --layout [page…]` checks it, and runs with every page in CI.

## The same thing in every language

Where a feature exists in SQL and in the clients, show it with synced tabs:

```mdx
<Tabs syncKey="lang">
  <TabItem label="SQL">
    ```sql
    SELECT user, sum(amount) AS total FROM orders GROUP BY user;
    ```
  </TabItem>
  <TabItem label="Python">
    ```python
    db.sql("SELECT user, sum(amount) AS total FROM orders GROUP BY user").to_pandas()
    ```
  </TabItem>
  <TabItem label="Frames">…</TabItem>
  <TabItem label="PySpark">…</TabItem>
  <TabItem label="JavaScript">…</TabItem>
</Tabs>
```

A statement is written once, as `<Ways sql={`…`} />` (import it with
`import Ways from '../../../components/Ways.astro';`, the path relative to the page). It shows the SQL,
Python, PySpark, JavaScript, CLI and HTTP tabs from `site/src/ways.json`. Where an API has words of its own
for it, give them by the tab's name: `python={`…`}`, `pyspark={`…`}`, `javascript={`…`}`; the others send
the SQL. Spark SQL reads Spark's words, not all of ours: say `ours` on such a `<Ways>`, and
PySpark sends it through `spark.con.sql`. A write with `RETURNING` prints its rows by itself.
`db`, `spark`, `col`, `F` and the rest are there already (`first` in `ways.json`): an example doesn't import or
connect, and `<Connect />`, once on a page of options, shows those lines. Where an API has no way at all, leave its tab out: `without={`JavaScript`}`. `docs_check.py --way PySpark` runs every page as one API writes it. Output still goes in a
`text` block after it, as the program prints it: the site takes the box around a table off.

## A page of options

A statement's own page (`sql/merge.mdx` is the model) goes from one example to all of them: what it does
and its most common use, the syntax, a table of every option, then each option with what it does, when to
use it, an example in every API and the rows it leaves, then whole jobs, what it answers, and what to know.
Its frontmatter says `setup:`, the rows every example starts from, and `after:`, a query. `docs_check.py`
runs each `<Ways>` from a fresh `setup:` in every API it shows, and each must leave the rows the page
shows. A query must answer with them, so a page of queries leaves `after:` empty.

Rows never come from nowhere. When a reader would run a query next to see them (the call of a function just
made, the read of a view), give the `<Ways>` that query as `then={`…`}`: every tab shows it in its own API's
words, and its rows are what the page shows. An `after={`…`}` of an example's own is for the checks alone, for
rows that explain themselves, such as a table's definition.

Labels are always exactly `SQL`, `Python`, `Frames`, `PySpark`, `JavaScript`, `CLI`, `HTTP`, `psql`, in
that order, and only the ones that apply. The reader's choice is remembered across the site.

## The start page

`index.mdx` is the one page with its own layout (`components/home/`, `styles/home.css`). It answers, in this
order: what Pondra is, how light it is, where it runs, how each API asks the same question, what connects to
it, and where each topic is. Its code is run and laid out like any other page's, and its answers are real.
A new topic page joins its topic's links there; no topic has more than five. No layout is used twice, there is
one accent, and nothing moves for a reader who asked for less motion.

## How it looks

The look is `src/styles/pondra.css` over Starlight's, and the parts are in `src/components/`. A new page or part uses
what is there:

- One accent, from `brand/colors.css`, for links, the page you are on and an answer's block. Nothing else is coloured
  but code.
- Three corner sizes: 16px for a sheet, 14px for a block in it, 10px for what you press.
- Both themes, always: look at a new part in each. Text keeps a contrast of 4.5 to 1.
- Motion only says that something changed, and stops where the reader asks for less of it. Nothing listens to scrolling.
- Icons are Phosphor's, one for each group of the menu, and none in the text.
- A table fits the page: four columns at most, short cells, and a long name in the last one, where it may break. A
  fact that repeats on every row goes in the sentence above the table. On a phone, a row of up to three columns folds
  with its last cell under the others, so that is where the sentence goes.
- A page has one title and no label above it. Boxes are for a warning or a choice, not for making a page look full.

Before a change of look goes in, open the pages it touches at 1300 and 390 pixels wide, in both themes: no page
scrolls sideways, and at 1300 no table does.

## Facts

Write only what the code does today. The sources are: `README.md`, `docs/dataframe-api.md` (the
name table), `docs/lake-format.md`, the ADRs, `python/pondra/`, `js/index.js`, `src/main.rs` (the
command line), `src/server.rs` (the HTTP routes), and `tools/harness.py` (tested usage). When in
doubt, run it. If a page's example fails, fix the example, not the check.
