# The console and the page

The invariants to read before changing the console's files, budget, registry and settings, what loads later (`console.rs`, `src/console/`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

138. **The console asks only the node that served it** (no CDN or other hosts; its page, modules
   and style sheet are `include_str!`ed and its fonts `include_bytes!`ed from `brand/fonts/`;
   extensions are the node's own files). `console_check.py`: "every request went to the node", in
   every part, with and without an extension.
145. **Everything the console shows is registered** (`core.js`: `register.*`), the core's own
   parts as an extension's: its views (Data, Workspace, Details, Variables, Runs: `register.view`,
   either side), its kinds of file (`register.doc`), cells, answers' views and actions;
   registrations made while the page starts are drawn with the core's (`started` is set after the
   first drawing). `console_check.py`: the extension's section, tab, view and action; views moved.
146. **The console's files are tagged by their contents** (`console::FILES`: a hash, `no-cache`,
   `304` on a match), so a new binary's console is never a stale one; gzipped when the browser
   takes it; the console's own scripts and style sheet served without whole-line comments,
   blank lines and indentation (`console::lean`: a comment after code too, when no quote or `/`
   follows its `//`), so they hold no string or template literal over several lines. `console_check.py` (every part runs the served code; `budget`: the 304s).
149. **The console keeps its budget** (ADR-034 §7): its scripts and style sheet at most 70 KB
   gzipped as served, first paint under 400 ms, a key under 8 ms in a 1,000-line file, a 10,000-row
   scroll's p95 frame under 20 ms; and axe finds nothing (WCAG 2.1 AA, contrast included), light
   and dark. A change that breaks one makes room first (the ADR's measures: a line highlighted at
   a time, the width in steps, rows drawn in sight). `console_check.py` (`budget`, `layout`).
150. **The editor's highlighting is the whole text's** (`editor.js` `LINE`): each line highlighted
   from the state the one before left (a block comment, a quote, a triple-quoted string), and
   again only as far as a change moves that state, which is what opened a run (`/*`, a quote),
   never a word (an alias `c` once opened a comment). `console_check.py` (`budget`: the lines drawn
   equal to the whole text highlighted, after edits that open and close comments and quotes;
   `files`: an alias `c`).
168. **The console's settings are the machine's** (`console::settings`, `save_settings`): read by
   anyone, written only from loopback, one JSON object of at most 64 KB, written whole (a temporary
   file renamed); a page on another machine keeps its own in its browser. `console_check.py` (`layout`).
170. **What the page needs later loads later** (ADR-034 §7, round 29): Runs, Variables, Settings,
   search and choosing the Python (`more.js`), a table's, a file's or an answer's details and a
   table's profile (`details.js`), a data file (`data.js`), charts
   (`chart.js`), plans (`plan.js`) and their style (`more.css`) load the first time they are used,
   through `R.helpers` (no import of `console.js`); each at most 8 KB gzipped. The first load stays
   within 149's 70 KB. Markdown (`md.js`), Jobs (`jobs.js`), Settings, the key list and the
   sign-in dialog (`settings.js`), a SQL file's Messages and its answers' numbers in the gutter
   (`stmts.js`), and the files' menus and a cell's ⋯ (`more.js`) too. A SQL file's editor and
   answers (`sqlfile.js`, as `pyfile.js` is a Python file's), renaming a file (`rename.js`), the
   tabs' and the panes' menus (`tabs.js`), live queries (`live.js`), the database pill's menu and
   New database (`objects.js`), the grid's editing, menus and filter dialog (`gridmore.js`), the
   Data tree's other objects (`groups.js`), uploads (`upload.js`), users, roles and who has access
   (`access.js`), a table's own tab (`table.js`), and a sign-in's return through a provider (`sso.js`, which core.js waits for only when the address carries one) too; the lake's summary loads with Details
   (`details.js`). `console_check.py` (`budget`).
172. **A notebook's Markdown runs nothing** (`md.js`): the text's HTML is escaped but for tags that
   can't run script or load anything (`br`, `kbd`, `sub`, `sup`, `u`, `mark`, …, no attributes); a
   link is followed only to `http(s):`, `mailto:`, a place in the page or a lake file; a picture is
   `http(s):`, a `data:image/…` or a lake file read with the page's token. `console_check.py` (`work`).
174. **The console's actions are SQL (or its Python)** (`objects.js`, ADR-034's third list): every
   menu on an object runs or opens the statement it stands for, one that can't be undone asked
   first; a kind of object is `register.objectKind`, an action `register.objectAction`, so new
   objects (users, grants, flows, an extension's) add a kind, not a tree. `console_check.py` (`work`).
623. **A page's lines are made only while they are read, and end with the page** (`page::Lines`, ADR-153). `/watch` and `/live` in a page
   are the node's own functions (`follow::watch`, `live::open`); each piece is pulled under `panics::work`, as a request runs, so a panic
   ends the lines with an error and a page's memory watch sees it. A page keeps its open lines weakly; `close` and `ending` shut the
   member's door for them (`drain::shut_door`) and drop what they hold: any other owner of the member would keep its lake open.
   A route the page shares takes no axum type. tests/page_lake.rs, `tools/web_check.mjs` (`linesCheck`)
