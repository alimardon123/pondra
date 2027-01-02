## What's new in 0.92.0 (since 0.91.1)

- **Live views cost a write less.** A write beside a view over a join reads only the rows it joins, about half the work. Many writers beside a live view share one commit: 32 of them on a slow bucket write about 440 times a second, where it was 48. The changes of a grouped view can be followed.
- **Unique indexes over an expression and with a `WHERE`**: `CREATE UNIQUE INDEX ON users (lower(email)) WHERE deleted_at IS NULL`, and `ON CONFLICT` names them.
- **A transaction keeps its views, types, functions, comments and schemas to itself until `COMMIT`**, so a migration that fails halfway leaves nothing behind.
- **Teams.** What CI does is two commands, `pondra ci pull-request` and `pondra ci release`, and a project with no server works whole on a laptop.
- **Files.** The files of a folder may give a column different types.
- **Faster.** TPC-H's first query over a table in memory takes 15% less time, and recursive queries take a half to an eighth of theirs.
- **PySpark.** A Spark session opens the usual way, with only the import changed.
- **Postgres's statements for what Pondra hasn't**, such as `CREATE TRIGGER`, say what to write instead.

### What you may have to change

[The releases page](https://alimardon123.github.io/pondra/reference/releases/) lists it.

## Coming from 0.90.6 or before

Read [0.91.1's notes](https://github.com/alimardon123/pondra/releases/tag/v0.91.1) first. From 0.33.0 or before, read [0.90.6's](https://github.com/alimardon123/pondra/releases/tag/v0.90.6) before those: they say how to upgrade.

## Install

| You have | Run | Then |
|---|---|---|
| Windows | `irm https://github.com/alimardon123/pondra/releases/latest/download/install.ps1 \| iex` | `pondra` |
| Linux, macOS | `curl -fsSL https://github.com/alimardon123/pondra/releases/latest/download/install.sh \| sh` | `pondra` |
| Python | `pip install pondra` (add `pyarrow` for pandas, Polars and Arrow) | `pondra`, `python -m pondra`, or `import pondra` |
| Node | `npm install -g pondra` | `pondra`, or `npx pondra` with no install |
| A web page | `pondra-web.tar.gz` below: `pondra_web.js` and its `.wasm`, served from your site | `new Page()` ([Pondra in a browser](https://alimardon123.github.io/pondra/guides/browser/)) |

The files below: the binary alone for each platform (`pondra-<platform>.tar.gz` / `.zip`, what the
installers download), the Python wheels, the npm packages and the page's module (`pondra-web.tar.gz`). What changed is in the commits
below and in [`docs/prototype-status.md`](https://github.com/alimardon123/pondra/blob/main/docs/prototype-status.md).
