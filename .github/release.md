## What's new in 0.91.2 (since 0.91.1)

**A security fix. Upgrade where several people sign in to one server.**

- **A signed-in user could send other users' reads and writes of files to a server of their own.** They made a temporary secret for a bucket that others read, or with the name of a connection's secret, and gave it their own `ENDPOINT`. Another user's statement could then read its files from there, or a `COPY … TO` could write its rows there. No key was shown to them. A temporary secret now serves only the session that made it, and a connection always signs in with the secret an admin gave it.
- **Who it concerns:** servers of 0.91.1 and before with accounts for people you don't fully trust, that read or write files in a bucket or through a connection. A lake that only you use isn't concerned, nor are the lake's own tables.
- **Two sessions that read one bucket, each with a key of its own,** no longer refuse each other now and then.

**What you may have to change:** a secret that you name in `ATTACH` is the lake's own, made with `CREATE SECRET`, as one in `CREATE CONNECTION` is. One made with `CREATE TEMPORARY SECRET` is refused there.

Nothing else changed. Everything new in 0.91 is in [0.91.1's notes](https://github.com/alimardon123/pondra/releases/tag/v0.91.1), and so is what to change when you come from 0.90.

## Coming from 0.33.0 or before

Read [0.90.6's notes](https://github.com/alimardon123/pondra/releases/tag/v0.90.6) first: what is new since 0.33.0, and how to upgrade from it.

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
