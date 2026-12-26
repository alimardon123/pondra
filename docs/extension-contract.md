# The extension contract

What an installed extension may count on from every Pondra 1.x, how it moves from one release to the next, and how long a
part that is going away stays. It is the one reference for extension authors and for the core: ADR-075 (accepted 10-24)
decided the shape, and redesign step 15 builds the rest on it (`designs/redesign/redesign.md`, row 15). Built-in
extensions, compiled into the binary, are not held to it: they use the registry's Rust, which may change in any release.

## What 1.0 keeps

Kept by every 1.x and checked by `docs/surface.json` (`tools/surface.py`): once the file is promised, a pull request that
removes or changes one of these fails.

- **The world** `pondra:extension@1.0.0` (`wit/extension.wit`): `describe`, `call`, in `extension-with-tables` `open`,
  `next` and `close`, in `extension-with-statements` `statement`, in `extension-with-aggregates` `update`, `merge`
  and `finish`, and in `extension-with-file-formats` `infer`, `read-open`, `read-chunk`, `read-close`, `write-open`,
  `write-batch` and `write-finish`. A later world adds exports and keeps these.
- **Each import at `@1`:** `pondra:log/log@1.0.0`, `pondra:clock/clock@1.0.0`, `pondra:http/http@1.0.0`,
  `pondra:settings/settings@1.0.0`, `pondra:secret/secret@1.0.0`, `pondra:files/files@1.0.0` and
  `pondra:request/request@1.0.0` (`wit/deps/`).
- **`describe()`'s JSON:** `name`, `version`, each function's `name`, `arguments`, `returns`, `volatile` and `columns`
  (each `name` and `type`), a type written as Arrow's `DataType` displays it; each aggregate's `name`, `arguments`,
  `returns` and `state` (the types of the columns a group's state is kept in); each kind's `name`, `about` and `schema`
  (a JSON Schema of an object, of which a host reads `type`, `properties`, `required`, `items` and `enum`); each
  statement's `words` and `about`; each file format's `name`, `suffixes`, `options` and `about`; `network`, the hosts
  a part that imports `http` reaches; `secrets`, the names of the lake's secrets a part that imports `secret` reads;
  `files`, the places a part that imports `files` reads from; each setting's `name`, `type`, `default` and `about`; and
  `requires`, the installed extensions it needs, each a `name` and a `version` range (below); and each job's `name`,
  `every` (a task's SCHEDULE) and `about`. The JSON only grows, and a
  host passes over fields it doesn't know, so an extension may say more than the host it runs on reads.
- **How a request is sent** (`http@1`): `fetch` takes a method, an `https://` URL, headers and a body, and answers the
  status, headers and whole body, or why there was none (`not-granted`, `refused`, `timed-out`, `too-big`, `failed`). It
  reaches only a host its grants name, written as the URL has it with its port unless that is 443, and only at an address
  of the public internet, each name checked as it resolves. A redirect is followed, ten at most, only to a granted host;
  one elsewhere is the answer. `host`, `content-length`, `transfer-encoding` and `connection` are the host's to write, and
  `authorization`, `cookie` and `proxy-authorization` don't go on to another host. It has what is left of its call's time
  (`PONDRA_EXTENSION_SECS`), less a tenth the call keeps to answer without it (`timed-out`), and its body at most the
  bytes left of its call's memory (`PONDRA_EXTENSION_MB`, `too-big`). Every function of a part that imports it is volatile.
- **How a setting is read** (`settings@1`): `describe()` declares each, a lower-case word of type `text`, `int`, `float`
  or `bool` with a default of its type or none. A session sets one under the extension's name, `SET h3.resolution = 9`,
  checked against its type as it is set (22023; a name not declared is 42704), and `RESET` or `DEFAULT` unsets it. `get`
  answers what the caller's session set, else the default, as text (`true` or `false` for a `bool`), and none for a name
  not declared. A query's calls read its session's values as it was planned, so every call of one query reads the same,
  and a query of a session that set one runs on its node. `SHOW ALL` (`pondra.settings`) lists each, by
  `<extension>.<name>`.
- **How a secret is read** (`secret@1`): `value(name)` answers the fields of the lake's secret `name` (`key_id`,
  `secret`, `token`, …, and `type`), each by its name, as the lake keeps it when the call's query is planned, for a secret
  its INSTALL lends it (`WITH (secrets = '…')`), never a session's temporary one; or why not, as text: not lent, or gone.
  A name is lower-case letters, digits, `_` and `-`.
- **How a file is read** (`files@1`): `size(url)` and `read(url, offset, length)` (fewer bytes at its end) read a file
  only under a place its INSTALL grants (`WITH (files = 's3://maps/, @tiles/')`: a URL prefix, whole or followed by a path,
  no `.` or `..` after it) and only where the call's caller may read it, as their own `read_parquet` would (a secret that
  covers it for them, or a connection granted to them): both must hold, or the answer says which didn't (`not granted: …`,
  or the caller's refusal). Never a path on the node's own disk. A read has what is left of its call's time, less a tenth,
  and at most the bytes left of its call's memory (`too big`). Every function of a part that imports it is volatile, and a
  query that calls one runs on the node it was asked of, the one that knows its caller.
- **How a statement asks a query** (`request@1`): `query(sql)` answers the rows of a read-only query run as the caller
  of the statement the extension is carrying out, with the caller's rights and nothing more (a grant's filter leaves the
  caller's rows), as Arrow IPC stream bytes; or why not, as text. A write is refused (25006): what a statement changes goes
  in its `{"sql": …}` answer, run as its caller. Only a part whose `describe()` names statements imports it (a part that
  imports it and names none is refused at load, 22023), and it answers only during `statement`: a function takes the rows
  it needs as its arguments, so a query never waits inside another query's call. A query has what is left of its call's
  time and at most the bytes left of its call's memory, and counts one deeper among the statements a statement answers
  with (16 at most).
- **How an aggregate is called:** the host keeps each group's state, a row of the `state` columns, NULL in every column
  for a new group, and the extension keeps nothing between calls. `update(name, states, rows)` is given the states of the
  groups a batch touches (numbered 0 to n-1) and the batch's rows, a column per argument and a last `UInt32` column naming
  each row's group; `merge(name, states, partials)` the same with other partial aggregates' state columns for rows;
  `finish(name, states)` answers one column of `returns`, a row per state. Each is Arrow IPC stream bytes, as `call` is,
  and each answers the groups' new states. One call a batch, never one a row or a group.
- **How a file format is called:** a host makes an instance for each file it reads or writes and drops it after.
  `infer(format, head, options)` answers the columns as JSON (`[{"name", "type"}]`) from the file's first 1 MiB (the whole
  file when it is smaller), one it finds no value for as `Null`, which the read is then asked to give as text;
  `read-chunk(handle, bytes, last)` is given the file's bytes in order, in pieces, and answers
  the rows they complete as Arrow IPC stream bytes, keeping a row a piece cuts until the next; `write-batch` answers the
  bytes that write a batch, and `write-finish` the file's last bytes. `options` are the caller's, a JSON object of strings.
- **What `statement` answers:** `{"sql": […]}`, run in order as the caller; `{"put": {"kind", "name", "definition"}}`; or
  `{"drop": {"kind", "name"}}`. Later answers are additions.
- **Who vouches for an extension:** three roots. Pondra's index signs what its CI built from source; the lake's admin key
  loads only in that lake; after 1.0, repositories a lake names, each pinning its keys by fingerprint. Each signer is an
  ed25519 key known by its fingerprint, and a node loads an unsigned extension only when its admin starts it with
  `PONDRA_ALLOW_UNSIGNED_EXTENSIONS=true`. The record keeps where each extension came from and which key signed it, so a
  new root changes no record; `extensions()` shows both as `installed_from` and `signed_by`.
- **SQL and the request API**, as ADR-068 keeps them: what an extension says to Pondra through `request@1` is what a
  client may say through a door.

Not part of the contract: anything in Rust (the registry's types, DataFusion's traits, the sections' code), the catalog's
keys, and the `/cluster/*` routes. An extension never links Pondra's Rust, which is why no release asks for a rebuild.

## What an app package will keep (named now, built after 1.0)

An app built on Pondra (an editable sheet comes first) is an installed extension package and nothing else: a folder or a
zip with `pondra-extension.toml` (ADR-075 §1) holding its schema and tasks, its routes, its pages, and its own role with
its grants. 1.0 builds none of it: no page or route of a package is served, and no container runtime is started (`[app]`
comes at 1.3, as ADR-075 has it). It names the parts here so that a 1.x adds them as additions, not a break:

- **Its schema and tasks:** the objects of its `sql/*.sql`, made as it is installed and listed with the package as their
  `origin`; `UNINSTALL` is refused while they hold data, as it is today while a kind of the extension's has objects.
- **Its routes:** entries in the registry's routes section (redesign §5, "routes and listeners"): a path under
  `/apps/<package>/`, the right it needs, and its handler, an export of a later world, run as the signed-in caller narrowed
  to the package's grants. A package claims no path outside its own prefix.
- **Its pages:** its static files and console modules (ADR-075 §5) served under `/apps/<package>/`, the console's origin,
  with the viewer's session; every request a page makes goes to its node, as the console's do.
- **Its own role and grants:** work no caller is there for (its tasks, its jobs) runs as a role of the package's own, made
  as it is installed, with only the grants its manifest asks for. `INSTALL` shows them and refuses until they are written
  in its `WITH`, as it does for `network`, `secrets` and `files` (ADR-075 §6, §10), and `SHOW EXTENSIONS` lists them. A
  call made for a caller still runs as that caller (below): only the package's own work runs as its role.

## How versions move

- **The rule:** a Pondra loads an extension when it offers every import the extension needs, and calls only the exports
  it knows (ADR-075 §3).
- **Backward, always:** a newer Pondra loads an older extension. No 1.x removes an import, an export or a field. The parts
  in `tests/fixtures/extensions/released/`, each built for an earlier Pondra and never rebuilt, are loaded and called by
  every build's tests.
- **Forward, when nothing newer is needed:** an older Pondra loads a newer extension that imports only what it offers;
  otherwise the refusal names the import it lacks and its own version (`needs pondra:http/http@2.0.0, which Pondra 1.2.0
  doesn't offer …`).
- **New powers are additions:** a new capability is a new import; a changed one is an `@2` beside its `@1`, which stays. A
  new kind of export (an aggregate, a file format) is a new export: a host that doesn't know it loads the rest.
- **An extension's own version is semver** (`describe()`'s `version`). `INSTALL … VERSION 'v'` asks for one exactly.
- **A job is a task of the extension's own** (`describe()`'s `jobs`, the export `job`, ADR-141), run on its schedule as a role
  named as the extension, which may do what an admin grants it. Within one tick each statement it answers lands once, by its
  text, however often the job is asked.
- **A clause is the SQL it is rewritten to** (`describe()`'s `clauses`, the export `clause`, ADR-142): the part gets a whole statement and the
  byte offsets of its word, and answers one statement of the same kind, or the same text. It is asked with nothing granted
  and its settings' defaults, may be asked again with its own answer, and may not be asked at all for a text it answered before.
- **What an extension requires is there while it is** (`describe()`'s `requires`, ADR-140): `INSTALL` refuses it until each
  one is installed at a version that fits its range, and no `INSTALL` or `UNINSTALL` of another leaves it without them;
  `UNINSTALL name CASCADE` takes the extensions that require `name` and the objects of all their kinds, in one commit.
  A range is comparators (`>=1.2, <2`), a bare version (Cargo's caret: `1.2` is `>=1.2, <2`) or empty (any version). It
  compares the three numbers alone: a pre-release is passed over, so `2.0.0-rc1` doesn't fit `<2`.

## How long a deprecated part lasts

A part of the contract that is deprecated (an import version, an export, a `describe()` field) stays for the rest of its
major release, and at least 12 months after the release that deprecates it. While it stays it works as before, and an
extension that uses it gets a notice at `INSTALL` and in `SHOW EXTENSIONS`. It is removed only at the next major release.

## Whose rights a call has

- A call runs with its caller's rights, narrowed to the extension's grants. Nothing an extension does reaches past
  either.
- SQL or a request it makes (`request@1`) enters the statement pipeline as its caller, as if the caller had sent it.
- A statement it adds runs as its caller: its `sql` answer has the caller's rights, and a `put` or `drop` needs the
  caller's right to define the lake's objects (an admin's).
- A job it starts runs as the job's owner, whose rights are checked again each time it runs.
- `http@1` reaches only the hosts its grants name, through the same check that keeps the doors off private addresses.
- `files@1` reads a file only under a place its grants name and only where its caller may read it: the two together.
- Grants are given once, at `INSTALL … WITH (network = '…', secrets = '…', files = '…')`. An extension that asks for
  grants it wasn't given is refused, and the refusal lists the `WITH` to write.

`http@1`, `secret@1`, `files@1` and their grants are built (step 15-4): `INSTALL maps FROM '…' WITH (network =
'api.maps.example', secrets = 'maps_key', files = 's3://maps/')` keeps the hosts, the secrets' names and the places in the
extension's record, a part whose `describe()` names a host, a secret or a place the `WITH` doesn't grant is refused at
INSTALL (42501, with the `WITH` to write, every grant in it), and `SHOW EXTENSIONS` shows each one's `network`, `secrets`
and `files`. A call reads a lent secret as the lake keeps it when its query is planned, never a session's temporary one,
and its caller needs no right on it; it reads a file only as its caller may. Statements run as their caller (step 15-3),
and so do the read-only queries a statement asks through `request@1` (step 15-4), which needs no grant: it reaches only
what its caller could have read.
