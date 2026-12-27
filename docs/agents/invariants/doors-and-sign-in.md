# Doors, rights and sign-in

The invariants to read before changing the HTTP, Postgres, Kafka and Flight doors, the one check at every door, users, tokens, TLS, single sign-on, error codes (`server.rs`, `auth.rs`, `users.rs`, `pg.rs`, `pg_catalog.rs`, `kafka.rs`, `tls.rs`, `sso.rs`, `codes.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

21. **SQL from users never touches a node's disk.** Every query that arrives over HTTP, Postgres
   or MCP runs with `engine::read_only()` (no `COPY … TO`, no `CREATE EXTERNAL TABLE`, no session
   DDL); writes go through `write.rs`. Local files (`engine::with_files`) are for `pondra sql` on
   its user's own machine only (`prepare(…, files: true)`). `harness.py clients` checks both.
22. **A Kafka batch's seq comes from its producer id and sequence** (`kafka::queue`): seq = base
   sequence + record count, `prev` = base sequence, producer `kafka:{id}:{topic}`, or
   `kafka:{id}/{epoch}:{topic}` once its epoch isn't 0 (an epoch is a producer of its own:
   librdkafka numbers from 0 again after bumping it). Producers
   without a name (non-idempotent Kafka producers) are never checked (`log::commit`); nothing
   else may use an empty name.
61. **Only the program that started a node reads files through it** (`server::owner`: the key in
   `PONDRA_OWNER_KEY`, which the shell and `local()` make and send). Invariant 21 holds for
   everyone else. `smoke.py`: "the shell reads a file on this machine…" and "a node doesn't read
   this machine's files for whoever asks". Its answers are remembered apart from everyone else's
   (`server::query`: `owner` in the key, run with its rights), and a statement that reads files
   never is: once expanded it names them (`"ext:…"`), or a view it reads does. `harness.py
   external`: "the owner's answers are remembered, but not one that reads a file here…".
71. **COPY is the Postgres port's, not DataFusion's** (`pg::Copy`): described with no columns, never
   planned; `COPY … FROM STDIN` gathers per connection and loads through the log 32 MB at a time,
   split at a line's end (for CSV, outside quotes).
131. **The Postgres port's catalog is the lake's** (`pg_catalog.rs`), with stable oids (a hash of
   the name), `pg_type`'s functions under Postgres's own names (ADBC picks a type's binary format
   by `typreceive`) and listed in `pg_proc`, a `regproc` column compared with `0` compared with
   `-`, and joined to a function's `oid` joined by name (Npgsql learns the types that way).
   Visible (`pg_table_is_visible`, `pg_function_is_visible`) means on the search path: `public`,
   the session's temporary schema and `pg_catalog`, so `\dt` and SQLAlchemy's default schema list
   only those, as on Postgres.
   Registered only for SQL that names the catalog (`wanted`), so other queries pay nothing.
   `clients_check.py`: dbt's rows equal Postgres 16's; psql, SQLAlchemy, pgjdbc, psqlODBC, ADBC
   and Npgsql 4.0 and 8.
132. **A lake's table is a `BASE TABLE`** to `information_schema` (`query::Table`), and nothing
   else changes: it passes every call through, its plan included, so DataFusion plans it as
   before. `harness.py found`.
134. **The console's answers are exact** (`server::typed`): rows as lists, so a join's repeated
   column names survive; decimals, and integers past 2^53, as text. `harness.py found`,
   `console_check.py` (a live answer's decimals to their scale).
169. **A download is every row, as the file says** (`server::render`, `xlsx.rs`): `?format=csv|tsv|ndjson|
   parquet|xlsx` runs the statement again and writes all its rows, not the 10,000 the console
   shows; a workbook over Excel's 1,048,575 rows is refused with the way out (CSV, Parquet), never
   cut. `harness.py clients` (each format read back: pandas, pyarrow, openpyxl).
176. **One check at every door** (`auth::Principal`, ADR-035): HTTP, Postgres, Kafka and Flight each work
   out a `Principal` (a token's role, or a user's grants) and pass it, or its `scope`, down to what they ask for; no
   task-local holds who asks (`tools/scope_check.py` refuses one: a spawned task would lose it);
   anything that reads tables for it (`query::guarded`), writes (`auth::allows`), streams rows
   (`auth::check_all`) or uses a secret (`ext::usable`) asks it. Work no door started (tasks, the
   leader's own) runs as the node. A door that can't tell who it is refuses (no principal is never
   "everything"). Every stream that goes on (the commit feed, `/watch`, `/live`, Flight's follow) ends
   through `rights::follow_until`: asked again as each commit that moves the lake's rights is applied,
   on every node, and at its credential's end; none polls. A wait inside one request (Kafka's long-poll
   fetch) ends on the same (`rights::moved_or_ended`) and answers what it has, so its next request signs
   in again. `harness.py users`.
177. **A password is kept as SCRAM's verifier, a token as its hash, a secret sealed by a key the master
   key wraps** (`users.rs`, `ext.rs`): the catalog gives none of them away, and nothing is written in
   the clear. `harness.py users`, `harness.py secrets`.
179. **With a certificate, nothing crosses a network in the clear** (`tls.rs`): every door takes TLS
   on its own port; a plain connection only from the node's own machine (unless
   `PONDRA_TLS=optional`); a call to another node is `tls::url(…)`, never `format!("http://…")`;
   with `PONDRA_TLS_CA`, the nodes' key only over a connection with the authority's certificate.
676. **A statement about rights says what it comes to** (`pg_roles.rs`, ADR-198): one of Postgres's that changes no kept right
   (`GRANT USAGE ON SCHEMA`, `ALTER DEFAULT PRIVILEGES`) is a `Standing` its leader looks up, answered with a notice where it is so
   and refused with the statement that does it where it isn't; a `REVOKE` of what a right on a table still gives is refused, and one that leaves another grant there says which (`pg_roles::left`). Never
   read past in silence. `pg_roles::tests::a_grant_that_gives_nothing_says_so_and_a_revoke_of_what_stands_is_refused`.
185. **Every error has Postgres's code** (`codes.rs`, ADR-036 §4): a new kind of error a client
   should tell apart gets a typed `Coded` or words `codes::by_words` knows, and a test in
   `codes::tests`. Postgres sends it, HTTP's `x-pondra-sqlstate`, Flight's metadata, the clients'
   `sqlstate`. What the writer got wrong is never the node's 500, so a refusal of it is
   `bail!(coded(…))`, never a bare `bail!`: a name that isn't there 42704, one taken 42710, a thing
   of another kind 42809, an option a statement doesn't take 22023, a feature not taken 0A000, a
   state it can't be done in 55000. What reads a statement says 42601 once, where it ends
   (`codes::or`: `write::unread`, `script::parse`), and a table's definition 42P16
   (`write::definition`); a request's body or rows that can't be read are 22P02 (`Request::read`,
   `server::append_rows`). `cargo test --lib a_callers_mistake`. A refusal a follower forwards from its leader keeps the
   leader's code (`write::post_as`, `codes::received`). `harness.py constraints`, `ddlgaps`.
   DataFusion's planner refuses types and arguments in its own words, some as "a bug in DataFusion's code": `unlike.rs` puts them
   in Postgres's, with the types' names in SQL, as the error is answered, and what it refuses in words nobody knows yet is 42000
   (`codes::planned_wrong`), never XX000. A new version of DataFusion with other words shows in `tests/forms/unlike_types.slt`.
232. **A door boxes a statement's future before wrapping it** (`server::sql`: `sql_as`; `pg::told`
   and `caught`): a statement's future is hundreds of KB, and every layer around it (scopes,
   `door`, `work`) copied it whole on each statement. Boxed, a point lookup takes 0.16 ms over
   Postgres (0.35 before) and 0.19 ms over HTTP (0.31), and pgbench's one client 210 transactions a
   second (150). A statement is read by `write::parse` several times on its way, so the registry's
   readers there (shares, users, sequences, …) run only for a statement whose first word could
   start their kinds: each tokenized the whole text again. No test fails without either:
   `tools/bench/pgbench.py` and single-client point lookups show them.
240. **Another database's tables are read and written under its own sign-in** (`users::across`,
   `across_write`; `query::across`, `write::on_node_as`, `iceberg::space`, `ddl::listed`). A lake
   attached here that has a user who signs in, or any lake when the node has tokens, is used through
   it only by whoever runs the nodes (`Principal::operator`: their tokens, their key, the program
   that started the node). A user signed in here, an open node's anyone and a task are not. A user
   granted some tables needs a grant naming the other lake's table (`Access::named`), since `ON ALL
   TABLES` and `ON SCHEMA` are this lake's. A remembered answer over attached lakes is keyed by
   `operator` too (`Lake::version_for`). `harness.py server`: the four cross-database checks.
260. **A lake's own keys are sealed by its master key when every node shares one** (`users::Kept`,
   `seal_keys`; ADR-058). `z/auth` (the sessions' signing key, the nodes' key) is sealed as a
   secret's values are (`ext::seal`), at format 3: from the first write when this process made the
   lake, otherwise by its leader once every node knows format 3 (tried each minute). A new master
   key, with the previous one set, rewraps it. The machine's own key never seals it
   (`ext::shared_master`): a node on another machine couldn't open it. A key that only reads the
   bucket (a branch on another server) must sign no one in. A lake's format only moves forward
   (`format::set`), so a made lake's mark (`raise`) never lowers what its keys moved it to.
   `harness.py secrets`: "…sealed from its first write (format 3): nothing of them in the clear in
   its files", "…rewraps them…" and "…sealed when its leader starts with one…".
   `upgrade_check.py format`: the release before refuses it by name.
261. **A node that just started signs users in from what its leader had** (`server::guard`,
   `App::open`, `users::keys`). A follower's mirror seeded before the leader flushed its first user
   and its keys knows neither; it waited for its commit stream, which needed those keys to open, and
   meanwhile took the lake for open and answered anyone as an admin. It reads the lake's keys from
   its own view when its mirror lacks them (`Catalog::from_view`; they never change once written),
   and every door asks whether the lake is open only once the node has caught up
   (`Lake::caught_up`, 10 s at most); the cluster's own calls and the paths that need no sign-in are
   never held. `harness.py secrets`: "a follower that joins once users sign in … answering nothing
   unsigned meanwhile".
345. **`pondra.parts` and `pondra.find` show only what the caller may see** (`find::parts`, `find::found`):
   parts come only from the objects `objects::list` gave the caller; a user granted some columns of a table
   sees those columns and no other part of it, and that table's definition is not shown. Neither is a
   remembered answer. `harness.py find`: "a user granted one table…", "a user granted some columns…",
   "never a remembered answer…".
372. **An open node answers no page from another site, and no name rebound to it**
   (`auth::cross_site`, in `server::guard` and the folder server's `plain`). With no token and no
   user, a request is refused when its `Sec-Fetch-Site` or `Origin` names another site. A GET
   navigation is the one exception: it opens the console in the user's own tab. From this machine, a
   `Host` that isn't an IP, `localhost`, the machine's name or `--advertise`'s is refused on every
   request: a rebinding page's GETs carry no `Origin`. `harness.py guarded`.
373. **Every row door takes only what its caller may write, and the lake's records are Pondra's alone**
   (`auth::check_rows`, `allows`, `may_read_all`, `flush_from_writer`, `files_from_writer`):
   - `/append`, `/insert`, Flight's DoPut and ingest and Kafka's produce ask the INSERT grant, as SQL's
     INSERT does. A table made through `/insert` is an admin's.
   - No statement writes a `$` table (the lake's records, a table's old versions), a superuser's
     included, and a `$` table's rows stream to a superuser only (Flight's DoGet, `/watch`, `/lookup`,
     Kafka's fetch, MCP's changes); SQL reads the records through `pondra.audit` and `pondra.history`.
   - `/cluster/commit` and `/cluster/files` are the nodes' and write tokens', never a user's.
   - A write token's flush is rows in a segment of the log, never into the lake's records
     (`pondra$audit`, `history`, `runs`), and never moves a sequence or row ids. Its files go in
     their table's folder.

   `harness.py guarded`: "Flight's DoPut and Kafka's produce take a user's rows as its grants say…",
   "a hidden table's rows (pondra$audit) stream to a superuser only…".
374. **A change a follower sends its leader runs there as its user** (`write::post` names the user
   in `x-pondra-as`; `server::guard` takes it from the nodes' own calls only), so what the change
   reads is checked against the user's grants, as on the leader. `harness.py guarded`: "a change a
   follower forwards runs as its user…".
375. **Where the nodes share an admin token and nothing else, it is the master key, and the nodes' key
   opens nothing there** (`ext::master`, `admin_key`, `previous`; `users::who`, `server::cluster_call`):
   with no `PONDRA_SECRET_KEY` or key service, the lake's own keys and its secrets are sealed by a key
   PBKDF2 makes from the admin token (100,000 rounds, once a process), so nothing in the bucket signs
   anyone in. A `pn_` key counts only on a node without an admin token (with one, nodes call each other
   with it). The keys before a change still open (`PONDRA_SECRET_KEY_PREVIOUS`, the admin token when a
   lake moved to `PONDRA_SECRET_KEY`, `PONDRA_ADMIN_TOKEN_PREVIOUS`, a machine's key only if its file is
   there: never made for it), and the leader rewraps with the key in use. A lake whose users sign in
   while its keys are in the clear says so at its leader's start and on every `CREATE USER … PASSWORD`,
   `ALTER USER … PASSWORD` and `CREATE TOKEN`. `harness.py sealed`: "with only an admin token, a new
   lake's own keys are sealed from its first write…", "…the nodes' key read from the bucket opens
   nothing (401)…".
376. **A node that listens beyond this machine is never open** (`Auth::network`, `App::open`,
   `users::first_user`): its `--addr`, `--pg`, `--kafka` or `--flight` on anything but 127.0.0.1,
   localhost or [::1] means every request signs in, tokens or not. With no token, its leader makes the
   lake's first user, `pondra`, a superuser, before it serves, and prints its token once (only the hash
   is kept); a failure stops the node. A follower of a lake with no user yet answers no one. `pondra
   token --dir` makes a token here and sends only its hash, through the bucket (whoever can write the
   bucket owns the lake: invariant 18), making `pondra` first on a lake with no user. `serve --lakes`
   on the network with no token refuses to start. Users that can't be read are taken for ones who sign
   in (`users::any`): a node from before a new kind of grant took the lake for open. `harness.py
   first`: "a node on the network with no token makes user pondra…", "a follower on the network, of a
   lake with no user yet…".
377. **A grant on another database needs format 4** (`users::ACROSS`, `On::Database`): a node from
   0.33 can't read a user holding one, so it waits until every node knows format 4. A new kind of grant
   is stored as one an older node reads, or waits for its format (a sequence's, `users::ON_OBJECTS`).
   `upgrade_check.py format`: "…a grant on another database, to 4; and Pondra 0.33.0 then refuses it by
   name". And `terms::alive` asks for `cluster/left` too: a leader's last mark, in flight as it stepped
   down, can land after `release` deleted it (`environments_check.py --s3`'s teardown).
378. **A node a program started answers only that program** (`Auth::owned`, `App::open`,
   `server::guard`). With `PONDRA_OWNER_KEY` (16 characters or more; the shell, `local()` and the project
   commands make one), a request without the program's key (`x-pondra-owner`), a token or a user's
   sign-in gets 401, "this node answers only the program that started it…". While no admin token is set,
   the key is also the `admin` user's password at the doors that take one. `pondra sql` with no token
   sends the lake's own key for its nodes. A new lake's folder is 0700 whichever form or statement makes it:
   `folders::make` is the one maker, so a client never makes one itself, and it refuses a server's address
   (`localhost:8080`) as a new lake's name. One a program made empty for such a node is made 0700 too.
   `harness.py owned`: "a request without the program's key: 401…", "its Postgres port takes the
   program's key as admin's password…", "the folder it made is its user's alone (0700)".
379. **A lake served with tokens remembers it** (`users::mark_signed`, `signed`; `App::open`;
   `cli.rs`'s first user). A leader with any token writes `z/signed` once, and nothing clears it
   (`pondra token` is the way back in). A node with no token on such a lake is never open: an unsigned
   request gets 401, "this lake has been served with tokens…". It makes no first user either, on the
   network or not, so an accidental node never writes to a production lake. A key that can't be read
   counts as signed. `/stats` says `signed`. `harness.py signed`: "a node started without the tokens
   its lake was served with answers no one unsigned…", "…on the network with no token: still no one
   unsigned, and it makes no user".
380. **A password crosses only TLS from another machine** (`net::Listening::may_send_password`,
   `Peer::may_send_password`; `server::guard`, `login`; `dbserver::plain`). Under `PONDRA_TLS=optional`,
   a plain connection from another machine may carry a token, never a password. HTTP Basic and
   `POST /login` there get 403 naming https, at a node and at `pondra serve --lakes`, whose databases'
   nodes see only this machine. Kafka's SASL/PLAIN and Flight's Basic handshake take the same hook.
   Postgres's SCRAM never sends the password. The rule's cases are `tls::tests`, since one machine
   can't make a connection from another.
381. **Failed sign-ins are counted per address and user name** (`auth::Guesses`, `guessing`,
   `guessed`; `Peer::client`). Past ten failures in a sliding minute, that pair is refused (429 with
   `Retry-After` at HTTP), the right password too, until its minute has fewer. Each refusal
   costs its 400 ms, as a wrong guess does. At most 10,000 pairs are held. Bearer tokens aren't
   counted. The Postgres, Flight and Kafka doors take the same two hooks. Behind `pondra serve --lakes` the address is the client's, which the server names in
   `x-pondra-client` with its key (`tls::lakes_key`, which only its process holds: its databases' nodes are in it). A
   node takes that header only from this machine and with that key, so no other process here can name an address, and
   the server replaces what a client sent. Without it, ten wrong passwords from anyone locked the user out for everyone. The same
   address decides what a page on this machine is (`Peer::from_here`: saving the console's settings, choosing a node's
   Python), so behind the server a page from another machine can't do either (S28). From an address of
   `PONDRA_TRUSTED_PROXIES` (your own load balancer), the client is the last address in `X-Forwarded-For`
   that isn't one of them; anyone else's `X-Forwarded-For` is never read, and a host name there stops the
   node at start.
   `harness.py guesses`: "the eleventh is 429…", "another user from the same address still signs
   in", "a process here naming another address (x-pondra-client) is still counted by its own", "…while
   from another address cy signs in: the server names each client's address…", "…a page from another address doesn't, nor
   chooses the Python (S28)", "behind a trusted proxy: ten wrong passwords from one client lock al out for that
   client…", "…and what a client writes before its proxy's entry isn't taken".
382. **A user is shown what it may use, at every listing** (`ddl::listed`, `auth::shows_code`). A user
   granted some tables is listed only the tables and views it may SELECT, and that filter lives in
   `ddl::listed` alone, so `GET /objects`, `pondra.tables`, `SHOW VIEWS`, `pondra.objects` and
   `pondra.parts` agree. A routine's code and a task's statement are shown only to a token, a superuser,
   an open node, or a user with APPLY or CLONE ON DATABASE, who holds them anyway: `GET /routines`,
   `pondra.routines.body`, `pondra.tasks.statement`, `pondra.objects`, `information_schema.routines`,
   `pg_proc.prosrc` and `SHOW CREATE` follow `shows_code`, and `GET /export` (every routine's code, task
   and grant) asks it. Anyone else sees a routine's name, parameters and result, enough to call it; a CALL
   still runs as its caller (invariant 84), and its errors quote no code: a stored procedure runs for such a
   caller inside `script::unshown` (a statement by its number, a condition as `…`), and a Python routine's
   `  line 3: <the line>` is cut to `  line 3` (`codes::unquoted`; `codes::of` reads every error without those lines) in `python::ask` and in `ext::said`, where
   every door words an error (a function's batches may run where no caller is known). A user granted some tables saw every table's name and every
   routine's code before. `harness.py users`: "a user is shown only the tables it may read (GET /objects)
   and no routine's code…", "S27, beyond the listings…" (both fail on the build before),
   "…a user granted APPLY on this database (it deploys them) is shown routines' code and the export", "…nor in a
   failed call's error…".
   Postgres's catalog (`pg_catalog::lakes`: `pg_class`, `pg_attribute`, `information_schema`, on the
   port and over `?catalog=postgres`) keeps the same rule, columns granted one by one included
   (`harness.py sqla`: "a user granted one table and one column of another…"). An index whose key, INCLUDE or
   WHERE names a column its reader may not read is in no listing (`Index::names_hidden`, `pg_tools_tests.rs`).
   A session's own temporary view asks for no grant, since its user wrote it: it is planned as their own statement is, with
   no table there that they may not know of (`query::register_views`), and DESCRIBE shows the columns a query of it may read
   (`query::shown`; `a_users_own_view_tells_them_what_their_own_query_would`).
   What is said on the way out keeps the rule too: a refusal names a column only where its asker's statement, as they sent it,
   names it (`query::Guarded::denied`, `script::asked`); a planner's error over a column they may not read is that table's
   refusal (`query::said`); every form of EXPLAIN is refused as its query's run is (`query::may_be_told`, in `engine::run_planned`);
   a broken constraint's words end at its name for one who may not read what the rest names, at the row doors too
   (`rights::Scope::told`, `a_row_doors_refusal_names_no_column_its_sender_may_not_read`); and a query read at a moment has no
   table they don't know of (`past::known`; `a_user_is_told_no_name_they_may_not_read`).
399. **The Postgres port names an answer's columns as Postgres 16 does, and never names one wrongly**
   (`pg_names.rs`, `pg_types::columns`, `pg_names::shown`). The names come from the statement as
   written: its SELECT list (the leftmost of a set operation) or RETURNING, by Postgres's
   `FigureColname` (`count(*)` is `count`, `1` is `?column?`, a cast takes its type's name). They go
   into each field's metadata (`pg_name`), so rows, plans and the other doors keep DataFusion's names.
   Where a name's place can't be known (two runs of `*`, a count that doesn't fit), the answer keeps
   DataFusion's names. A Describe names its columns as running the statement does. `harness.py
   colnames`: Postgres 16's names over psycopg three ways (extended, prepared, simple), the rows as HTTP
   answers them.
405. **A temporary secret only an admin or the node's owner made reaches past the public internet**
   (`net::Connector`, `ext::temporary`, `For::Public`): anyone else's is refused `PROVIDER credential_chain`
   (the node's own credentials) and `TYPE kafka` when made. Its stores ask only public addresses: one
   written in the URL or as an endpoint is checked at build and at each statement (`net::check`), a
   name as it resolves (`Names`: refused if any address isn't public), every redirect, and never
   through a proxy, which would resolve the names itself (`net::guarded`, the `Public` policy's, which
   the store's `Connector` is made with). A REST catalog or its token server that such a secret names
   is reached with that policy too (`ext::reach_service`). A session holding one runs its queries on
   its node (`temp::holds_secrets` in `App::here_only`): a spread query's shares have no session and
   would register stores without it. `harness.py reached`, `cargo test --lib net::`.
407. **What a Kafka door reads is bounded before it is held** (`kafka::decompress`, `MOST`): a produce
   request's batches 256 MB decompressed in all, a fetched batch 256 MB, a batch's records as many as
   its bytes can hold, and a request before sign-in 1 MB. `cargo test --lib kafka::`.
408. **A load asks the grants of what it does** (`auth::check_load`, `check_changes`): every row door
   (`/append`, Flight's DoPut, Kafka's produce, Postgres's `COPY`) asks INSERT, UPDATE too for a keyed
   table's rows (they replace a held key's, as Postgres asks UPDATE for `ON CONFLICT DO UPDATE`), and
   DELETE for rows marked `_deleted` (a tombstone, a Debezium delete). Another engine's commit through
   the Iceberg catalog asks DELETE when it takes files out or adds deletes, and UPDATE when it upserts
   into a keyed table (`iceberg::prepare`). A token's role and the node's own work ask nothing more.
   `harness.py guarded`: "S11: …" (both fail without it).
409. **A provider's token is checked where it arrives, against the provider alone** (`sso.rs`: `checked`,
   `key_for`, `fetch`). It is a JWT of 16 KB at most, signed RS256, RS384, RS512, PS256, ES256 or ES384:
   `none`, HMAC and a `crit` header are refused, since a public key taken for an HMAC secret is the
   classic forgery. `iss` is exactly a provider's ISSUER; `aud` is its CLIENT_ID or one of its AUDIENCE;
   `exp` and `nbf` hold within 60 s. The key is the `kid` from the JWKS that the issuer's own discovery
   names (its `issuer` the provider's), fetched over https (http only to this machine), 1 MB and 10 s at
   most. It is fetched again for an unknown `kid` at most once a minute an issuer, so random `kid`s can't
   make a node hammer the provider, and once an hour old, in the background; a provider that is down
   keeps the keys it had. Nothing is written and the leader isn't asked. Several providers of one issuer
   are tried in name order, and the first whose checks pass and that signs the token's user in is taken
   (`sso::check`), so a listed provider never hides a `USERS 'any'` one. `harness.py sso`: "refused over
   HTTP with 401, the body saying why…", "20 tokens whose kids the keys lack…", "…the node having asked
   for its keys once in all", "two providers of one issuer…".
410. **A token signs in only whom its provider vouches for, through the two doors every door uses**
   (`users::who`, `users::sign_in`, `users::claimed`, `principal_with`). The user is the user claim's
   value, in lower case; with `email`, `email_verified: false` is refused. `USERS 'listed'` signs in only
   a user made here; `'any'` signs in anyone, with `public`'s grants and each claimed name that is a role
   here (never a user who signs in, 64 at most). A token naming `admin`, `writer` or `reader` is refused,
   and one sent as a password must name the user signing in. A user's name may be an address, written in
   lower case. Postgres asks for cleartext only a user with no password, and a name no user has only where
   a password may cross and a provider takes `USERS 'any'`; a password shaped like a JWT is refused when
   it is set, since it would be taken for a token. Kafka takes OAUTHBEARER; MCP's 401 names
   `/.well-known/oauth-protected-resource` (RFC 9728). A provider made or dropped applies at once on the
   node that ran it, and within a second elsewhere, as a grant does. `harness.py sso`: "Basic as ana with
   eve's token is refused…", "USERS 'any': cy@acme.com…", "…naming nosuchrole or boss (a login user)…".
411. **A browser's sign-in is finished by a node, and each value the lake signs is of one kind** (`sso_flow.rs`,
   `users::sign_for`, ADR-074 §5). The flow rides in a cookie the lake's key signs (`pondra_sso`: the database's
   `/sso/`, HttpOnly, SameSite=Lax, ten minutes), so any node finishes a flow another started and none keeps one.
   Its redirect address is the one the browser reached (`Peer::origin`: `Host`, HTTP/2's authority, a trusted
   proxy's or `serve --lakes`'s word), and its ID token is checked as every token is (invariant 409), with the
   flow's state and nonce and PKCE's verifier. A sign-in ends at a path of the node's or at the command line's
   loopback address with a challenge, nowhere else. The page takes the session in its fragment only with the nonce
   its tab kept when it started (`sso.js`, loaded only for that), so a link can't sign it in as someone else. The command line's code
   goes there only once the person continues on the node's page, and redeems within a minute only with its
   verifier. A flow, a code, a share link and a branch's key are signed under labels of their own, sessions bare
   (`sign_for`, `signed_for`), so none passes for another. The provider's discovery document is kept with its keys
   (`sso::discovery`), so starting sign-ins asks it nothing. `harness.py sso_flow`: "…never pass for one another…",
   "…goes only through a page that asks first…", "20 sign-ins started in a row ask the provider for nothing…",
   "a node serving TLS itself: the start over HTTP/2…"; `console_check.py sso`: "a link carrying a session…".
412. **A lake with an identity provider is never open, and has one only at format 5** (`sso::create`,
   `users::any`). Making one writes `z/signed` in its commit (invariant 379), `users::any` counts
   providers (a list that can't be read counts as signed), and it needs every live node to know format
   5, so a 0.33 node never takes such a lake for open. `upgrade_check.py format`: "…an identity
   provider, to 5; and Pondra 0.33.0 then refuses it by name".
413. **psql 18 signs in through the provider, and a connection is asked one way** (`pg.rs`'s
   `ask_oauth` and `oauth_step`, `users::oauth_for`, ADR-074 §4a). With `POSTGRES 'oauth'`, the Postgres
   port asks a user with no password for `OAUTHBEARER` (RFC 7628), then `SCRAM-SHA-256` only so that an
   older client, which takes it, is refused naming the way out (psql 18 with the issuer, or `POSTGRES
   'password'`): such a user has no password, so SCRAM never signs it in. It is asked so through the first
   provider by name that says so, and a name no user has is asked the same way (through a `USERS 'any'`
   provider first), so what the port offers never says whether a user of that name is here.
   - With no token, the client is told the provider's discovery document and scopes, then refused 28000.
   - A token is checked as every token is (invariants 409, 410), and the next message is
     `AuthenticationOk`, never a `SASLFinal` (libpq refuses one).
   - A refusal says why.

   A user with a password is asked for SCRAM. A user with tokens of its own (`CREATE TOKEN … FOR USER`), a
   service's, is asked for one as a password even with `'oauth'` (libpq 18's OAuth can't carry a `pt_` token).
   Without `'oauth'`, a user with no password is asked for the token as a password, as before. libpq 18 takes the first mechanism it knows, in the server's
   order, and doesn't fall back: SCRAM first would be SCRAM for psql 18 too, and a password offered
   beside SASL can't be. `harness.py sso_pg` (a hand-written client, psycopg2's libpq 17, and psql 18
   when there is one); `harness.py keycloak` (psql 18's device flow, approved at Keycloak).
587. **Arrow that others send is weighed before it is read** (`sent::Unpacked`). A compressed buffer begins with its
   length unpacked, as its sender says, and Arrow's reader sets that much memory aside first; a column of no values
   has no buffer to check its rows by. A few hundred bytes that said 2^50 bytes, or 2^40 rows, stopped the whole
   process. So every reader of what a client or an extension sends has each message pass there first, a
   dictionary's too, its rows counted at 8 bytes each, and past its room it is refused by name (54000):
   - The queries' memory (`store::memory_limit`) for rows: `/append`'s all together, as they are held; each
     message alone in Flight's DoPut and ingest, as it goes on before the next.
   - `flight::VALUES_MAX` for the values bound to a query, which a sign-in that only reads may send. They are
     counted again as each row's copies are made (`routines::arrow_params`): a dictionary or a view sends a text
     once for however many rows hold it.
   - An extension's own memory for what it answers (`sent::batches`).

   A new reader of Arrow from outside goes through it too. Kafka's batches have their own such bound
   (`kafka_wire::MOST`). `sent::tests` and `flight::tests`: "…would_not_fit_unpacked_is_refused_before_it_is",
   "rows_that_no_buffer_holds…", "bound_values_are_counted_as_the_rows_copies".
