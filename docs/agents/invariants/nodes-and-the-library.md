# Nodes, processes and the library

The invariants to read before changing starting and stopping a node, settings, runtimes and threads, the command line, services, draining, the library in a host's process (`node.rs`, `node/`, `lifecycle.rs`, `spawns.rs`, `env.rs`, `cli.rs`, `library.rs`, `drain.rs`, `capi/`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

46. **A node started by another program lives as long as its standard input** (`--stop-with-stdin`).
   Whatever spawns one (the shell, `local()` in Python and JavaScript) keeps the pipe open for
   the node's life and stops it by closing the pipe, never by killing it first: closing lets a
   leader release its term, so the next process on the lake leads at once. A parent killed
   outright closes the pipe too. `anywhere_check.py`'s "second shell starts at once" and "the
   lake reopens at once… for writes" fail when a node is killed instead.
52. **A follower that finds no catalog starts over** (`node/run.rs`: `Lifecycle::restart`). A new lake's
   leader may not have made it yet, or may have died first; the restart waits for the one or
   takes over from the other when its mark is stale. Exiting instead lost a node of the R2
   cluster bench (`cluster.py race`: "a leader that never made the catalog").
62. **A node never leads another lake in its own process** (`node::lead_once`): a write to an
   attached lake nobody leads, `CREATE DATABASE` and `ATTACH` of a new folder go through a `pondra
   lead` of their own (hidden), which leads for a moment, once, and ends. That lake's catalog writer would
   otherwise stay open in the node, and its next leader would fence it. (No test catches the
   stray writer yet; `smoke.py`'s `CREATE DATABASE` and `harness.py changes` run the path.)
   BACKUP of a lake held in memory runs in the process holding it (`backup::take_here`): a `pondra lead` can't
   reach `memory://`. It claims a term with no address, as a one-off writer does, and closes the backup's
   catalog on every path. `harness.py memorylake`: "BACKUP of a lake in memory runs in this process…".
91. **The shell's lakes found beside it are the session's, never the catalog's** (ADR-024,
   `ddl::attach_found`, `serve --attach-found`): attached in memory like `--attach`, skipping a
   name the catalog attaches, and a lake that won't open never stops the node. `smoke.py`: "the
   shell attaches the lakes beside it", "…for that session only: nothing saved in the shell's lake".
137. **A folder of lakes' server holds no lake.** Each database is a node in the server's own process
   (`node::Options::database`: advertised at `host:port/db/name`, attached to the folder's lakes, its
   settings with `PONDRA_SERVER_URL`), kept by a supervisor of its own (`node::kept`), so its failure or
   restart is its own and the other databases go on. It binds no port: the server routes Postgres by the
   startup message, handing the connection to its door (`pg::Door`), and HTTP by `/db/{name}`, calling its
   router. `harness.py server` (local, `--s3`).
142. **`pondra serve PATH` guesses only the unambiguous** (`cli.rs`): a folder holding other things
   is never made a lake, the current folder only when named; `--lake` on a folder of lakes and
   `--lakes` on a lake are refused with the command meant; one lake's options (`--flight`,
   `--kafka`, `--attach`, `--advertise`, `--attach-found`) are refused with `--lakes`, and every
   other reaches each database's node (`Options.node`). A folder whose first node has claimed a
   term but not yet made the catalog is a lake being made (`dbserver::is_lake`): nodes started at
   once on a new folder by its name all join it (two of three exited). The shell's lake is guessed
   the same way (`cli::opened`): a word that isn't a folder and is a command with a letter left out
   or two swapped is refused with the command meant, and a folder holding other things, or lakes, is
   never made one. `harness.py server`, `cluster.py race`, `smoke.py` ("a mistyped command isn't
   made a lake…").
143. **A database's node isn't stopped while in use** (`dbserver::Busy`): an open Postgres
   connection or an HTTP request (until its answer's last byte) holds it; idle time counts from
   when the last one ended; `reap` checks again under the lock before it stops one. `harness.py
   server`: "a database with a connection open isn't stopped…" (on simulated R2, `CREATE DATABASE`
   through psql took longer than the idle time and lost its node before this).
178. **A request can't stop a node; the node's own work still can** (`panics.rs`, `spawns.rs`): panics unwind.
   Start every loop the node can't do without on its list, `node.tasks.spawn_node(Vital::Stop, …)` (a panic in it
   stops the node through its lifecycle), on whichever floor it is: the spawns are the base's; a request's work runs in `panics::door` (HTTP's guard, each Postgres
   statement) or in its connection's own task (Kafka, Flight). Never `panic = "abort"` again; never
   a plain `tokio::spawn` for a loop that commits, tiers or follows. `harness.py safety`,
   `tools/fuzz_doors.py`.
195. **The work runs on an 8 MB stack on every OS** (`cli.rs`): Windows gives its main thread 1 MB;
   a session's making and DataFusion's planning need more there than Linux's main thread lets on.
   Tokio's workers get 8 MB too (`thread_stack_size`): at its 2 MB, the dist build's
   "procedures calling procedures stop 16 deep" (`harness.py procedures`) overflowed one and
   killed the node (CI, PR #2); 4 MB passed. A debug build's get 64 MB (`spawns::runtime`): its async
   frames don't overlap, and the write path's took the 8 MB (three node tests overflowed, 12-11).
205. **A node's memory is its container's** (`os::Os`, the native `Machine::ram`): the smaller of the machine's and its
   cgroup's limit (v2 `memory.max`, v1 `memory.limit_in_bytes`, the smallest over its ancestors).
   With the machine's, a node in a 1 GB container planned a third of the host's memory for
   queries, more than the container may use. `deploy_check.py image`: "its queries are sized by
   the container's memory, not the host's".
206. **A service's node stops the way a node stops** (`service.rs`): systemd and launchd send
   SIGTERM; on Windows the supervisor closes the child's standard input (invariant 46), and a
   node that must restart to rejoin exits 75 for the supervisor to start it again
   (`Lifecycle::restart` under `PONDRA_SUPERVISED`), never a process the service manager doesn't
   know. `deploy_check.py service` on all three (deploy.yml): "killed, its manager starts it again,
   with its rows", "installed again with other options: stopped, started on its new port, with its
   rows".
210. **A node told to stop drains** (`drain.rs`): `/ready` 503, new requests 503 with `Retry-After`
   (the cluster's own calls and the probes still answered), a new statement on an open Postgres
   connection 57P01; the requests in flight when it was told to stop, and only those, finish within
   `PONDRA_DRAIN_SECS` (a leader's followers keep sending it flushes, and on a bucket one is always
   in flight: waiting for none held a leader the whole 30 s); a leader then waits for durability,
   checkpoints and steps down (`cluster/left/{n}`), and a follower whose leader stopped answering
   and stepped down claims the next term without the lease. A node whose own work fails (`node::stop`:
   a vital loop's panic, the catalog's compactor, a lake newer than the build) is stopped the same
   way without the drain, within 30 s, before `pondra serve` ends with 1 (a library's host stops it so
   too). `upgrade_check.py drain` ("…sooner than when it is killed"; with `--s3`, "…exits within
   10 s, though its followers keep sending"); `resilience_check.py catalog` ("…the stopped leader
   gave up its term").
231. **A request's queries run on a runtime of their own once another has run a while** (`panics::work`,
   `server::queries`: `/sql`, `/mcp`, `/live`, pages, bulk inserts, a spread query's stages and
   shares, tiering jobs; every Postgres statement): appends, commits, heartbeats and the commit
   stream keep the node's runtime, and the OS shares the cores between the two. On one runtime a
   woken append ran after every query task ahead of it (beside 400 dashboard clients a writer landed
   2,860 rows a second of 22,000; now 20,000, acks 5 ms). A request runs where it came in while no
   other running one is `panics::LONG` (10 ms) old: on this VM the hop between runtimes cost 0.9 ms
   a statement (a parked thread woken each way), which halved pgbench's one client and, hopping
   whenever another was running, took a sixth of its four clients' transactions (0.33.0's gates).
   Dropped, as when its client goes, the moved work stops. A new door or a route whose work is a
   query's goes through `work` too. `harness.py pace`: a writer's acks beside 64 querying clients
   (449 ms on one runtime against 5 ms alone; 8 ms now).
267. **A node keeps few blocking threads** (`spawns::runtime`, both runtimes): at most four a core (16
   at least, `PONDRA_BLOCKING_THREADS`), each gone after a second idle. On a local lake every file
   read and write is a blocking task. Under small steady commits they came often enough that no
   thread ever sat idle a second, so the pool kept the most it had ever needed (about 90 on 4
   cores), and each thread's heap kept what its work had used: a node grew 2–5 MB a minute while its
   live heap stayed at 80–90 MB. Windows keeps tokio's 512, since a child's pipes hold blocking
   threads there. `harness.py memory`: "keeps at most four blocking threads a core" fails with
   `PONDRA_BLOCKING_THREADS=512`.
294. **A loop a lake starts holds it weakly** (`Lake::commits`, `oom::gives_back`): the catalog's writes and
   their durability upgrade a `Weak<Lake>` for each write, the memory watch each lake's `Weak<Hot>` at each
   look, and each ends when what it holds is gone. The writes' sender is the lake's own
   (`Catalog::writes`), so a loop holding the lake strongly kept a lake a process opened to write (a
   backup taken in it: `backup::take_here`) for the process's life, its catalog never closed.
   `cargo test --lib store::tests::a_lake_opened_to_write_goes`.
299. **The node that serves a lake's store leads it, and the nodes that reach it through that node never
   claim a term** (`served.rs`, `Cluster::may_lead`, ADR-072 §8): their store is in the holder's process, so a
   holder that followed would restart itself on the next leader change (an exec) and take every node's store
   with it, and a lake in memory would be gone. One check (`served::checked`, from the command line and
   `Node::start`) refuses a holder that is a `--reader`, has its lake on a bucket or has no admin token, and a
   `pondra://` node with no admin token; a holder that didn't win the term stops. A `pondra://` node waits for
   the holder to answer and to lead (`served::wait_up`, `join`), its `follow` only heartbeats, and it starts
   again when its holder answers after the lease (a lake in memory started again is another lake of the same
   term). A holder is never cut off (invariant 214: nobody else could lead). The door answers only a sign-in
   of whoever runs the nodes (the request's `Principal::operator`: the nodes' admin token, or the program that
   started the node; never a user's, a superuser's included). Two departures from ADR-072 §8: the flag is `--serve-store` (Delta Sharing has
   "share"), and the nodes open the store with the admin token, not the nodes' key, which a follower can't read
   until it opens the store. `harness.py served`: "a follower that loses its holder for 10 s claims no term",
   "a follower whose holder stops waits, and answers again once it is back", "a lake in memory started again:
   its follower shows none of the old lake's rows", "a superuser's token is refused".
300. **A node is started and stopped as an object, and a stop at any point gives back what it took**
   (`node/run.rs`: `Node::start`, `stop`, `Held`): its term when it leads, then its lake. Stopped once it
   serves, it drains, makes what it committed durable, checkpoints, ends what it started
   (`spawns::abort_all`), closes its catalog and steps down. Stopped while it starts, it gives its
   term back without the durable wait. Either way the next node on the lake leads at once. A write
   that meets the catalog its own stop closed fails, and is never taken for a fence
   (`Catalog::fenced`): restarting there led the term again, and the followers waited out the lease
   (`upgrade_check.py rolling`: a batch waited 5.8 s on #100's CI). The command line is a caller of
   `Node`, never a second copy of it. `tools/node_check.py`: "a node stopped once it serves gives
   its term back…" and "a node stopped while it starts gives its term back too" (both ready in
   under 5 s; a kept term makes the next node wait out the 30 s lease).
301. **A node stopped in a process leaves nothing of itself in it** (ADR-061 §3, redesign step 2): no
   static holds a node's or a lake's state. A lake's is its `LakeState`s (`lake.state::<T>()`) and a
   node's its `NodeState`, which go with them; at `Node::stop` its writers end first, what its list
   (`NodeState::tasks`) started is aborted, and a loop that serves a state (a sessions' reaper, a lake's
   Python's) is on that state's `spawns::Loops`, ended as it goes. A gauge whose guards count themselves down (`metrics::RUNNING`, `WAITING`)
   stays the process's, and the drain counts each node's requests on a counter of that node's own
   (`node_state::Drain`, which every lake is handed: `Lake.node`), as failed sign-ins are counted
   per node (`auth::Guesses`). SlateDB's tasks outlive its handles, so a catalog let go closes what
   SlateDB runs for it (`Drop for Catalog`: a reader's polling, a writer's flushing, the compactor
   and the collector `close` stops too): a lake
   opened for a moment (a branch's base, a lake detached) read its manifest four times a second for
   the life of the process. `tools/per_node_check.py` fails a static that isn't in its list of what
   outlives a node, with the reason, and a `tokio::spawn` outside `spawns.rs`.
   `tests/node_twice.rs`: lake B after lake A in one process has none of A's users, tables, history,
   counters, format or hot columns, and three more opens leave no threads, files or tasks behind
   (the runtime's alive tasks: with the compactor and collector left running, 13 then 19).
   Redesign step 2 moves this state off statics onto values the code already holds, so two nodes
   can run in one process at once: a node's on its `Node`, a lake's on its `Lake`, and what the host
   does when a node must stop or start again on the `Lifecycle` every lake and member is handed
   (`lifecycle.rs`; code below the hosts asks it for facts, never which form it runs in). A new
   piece of node or lake state goes there, never in a new static: a DataFusion task (a UDF, a table
   provider) reaches its node and lake through its session's config (`SessionConfig::with_extension`,
   read from its `TaskContext`), and a task a library spawns for us (SlateDB, hyper) gets a clone of
   what it needs when it is spawned. The machine (its memory with a container's limit, its cores,
   the process's resident memory, a disk's free room) is read through `machine::Machine`, never
   `/proc` or the OS below the hosts: the host installs it once (`machine::install`; natively
   `os::Os`, on a page its device's) and a node's state holds it (`NodeState::machine`), so the
   sim can give each member a machine of its own. A call out is made with a client of
   `net::Net` (`NodeState::net`, installed as the machine is; natively `os::Net`), by the policy
   named for whom it goes to (`net::Policy`: the lake's nodes, a URL someone other than the admin
   named, this machine's own child, a service someone named), never a client made at its site: the
   policy is the security choice, made once, and a URL a statement names gets its policy from
   `net::for_endpoint`. A store's HTTP client is the same factory's (`Net::connector`, by the same
   policy), except a lake's own bucket's, which is its budget's (`budget::Budget`).
302. **Every setting is read through `env.rs`, from one table of names** (ADR-061 §8): what the
   process was given (`open`'s options, the command line's flags: `env::give`), else the
   environment, and an empty value is no value. Nothing sets the environment (`set_var`): beside a
   library's host it is a data race, so a Pondra process it starts gets what it was given as its
   environment (`env::given()`), and `pondra sql`'s job and tries go to its next run through
   `Lifecycle::restart`'s `carried`. The first `give` fixes the settings; a later one may repeat a setting,
   never change one, and each it would change is named, as is a name that isn't a setting (with the
   nearest one). `tools/per_node_check.py` fails a `PONDRA_*` name read past `env.rs` (by its text,
   or through a constant that names it), a name its `NAMES` doesn't list, a listed name nothing
   reads, and any `set_var`. `cargo test --lib env::`.
303. **A node in a library never takes its host's process down** (`library.rs`, ADR-061 §5): what the
   program does by exec, abort or exit, a library does to the node alone. Its `Lifecycle::restart`
   (`node::Native`) halts the node and starts it again in place (its lock file says
   `restarting`, then a `Restarting` unwind that `Tasks::spawn_node` lets go and a door answers as 57P03);
   a vital loop's panic, the catalog's compactor failing and a lake newer than the build stop the
   node with the reason (`node::failed`), and every request is then 57P03 with it until it is
   opened again. A supervisor thread restarts it after 0.5, 1, 2, 4 and 8 s, and gives up after five
   restarts within a minute. A first start that fails is said at once in every form, with no retry: whoever opened it may
   have the keys or the name wrong. The program (`pondra serve <lake>`, `Host::program`) restarts its node in place
   the same way, unless its executable file changed since it started (an upgrade put another binary there:
   then the restart runs the new one by exec), and it never gives up: it keeps the last pause; a failure
   ends the program with its reason, as `node/kept.rs`'s supervisor says (ADR-077). A process static that is a `Mutex` is read with
   `lock().unwrap_or_else(PoisonError::into_inner)`, since a restart unwinds through it. A node its host no longer
   runs (halted, or retiring beside the one that leads) ends alone: its late restart or stop tells the host nothing
   (`Native::retired`), since the host runs another node now (`sim::tests::a_halted_nodes_late_trouble_leaves_its_hosts_new_node_alone`).
   A node only let go of is no such node: its lifecycle, which a fenced `pondra sql` runs again by and a server of many
   lakes stops by, still does what it says (`node::tests::a_lifecycle_kept_past_its_node_still_restarts_unless_it_was_halted`).
   `tests/node_library.rs`: a node in process follows a leader that is killed, leads beside its old node (never Restarting),
   and its write lands once; `PONDRA_CRASH` in a vital loop is 57P03, then the lake opens again with
   its rows. `tools/per_node_check.py` fails a process mutex read with `.unwrap()`.
304. **What a node starts, it starts with the launcher** (`node::exe()`): `pondra lead` and the
   Python workers' search use the `pondra` program the packages carry (`PONDRA_LAUNCHER`, an
   option of `open`), never `current_exe()`, which in a library is the host (Python, Node). A
   library without one refuses by name what needs it.
305. **An in-process request goes to the node's router as its owner, on the library's runtime, and a
   fork is refused** (`library::Opened::request`, `capi/`, `python/pondra/inprocess.py`): the router
   the node serves, never a socket, from 127.0.0.1 with the owner's key, so every check the HTTP
   door makes holds (invariants 21, 61); the node is `owned_by` that key (`Auth`, the one place a
   node's owner key is kept), so its loopback door answers only its host, as a node `local()` starts
   does; on the library's own runtime, never the caller's thread (a host's thread may have 512 KB of
   stack, invariant 195); while the node starts, restarts or has failed, 503 with 57P03 and the
   reason. Its body comes a piece at a time as the node writes it (`pondra_read`, one or two pieces
   ahead), so the library never holds a second copy of an answer. Tables beside a request, and an Arrow answer's
   batches, cross as they lie in memory (`capi/src/handed.rs`, `pondra_request_rows`, ADR-128): **nothing of the host's
   outlives its request**, so a statement that may keep rows reads a copy (`statement::ran_body`, the one place), an append's
   rows are copied as they are read (`writer::Sent::handed`), and an answer to a request that brought tables is copied on its way out. Answers that stream for ever (`/live`,
   `/watch`) go to the loopback door. Every C entry
   catches a panic (unwinding across `extern "C"` is undefined) and says why through
   `pondra_last_error`. A child forked after `open` is refused by name, the request and an open
   alike: it shares its parent's node. `tools/inprocess_check.py`: SQL, frames, pandas, every type as over HTTP, no memory of the host's kept, a file on
   this machine, a live query, a lake reopened, a second open, a misspelt or changed setting, 50
   opens and closes (threads, files and idle wakeups back where they were), a fork.
306. **The packages run the library through a launcher, and the library is found where it was installed**
   (`launcher/`, `tools/package.py`, ADR-061 §6): the wheel and the npm package carry `pondra_lib` and a small
   `pondra` program that loads it and calls `pondra_main`, so the program and `pondra.open()` are one build. The
   launcher looks in one order: `PONDRA_LIBRARY`, beside itself, the site-packages folder holding
   `pondra-<its version>.dist-info` (two Pythons in one prefix never mix versions), then `..` (`pip install
   --target`); none found, it says where it looked and exits 127. The archive and the container image keep the
   program whole. Both are built for glibc 2.17 (invariant 48). `tools/try_packages.sh`: `pondra --version`
   and a query through the installed launcher, without and with pyarrow, on every OS.
307. **The library is also a Node-API module, and links nothing of Node's** (`capi/src/napi.rs`, `js/index.js`
   `open`): `process.dlopen` loads `pondra_lib` itself, which finds its 17 Node-API functions in the host when
   loaded (`dlsym(RTLD_DEFAULT)`, `GetProcAddress` on Windows), so Python and the launcher load the same file
   and never call them. Every symbol it needs from outside is glibc's or libgcc's, by version, so nothing of
   Node's (zlib, OpenSSL, libuv) binds to its own; it defines its ABI, `napi_register_module_v1` and crc-fast's C API. `open` and `close` run on libuv's pool, never the event loop; the process's `exit` event closes
   a node still open (`closeSync`: `process.exit()` runs no cleanup hooks), a cleanup hook per environment closes
   the nodes it opened when it simply ends (a worker thread too), and a lake opened as `temporary` is removed by
   the library once the node has let it go. A node in a library prints nothing when all goes well. `tools/inprocess_check.py`
   (i–o): SQL, frames, a file and a live query from Node; a lake reopened; 20 opens and closes; a process that
   calls `process.exit()`, and one that just ends, without `close()` (its temporary lake gone either way); Bun; the
   library's dynamic symbols (only its ABI defined but a dependency's C API, nothing needed unversioned).
   A node in a library prints nothing when all goes well: a slow statement too goes only to `pondra.history`
   (`history::ended`; `inprocess_check.py` p).
659. **The library's threads never read the environment** (ADR-182): its host may be changing it, and a read beside
   that is a read of freed memory. They read what `env::take` took of it on the host's own thread: `pondra_environment`,
   which Python calls holding its lock (`ctypes.PyDLL`) before it opens a node and before each request, and Node's `open`
   and `request`; `pondra_open` takes it once for a host that never does. So a new read goes through `env::var`, `var_os`,
   `vars` or `home`, and a bucket's builder comes from `own_keys::amazon`, `google` or `azure`, never `from_env`
   (`tools/per_node_check.py` fails the rest). `inprocess_check.py` r: 150 statements read a bucket while a thread adds variables.
308. **A lake held in memory keeps its catalog there and its bulk on disk past its budget, and none of it
   outlives the lake** (`memory_lake::Held`): past `PONDRA_MEMORY_LAKE_GB` its new `data/` and `log/` objects go
   to `pondra-memory-{uid}/{pid}-{hex}` (0700, a lock file held), under `PONDRA_CACHE_DIR`, else the
   temporary directory unless that is tmpfs, else the user's cache folder. An object is in one tier only:
   writing it to one takes the other's copy away. The folder goes when the lake is let go, and one whose
   lock is free is swept by the next spill. A spilled file is read in pieces of 8 MB, each one blocking
   call, and a file on this machine that a query names in pieces of 1 MB (`buckets::streamed`,
   `folders::pieces`). A file's own stream reads 8 KB a call, each handed to another thread:
   queries over a spilled lake took 1.4x as long, a CSV's count 2.6x. So `into_stream` is for a look at
   a file's first rows only. `cargo test --lib memory::`; TPC-H SF5 in a 2.5 GB container loads and
   answers (the build before was killed).
309. **A lake moves whole or not at all** (`memory::set_location`, `settle`, `node::Move`): `ALTER DATABASE
   … SET LOCATION` copies every object while the node serves; then its host drains and stops the node,
   copies again what changed by e-tag and takes away what went, and only then lets the lake in memory go
   and starts the node on the target, as a new term. A second pass that fails clears the target and starts
   the node in memory again, saying why in `/stats` (`move_failed`) and to `db.save`. A lake a branch is
   pinned to doesn't move. `harness.py memorylake`: "every write acknowledged is there once…", "a move
   whose second pass fails leaves the lake in memory…".

497. A node started beside the node that claimed a term or found a newer one (ADR-077 part 2, "followers too") starts only
after the old node's mirror has ended (`Cluster::beside` awaits `stop_mirror`, for a lead and a follow alike): the replica
log takes nothing more before the new node's `replica::recover` reads it, and the log helps no older leader once a newer
one read it (`ReplicaLog::serve` raises the term `hold` checks, under one lock), so a change the followers' copies
acknowledged is committed exactly once. Either guard alone holds it; the test fails without both. Test:
`sim::tests::an_acked_replica_change_is_committed_once_through_a_lead_beside`.
678. **A node isn't stopped for being idle while its lake has something that runs only while a node does** (ADR-200,
   `idle::waits`): a task on a schedule, a view fed by a topic, a view its maker put on the clock (not a branch's), none of them suspended. `--idle-exit`
   and the server of a folder of lakes (`dbserver::reap`) ask the one question (`idle::Work::left`), and that server starts such a
   database itself (`Server::wakes`): stopped, a task never ran again until a client happened to name its database. What is added that
   runs by the clock or from outside joins `waits`. Tests: `what_runs_only_while_a_node_does_keeps_it_up`; `harness.py server`: "a database
   with a task on a schedule isn't stopped when idle, and starts with the server".
