# tests/: integration tests and the forms

- `tests/*.rs` are integration tests, run one by one: `cargo test --release --test node_twice` (two lakes in one
  process, one after the other), `node_library` (a node in a host's process), `node_guest`, and the page's
  `page_keep`, `page_lake` and `page_lake_node`. `tests/common/` is what they share.
- `tests/forms/*.slt` is sqllogictest that every form runs (`tools/forms_check.py`: server, cluster, in-process,
  memory, page).
- `tests/paths/` pins chosen statements' paths (`choices.txt`, `statements.sql`; invariant 487).
- `tests/fixtures/` holds the files tests read; `tests/extensions/` the extensions they load.

## Rules here

- Nothing calls `std::env::set_var`, a test neither: the environment is the process's, and the next test or node
  would read it (per_node_check.py). A test gives a node its settings where it starts the node.
- Every new invariant has a test that fails without it (judgment; the reviewer asks for the failing run).
- A filtered `cargo test -- name` passes when nothing matches (a stale build, a test added after the compile began):
  find the new test's own name in the output before calling it checked (judgment).
- The unit tests are the library's (`cargo test --release --lib`): `--bin pondra` runs none.
