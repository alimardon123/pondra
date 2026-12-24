# ADR 110: a release is built from a profile of itself at work

12-24. The last step of the size pass before 0.90.0, after ADR-099 and ADR-102. It changes how a release's program for Linux on
x64 is built, not its code.

## What it is

A compiler doesn't know what runs. It makes everything large and fast, as if all of it ran a million times, and lays a function's
rare paths between its common ones. A build from a profile (profile-guided optimization) is told: the program is built once to
count what runs, put to work, and built again from the counts. What ran often is made faster than before, what never ran is made
small.

## How a release does it

`build.yml`, for a version commit or a run started by hand, has one more job before linux-x64, `profile`:

1. `tools/pgo/build.sh count` builds the program that counts.
2. `tools/pgo/train.py` puts it to work. There is no list of queries to keep: its jobs are the repository's own benches and
   checks, TPC-H from memory and from files, TPC-DS, short statements, pgbench, a kept view, Nexmark, and every statement of the SQL
   forms. Beside them, `tools/pgo/every.py` calls each function the program itself lists, on columns of the types it lists, and
   does the plain work of SQL on every type, so a new function joins without a word.
3. linux-x64 is built by `tools/pgo/build.sh use`, the program and the library, with the counts merged into one file.

Counts are kept by a function's name, and a name holds a hash of the crate's version, its target and Cargo's profile. So the
profile is made in the release's own run, from the same commit. Cargo's LTO setting is in the hash too, and LTO is off in a program
that counts, so `tools/pgo/rustc.sh` asks for LTO where Cargo can't see it. And cargo-zigbuild, which links a release, has Cargo
hash build scripts another way than a plain `cargo build` does, so `tools/pgo/build.sh` says that for both.

A release takes about 45 minutes longer. Every other build is as it was: a pull request, a merge and main have no profile. A pull
request that changes `tools/pgo/` makes one, so that the whole of it is tried before main has it. When the job fails in a release,
the program is built without a profile and the run says so.

## Measured

The program of one commit, linked with thin LTO both times, with a profile and without, in turns on 4 cores, all answers the same:

| | without | with a profile | |
|---|---:|---:|---:|
| The program | 160.9 MB | 138.8 MB | -14% |
| The download (gzip) | 59.6 MB | 56.2 MB | -6% |
| TPC-H at scale 1 from memory, 22 queries | 1 | 0.95 of the time | none slower |
| TPC-DS at scale 1, 99 queries (geometric mean) | 1 | 0.92 of the time | q07, q26 and q27 slower by 0 to 3 ms |
| 5,594 statements of `every.py` over 2 ms (geometric mean) | 1 | 0.82 of the time | `lpad`, `rpad`, `levenshtein` 1.2 |
| An idle node's memory | 104.9 MB | 79.7 MB | -24% |
| `pondra sql`, start to answer | 44.5 ms | 41.5 ms | -7% |
| 16 clients: key lookups, small GROUP BYs, INSERTs a second | 52,960, 1,251, 3,647 | 56,665, 1,615, 3,995 | +7%, +29%, +10% |

That profile had seen no TPC-DS query and, as a bench kills its nodes and a killed process writes no counts, next to nothing of TPC-H
either: they judge it as work it didn't know. The training now stops nodes instead, and has TPC-DS and those functions in it.

## Not taken

- **A profile kept in the repository**, or one from the night before: the version is in every name, so a version commit would match
  nothing of ours.
- **Other platforms.** A name holds the target, so each needs a run of its own on its own machine. Linux on arm64 can be next.
- **Pull requests and main.** They are built to find mistakes, and 45 minutes a run would be the longest wait of all.
- **BOLT** (the linked program laid out again): it needs the program's relocations kept and does again what the startup layout does.
