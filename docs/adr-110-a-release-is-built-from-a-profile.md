# ADR 110: a release is built from a profile of itself at work

12-24. The last step of the size pass before 0.90.0, after ADR-099 and ADR-102. It changes how a release's program for Linux on
x64 is built, and one loop of its code.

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

A start has a list of its own too. The linker puts the functions a node starts with next to each other (`tools/startup.txt`), and
that list is of an ordinary build. One from a profile inlines otherwise, and starts through about 2,000 functions the list lacks:
2 MB of code spread over 33 MB, all of which the kernel kept in memory. So the training also counts a start, and
`tools/startup_order.py counted` writes what the list lacks beside the profile, by the names the build from it gives them.

A release takes about 45 minutes longer. Every other build is as it was: a pull request, a merge and main have no profile. A pull
request that changes `tools/pgo/` makes one, so that the whole of it is tried before main has it. When the job fails in a release,
the program is built without a profile and the run says so.

## Measured

The program of one commit, linked as a release is (fat LTO), with a profile and without, in turns on 4 cores, all answers the same:

| | without | with a profile | |
|---|---:|---:|---:|
| The program | 154.1 MB | 133.6 MB | -13% |
| The download (gzip) | 61.5 MB | 56.8 MB | -8% |
| TPC-H at scale 1 from memory, 22 queries, twice | 1 | 0.97 and 0.95 of the time | none slower |
| The same with 0.3 GB of memory, so its joins spill | 1 | 0.97 of the time | none slower |
| The same on three nodes (geometric mean) | 1 | 0.91 of the time | none slower |
| TPC-DS at scale 1, 99 queries (geometric mean) | 1 | 0.93 of the time | none slower |
| 5,562 statements over 2 ms, every function on every type (geometric mean) | 1 | 0.89 of the time | `levenshtein` 1.2 to 1.8, mended |
| A load of 6 M rows, plain and clustered | 4.00 s, 12.22 s | 4.04 s, 12.19 s | level |
| A change of 0.1% taken into a kept view | 137 ms | 132 ms | level |
| 16 clients: SELECT 1, key lookups, small GROUP BYs, INSERTs a second | 49,530, 58,380, 1,427, 3,421 | 53,440, 59,800, 1,778, 3,534 | +8%, +2%, +25%, +3% |
| `pondra sql`, start to answer | 44.5 ms | 44.6 ms | level |
| An idle node's memory | 84.5 MB | 79.5 MB | -6% |

Those two were built on one machine of ours. The program GitHub builds, as a release does, is 134.0 MB and 57.2 MB to download.

A query that looked slower in a first run was asked again alone, many times over fresh loads: TPC-H's q1 from memory takes 60 to 73 ms
in either program, by where a load happens to put its columns, and six queries of TPC-DS were level over 30 rounds.

One function was slower. `levenshtein` takes the least of three numbers for each pair of letters, and which one it is can't be
guessed. The profile made that two branches, where it had been two moves. Leaving the function out of the profile made it slower still.
So our copy of `datafusion-common` (ADR-099) says it in the code, with `select_unpredictable`, and compares ASCII by the byte: 15%
faster than before in either build. A loop like it, where a branch is a coin toss, is where to look first when a profile makes
something slower.

A first trial's training killed its nodes, as a bench does, and a killed process writes no counts: the profile had seen next to nothing
of TPC-H. The training stops its nodes, and holds TPC-DS too.

## Not taken

- **A profile kept in the repository**, or one from the night before: the version is in every name, so a version commit would match
  nothing of ours.
- **Other platforms.** A name holds the target, so each needs a run of its own on its own machine. Linux on arm64 can be next.
- **Pull requests and main.** They are built to find mistakes, and 45 minutes a run would be the longest wait of all.
- **BOLT** (the linked program laid out again): it needs the program's relocations kept and does again what the startup layout does.
