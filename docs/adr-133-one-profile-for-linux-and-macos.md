# ADR-133: one profile for the releases of Linux and macOS, and fat LTO where it still pays

**Date:** 2026-12-26 · **Status:** accepted, built · **Replaces:** ADR-110's "Other platforms"

ADR-110 built a release's program for Linux on x64 from a profile of itself at work, and no other: "a name holds the target, so each
needs a run of its own on its own machine". It doesn't. The profile counted on Linux x64 now serves Linux arm64 and both Macs too.

## What stood in the way

A profile's counts are kept by a function's name, and a name holds an id of each crate it speaks of. Two things made those ids
differ from one platform to the next:

- **Our crates and their dependencies.** Cargo hashes what it knows of a build into the id: the target, the profile, LTO, its own
  version's ways. ADR-110 met this three times within one platform and went round each.
- **The standard library.** It comes built, once for each target, with an id for each target.

## What we do

- `tools/pgo/wrap.rs` stands before the compiler in both builds and says a crate's id from its package's name and version alone.
  Every platform, every flag, one name. What went round Cargo's hash before (LTO asked for behind its back, cargo-zigbuild's way
  with build scripts said twice) is gone, so a release's LTO is Cargo's own setting again.
- `tools/pgo/names.py` writes the profile once for each target, with that target's ids of the standard library's 18 crates in the
  place of Linux x64's. An id always has eleven characters, so nothing else in a name moves.
- `build.yml`'s job `profile` counts once, on Linux x64, and each of the four platforms' builds takes its own file from it.
- **Linux arm64 and macOS link with thin LTO, Linux x64 with fat as before.** With the profile a thin program is faster than the
  fat one it replaces, and it is built in two thirds of the time or less. On Linux arm64 the fat link takes 31 GB, on a machine of 16.

A function that is other code on another platform doesn't match, and is built as it was without a profile: the compiler compares the
shape of its branches too. On Linux arm64 it said so of 3,068 functions.

## Measured

Each platform's program beside the one its release has now (fat LTO, no profile), on GitHub's own machine for it, TPC-H at scale 1,
all answers the same:

| | from memory | from its files | the job |
|---|---:|---:|---:|
| Linux arm64, thin with the profile | 0.948 of the time | 0.970 | 39 min, was 78 |
| Linux arm64, fat with the profile | 0.946 | 0.954 | 70 min |
| Linux arm64, thin without it | 1.039 | 1.018 | 37 min |
| macOS arm64, thin with the profile | 0.930 | | 1 h 42, was 4 h 15 |
| macOS x64, thin with the profile | 0.921 | | 1 h 44, was 2 h 35 |
| Windows x64, thin with the profile | 1.007 | | 1 h 10, was 1 h 39 |

A release's builds took as long as macOS arm64's, 4 h 15. They now take the profile's 50 minutes and that one's 1 h 42.

## Not taken

- **Windows.** Built this way its program was no faster than the one it has, and 5% larger (202 MB, was 193). So it is built as
  it was: fat LTO, no profile. It waits for the profile's job with the others,
  and is done about when macOS arm64 is.
- **A profile counted on each platform.** It would match the few functions that differ, for 45 minutes more on each machine; and a
  Mac at GitHub has 7 GB of memory and three cores.
- **Thin LTO on Linux x64 too.** Its fat build is done before the others' thin ones, so nobody waits for it.
- **The night's profile, for main's own builds and for a release at once.** The names no longer hold how a program is built, but
  they do hold our crates' version. That is one word in `wrap.rs`, once a release's 50 minutes are worth it.
