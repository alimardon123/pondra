#!/bin/sh
# RUSTC_WRAPPER for CI's builds (.github/actions/crate-cache): a crate named in PONDRA_CACHED_CRATES (the workspace's
# crates below the program, tools/crates.py) goes through sccache, which knows a compile by the hash of its sources,
# flags and dependencies, so a run whose change leaves such a crate alone takes it from the cache (cargo itself builds
# every workspace crate again on a fresh checkout: it goes by file times). Every other crate goes to rustc as without a
# wrapper: the dependencies are rust-cache's, and the program changes in nearly every run. So does every crate when
# sccache isn't on the PATH.
rustc="$1"
shift
name=
take=
for a in "$@"; do
  if [ -n "$take" ]; then name=$a; break; fi
  if [ "$a" = --crate-name ]; then take=1; fi
done
# The program's own crate (`pondra`: 91% of a release build, half of it the front end on one core, 12-19) with rustc's
# parallel front end when PONDRA_RUSTC_THREADS says how many threads (build.yml's linux-x64 release build sets it).
# `-Zthreads` is unstable, so RUSTC_BOOTSTRAP is for that one compile alone: every other crate, and every shipped
# build (dist, never through this wrapper), compiles as stable Rust does. The parallel front end has had deadlocks: a
# build that stalls or dies in the root crate drops PONDRA_RUSTC_THREADS first.
if [ "$name" = pondra ] && [ -n "$PONDRA_RUSTC_THREADS" ]; then
  RUSTC_BOOTSTRAP=1 exec "$rustc" "$@" -Zthreads="$PONDRA_RUSTC_THREADS"
fi
case " $PONDRA_CACHED_CRATES " in
  *" $name "*) if [ -n "$name" ] && command -v sccache > /dev/null; then exec sccache "$rustc" "$@"; fi ;;
esac
exec "$rustc" "$@"
