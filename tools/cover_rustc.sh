#!/bin/sh
# RUSTC_WRAPPER for impact.yml's build: coverage counters in our own crates (pondra, pondra_base), the dependencies built
# as always (counted, they would slow every check and swell each profile for nothing the map uses). Continuous mode
# (-runtime-counter-relocation, with %c in LLVM_PROFILE_FILE: tools/cover.py) keeps the counts in the file as they go, so a
# node the checks kill with SIGKILL keeps what it ran.
rustc="$1"
shift
case " $* " in
  *" --crate-name pondra "* | *" --crate-name pondra_base "* | *" --crate-name pondra_platform "* | *" --crate-name pondra_catalog "*)
    exec "$rustc" "$@" -C instrument-coverage -C llvm-args=-runtime-counter-relocation ;;
esac
exec "$rustc" "$@"
