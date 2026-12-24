#!/bin/bash
# rustc.sh: cargo's RUSTC_WRAPPER for a build from a profile (ADR-110). What links the engine is linked with the crates
# under it optimized at once (LTO), said here and not in Cargo's profile: Cargo writes that setting into every function's
# name (`-C metadata`), and a profile whose names differ matches nothing. PROFILED_LTO is `fat` or `thin`.
rustc=$1
shift
args=" $* "
# (the flag is on what is built for the target alone: a build script or a macro is linked as ever)
if [[ $args == *" -Clinker-plugin-lto "* && $args == *" --crate-type "@(bin|cdylib)" "* ]]; then
  set -- "$@" -Clinker-plugin-lto=no
  # (a crate under the engine that is a shared library too, crc-fast, is linked as ever: rustc refuses LTO with a `lib`)
  [[ $args == *" --crate-type lib "* ]] || set -- "$@" "-Clto=${PROFILED_LTO:-thin}"
fi
exec "$rustc" "$@"
