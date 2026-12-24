#!/bin/bash
# build.sh count COMMAND… | use PROFILE COMMAND…: a cargo command of the dist profile (ADR-110), building either the
# program that counts what runs, which tools/pgo/train.py puts to work, or the shipped one from the profile that came of it.
# Both build the whole workspace for the same --target by the same rustc, or the functions' names differ and the profile
# matches nothing. For the same reason LTO is off in Cargo's profile, and `use` has rustc.sh ask for it: fat or thin, as
# CARGO_PROFILE_DIST_LTO says.
set -euo pipefail
how=$1
shift
case $how in
  count) export RUSTFLAGS="${RUSTFLAGS:-} -Cprofile-generate=${TMPDIR:-/tmp}/pondra-counts" ;;  # (where a program says nothing else: train.py does)
  use)
    profile=$(realpath "$1")
    shift
    export RUSTFLAGS="${RUSTFLAGS:-} -Cprofile-use=$profile -Clinker-plugin-lto -Cembed-bitcode=yes"
    export RUSTC_WRAPPER=$(realpath "$(dirname "$0")")/rustc.sh PROFILED_LTO=${CARGO_PROFILE_DIST_LTO:-thin}
    # (what a start of the program that counted ran, which train.py wrote beside the profile: tools/startup_layout.rs)
    if [ -n "${PONDRA_STARTUP_LAYOUT:-}" ]; then export PONDRA_STARTUP_LAYOUT=$profile.start; fi
    ;;
  *) echo "build.sh count COMMAND… | use PROFILE COMMAND…" >&2 && exit 2 ;;
esac
export CARGO_PROFILE_DIST_LTO=off
# (what cargo-zigbuild, which links a release, sets for a target that is this machine too: Cargo then hashes a build script
# as the machine's own, and with it the names of every crate over one. Said for both, so any two of our builds agree)
export CARGO_TARGET_APPLIES_TO_HOST=false CARGO_UNSTABLE_TARGET_APPLIES_TO_HOST=true __CARGO_TEST_CHANNEL_OVERRIDE_DO_NOT_USE_THIS=nightly
exec "$@"
