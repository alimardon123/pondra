#!/bin/bash
# build.sh count COMMAND… | use PROFILE COMMAND…: a cargo command of the dist profile (ADR-110), building either the
# program that counts what runs, which tools/pgo/train.py puts to work, or the shipped one from the profile that came of it.
# Both name every function alike whatever the platform and the flags (wrap.rs), so one profile serves them all (ADR-132).
set -euo pipefail
how=$1 here=$(pwd -W 2> /dev/null || pwd) # (`-W`: a path as rustc knows it, in Windows' bash)
shift
case $how in
  count) # (LTO off: it would only make the build longer)
    export RUSTFLAGS="${RUSTFLAGS:-} -Cprofile-generate=${TMPDIR:-/tmp}/pondra-counts" CARGO_PROFILE_DIST_LTO=off ;; # (where a program says nothing else: train.py does)
  use)
    profile=$here/$1
    shift
    export RUSTFLAGS="${RUSTFLAGS:-} -Cprofile-use=$profile"
    # (what a start of the program that counted ran, which train.py wrote beside the profile: tools/startup_layout.rs)
    if [ -n "${PONDRA_STARTUP_LAYOUT:-}" ]; then export PONDRA_STARTUP_LAYOUT=$profile.start; fi
    ;;
  *) echo "build.sh count COMMAND… | use PROFILE COMMAND…" >&2 && exit 2 ;;
esac
mkdir -p target
rustc -O --edition 2021 -o target/wrap.exe "$(dirname "$0")/wrap.rs" # (`.exe`: Windows wants it, the others don't mind)
export RUSTC_WRAPPER=$here/target/wrap.exe
exec "$@"
