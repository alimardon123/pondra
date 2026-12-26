#!/usr/bin/env python3
"""One platform's profile, for others (ADR-132): `names.py FROM.profdata TARGET…` writes TARGET.profdata beside it.

FROM is the target it was counted on (`x86_64-unknown-linux-gnu.profdata`). Our crates' functions have one name on every
platform (wrap.rs). The standard library comes built, with an id in each crate's names that differs from target to target:
this puts TARGET's ids in the place of FROM's. Each target's library must be installed (`rustup target add`).
"""
import collections, glob, os, re, subprocess, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import cover  # (the toolchain's llvm-profdata)


def ids(target):
    """The standard library's crates for `target`, each with its id in a name: `alloc` in `_RNvMs7_NtCshFfFXSTVTi9_5alloc7raw_vec…`
    is `hFfFXSTVTi9`, always eleven characters, so that nothing in a name moves (a name counts its characters)."""
    root = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True, check=True).stdout.strip()
    found = {}
    for path in glob.glob(f"{root}/lib/rustlib/{target}/lib/*.rlib"):
        crate = re.match(r"lib(.+)-[0-9a-f]+\.rlib$", os.path.basename(path))[1]
        named = collections.Counter(re.findall(rb"Cs([0-9A-Za-z]{11})_%d%s" % (len(crate), crate.encode()), open(path, "rb").read()))
        if named:
            found[crate] = named.most_common(1)[0][0]
    if not {b"core", b"alloc", b"std"} <= {c.encode() for c in found}:
        sys.exit(f"names.py: no standard library for {target} here, or its names are of another form: rustup target add {target}")
    return found


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__.strip())
    counted, *targets = sys.argv[1:]
    here = ids(os.path.basename(counted).removesuffix(".profdata"))
    merge = [cover.tool("llvm-profdata"), "merge"]
    text = subprocess.run([*merge, "--text", counted, "-o", "-"], capture_output=True, check=True).stdout
    for target in targets:
        there = ids(target)
        new = {id: there[crate] for crate, id in here.items() if crate in there}
        said = lambda names: re.sub(b"|".join(new), lambda m: new[m[0]], names)
        out = os.path.join(os.path.dirname(counted), f"{target}.profdata")
        with tempfile.NamedTemporaryFile() as named:  # (a file: from a pipe the tool reads nothing, and doesn't say so)
            named.write(said(text))
            named.flush()
            subprocess.run([*merge, named.name, "-o", out], check=True)
        if os.path.exists(f"{counted}.start"):  # (the functions a start runs, train.py's: tools/startup_layout.rs)
            with open(f"{counted}.start", "rb") as start, open(f"{out}.start", "wb") as of:
                of.write(said(start.read()))
        print(f"{out}: {len(new)} of the standard library's {len(here)} crates by {target}'s names")


if __name__ == "__main__":
    main()
