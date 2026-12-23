# Five crates, with Pondra's changes

What [Pondra](https://github.com/alimardon123/pondra) builds with in place of the crates.io packages of the same names and versions:
`arrow-array` 59.3.0, `crc-fast` 1.10.0, `datafusion-common`, `datafusion-expr` and `datafusion-sql` 55.1.0. This branch shares no history with `main`,
whose `Cargo.toml` names its last commit under `[patch.crates-io]`.

- The first commit holds the crates as published on crates.io, each under its own licence (its `LICENSE` and `NOTICE` files).
- The second holds our changes: the same code once in a program, not once for each crate that uses it. No answer changes. Each file changed says so in its header.

Why, and how a new version is made: `docs/adr-099-datafusion-with-our-changes.md` and `docs/agents/raise-datafusion.md` on `main`.
