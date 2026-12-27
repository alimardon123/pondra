# ADR-182: a host's environment is read on the host's own thread

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-061 (Pondra in your process), ADR-171 (a bucket is read with the machine's keys)

## Context

Setting an environment variable in C may move the list of them all and free the old one. A thread that reads the list meanwhile reads freed memory. Rust's
`std::env` has a lock for this, which Python's `os.environ[…] = …` and Node's `process.env` know nothing of, so in a program that holds a node in its process
nothing keeps the two apart. It was always so for the settings a node reads as it runs. ADR-171 made it easier to meet: the keys of a bucket are looked for in the
environment at each statement, so that a notebook may set them late. In CI the check of that ended in a segmentation fault, once in some hundred runs. With a
thread that goes on adding variables beside bucket queries, two runs in three did.

## Decision

1. **The library's threads never read the environment. They read what the host's thread last took of it** (`env::take`, `env::vars`).
2. **It is taken where nothing changes it.** Python calls `pondra_environment` holding its own lock, which each `os.environ[…] = …` holds too, before it opens a node and
   before each request. Node's module takes it on the thread that sets `process.env`. So a key set after a refusal is used by the next statement, as ADR-171 promised.
3. **A host that never says when** (C, or a language bound by hand) is read once, at its first `pondra_open`. It calls `pondra_environment` after a change that a node should see.
4. **The program reads its environment as before**: nothing in it changes it.
5. **One module reads the environment** (`base/src/env.rs`). A bucket's store is built from `own_keys::amazon`, `google` and `azure`, not by `from_env`, which reads the
   process's. `tools/per_node_check.py` fails any other read.

It costs 3 µs a request where the environment has 60 names, of the 200 or more that the shortest statement takes.

## Rejected

- **The keys read once, at `connect()`.** A notebook that finds out from a refusal that it needs keys would have to connect again, and lose a lake in memory.
- **`CREATE SECRET` alone for keys set late.** It works already, and is the better way. But `os.environ` is what every other library in the notebook reads.
- **A copy sent with each request.** The same words again and again, through every door, for what changes once a session.

## What is left

Libraries inside the node still read a few names of their own as they start something: a proxy's address and the certificates' folder, as a bucket's client is made, and
the C library's, as a name is looked up. That is once a bucket, as it is in any program with threads.
