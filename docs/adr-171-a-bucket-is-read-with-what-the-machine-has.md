# ADR-171: a bucket is read with the keys the machine has, and as anybody where it has none

**Date:** 2026-12-26 · **Status:** accepted, built

## Context

A bucket named in a statement with no secret is read with the machine's own keys: its environment's, or the role its cloud lends it. A laptop has neither.
There `SELECT * FROM 's3://a-public-bucket/file.parquet'` waited for 17 seconds, then failed: the store asked the address where a cloud's machine finds its
role, again and again. DuckDB reads the file. The way out, a secret with no keys, is in the guide, but nothing told a newcomer so.

Three more first mistakes ended the same way. A bucket outside `us-east-1` failed with a redirect until `AWS_REGION` was set. And `pondra.connect("s3://…")`
with a key mistyped tried its start six times over 15 seconds before it raised, where `pondra serve` and `pondra sql` say it at once. And a statement
that read a bucket or a web address which refused it, or wasn't there, was sent again by the Python and JavaScript clients for up to a minute: its error had the
code of a node's own failing disk (`58030`), which another node may not have. What was said at last held the server's XML and the labels of four layers.

## Decision

1. **Whether the machine has keys is found out before a bucket's store is made** (`own_keys.rs`): its environment names some, or its own service gives a
   role's within a second, asked twice at most. A machine with neither reads buckets unsigned. A public one answers, any other refuses at once.
2. **Both answers stay true.** The environment is read at each statement (in a library, as the host's thread took it before that statement: ADR-182), so a notebook that sets its keys after a refusal needs no new connection. The
   machine's service is asked once; where it gave no role, again beside the reads when that is over a minute old, so a role that comes late is used.
3. **A bucket whose region nobody said is asked for it** (one request, kept): by no secret, no environment and no endpoint.
4. **The first start of a node that fails is said at once in every form**, with no retry. A node that has served goes on being started again. What the retries
   hid is mended where it is made: two programs that made one new lake at the same moment both wrote the catalog's first file, and the slower failed (1 in 30, of
   six at once); it opens the lake again, unless a node leads it: the slower of two
   nodes starts again, and follows (`kv::slate::led_by_a_node`).
5. **A place outside the lake that fails has a code of its own, which no client sends again** (`codes::outside`): `42501` where it refused, `58P01` where the
   bucket isn't there, `HV00N` where it couldn't be reached or answer. The node's own store has asked it again already, up to ten times. A lake's own bucket keeps `58030`.
6. **What a bucket answered is told in one line** (`store_says.rs`), at every door: `https://b.s3.amazonaws.com/f.csv answered 403 Forbidden (InvalidAccessKeyId): …`.

Who may read a bucket with no secret is as it was: the program that started the node (a shell, a script's `connect()`). Nothing is signed that wasn't, and a secret's keys go where they went.

## Rejected

- **Unsigned first, then signed.** Two requests for each file of a private bucket, and a refusal may be a listing cut short.
- **The CLI's profile files** (`~/.aws/credentials`). A program that finds keys nobody gave it surprises; `CREATE SECRET` and the environment say them.
- **Trying again for a while at the first start.** What passes by itself, a slow or busy bucket, is retried by each request already.
