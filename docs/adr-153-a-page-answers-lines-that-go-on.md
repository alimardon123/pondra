# ADR-153: a page takes rows and tells what changes, as a node's HTTP door does

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-005 (`/append`), ADR-028 (`/live`)

## Context

A page answered `/sql`, `/objects` and `/files/…`. An application in a browser had no way to add rows but SQL text, none to read one row by its key without
planning a query, and none to be told of a change: it asked again and again. A node has `/append`, `/lookup`, `/watch` and `/live` for these.

## Decision

1. **A route is one function that knows nothing of HTTP's server**: `writer::append`, `statement::key_row`, `follow::watch`, `live::open`. The HTTP door and the page
   call the same one, so a refusal, its code and its words are the same in both.
2. **`Page::open` answers with a whole body or with lines** (`Opened`). `/watch` and `/live` go on for as long as they are read, so in JavaScript their `body`
   is a `ReadableStream` whose lines are made as they are pulled: a reader that is slow or gone makes no work.
3. **Lines end when the page does.** `close()` shuts the member's door for them, which wakes the ones that wait, and drops what they hold; an `abort` or a
   `cancel` does it for one.
4. **They are about the page's own tables.** A table of the page's node is read by SQL, which knows how to ask it; `/append` in a page joined to a node
   is refused (`0A000`), as the rows would be the page's and not the node's.

## Rejected

- **A page's own small versions of the four.** They would drift from the node's: the rules of a key, an append's place and a follower's cut are not small.
- **Callbacks for each change.** A `ReadableStream` is what `fetch` gives, so code written for a node's `/live` reads a page's.

## Not covered

`/events` and the other routes of a server: SQL covers them in a page, or they speak of a process a page doesn't have.
