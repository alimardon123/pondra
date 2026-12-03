# The page's module, in wasm bytes

`tools/web_check.mjs --sizes` fails when the page's module is over the sum of the first lines of this folder's `.txt`
files, in its own wasm bytes. Wasm bytes grow only by what a change adds, so the pull requests in one train car add up
and a car passes when each of them fits; the module's brotli moves by tens of KB with layout alone, so it is a ceiling
(`tools/web-budget/`), not this gate.

- A pull request that grows the module past the line adds a file of its own and never edits another's, so two in the
  merge train never touch the same line. Name it `YYYY-MM-DD-what.txt`. Its first line is a signed number of bytes
  (`+12000`, `-4000`; `_` or `,` between digits is fine); below it, what the bytes buy, measured on CI against main's
  module (the web job prints `wasm_bytes`).
- Keep at least 256 KB of room above main's module, so a pull request that adds a few KB needs no file: a train car
  of six grows it by 50 to 110 KB (12-03), and with 32 KB every car failed.
- The line moves down only with cuts measured in the module's own wasm bytes.
