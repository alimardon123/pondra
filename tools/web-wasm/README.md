# The page's module, in wasm bytes

`tools/web_check.mjs --sizes` fails when the page's module grows past its line, in its own wasm bytes. Wasm bytes grow
only by what a change adds, so the pull requests in one train car add up and a car passes when each of them fits; the
module's brotli moves by tens of KB with layout alone, so it is a ceiling on the page (`tools/web-budget/`), not this
gate.

- **The line follows main.** CI keeps each train car's and main run's module size (the `wasm-bytes` artifact), and
  `tools/web_wasm_line.py` finds main's newest. The line is that size, plus 256 KB of room (`ROOM` in `web_check.mjs`),
  plus the first lines of this folder's files added since. So a pull request, or a car of six (50 to 110 KB on 12-03),
  is measured by what it adds over main, and nobody restores room as main grows. (12-04: 256 KB above a fixed line
  lasted a day and a half of small pull requests, then every car failed by 16 bytes.)
- **A change that adds more than the room adds a file of its own** and never edits another's, so two in the merge train
  never touch the same line. Name it `YYYY-MM-DD-what.txt`. Its first line is a signed number of bytes (`+300000`,
  `-4000`; `_` or `,` between digits is fine); below it, what the bytes buy, measured on CI against main's module (the
  web job prints `wasm_bytes` and `wasm_main`).
- **Where main's size isn't found** (no run in main's last 200 commits kept one), the line is the sum of the first lines
  of this folder's files, as before 12-04: the base file and the room files keep that sum above main.
