# The page's download budget

`tools/web_check.mjs --sizes` fails when the page's module, at brotli 11, is over the sum of the first lines of this
folder's `.txt` files. It is a ceiling on what a page downloads, not the gate a change meets: a change of layout alone
moves brotli by tens of KB, so since 12-02 a pull request that grows the module adds its file to `tools/web-wasm/`, in
wasm bytes, which add up across a train car. Raise this ceiling only as a decision about the page, with a file of its
own that never edits another's.

- Name it `YYYY-MM-DD-what.txt`. Its first line is a signed number of bytes (`+1200`, `-4000`; `_` or `,` between digits is
  fine); below it, what the bytes buy, measured on CI against main's module.
- Keep at least 128 KB of room above main's module: a change of layout alone moves brotli by 1-2 KB, and at times by
  62 KB (11-09) or 63 KB (12-02, for 27 KB of wasm).
- The line moves down only with cuts measured in the module's own wasm bytes.
