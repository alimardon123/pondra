# web/: Pondra in a page

The core's lake in a browser or in Node, through wasm-bindgen (`web/src/`: the page's store, network, spill and
heap; `web/tokio/` the stand-in every crate reaches as `tokio` on a page; `web/order/` the build's last step, which puts the
module's functions in an order that compresses better). `web/demo/` is the demo page, `web/lake/`
the lake it opens.

## Rules here

- The page's size gate is its module's wasm bytes (`tools/AGENTS.md`, the size gates).
- The page's platform lives here: a line in the core that names `target_arch = "wasm32"` is a counted edge
  (layers.py).
- A page builds feature `lake` (what answers a statement) and not `doors` (what listens or runs a node):
  `cargo check --no-default-features --features lake` shows what a page can't build.
