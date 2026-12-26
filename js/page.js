// The node of a web page: Pondra's engine as a WebAssembly module (web/), for `connect()` where there is no process to
// load the library into. `index.js` imports this file only there, on the first connect().
import init, { Page } from "./pondra_web.js";

let loading = null; // (the module, once a page: its file is downloaded on the first connect())

/** The module's file, `pondra_web_bg.wasm.gz` beside this one, unpacked as it arrives and compiled meanwhile: a third of
 * its size to download, whatever server it is on. */
const load = () => (loading ??= unpacked(new URL("./pondra_web_bg.wasm.gz", import.meta.url)).then((module_or_path) => init({ module_or_path }), (e) => {
  loading = null; // (a download that failed is tried again by the next connect())
  throw e;
}));

async function unpacked(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`Pondra's module for the browser isn't there: ${url} answers ${r.status} (it is served beside page.js)`);
  const [body, look] = r.body.tee();
  const reader = look.getReader();
  const { value: start = [] } = await reader.read();
  reader.cancel().catch(() => {});
  const gzip = start[0] === 0x1f; // (some servers send a .gz as an encoding, so the browser has unpacked it already)
  return new Response(gzip ? body.pipeThrough(new DecompressionStream("gzip")) : body, { headers: { "content-type": "application/wasm" } });
}

/** A node in this page: `:memory:`, or the lake kept in this browser under a name (the site's private storage). As
 * `here()`'s in index.js: its requests go to it by a call, and `close` ends it. */
export async function inPage(lake, settings) {
  if (/[/\\]/.test(lake)) throw new Error(`connect("${lake}"): in a web page a lake is in memory (connect()), or kept in this browser under a name (connect("shop")); a bucket's or a folder's lake is reached through its node: connect("https://…")`);
  await load();
  const page = lake === ":memory:" ? new Page(settings) : await Page.kept(lake, settings);
  for (const { file, why } of page.unread()) console.warn(`pondra: ${lake} opened without ${file}: ${why}`);
  const running = new Set();
  const answer = async (url, method, body, headers) => {
    const { pathname, search } = new URL(url);
    const sent = body == null || typeof body === "string" || body instanceof Uint8Array ? body : new Uint8Array(await new Response(body).arrayBuffer());
    const a = await page.request(method, pathname + search, headers, sent);
    return new Response([204, 205, 304].includes(a.status) ? null : a.body, a);
  };
  return {
    lake, url: "http://page", settings, connections: 0,
    fetch: (url, { method = "GET", body = null, headers = {} } = {}) => {
      const one = answer(url, method, body, headers).finally(() => running.delete(one));
      running.add(one);
      return one;
    },
    close: async () => {
      await Promise.allSettled(running); // (the module can't end a page while a request of its runs)
      await page.close();
      page.free();
    },
  };
}
