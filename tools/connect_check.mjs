#!/usr/bin/env node
// `connect()` in a web page (js/page.js): the npm package made as a release makes it (tools/package.py --web), and its
// connect() run where there is no process: `node tools/connect_check.mjs [--pkg web/pkg] [--browser]`. In Node (CI) a child
// process hides `process` from the client, and hands it the package's files as a server would; with `--browser` headless
// Chromium loads the package from 127.0.0.1, where a lake kept by name is there after a reload too. Playwright isn't a
// dependency of the repository: NODE_PATH finds it (tools/web_check.mjs). One line a check, exit 1 on a failure.
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
const pkg = resolve(args.includes('--pkg') ? args[args.indexOf('--pkg') + 1] : join(root, 'web/pkg'));

/** What a new user writes, as [what, the answer, the answer wanted]. Runs in the page (or the child): it names nothing
 * from outside itself. */
async function steps({ connect, col }, kept) {
  const said = [];
  const step = async (what, want, run) => {
    const got = await run().catch((e) => `refused: ${e.message}`);
    said.push([what, JSON.stringify(got), JSON.stringify(want)]);
  };
  const refused = (run) => run().then(() => 'answered', (e) => e.message);
  if (kept) {
    const db = connect('shop');
    await step('connect("shop") keeps its tables in this browser', Array(kept).fill({ n: 1 }), async () => {
      await db.sql('CREATE TABLE IF NOT EXISTS k (n INT)');
      await db.sql('INSERT INTO k VALUES (1)');
      return db.table('k').rows();
    });
    await step('the same name again is another connection to it', kept, async () => (await connect('shop').table('k').rows()).length);
    return said;
  }
  const db = connect();
  await step('connect() answers SQL', [{ answer: 42 }], () => db.sql('SELECT 42 AS answer').rows());
  await step('a table, a parameter, a frame', [{ id: 2, name: 'cake' }], async () => {
    await db.sql("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR); INSERT INTO t VALUES (1, 'tea'), (2, 'cake')");
    return db.sql('SELECT * FROM t WHERE id > $id', { id: 1 }).filter(col('name').eq('cake')).rows();
  });
  await step('a transaction that throws leaves nothing', 2, async () => {
    await db.transaction(async () => { await db.sql("INSERT INTO t VALUES (3, 'pie')"); throw new Error('no'); }).catch(() => {});
    return (await db.table('t').rows()).length;
  });
  await step('append, and lookup of a row by its key', [{ id: 2, name: 'cake' }, null], async () => {
    await db.sql('CREATE TABLE a (id INT PRIMARY KEY, name VARCHAR)');
    await db.append('a', [{ id: 1, name: 'tea' }, { id: 2, name: 'cake' }]);
    return [await db.lookup('a', 2), await db.lookup('a', 9)];
  });
  await step('writeTable of an array of rows', [{ id: 7, qty: 1 }], async () => {
    await db.writeTable('w', [{ id: 7, qty: 1 }]);
    return db.table('w').rows();
  });
  await step('watch: the rows there, then one inserted meanwhile', [1, 2, 3], async () => {
    const ids = [];
    for await (const row of db.watch('a', { after: 0 })) {
      ids.push(row.id);
      if (ids.length === 2) await db.sql("INSERT INTO a VALUES (3, 'pie')");
      if (ids.length === 3) break;
    }
    return ids;
  });
  await step('live: an answer, and the answer after a write', [3, 4], async () => {
    const seen = [];
    for await (const [{ n }] of db.live('SELECT count(*) AS n FROM a')) {
      seen.push(Number(n));
      if (seen.length === 2) break;
      await db.sql("INSERT INTO a VALUES (4, 'jam')");
    }
    return seen;
  });
  const open = db.watch('a')[Symbol.asyncIterator]();
  const waiting = open.next(); // (still open as the lake closes, further down)
  await step('a second lake is refused by name', true, async () => /holds one lake at a time/.test(await refused(() => connect('other').sql('SELECT 1').rows())));
  await step('a query running as the lake closes is answered', [{ s: 5000050000 }], async () => {
    const running = db.sql('SELECT sum(value) AS s FROM generate_series(1, 100000)').rows();
    await db.close();
    return running;
  });
  await step('a watch still open ends as the lake closes', true, async () => (await waiting).done);
  await step('a bucket is refused, saying what to write', true, async () => /connect\("https:/.test(await refused(() => connect('s3://b/x').sql('SELECT 1').rows())));
  await step('a new lake after it is empty', [], async () => {
    const again = connect();
    const tables = await again.sql('SHOW TABLES').rows();
    await again.close();
    return tables;
  });
  return said;
}

const work = mkdtempSync(join(tmpdir(), 'pondra-connect-'));
let said;
try {
  execFileSync('python3', [join(root, 'tools/package.py'), '--npm-main', '--web', pkg, '--out', work]);
  execFileSync('sh', ['-c', 'tar xzf pondra-*.tgz'], { cwd: work });
  const folder = join(work, 'package');
  said = args.includes('--browser') ? await inBrowser(folder) : inNode(folder);
} finally {
  rmSync(work, { recursive: true, force: true });
}
for (const [what, got, want] of said) console.log(got === want ? `ok ${what}` : `FAIL ${what}: ${got}, wanted ${want}`);
process.exit(said.length && said.every(([, got, want]) => got === want) ? 0 : 1);

function inNode(folder) {
  writeFileSync(join(folder, 'child.mjs'), `
import { readFile } from 'node:fs/promises';
const node = globalThis.process;
globalThis.process = undefined; // (as in a page)
globalThis.fetch = async (url) => new Response(await readFile(url));
const said = await (${steps})(await import('./index.js'));
node.stdout.write(JSON.stringify(said), () => node.exit(0));
`);
  return JSON.parse(execFileSync(process.execPath, ['child.mjs'], { cwd: folder, encoding: 'utf8', timeout: 120_000 }));
}

async function inBrowser(folder) {
  const types = { js: 'text/javascript', gz: 'application/gzip' };
  const server = createServer((req, res) => {
    const name = req.url.slice(1);
    if (!name) return res.writeHead(200, { 'content-type': 'text/html' }).end('<!doctype html>');
    try {
      res.writeHead(200, { 'content-type': types[name.split('.').pop()] ?? 'text/plain' }).end(readFileSync(join(folder, name)));
    } catch {
      res.writeHead(404).end();
    }
  });
  await new Promise((up) => server.listen(0, '127.0.0.1', up));
  const { chromium } = createRequire(import.meta.url)('playwright');
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    const run = async (kept) => {
      await page.goto(`http://127.0.0.1:${server.address().port}/`);
      return page.evaluate(`import('/index.js').then((pondra) => (${steps})(pondra, ${kept}))`);
    };
    return [...await run(0), ...await run(1), ...await run(2)]; // (loaded again: the kept lake has its first row)
  } finally {
    await browser.close();
    server.close();
  }
}
