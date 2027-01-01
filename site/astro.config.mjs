// The documentation website (ADR-030): Starlight, published to GitHub Pages by .github/workflows/pages.yml.
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import fs from 'node:fs';

// Pondra's mark, from its one source (brand/: ADR-032). The header gets it in the site's light and
// dark colours (it follows the site's switch), the favicon as it is (it follows the system's).
// Both are made here, on every build: nothing in site/ is a copy to keep in step.
const brand = (f) => new URL(`../brand/${f}`, import.meta.url);
const mark = fs.readFileSync(brand('mark.svg'), 'utf8');
const colors = fs.readFileSync(brand('colors.css'), 'utf8');
const colour = (name) => colors.match(new RegExp(`--${name}:\\s*(#[0-9a-fA-F]{6})`))[1];
const made = (f) => new URL(`./src/assets/brand/${f}`, import.meta.url);
fs.mkdirSync(made(''), { recursive: true });
for (const [f, c] of [['mark-light.svg', colour('pondra-mark')], ['mark-dark.svg', colour('pondra-mark-dark')]]) {
  fs.writeFileSync(made(f), mark.replace(/<style>[\s\S]*?<\/style>\n?/, '').replace(/ color="#[0-9a-fA-F]{6}"/, ` color="${c}"`));
}
fs.mkdirSync(new URL('./public/', import.meta.url), { recursive: true }); // (a clean checkout has no public/: the favicon is all it holds)
fs.writeFileSync(new URL('./public/favicon.svg', import.meta.url), mark);

export default defineConfig({
  site: 'https://alimardon123.github.io',
  base: '/pondra',
  integrations: [
    starlight({
      title: 'Pondra',
      description: 'A Streamhouse in one binary: SQL, Python and streaming over a lake on your disk or in a bucket.',
      logo: { light: './src/assets/brand/mark-light.svg', dark: './src/assets/brand/mark-dark.svg', alt: 'Pondra' },
      favicon: '/favicon.svg',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/alimardon123/pondra' }],
      editLink: { baseUrl: 'https://github.com/alimardon123/pondra/edit/main/site/' },
      customCss: ['../brand/colors.css', './src/styles/pondra.css'],
      components: { Header: './src/components/Header.astro', Sidebar: './src/components/Sidebar.astro', Hero: './src/components/Hero.astro' },
      routeMiddleware: './src/tabs.ts',
      // The four sections (src/tabs.ts): each top-level group is one tab, with its own menu, and a group in it
      // has its icon in src/icons.json. A page keeps its address when its place in the menu changes, so old
      // links still land. site/PAGES.md says what each page covers.
      sidebar: [
        { label: 'Start', items: [
          { label: 'First steps', collapsed: true, items: ['start/install', 'start/tour', 'start/shell', 'start/console', 'start/features'] },
          { label: 'Coming from', collapsed: true, items: [{ label: 'DuckDB', slug: 'start/from-duckdb' }, { label: 'Postgres', slug: 'start/from-postgres' }, { label: 'Spark', slug: 'start/from-spark' }, { label: 'Kafka and Flink', slug: 'start/from-kafka-flink' }] },
          { label: 'How it works', collapsed: true, items: ['concepts/ways-to-run', 'concepts/how-it-works', 'concepts/lake-format', 'concepts/keyed-tables', 'concepts/views', 'concepts/freshness-and-guarantees', 'concepts/failures', 'concepts/performance', 'concepts/compared'] },
        ] },
        { label: 'Guides', items: [
          { label: 'Tables', collapsed: true, items: ['guides/tables', 'guides/keys', 'guides/rules', 'guides/change-columns', 'guides/layout', 'guides/expire', 'guides/schemas'] },
          { label: 'Load', collapsed: true, items: ['guides/load-data', 'guides/load-folder', 'guides/append', 'guides/load-dataframes', 'guides/kafka', 'guides/change-data-capture'] },
          { label: 'Query', collapsed: true, items: ['guides/query', 'guides/files-and-other-lakes', 'guides/write-files', 'guides/nearest-time', 'guides/patterns', 'guides/measures', 'guides/slow-queries'] },
          { label: 'Change', collapsed: true, items: ['guides/change-rows', 'guides/transactions', 'guides/follow-changes', 'guides/past', 'guides/history', 'guides/history-from-sources'] },
          { label: 'Views', collapsed: true, items: ['guides/views', 'guides/windows', 'guides/stream-joins', 'guides/flows', 'guides/live-queries'] },
          { label: 'Code', collapsed: true, items: ['guides/sql-and-python', 'guides/dataframes', 'guides/pyspark', 'guides/functions-and-procedures', 'guides/procedures', 'guides/scripts', 'guides/workspace', 'guides/tasks', 'guides/notebooks', 'guides/extensions', 'guides/extension-formats', 'guides/extension-jobs'] },
          { label: 'AI', collapsed: true, items: ['guides/agents', 'guides/agent-traces', 'guides/ai-and-files'] },
          { label: 'Work together', collapsed: true, items: ['guides/environments', 'guides/projects', 'guides/deploy-from-ci', 'guides/approvals', 'guides/git'] },
          { label: 'People', collapsed: true, items: ['guides/people'] },
          { label: 'Connect', collapsed: true, items: ['guides/bi-tools', 'guides/dbt', 'guides/browser'] },
          { label: 'Share', collapsed: true, items: ['guides/other-engines', 'guides/sharing'] },
        ] },
        { label: 'Operate', items: [
          { label: 'Run', collapsed: true, items: ['guides/server', 'guides/docker', 'guides/kubernetes', 'guides/service'] },
          { label: 'Scale', collapsed: true, items: ['guides/clusters', 'guides/object-storage', 'guides/memory-and-disk'] },
          { label: 'Security', collapsed: true, items: ['guides/security', 'guides/users', 'guides/row-limits', 'guides/quotas', 'guides/single-sign-on', 'guides/secrets', 'guides/audit-log'] },
          { label: 'Look after', collapsed: true, items: ['guides/observability', 'guides/backups', 'guides/upgrades'] },
        ] },
        { label: 'Reference', items: [
          { label: 'SQL', collapsed: true, items: ['sql', 'sql/statements', 'sql/types', 'sql/functions', 'sql/function-list', 'sql/row-patterns', 'sql/table-options', 'sql/system-tables', 'sql/differences', 'sql/not-supported'] },
          { label: 'Statements', collapsed: true, items: [
            { label: 'Read', items: ['sql/select', 'sql/join', 'sql/with', 'sql/pivot', 'sql/at', 'sql/explain'] },
            { label: 'Change rows', items: ['sql/insert', 'sql/update', 'sql/delete', 'sql/merge', 'sql/copy', 'sql/begin'] },
            { label: 'Tables and views', items: ['sql/create-table', 'sql/alter-table', 'sql/create-external-table', 'sql/create-view', 'sql/create-materialized-view', 'sql/measures', 'sql/create-index', 'sql/comment', 'sql/drop', 'sql/restore'] },
            { label: 'Code', items: ['sql/create-function', 'sql/create-procedure', 'sql/scripting', 'sql/create-task', 'sql/set'] },
            { label: 'Lakes and access', items: ['sql/create-database', 'sql/backup', 'sql/create-connection', 'sql/create-secret', 'sql/grant', 'sql/create-identity-provider', 'sql/create-share', 'sql/install'] },
          ] },
          { label: 'Clients', collapsed: true, items: ['reference/python', 'reference/frames', 'reference/pyspark', 'reference/javascript', 'reference/c', 'reference/names', 'reference/cli'] },
          { label: 'Protocols', collapsed: true, items: ['reference', 'reference/http', 'reference/http-requests', 'reference/postgres', 'reference/flight', 'reference/kafka-protocol', 'reference/iceberg-rest', 'reference/mcp', 'reference/agent-guide'] },
          { label: 'Look up', collapsed: true, items: ['reference/errors', 'reference/metrics', 'reference/environment', 'reference/helm-values', 'reference/console', 'sql/glossary', 'reference/stability', 'reference/releases'] },
        ] },
      ],
    }),
  ],
  // Pages that moved in 2026-10: old links still land.
  redirects: {
    '/reference/sql': '/pondra/sql/statements/',
    '/reference/functions': '/pondra/sql/functions/',
    '/reference/table-options': '/pondra/sql/table-options/',
    '/reference/system-columns': '/pondra/sql/system-tables/',
    '/reference/glossary': '/pondra/sql/glossary/',
    '/guides': '/pondra/start/features/',
    '/concepts/design-notes': 'https://github.com/alimardon123/pondra/blob/main/docs/README.md',
    '/start/first-lake': '/pondra/start/tour/',
    '/guides/streaming': '/pondra/guides/views/',
    '/guides/dbt-and-bi': '/pondra/guides/bi-tools/',
    '/guides/deploy': '/pondra/guides/server/',
  },
  vite: { server: { fs: { allow: ['..'] } } }, // (brand/, beside site/)
});
