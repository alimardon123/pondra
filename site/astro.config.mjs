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
          { label: 'First steps', collapsed: true, items: ['start/install', 'start/first-lake', 'start/tour', 'start/shell', 'start/console', 'start/features'] },
          { label: 'How it works', collapsed: true, items: ['concepts/how-it-works', 'concepts/lake-format', 'concepts/keyed-tables', 'concepts/freshness-and-guarantees', 'concepts/failures', 'concepts/performance', 'concepts/compared', 'concepts/design-notes'] },
        ] },
        { label: 'Guides', items: [
          { label: 'Tables', collapsed: true, items: ['guides/tables'] },
          { label: 'Load', collapsed: true, items: ['guides/load-data', 'guides/kafka', 'guides/change-data-capture'] },
          { label: 'Query', collapsed: true, items: ['guides/query', 'guides/files-and-other-lakes', 'guides/measures'] },
          { label: 'Change', collapsed: true, items: ['guides/change-rows', 'guides/past'] },
          { label: 'Views', collapsed: true, items: ['guides/views', 'guides/windows', 'guides/stream-joins', 'guides/flows'] },
          { label: 'Code', collapsed: true, items: ['guides/sql-and-python', 'guides/dataframes', 'guides/pyspark', 'guides/functions-and-procedures', 'guides/scripts', 'guides/workspace', 'guides/tasks', 'guides/notebooks', 'guides/extensions'] },
          { label: 'AI', collapsed: true, items: ['guides/agents', 'guides/agent-traces', 'guides/ai-and-files'] },
          { label: 'Work together', collapsed: true, items: ['guides/environments', 'guides/projects', 'guides/git'] },
          { label: 'Connect', collapsed: true, items: ['guides/dbt-and-bi', 'guides/browser'] },
          { label: 'Share', collapsed: true, items: ['guides/other-engines', 'guides/sharing'] },
        ] },
        { label: 'Operate', items: [
          { label: 'Run', collapsed: true, items: ['guides/server', 'guides/deploy'] },
          { label: 'Scale', collapsed: true, items: ['guides/clusters', 'guides/object-storage'] },
          { label: 'Security', collapsed: true, items: ['guides/security', 'guides/single-sign-on'] },
          { label: 'Look after', collapsed: true, items: ['guides/observability', 'guides/backups', 'guides/upgrades'] },
        ] },
        { label: 'Reference', items: [
          { label: 'SQL', collapsed: true, items: ['sql', { slug: 'sql/statements', label: 'Every statement' }, 'sql/functions', 'sql/row-patterns', 'sql/table-options', 'sql/system-tables'] },
          { label: 'Statements', collapsed: true, items: ['sql/select', 'sql/join', 'sql/with', 'sql/insert', 'sql/update', 'sql/delete', 'sql/merge', 'sql/create-table', 'sql/alter-table', 'sql/create-view', 'sql/create-materialized-view'] },
          { label: 'Clients', collapsed: true, items: ['reference/python', 'reference/frames', 'reference/pyspark', 'reference/javascript', 'reference/names', 'reference/cli'] },
          { label: 'Protocols', collapsed: true, items: ['reference', 'reference/http', 'reference/postgres', 'reference/flight', 'reference/kafka-protocol', 'reference/iceberg-rest', 'reference/mcp', 'reference/agent-guide'] },
          { label: 'Look up', collapsed: true, items: ['reference/environment', 'sql/glossary', 'reference/stability'] },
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
    '/guides/streaming': '/pondra/guides/views/',
  },
  vite: { server: { fs: { allow: ['..'] } } }, // (brand/, beside site/)
});
