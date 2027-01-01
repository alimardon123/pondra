// How code blocks look: each says what kind it is, in the site's own colours (src/styles/pondra.css
// draws the frame). It is a file of its own because the <Code> component reads it too.
import { defineEcConfig, definePlugin, ExpressiveCodeTheme } from '@astrojs/starlight/expressive-code';
import { sqlWords } from './src/sql-words.mjs';

const NAMES = {
  sql: 'SQL', python: 'Python', py: 'Python', js: 'JavaScript', javascript: 'JavaScript', bash: 'CLI', sh: 'CLI',
  powershell: 'PowerShell', yaml: 'YAML', c: 'C', json: 'JSON', toml: 'TOML', properties: 'Properties', rust: 'Rust', markdown: 'Markdown',
};

/** What a block is to its reader: a Python block that drives Spark is PySpark, a command that is curl is HTTP. */
export function kind(language, code) {
  const name = NAMES[language];
  if (name === 'Python' && /\bspark\.|\bpyspark\b/.test(code)) return 'PySpark';
  if (name === 'CLI' && /^\s*(#.*\n\s*)*curl\b[^\n]*(localhost|127\.0\.0\.1)/.test(code)) return 'HTTP';
  return name; // (none for `text`: that is an answer, not code)
}

const sayKind = definePlugin({
  name: 'Says what kind of code a block is',
  hooks: {
    postprocessRenderedBlock: ({ codeBlock, renderData }) => {
      const name = kind(codeBlock.language, codeBlock.code);
      renderData.blockAst.properties[name ? 'data-kind' : 'data-answer'] = name ?? '';
    },
  },
});

/** Answers keep what the program prints in the page's source; here the box around a table comes off. */
const plainTables = definePlugin({
  name: 'Shows a printed table without its box',
  hooks: {
    preprocessCode: ({ codeBlock }) => {
      if (NAMES[codeBlock.language]) return;
      const lines = codeBlock.getLines();
      const bars = lines.filter((l) => /^\+-[-+]*\+$/.test(l.text.trim()));
      if (bars.length < 3) return;
      lines.filter((l) => /^\| .* \|$/.test(l.text)).forEach((l) => {
        l.editText(0, l.text.length, l.text.slice(2, -2).replaceAll(' | ', '   ').trimEnd());
      });
      codeBlock.deleteLines(bars.map((l) => lines.indexOf(l)));
    },
  },
});

const theme = (type, { ink, quiet, word, text, call, strong }) => new ExpressiveCodeTheme({
  name: `pondra-${type}`,
  type,
  colors: { 'editor.background': type === 'dark' ? '#0F1A17' : '#FFFFFF', 'editor.foreground': ink },
  settings: [
    { settings: { foreground: ink } },
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: quiet } },
    { scope: ['keyword', 'storage', 'constant.language', 'keyword.operator.word', 'entity.name.tag', 'support.type.property-name'], settings: { foreground: word, ...(strong && { fontStyle: 'bold' }) } },
    { scope: ['keyword.operator', 'keyword.operator.assignment'], settings: { foreground: ink } },
    { scope: ['string', 'punctuation.definition.string', 'string.unquoted.heredoc'], settings: { foreground: text } },
    { scope: ['entity.name.function', 'support.function', 'meta.function-call.generic', 'constant.numeric'], settings: { foreground: call } },
  ],
});

// (`strong`: the words that make a statement are bold, where dark letters on a light page need the weight)
const DARK = { ink: '#E4EEEB', quiet: '#9DB0AA', word: '#7CC7DD', text: '#E0B96A', call: '#4FD0B2' };
const LIGHT = { ink: '#0B2A22', quiet: '#4B6158', word: '#00604B', text: '#A03C00', call: '#005C86', strong: true };

export default defineEcConfig({
  themes: [theme('dark', DARK), theme('light', LIGHT)],
  plugins: [plainTables, sayKind, sqlWords([DARK, LIGHT])],
  defaultProps: { frame: 'none', wrap: true, hangingIndent: 2, overridesByLang: { 'text,txt,plaintext,ansi': { wrap: false } } },
  styleOverrides: { borderRadius: '0.875rem', borderWidth: '0', codeFontSize: '0.9rem', codeLineHeight: '1.65', codePaddingInline: '1.5rem', codePaddingBlock: '1.25rem', frames: { shadowColor: 'transparent', frameBoxShadowCssValue: 'none' } },
});
