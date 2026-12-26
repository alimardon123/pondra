// How code blocks look: each says what kind it is, in the site's own colours (src/styles/pondra.css
// draws the frame). It is a file of its own because the <Code> component reads it too.
import { defineEcConfig, definePlugin, ExpressiveCodeTheme } from '@astrojs/starlight/expressive-code';

const NAMES = {
  sql: 'SQL', python: 'Python', py: 'Python', js: 'JavaScript', javascript: 'JavaScript', bash: 'CLI', sh: 'CLI',
  powershell: 'PowerShell', yaml: 'YAML', json: 'JSON', toml: 'TOML', properties: 'Properties', rust: 'Rust', markdown: 'Markdown',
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

const theme = (type, { ink, quiet, word, text, call }) => new ExpressiveCodeTheme({
  name: `pondra-${type}`,
  type,
  colors: { 'editor.background': type === 'dark' ? '#0F1A17' : '#F6FAF9', 'editor.foreground': ink },
  settings: [
    { settings: { foreground: ink } },
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: quiet } },
    { scope: ['keyword', 'storage', 'constant.language', 'keyword.operator.word', 'entity.name.tag', 'support.type.property-name'], settings: { foreground: word } },
    { scope: ['keyword.operator', 'keyword.operator.assignment'], settings: { foreground: ink } },
    { scope: ['string', 'punctuation.definition.string', 'string.unquoted.heredoc'], settings: { foreground: text } },
    { scope: ['entity.name.function', 'support.function', 'meta.function-call.generic', 'constant.numeric'], settings: { foreground: call } },
  ],
});

export default defineEcConfig({
  themes: [
    theme('dark', { ink: '#E4EEEB', quiet: '#9DB0AA', word: '#7CC7DD', text: '#E0B96A', call: '#4FD0B2' }),
    theme('light', { ink: '#0F1F1B', quiet: '#50625D', word: '#0B6E8A', text: '#8A5A00', call: '#0B7F6A' }),
  ],
  plugins: [sayKind],
  defaultProps: { frame: 'none', wrap: true, hangingIndent: 2, overridesByLang: { 'text,txt,plaintext,ansi': { wrap: false } } },
  styleOverrides: { borderRadius: '0.875rem', borderWidth: '0', codeFontSize: '0.9rem', codeLineHeight: '1.65', codePaddingInline: '1.5rem', codePaddingBlock: '1.25rem', frames: { shadowColor: 'transparent', frameBoxShadowCssValue: 'none' } },
});
