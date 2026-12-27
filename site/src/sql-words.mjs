// Colours the SQL in every code block: a `sql` block, and the SQL inside Python, JavaScript and shell strings.
// The docs write SQL's words in capitals and names in lower case (STYLE.md), so capitals are what makes a word
// SQL here. No list of words is kept, so a new statement of Pondra's is coloured the day it is written.
import { definePlugin, InlineStyleAnnotation } from '@astrojs/starlight/expressive-code';

const STARTS = /^\s*(--.*\n\s*)*(SELECT|FROM|WITH|INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|UNDROP|COPY|CALL|DO|BEGIN|SET|SHOW|EXPLAIN|GRANT|REVOKE|ATTACH|DECLARE|RESTORE|REFRESH|BACKUP|SUMMARIZE|PIVOT|TRUNCATE|VALUES|TABLE|INSTALL|EXECUTE)\b/;
const STRINGS = /"""([\s\S]*?)"""|'''([\s\S]*?)'''|`([^`]*)`|<<'?SQL'?[^\n]*\n([\s\S]*?)\nSQL\b|"((?:[^"\\\n]|\\.)*)"|'((?:[^'\\\n]|\\.)*)'/g;
const TOKENS = /(?<quiet>--[^\n]*|\/\*[\s\S]*?\*\/)|(?<text>'(?:[^']|'')*')|(?<ink>"[^"]*")|(?<call>[$@]\w+|\b[a-z_]\w*(?=\()|(?<![\w.$@])\d[\d_]*(?:\.\d+)?(?!\w))|(?<word>(?<![\w.$@])[A-Z][A-Z0-9_]+(?!\w))/g;

const CODE = /(?<quiet>#[^\n]*|\/\/[^\n]*)|(?<text>f?"""[\s\S]*?"""|f?"(?:[^"\\\n]|\\.)*"|f?'(?:[^'\\\n]|\\.)*'|`[^`]*`)|(?<call>\b[a-zA-Z_]\w*(?=\())|(?<word>\b(?:def|return|import|from|as|for|in|if|elif|else|while|with|try|except|raise|yield|lambda|class|and|or|not|is|None|True|False|const|let|function|new|await|async)\b)/g;

/** `[from, to, colour]` for each piece of the SQL in `code[from..to]`; a `$$` body in another language is read as code. */
function sqlSpans(code, from, to) {
  const out = [];
  let at = from;
  for (const m of code.slice(from, to).matchAll(/\$\$([\s\S]*?)\$\$/g)) {
    const [a, b] = [from + m.index + 2, from + m.index + 2 + m[1].length];
    const head = code.slice(at, a).split(';').at(-1);
    out.push(...pieces(code, at, a, TOKENS));
    out.push(...(/\bLANGUAGE\s+(python|javascript|js)\b/i.test(head) ? codeSpans(code, a, b) : sqlSpans(code, a, b)));
    at = b;
  }
  return [...out, ...pieces(code, at, to, TOKENS)];
}

/** The same for Python or JavaScript, with the SQL in its strings as SQL. */
function codeSpans(code, from, to) {
  const inner = sqlStrings(code, from, to);
  return pieces(code, from, to, CODE).flatMap(([a, b, colour]) => {
    const sql = inner.find(([c, d]) => c >= a && d <= b);
    return sql ? [[a, sql[0], colour], ...sqlSpans(code, ...sql), [sql[1], b, colour]] : [[a, b, colour]];
  });
}

function pieces(code, from, to, tokens) {
  const out = [];
  let at = from;
  for (const m of code.slice(from, to).matchAll(tokens)) {
    const kind = Object.keys(m.groups).find((k) => m.groups[k] !== undefined);
    const start = from + m.index;
    if (start > at) out.push([at, start, 'ink']);
    at = start + m[0].length;
    out.push([start, at, kind]);
  }
  if (at < to) out.push([at, to, 'ink']);
  return out;
}

/** The strings that hold a statement: `[from, to]` of what is inside the quotes. */
function sqlStrings(code, from, to) {
  return [...code.slice(from, to).matchAll(STRINGS)].flatMap((m) => {
    const body = m.slice(1).find((g) => g !== undefined);
    const start = from + m.index + m[0].indexOf(body, 1);
    return body && STARTS.test(body) ? [[start, start + body.length]] : [];
  });
}

/** `palettes` is one `{ ink, quiet, word, text, call }` a theme (and `strong` for bold words), in the themes' order. */
export const sqlWords = (palettes) => definePlugin({
  name: 'Colours SQL by its capitals',
  hooks: {
    postprocessAnalyzedCode: ({ codeBlock }) => {
      const code = codeBlock.code;
      const holders = ['python', 'py', 'js', 'javascript', 'bash', 'sh'];
      const inside = codeBlock.language === 'sql' ? [[0, code.length]] : holders.includes(codeBlock.language) ? sqlStrings(code, 0, code.length) : [];
      const spans = inside.flatMap(([from, to]) => sqlSpans(code, from, to)).filter(([a, b]) => b > a);
      if (!spans.length) return;
      let start = 0;
      for (const line of codeBlock.getLines()) {
        const end = start + line.text.length;
        const here = spans.filter(([a, b]) => a < end && b > start).map(([a, b, c]) => [Math.max(a, start) - start, Math.min(b, end) - start, c]);
        for (const old of here.length ? [...line.getAnnotations()] : []) cut(line, old, here[0][0], here.at(-1)[1]);
        for (const [columnStart, columnEnd, colour] of here) {
          palettes.forEach((p, styleVariantIndex) => line.addAnnotation(new InlineStyleAnnotation({
            styleVariantIndex, color: p[colour], bold: !!p.strong && colour === 'word', inlineRange: { columnStart, columnEnd }, renderPhase: 'earliest',
          })));
        }
        start = end + 1;
      }
    },
  },
});

/** Takes `from..to` out of a colour the language's own highlighting gave, keeping what lies outside it. */
function cut(line, old, from, to) {
  const { columnStart: a, columnEnd: b } = old.inlineRange ?? { columnStart: 0, columnEnd: line.text.length };
  if (!(old instanceof InlineStyleAnnotation) || b <= from || a >= to) return;
  line.deleteAnnotation(old);
  for (const [columnStart, columnEnd] of [[a, from], [to, b]]) {
    if (columnStart < columnEnd) line.addAnnotation(new InlineStyleAnnotation({ ...old, inlineRange: { columnStart, columnEnd } }));
  }
}
