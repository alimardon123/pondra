//! Postgres's regular expression patterns (ARE) in the `regex` crate's syntax: the one translator, called wherever a pattern
//! is compiled, so a literal pattern and a column's value read alike. The escapes the crate refuses are translated: `\m`
//! and `\M` (a word's start and end), `\y` and `\Y` (a word boundary and not one), `\Z` (the text's end), and `[[:<:]]` and
//! `[[:>:]]` (the same as `\m` and `\M`, which the crate reads as a class of `:` and `<` or `>`). Inside a bracket
//! expression what the crate reads as a set operation (`&&`, `~~`, `--`) or a nested class (`[`) is a plain character, as
//! in Postgres, and a `]` first is one; and the POSIX classes know every script, as Postgres's do.

/// `pattern` in the crate's syntax, where it has an escape, a class or a bracket character the crate reads otherwise (its
/// own reading otherwise). None when it has none: the pattern is the crate's as it is. `\\` is one escaped backslash.
pub fn translated(p: &str) -> Option<String> {
    let mut out = String::with_capacity(p.len() + 8);
    let mut changed = false;
    let mut i = 0;
    while i < p.len() {
        let rest = &p[i..];
        let c = rest.chars().next().unwrap_or_default(); // (i is at a character's start)
        if c == '\\' {
            match rest[1..].chars().next() {
                None => {
                    out.push('\\'); // (a trailing lone backslash: copied)
                    i += 1;
                }
                Some(e) => {
                    let mapped = match e {
                        'm' => Some(r"\b{start}"),
                        'M' => Some(r"\b{end}"),
                        'y' => Some(r"\b"),
                        'Y' => Some(r"\B"),
                        'Z' => Some(r"\z"),
                        _ => None,
                    };
                    match mapped {
                        Some(m) => {
                            out.push_str(m);
                            changed = true;
                        }
                        None => {
                            out.push('\\');
                            out.push(e);
                        }
                    }
                    i += 1 + e.len_utf8();
                }
            }
        } else if rest.starts_with("[[:<:]]") {
            out.push_str(r"\b{start}");
            changed = true;
            i += 7;
        } else if rest.starts_with("[[:>:]]") {
            out.push_str(r"\b{end}");
            changed = true;
            i += 7;
        } else if c == '[' {
            let n = bracket_len(rest);
            let b = bracket(&rest[..n]);
            if b != &rest[..n] {
                changed = true;
            }
            out.push_str(&b);
            i += n;
        } else {
            out.push(c);
            i += c.len_utf8();
        }
    }
    changed.then_some(out)
}

/// Whether `p` (in the crate's syntax, translated or not) has a `.` outside its brackets and escapes. Postgres's `.` matches a
/// newline, so an operator's pattern with one gets `(?s)` in front.
pub fn has_dot(p: &str) -> bool {
    let mut i = 0;
    while i < p.len() {
        let rest = &p[i..];
        let c = rest.chars().next().unwrap_or_default(); // (i is at a character's start)
        match c {
            '\\' => i += 1 + rest[1..].chars().next().map_or(0, char::len_utf8),
            '[' => i += bracket_len(rest),
            '.' => return true,
            _ => i += c.len_utf8(),
        }
    }
    false
}

/// The byte length of the bracket expression that starts `s` (at its `[`): through its closing `]`, or all of `s` when it
/// is unclosed. Inside it nothing is an escape: `\c` pairs are copied whole, and `[:…:]`, `[.….]` and `[=…=]` too.
fn bracket_len(s: &str) -> usize {
    let b = s.as_bytes();
    let mut i = 1;
    if b.get(i) == Some(&b'^') {
        i += 1;
    }
    if b.get(i) == Some(&b']') {
        i += 1;
    }
    while i < b.len() {
        match b[i] {
            b'\\' => i += 2,
            b']' => return i + 1,
            b'[' if matches!(b.get(i + 1), Some(b':' | b'.' | b'=')) => {
                let closer = format!("{}]", b[i + 1] as char);
                match s[i + 2..].find(&closer) {
                    Some(k) => i += 2 + k + 2,
                    None => return s.len(),
                }
            }
            _ => i += 1,
        }
    }
    s.len()
}

/// The crate's syntax for a POSIX class, as Postgres means it (every script's letters and digits), or None for a class the
/// crate reads as it does.
fn class(name: &str) -> Option<&'static str> {
    match name {
        "alpha" => Some(r"\p{Alphabetic}"),
        "lower" => Some(r"\p{Lowercase}"),
        "upper" => Some(r"\p{Uppercase}"),
        "alnum" => Some(r"\p{Alphabetic}\p{Nd}"),
        _ => None,
    }
}

/// A bracket expression (from its `[` to its `]`) in the crate's syntax: its classes as `class` has them, and each character
/// the crate reads as an operator or a nested class written escaped, as Postgres reads it as a plain one.
fn bracket(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len() + 8);
    out.push('[');
    let mut i = 1;
    if b.get(i) == Some(&b'^') {
        out.push('^');
        i += 1;
    }
    if b.get(i) == Some(&b']') {
        out.push_str(r"\]");
        i += 1;
    }
    while i < s.len() {
        let rest = &s[i..];
        let kind = if rest.starts_with('[') { rest.as_bytes().get(1).copied().filter(|k| matches!(*k, b':' | b'.' | b'=')) } else { None };
        if let Some(kind) = kind {
            // (a class, collating element or equivalence class: copied through its closer, unless it is a class `class` has)
            let closer = format!("{}]", kind as char);
            let n = rest[2..].find(&closer).map_or(rest.len(), |k| k + 4);
            let whole = &rest[..n];
            match (kind, whole.strip_prefix("[:").and_then(|w| w.strip_suffix(":]"))) {
                (b':', Some(name)) => out.push_str(class(name).unwrap_or(whole)),
                _ => out.push_str(whole),
            }
            i += n;
        } else if rest.starts_with('[') {
            out.push_str(r"\[");
            i += 1;
        } else if rest.starts_with('\\') {
            match rest[1..].chars().next() {
                Some(e) => {
                    out.push('\\');
                    out.push(e);
                    i += 1 + e.len_utf8();
                }
                None => {
                    out.push('\\');
                    i += 1;
                }
            }
        } else if let Some(op) = ["&&", "~~", "--"].into_iter().find(|op| rest.starts_with(*op)) {
            out.push_str(&format!(r"\{0}\{0}", &op[..1]));
            i += 2;
        } else {
            let c = rest.chars().next().unwrap_or_default(); // (i is at a character's start)
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_translate_only_what_the_crate_refuses() {
        let cases: &[(&str, Option<&str>)] = &[
            (r"\mfoo\M", Some(r"\b{start}foo\b{end}")),
            (r"\yx\Y", Some(r"\bx\B")),
            (r"c\Z", Some(r"c\z")),
            (r"[[:<:]]a[[:>:]]", Some(r"\b{start}a\b{end}")),
            (r"a\d+", None),
            (r"\\m", None),
            (r"[\m]", None),
            (r"[]m]\m", Some(r"[\]m]\b{start}")),
            (r"[[:digit:]]\M", Some(r"[[:digit:]]\b{end}")),
            (r"[[:alpha:", None),
            (r"\b", None),
            (r"abc\", None),
        ];
        for (p, want) in cases {
            assert_eq!(translated(p).as_deref(), *want, "pattern {p:?}");
            if let Some(out) = translated(p) {
                regex::Regex::new(&out).unwrap_or_else(|e| panic!("{out:?} from {p:?}: {e}"));
            }
        }
    }

    #[test]
    fn brackets_and_classes_read_as_postgres_reads_them() {
        // (pattern, text, whether `text ~ pattern` is true: Postgres 16's answers)
        let cases: &[(&str, &str, bool)] = &[
            ("[a&&b]", "&", true),
            ("[a&&b]", "a", true),
            ("[a~~b]", "~", true),
            ("[[]", "[", true),
            ("[][]", "]", true),
            ("[^]]", "]", false),
            ("[[:alpha:]]", "ß", true),
            ("[[:alpha:]]", "1", false),
            ("[[:upper:]]", "Ä", true),
            ("[[:lower:]]", "A", false),
            ("^[[:alnum:]]+$", "äöü1", true),
            ("^[^[:alnum:]]+$", "- .", true),
            ("[[:digit:]]", "7", true),
        ];
        for &(p, text, want) in cases {
            let src = translated(p).unwrap_or_else(|| p.to_string());
            let re = regex::Regex::new(&src).unwrap_or_else(|e| panic!("{src:?} from {p:?}: {e}"));
            assert_eq!(re.is_match(text), want, "{p:?} on {text:?}");
        }
    }

    #[test]
    fn a_dot_outside_brackets_and_escapes() {
        assert!(has_dot("a.c"));
        assert!(has_dot("[[:alpha:]].*"));
        assert!(!has_dot(r"a\.c"));
        assert!(!has_dot("[.]"));
        assert!(!has_dot("[a.]x"));
    }
}
