//! Spark's `sentences`, as `spark_sentences` (Pondra's own SQL keeps the name free; Spark SQL's and `F.sentences` are
//! this, through `Spark::names`): a text's sentences, each its words, as Java's sentence and word breaks find them for
//! Spark (`java.text.BreakIterator`), for the rules ordinary text meets.
use datafusion::arrow::array::{Array, AsArray, ListBuilder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// `sentences(text[, language[, country]])`: an array of the text's sentences, each an array of its words (a word starts
/// with a letter or a digit: Spark passes over the spaces and punctuation between them). NULL text is NULL. The
/// language and country choose Java's locale, whose rules are the same for the languages written with spaces.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSentences {
    signature: Signature,
}

impl SparkSentences {
    pub(super) fn new() -> Self {
        SparkSentences { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

fn words_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true)))
}

impl ScalarUDFImpl for SparkSentences {
    fn name(&self) -> &str {
        "spark_sentences"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types.len() {
            1..=3 => Ok(vec![DataType::Utf8; types.len()]),
            _ => plan_err!("sentences takes a text, and a language and a country: sentences(str[, lang[, country]])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(words_type())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let text = args.args[0].to_array(n)?;
        let text = text.as_string::<i32>();
        let mut out = ListBuilder::new(ListBuilder::new(StringBuilder::new()));
        for r in 0..n {
            if text.is_null(r) {
                out.append(false);
                continue;
            }
            for sentence in sentences(text.value(r)) {
                for word in words(sentence) {
                    out.values().values().append_value(word);
                }
                out.values().append(true);
            }
            out.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

// (closing punctuation a sentence's end takes along: `He said "Go." Then…`)
fn closing(c: char) -> bool {
    matches!(c, '"' | '\'' | ')' | ']' | '}' | '»' | '’' | '”')
}

/// The text cut into sentences, each with the spaces after it, as Java's sentence breaks cut it: after a line's end, and
/// after `!` or `?` (or a `.` not followed by a lowercase word: `e.g. this` runs on), with any closing punctuation, once
/// spaces follow. Text with none of those is one sentence; empty text is none.
fn sentences(text: &str) -> Vec<&str> {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let (mut out, mut start, mut i) = (vec![], 0, 0);
    while i < chars.len() {
        let c = chars[i].1;
        let sep = matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}');
        if !sep && !matches!(c, '.' | '!' | '?') {
            i += 1;
            continue;
        }
        let full = c != '.'; // (`!` and `?` end a sentence whatever follows: `.` may be an abbreviation's)
        let mut j = i + 1;
        if sep {
            j += usize::from(c == '\r' && chars.get(j).is_some_and(|&(_, c)| c == '\n'));
        } else {
            while j < chars.len() && matches!(chars[j].1, '.' | '!' | '?') {
                j += 1;
            }
            while j < chars.len() && closing(chars[j].1) {
                j += 1;
            }
            let spaced = j < chars.len() && chars[j].1.is_whitespace() && !matches!(chars[j].1, '\n' | '\r');
            while j < chars.len() && chars[j].1.is_whitespace() && !matches!(chars[j].1, '\n' | '\r') {
                j += 1;
            }
            let lower_next = chars[j..].iter().map(|&(_, c)| c).find(|c| c.is_alphabetic() || matches!(c, '.' | '!' | '?' | '\n' | '\r')).is_some_and(char::is_lowercase);
            if j < chars.len() && !(spaced && (full || !lower_next)) {
                i = j.max(i + 1);
                continue;
            }
        }
        let end = chars.get(j).map_or(text.len(), |&(at, _)| at);
        out.push(&text[start..end]);
        (start, i) = (end, j);
    }
    if start < text.len() {
        out.push(&text[start..]);
    }
    out
}

/// A sentence's words, as Java's word breaks find them and Spark keeps them (those starting with a letter or a digit):
/// runs of letters, digits and `_`, joined across a `.` or an apostrophe between two of them (`don't`, `e.g`, `3.14`),
/// across `,` or `;` between digits (`1,000`), and across `:` or `·` between letters.
fn words(sentence: &str) -> Vec<&str> {
    let chars: Vec<(usize, char)> = sentence.char_indices().collect();
    let word = |c: char| c.is_alphanumeric() || c == '_';
    let (mut out, mut i) = (vec![], 0);
    while i < chars.len() {
        if !word(chars[i].1) {
            i += 1;
            continue;
        }
        let start = i;
        i += 1;
        loop {
            match (chars.get(i).map(|p| p.1), chars.get(i + 1).map(|p| p.1)) {
                (Some(c), _) if word(c) => i += 1,
                (Some('.' | '\'' | '’'), Some(b)) if word(b) && chars[i - 1].1.is_alphanumeric() => i += 2,
                (Some(',' | ';'), Some(b)) if b.is_numeric() && chars[i - 1].1.is_numeric() => i += 2,
                (Some(':' | '·'), Some(b)) if b.is_alphabetic() && chars[i - 1].1.is_alphabetic() => i += 2,
                _ => break,
            }
        }
        let end = chars.get(i).map_or(sentence.len(), |&(at, _)| at);
        if chars[start].1.is_alphanumeric() {
            out.push(&sentence[chars[start].0..end]);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(text: &str) -> Vec<Vec<&str>> {
        sentences(text).into_iter().map(words).collect()
    }

    #[test]
    fn sentences_are_spark_s() {
        assert_eq!(split("This is an example sentence."), [["This", "is", "an", "example", "sentence"]]);
        assert_eq!(split("Hi there! How are you? I'm fine."), [vec!["Hi", "there"], vec!["How", "are", "you"], vec!["I'm", "fine"]]);
        assert_eq!(split("It cost 1,000.50 dollars. e.g. this runs on"), [vec!["It", "cost", "1,000.50", "dollars", "e.g", "this", "runs", "on"]]);
        assert_eq!(split("He said \"Go.\" Then he went."), [vec!["He", "said", "Go"], vec!["Then", "he", "went"]]);
        assert_eq!(split("one\ntwo"), [vec!["one"], vec!["two"]]);
        assert_eq!(split("v1.5 is out"), [vec!["v1.5", "is", "out"]]);
        assert!(split("").is_empty());
        assert_eq!(split("..."), [Vec::<&str>::new()]);
    }
}
