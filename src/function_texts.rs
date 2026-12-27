//! What each function does, in a line: `function_texts.tsv`, under its topic. A line is the function's names (the usual one
//! first), what it gives, an example (what follows SELECT; under Aggregates and Windows it reads the docs' table `sales`)
//! and, where the answer isn't the same each time, what to show for it. `pondra.functions` says it as `about` and
//! `example`, `SHOW FUNCTIONS` and `information_schema.routines` as `description` and `syntax_example`, and the docs' page
//! of every function is written from it, each example run (`tools/docs_check.py`).

use std::collections::BTreeMap;
use std::sync::LazyLock;

pub struct Text {
    pub topic: &'static str,
    pub about: &'static str,
    pub example: Option<&'static str>,
}

/// The topic of the names Pondra writes by itself as it reads a statement, which nobody types: they are no page's.
#[cfg(test)]
pub const INSIDE: &str = "Inside";

/// Each name's text, by name.
pub static TEXTS: LazyLock<BTreeMap<&'static str, Text>> = LazyLock::new(|| lines().flat_map(|(topic, line)| {
    let mut fields = line.split('\t');
    let (names, about) = (fields.next().unwrap_or_default(), fields.next().unwrap_or_default());
    let example = fields.next().filter(|e| !e.is_empty());
    names.split(", ").map(move |n| (n, Text { topic, about, example }))
}).collect());

/// The file's lines, each with the topic above it.
fn lines() -> impl Iterator<Item = (&'static str, &'static str)> {
    let mut topic = "";
    include_str!("function_texts.tsv").lines().filter_map(move |line| match line.strip_prefix("# ") {
        Some(t) => {
            topic = t;
            None
        }
        None => Some((topic, line)),
    })
}

/// What a function does and its example: its line here, else its own documentation (an extension's).
pub fn said<'a>(name: &str, own: (Option<&'a str>, Option<&'a str>)) -> (Option<&'a str>, Option<&'a str>) {
    TEXTS.get(name).map_or(own, |t| (Some(t.about), t.example))
}

impl Text {
    /// The kind of a name that no function has, since Pondra writes it as another (`arg_max`).
    pub fn kind(&self) -> &'static str {
        match self.topic {
            "Aggregates" => "aggregate",
            "Windows" => "window",
            _ => "scalar",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A function a query can call has its line, so `pondra.functions` and the docs say what it does. A new one fails here
    /// until `function_texts.tsv` has it (Pondra's own `pondra_…` names, and an extension's that says it itself, aside).
    #[test]
    fn every_function_has_its_line() {
        let list = crate::lists::all().iter().find(|l| l.name == "functions").expect("the engine lists its functions");
        let untold: Vec<String> = crate::lists::rows(list).iter()
            .filter(|r| r["refused"].is_null() && r["about"].is_null())
            .filter_map(|r| r["name"].as_str().map(String::from))
            .filter(|n| !n.starts_with("pondra_"))
            .collect();
        assert!(untold.is_empty(), "no line in src/function_texts.tsv: {untold:?}");
    }

    #[test]
    fn each_line_is_whole() {
        let mut names = std::collections::HashSet::new();
        for (topic, line) in lines() {
            let fields: Vec<_> = line.split('\t').collect();
            assert!(!topic.is_empty() && matches!(fields.len(), 2..=4), "{line}");
            assert!(fields[1].ends_with('.') && fields[1].chars().count() <= 160, "a short sentence: {line}");
            assert!(fields.len() > 2 || topic == INSIDE, "an example: {line}");
            for n in fields[0].split(", ") {
                assert!(names.insert(n), "{n} has two lines");
            }
        }
        assert_eq!(names.len(), TEXTS.len());
    }
}
