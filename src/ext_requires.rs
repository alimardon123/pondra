//! What an installed extension requires of the others (P2): each `requires` entry of its `describe()` names an installed
//! extension and a range of its versions. INSTALL checks it (`extension::install`), and UNINSTALL takes the dependents
//! (`extension::uninstall`). Pure text and records: no lake, no async.
//!
//! A range is comparators apart by commas, all of which must hold: `>=`, `>`, `<=`, `<` or `=` then a version, or a bare
//! version, which is Cargo's caret (`1.2` is `>=1.2, <2`, `0.3` is `>=0.3, <0.4`, `0.0.3` is that patch alone, `0` is `<1`).
//! A version is compared by its three numbers alone (missing ones 0): any `-pre` or `+build` is passed over, so `2.0.0-rc1`
//! doesn't fit `<2`. An empty range fits every version. Anything else is not a range.

use crate::extension::Installed;

/// One of an extension's requirements as its record keeps it: the name it needs, and the range of its versions (empty: any).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct Requires {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
}

impl std::fmt::Display for Requires {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.version.is_empty() {
            true => write!(f, "{}", self.name),
            false => write!(f, "{} {}", self.name, self.version),
        }
    }
}

/// A comparator's operator; a bare version is two comparators, `>=` and a `<` at its caret.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Ge,
    Gt,
    Le,
    Lt,
    Eq,
}

/// A version's three numbers, and how many of them were written (a caret bumps the first that isn't 0 among those).
fn parse(text: &str) -> Option<(usize, [u64; 3])> {
    let (core, tail) = match text.find(['-', '+']) {
        Some(i) => (&text[..i], Some(&text[i + 1..])),
        None => (text, None),
    };
    if tail.is_some_and(|t| t.is_empty() || !t.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'+')) {
        return None;
    }
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() > 3 {
        return None;
    }
    let mut out = [0u64; 3];
    for (i, p) in parts.iter().enumerate() {
        if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        out[i] = p.parse().ok()?;
    }
    Some((parts.len(), out))
}

/// The version a bare one's caret stops below: the first of its numbers that isn't 0 goes up by one (the last one, when all
/// are 0), and the ones after it are 0.
fn caret(written: usize, v: [u64; 3]) -> Option<[u64; 3]> {
    let at = (0..written).find(|&i| v[i] != 0).unwrap_or(written - 1);
    let mut up = [0u64; 3];
    up[..at].copy_from_slice(&v[..at]);
    up[at] = v[at].checked_add(1)?;
    Some(up)
}

/// The comparators a non-empty range is, or None when it is not a range.
fn comparators(range: &str) -> Option<Vec<(Op, [u64; 3])>> {
    let ops = [(">=", Op::Ge), ("<=", Op::Le), (">", Op::Gt), ("<", Op::Lt), ("=", Op::Eq)];
    let mut out = vec![];
    for part in range.split(',') {
        let part = part.trim();
        let (op, rest) = ops.iter().find_map(|(s, op)| part.strip_prefix(s).map(|rest| (Some(*op), rest))).unwrap_or((None, part));
        let (written, v) = parse(rest.trim())?;
        match op {
            Some(op) => out.push((op, v)),
            None => {
                out.push((Op::Ge, v));
                out.push((Op::Lt, caret(written, v)?));
            }
        }
    }
    Some(out)
}

/// Is `range` one a `requires` may take: empty (any version), or comparators that read?
pub fn range_ok(range: &str) -> bool { range.trim().is_empty() || comparators(range).is_some() }

/// Does `version` fit `range`? An empty range fits every version; a version that isn't one fits only the empty range.
pub fn fits(version: &str, range: &str) -> bool {
    if range.trim().is_empty() {
        return true;
    }
    let (Some(comparators), Some((_, v))) = (comparators(range), parse(version)) else { return false };
    comparators.iter().all(|(op, bound)| match op {
        Op::Ge => v >= *bound,
        Op::Gt => v > *bound,
        Op::Le => v <= *bound,
        Op::Lt => v < *bound,
        Op::Eq => v == *bound,
    })
}

/// The requirements of `needs` that the installed extensions don't meet, each with the version installed when there is one.
pub fn unmet<'a>(installed: &[(String, Installed)], needs: &'a [Requires]) -> Vec<(&'a Requires, Option<String>)> {
    needs
        .iter()
        .filter_map(|r| {
            let have = installed.iter().find(|(n, _)| *n == r.name).map(|(_, i)| i.version.clone());
            let met = have.as_deref().is_some_and(|v| fits(v, &r.version));
            (!met).then_some((r, have))
        })
        .collect()
}

/// Every extension that needs `name`, directly or through another, in name order. Never `name` itself, even when a cycle
/// brings it back (the walk ends: each extension is taken once).
pub fn dependents(installed: &[(String, Installed)], name: &str) -> Vec<String> {
    let mut taken = std::collections::BTreeSet::new();
    let mut frontier = vec![name.to_string()];
    while let Some(n) = frontier.pop() {
        for (other, r) in installed {
            if r.requires.iter().any(|q| q.name == n) && taken.insert(other.clone()) {
                frontier.push(other.clone());
            }
        }
    }
    taken.remove(name);
    taken.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (version, range, fits): a bare version is Cargo's caret, a comma's comparators all hold, and only the three numbers are
    /// compared, so `=1.2` is 1.2.0 alone and a pre-release is passed over. A bump past the largest number is no range.
    #[test]
    fn a_range_fits_by_its_numbers() {
        let table = [
            ("1.2.0", "1.2", true),
            ("1.9.9", "1.2", true),
            ("2.0.0", "1.2", false),
            ("1.1.9", "1.2", false),
            ("1.5", ">=1.2, <2", true),
            ("2.0", ">=1.2, <2", false),
            ("0.1.0", "0.1", true),
            ("0.2.0", "0.1", false),
            ("0.3.5", "0.3", true),
            ("0.4.0", "0.3", false),
            ("0.0.3", "0.0.3", true),
            ("0.0.4", "0.0.3", false),
            ("0.0.9", "0.0", true),
            ("0.1.0", "0.0", false),
            ("0.0.9", "0", true),
            ("1.0.0", "0", false),
            ("0.9.9", "0", true),
            ("1.2.0", "=1.2", true),
            ("1.2.1", "=1.2", false),
            ("1.3.0", ">1.2", true),
            ("1.2.0", ">1.2", false),
            ("1.2.0", "<=1.2", true),
            ("1.2.0", "", true),
            ("anything", "", true),
            ("anything", ">=1", false),
            ("2.0.0-rc1", "<2", false),
            ("1.9.0-rc1", "1.2", true),
            ("1.2", "1.2.0+build.7", true),
            ("18446744073709551616", "1.2", false),
            ("18446744073709551615", "=18446744073709551615", true),
        ];
        for (version, range, want) in table {
            assert_eq!(fits(version, range), want, "{version} against {range:?}");
        }
        for ok in ["", ">=1.2, <2", "1.2", "0", "=0.0.1", "1.2.3-rc.1", ">=1.2+b"] {
            assert!(range_ok(ok), "{ok:?} is a range");
        }
        for bad in [">=1,", "v1.2", "1.2.3.4", "1.2.3.4.5", ">=", "~1.2", "1..2", "1.2-", "*", ">=1.2 2", "18446744073709551616", "18446744073709551615"] {
            assert!(!range_ok(bad), "{bad:?} is not a range");
        }
    }

    fn record(version: &str, needs: &[(&str, &str)]) -> Installed {
        let requires = needs.iter().map(|(n, v)| Requires { name: n.to_string(), version: v.to_string() }).collect();
        Installed { object_id: Default::default(), version: version.into(), sha256: String::new(), bytes: 0, from: String::new(), by: String::new(), at_ms: 0, signed_by: None, functions: vec![], kinds: vec![], statements: vec![], file_formats: vec![], network: vec![], secrets: vec![], files: vec![], settings: vec![], requires, jobs: vec![], clauses: vec![] }
    }

    /// The dependents follow through one another, in name order; a cycle ends, and never names the extension itself.
    #[test]
    fn dependents_follow_through_and_end_on_a_cycle() {
        let installed = vec![
            ("tiles".to_string(), record("1", &[("geo", "")])),
            ("map".to_string(), record("1", &[("tiles", "1")])),
            ("geo".to_string(), record("1", &[])),
            ("other".to_string(), record("1", &[("tiles", "1")])),
        ];
        assert_eq!(dependents(&installed, "geo"), ["map", "other", "tiles"]);
        assert_eq!(dependents(&installed, "tiles"), ["map", "other"]);
        assert!(dependents(&installed, "map").is_empty());
        let cycle = vec![("a".to_string(), record("1", &[("b", "")])), ("b".to_string(), record("1", &[("a", "")]))];
        assert_eq!(dependents(&cycle, "a"), ["b"], "a cycle ends, and a is not its own dependent");
    }
}
