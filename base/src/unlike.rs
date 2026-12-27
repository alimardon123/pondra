//! What a statement whose types don't go together is told, in Postgres's words: `1 = [1]` that the "operator does not exist: bigint = bigint[]", a CASE of a
//! number and a list that "CASE types bigint and bigint[] cannot be matched", `sum('a'::text)` that the "function sum(text) does not exist". The planner says
//! each its own way, by Arrow's names of the types, and a few as errors of its own ("likely caused by a bug in DataFusion's code"), so none of them said
//! that the statement is what to change: they were our internal errors (XX000, HTTP 500), which a client may send again. An error's words are read here once,
//! as it is answered (`codes::words`), and `codes::of` reads its code from what they become: a statement that is right pays nothing.

use crate::type_names::name;
use datafusion::arrow::datatypes::DataType;

/// What DataFusion ends an error of its own with: no door sends a user to its issue tracker.
const THEIR_BUG: &str = "\nThis issue was likely caused by a bug in DataFusion's code. Please help us to resolve this by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";

/// `said`, an error's words, with the planner's of types that don't go together put in Postgres's, and everything else as it is.
pub fn told(said: String) -> String {
    let said = if said.contains(THEIR_BUG) { said.replace(THEIR_BUG, "") } else { said };
    match function(&said).or_else(|| operator(&said)).or_else(|| matched(&said)).or_else(|| other(&said)) {
        Some(told) => told,
        None => said,
    }
}

/// The type that `text` begins with, as Arrow writes one, by its name in SQL, and what follows it.
fn typed(text: &str) -> Option<(String, &str)> {
    let (mut depth, mut quoted, mut escaped, mut end) = (0, false, false, text.len());
    for (at, c) in text.char_indices() {
        match c {
            _ if std::mem::take(&mut escaped) => {}
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            _ if quoted => {}
            '(' | '[' => depth += 1,
            ')' | ']' if depth > 0 => depth -= 1,
            ' ' | ',' | ')' | ']' | ':' | '\n' if depth == 0 => {
                end = at;
                break;
            }
            _ => {}
        }
    }
    Some((name(&text[..end].parse::<DataType>().ok()?), &text[end..]))
}

/// The types of a list of them, `Int64, List(Int64)`, up to what ends it, and what follows.
fn types(mut text: &str) -> Option<(Vec<String>, &str)> {
    let mut out = vec![];
    while let Some((t, rest)) = typed(text) {
        out.push(t);
        let Some(more) = rest.strip_prefix(", ") else { return Some((out, rest)) };
        text = more;
    }
    None
}

/// Two types that differ, of `all`: the first of them and the next one that is another. The first twice where all are one.
fn unlike(all: &[String]) -> Option<(&String, &String)> {
    let first = all.first()?;
    Some((first, all.iter().find(|t| *t != first).unwrap_or(first)))
}

/// The words before `phrase` in `said`, without DataFusion's mark of an error of its own, and those after it.
fn around<'a>(said: &'a str, phrase: &str) -> Option<(&'a str, &'a str)> {
    let (before, after) = said.split_once(phrase)?;
    Some((before.strip_suffix("Internal error: ").unwrap_or(before), after))
}

/// Two types that no operator takes: "operator does not exist", and an AND, OR or NOT of what is no BOOLEAN.
fn operator(said: &str) -> Option<String> {
    let none = |before: &str, a: &str, op: &str, b: &str| Some(format!("{before}operator does not exist: {a} {op} {b}"));
    // (`Int64 IS DISTINCT FROM Boolean`: the operator is what stands between the two types)
    let sides = |after: &str| {
        let (a, mut rest) = typed(after)?;
        let mut op = vec![];
        loop {
            rest = rest.trim_start();
            if let Some((b, _)) = typed(rest) {
                return Some((a, op.join(" "), b));
            }
            let (word, more) = rest.split_once(' ')?;
            op.push(word);
            rest = more;
        }
    };
    if let Some((before, after)) = around(said, "Cannot infer common argument type for logical boolean operation ") {
        let (a, op, b) = sides(after)?;
        return Some(format!("{before}argument of {op} must be type boolean, not type {}", if a == "boolean" { b } else { a }));
    }
    if let Some((before, after)) = around(said, "Unary operator 'NOT' requires a boolean expression, got ") {
        return Some(format!("{before}argument of NOT must be type boolean, not type {}", typed(after)?.0));
    }
    let phrases = ["Cannot infer common argument type for comparison operation ", "Cannot infer common argument type for regex operation ", "Cannot infer common argument type for operation ",
        "Cannot infer common argument type for AtAt operation ", "Cannot coerce arithmetic expression ", "Cannot get result type for temporal operation "];
    if let Some((before, after)) = phrases.iter().find_map(|p| around(said, p)) {
        let (a, op, b) = sides(after)?;
        return none(before, &a, &op, &b);
    }
    if let Some((before, after)) = around(said, "Can not find compatible types to compare ") {
        let (a, rest) = typed(after)?;
        let (listed, _) = types(rest.strip_prefix(" with [")?)?;
        return none(before, &a, "=", listed.iter().find(|t| **t != a).unwrap_or(&a));
    }
    if let Some((before, after)) = around(said, "Failed to coerce case (") {
        let (a, rest) = typed(after)?;
        let (listed, _) = types(rest.strip_prefix(") and when (")?)?;
        return none(before, &a, "=", listed.iter().find(|t| **t != a).unwrap_or(&a));
    }
    // (`coerce A and B in LIKE expression`, a BETWEEN's the same)
    if let Some((before, after)) = around(said, "There isn't a common type to coerce ").or_else(|| around(said, "Failed to coerce types ")) {
        let (a, rest) = typed(after)?;
        let (b, rest) = typed(rest.strip_prefix(" and ")?)?;
        return none(before, &a, rest.strip_prefix(" in ")?.split_once(" expression")?.0, &b);
    }
    if let Some((before, after)) = around(said, "expr type ") {
        let (a, rest) = typed(after)?;
        let (b, rest) = typed(rest.strip_prefix(" can't cast to ")?)?;
        return none(before, &a, if rest.starts_with(" in InSubquery") { "=" } else { "and" }, &b); // (an ANY's or ALL's operator isn't said)
    }
    if let Some((before, after)) = around(said, "Cannot automatically convert ") {
        let (a, rest) = typed(after)?;
        return none(before, &typed(rest.strip_prefix(" to ")?)?.0, "and", &a);
    }
    None
}

/// Values of one column, or of one answer, whose types no type holds: "CASE types … cannot be matched".
fn matched(said: &str) -> Option<String> {
    let apart = |before: &str, what: &str, all: &[String]| unlike(all).map(|(a, b)| format!("{before}{what} types {a} and {b} cannot be matched"));
    if let Some((before, after)) = around(said, "Failed to coerce then (") {
        let (mut all, rest) = types(after)?;
        all.extend(typed(rest.strip_prefix(") and else (")?).map(|(t, _)| t)); // (`None` where there is none)
        return apart(before, "CASE", &all);
    }
    let (before, after) = around(said, "Incompatible inputs for Union: Previous inputs were of type ")?;
    let (a, rest) = typed(after)?;
    let (b, _) = typed(rest.strip_prefix(", but got incompatible type ")?)?;
    apart(before, "UNION", &[a, b])
}

/// A function that takes no such types: "function sum(text) does not exist", and which it takes where the planner knows them. Postgres's own words for those that are
/// syntax there. A function of ours that said why keeps its own words.
fn function(said: &str) -> Option<String> {
    let (why, after) = said.split_once("No function matches the given name and argument types '")?;
    if let Some((_, ours)) = why.rsplit_once(" failed with: External error: ") {
        return Some(ours.trim_end().trim_end_matches('.').to_string());
    }
    let (f, after) = after.split_once('(')?;
    let (all, rest) = if after.starts_with(')') { (vec![], after) } else { types(after)? };
    let what = match f {
        "make_array" => "ARRAY",
        "coalesce" => "COALESCE",
        "greatest" => "GREATEST",
        "least" => "LEAST",
        _ => "",
    };
    if let (false, Some((a, b))) = (what.is_empty() || all.len() < 2, unlike(&all)) {
        return Some(format!("{what} types {a} and {b} cannot be matched"));
    }
    match (f, &all[..]) {
        ("nullif", [a, b]) => return Some(format!("operator does not exist: {a} = {b}")),
        ("pondra_uuid" | "pondra_json" | "pondra_jsonb", [a, ..]) => return Some(format!("cannot cast type {a} to {}", &f["pondra_".len()..])), // (what a cast to it calls)
        ("array_element", [a, _]) => return Some(format!("cannot subscript type {a}: it is no list, STRUCT or MAP")),
        _ => {}
    }
    let mut takes: Vec<String> = vec![];
    for one in rest.split_once("Candidate functions:").map_or("", |(_, l)| l).lines().map(str::trim) {
        let one = one.replace("NullAry()", "").replace("Numeric(1)", "Numeric").replace("Numeric(2)", "Numeric, Numeric");
        if one.starts_with(f) && !one.ends_with("(UserDefined)") && !takes.contains(&one) {
            takes.push(one);
        }
    }
    let takes = if takes.is_empty() { String::new() } else { format!(". It takes {}", takes.join(", ")) };
    Some(format!("function {f}({}) does not exist: no function of that name takes these types, so an argument may need a cast{takes}", all.join(", ")))
}

/// What else the planner says by its own names, or as an error of its own, of a call that is the statement's to change.
fn other(said: &str) -> Option<String> {
    if let Some((before, _)) = around(said, "Substring without for/from is not valid ") {
        return Some(format!("{before}function substring takes where to begin too: substring(name, 2), or substring(name, 2, 5) for five characters"));
    }
    if said.contains(" to grouping function is not in grouping columns") {
        return Some("arguments to GROUPING must be grouping expressions of the associated query level".into());
    }
    let cast = ["This feature is not implemented: Unsupported CAST from ", "This feature is not implemented: Unsupported TRY_CAST from "];
    if let Some((before, after)) = cast.iter().find_map(|p| around(said, p)) {
        let (a, rest) = typed(after)?;
        return Some(format!("{before}cannot cast type {a} to {}", typed(rest.strip_prefix(" to ")?)?.0));
    }
    // (`WHERE 'a'`; a HAVING and a FILTER too, which the planner doesn't tell apart)
    if let Some((before, after)) = around(said, "Cannot create filter with non-boolean predicate ") {
        return Some(format!("{before}argument of WHERE must be type boolean, not type {}", typed(after.rsplit_once("' returning ")?.1)?.0));
    }
    if let Some((before, after)) = around(said, "Join condition must be boolean type, but got ") {
        return Some(format!("{before}argument of JOIN/ON must be type boolean, not type {}", typed(after)?.0));
    }
    if let Some((before, after)) = around(said, "Cannot access field at argument 1: type ") {
        return Some(format!("{before}column notation applied to type {}, which is not a composite type", typed(after)?.0));
    }
    if let Some((before, after)) = around(said, "Unexpected argument type to '") {
        let (f, rest) = after.split_once("' at position ")?;
        let (at, rest) = rest.split_once(", expected ")?;
        let (wanted, got) = rest.split_once(", got ")?;
        let not = typed(got.trim_end_matches('.')).map_or(String::new(), |(t, _)| format!(", not {t}")); // (a type written as Rust's Debug writes it says nothing)
        return Some(format!("{before}function {f} takes {wanted} as argument {at}{not}"));
    }
    // (an error a function's own words call internal is about what it was given)
    said.strip_prefix("Internal error: ").filter(|s| s.contains(" function requires ") && s.contains(" arguments, got ")).map(|s| s.trim_end_matches('.').to_string())
}

#[cfg(test)]
mod tests {
    use super::told;

    /// Every way the planner says that types don't go together, as `codes` answers it: in Postgres's words, by the types' names in SQL, with
    /// the code of the statement's own error.
    #[test]
    fn types_that_dont_go_together_are_said_in_postgres_s_words() {
        for (said, want, code) in [
            ("Cannot infer common argument type for comparison operation Int64 = List(Int64)", "operator does not exist: bigint = bigint[]", "42883"),
            ("Cannot infer common argument type for comparison operation Struct(\"a b\": Int64, \"c\": Utf8) IS DISTINCT FROM Boolean",
                "operator does not exist: struct(\"a b\" bigint, c text) IS DISTINCT FROM boolean", "42883"),
            ("Cannot infer common argument type for logical boolean operation Boolean AND Int64", "argument of AND must be type boolean, not type bigint", "42804"),
            ("Cannot infer common argument type for logical boolean operation Int64 OR Int64", "argument of OR must be type boolean, not type bigint", "42804"),
            ("Unary operator 'NOT' requires a boolean expression, got List(Int64)", "argument of NOT must be type boolean, not type bigint[]", "42804"),
            ("Unary operator '-' only supports signed numeric, interval and timestamp types", "Unary operator '-' only supports signed numeric, interval and timestamp types", "42883"),
            ("Cannot infer common argument type for regex operation Int64 ~ Utf8", "operator does not exist: bigint ~ text", "42883"),
            ("Cannot coerce arithmetic expression Utf8View + Int64 to valid types", "operator does not exist: text + bigint", "42883"),
            ("Cannot get result type for temporal operation Date32 * Int64: Invalid argument error: Invalid date arithmetic operation: Date32 * Interval(MonthDayNano)",
                "operator does not exist: date * bigint", "42883"),
            ("Cannot get result type for temporal operation Timestamp(µs, \"UTC\") + Date32", "operator does not exist: timestamp with time zone + date", "42883"),
            ("Cannot automatically convert Int64 to Interval(MonthDayNano)", "operator does not exist: interval and bigint", "42883"),
            ("Can not find compatible types to compare Int64 with [Int64, List(Int64)]", "operator does not exist: bigint = bigint[]", "42883"),
            ("There isn't a common type to coerce Int64 and List(Int64) in LIKE expression", "operator does not exist: bigint LIKE bigint[]", "42883"),
            ("Internal error: Failed to coerce types Int64 and List(Int64) in BETWEEN expression.\nThis issue was likely caused by a bug in DataFusion's code. Please help us to resolve this by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues",
                "operator does not exist: bigint BETWEEN bigint[]", "42883"),
            ("expr type Int64 can't cast to List(Int64) in InSubquery", "operator does not exist: bigint = bigint[]", "42883"),
            ("expr type Int64 can't cast to List(Int64) in SetComparison", "operator does not exist: bigint and bigint[]", "42883"),
            ("Failed to coerce case (Int64) and when (Int64, List(Int64)) to common types in CASE WHEN expression", "operator does not exist: bigint = bigint[]", "42883"),
            ("Failed to coerce then (Int64) and else (List(Int64)) to common types in CASE WHEN expression", "CASE types bigint and bigint[] cannot be matched", "42804"),
            ("Failed to coerce then (Date32, Float32) and else (None) to common types in CASE WHEN expression", "CASE types date and real cannot be matched", "42804"),
            ("Incompatible inputs for Union: Previous inputs were of type Boolean, but got incompatible type Map(\"entries\": non-null Struct(\"key\": non-null Utf8, \"value\": Int64), unsorted) on column 'm(1)'",
                "UNION types boolean and map(text, bigint) cannot be matched", "42804"),
        ] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(said.to_string()));
            assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), (want, code), "{said}");
        }
    }

    /// A function that takes no such types is said once, with what it takes, without the planner's own trail; what is syntax in Postgres is said as it does.
    #[test]
    fn a_function_s_types_are_said_once() {
        let trail = |f: &str, args: &str, takes: &str| format!("Function '{f}' user-defined coercion failed with: Execution error: Function '{f}' user-defined coercion failed with: Error during planning: no. No function matches the given name and argument types '{f}({args})'. You might need to add explicit type casts.\n\tCandidate functions:\n\t{f}({takes})");
        for (said, want, code) in [
            (trail("make_array", "Int64, List(Int64)", "UserDefined"), "ARRAY types bigint and bigint[] cannot be matched", "42804"),
            (trail("coalesce", "Int64, Int64, Utf8View", "UserDefined"), "COALESCE types bigint and text cannot be matched", "42804"),
            (trail("nullif", "Int64, List(Int64)", "UserDefined"), "operator does not exist: bigint = bigint[]", "42883"),
            (trail("coalesce", "", "UserDefined"), "function coalesce() does not exist: no function of that name takes these types, so an argument may need a cast", "42883"),
            (trail("sum", "Utf8View", "Decimal)\n\tsum(Int64)\n\tsum(Int64"),
                "function sum(text) does not exist: no function of that name takes these types, so an argument may need a cast. It takes sum(Decimal), sum(Int64)", "42883"),
            ("Function 'array_append' user-defined coercion failed with: External error: types bigint and text cannot be matched. No function matches the given name and argument types 'array_append(List(Int64), Utf8)'. You might need to add explicit type casts.\n\tCandidate functions:\n\tarray_append(UserDefined)".into(),
                "types bigint and text cannot be matched", "42804"),
        ] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(said.clone()));
            assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), (want, code), "{said}");
        }
        for (said, want, code) in [
            ("array_element does not support type Int64. No function matches the given name and argument types 'array_element(Int64, Int64)'. You might need to add explicit type casts.",
                "cannot subscript type bigint: it is no list, STRUCT or MAP", "42804"),
            ("Unexpected argument type to 'json_get' at position 1, expected a string, got Int64.", "function json_get takes a string as argument 1, not bigint", "42883"),
            ("Unexpected argument type to 'json_get' at position 1, expected a string, got Map(Field { name: \"entries\" }, false).", "function json_get takes a string as argument 1", "42883"),
            ("Substring without for/from is not valid Substring { expr: Value(1), special: false }",
                "function substring takes where to begin too: substring(name, 2), or substring(name, 2, 5) for five characters", "42883"),
            ("Argument Int64(0) to grouping function is not in grouping columns a, b", "arguments to GROUPING must be grouping expressions of the associated query level", "42803"),
            ("Cannot access field at argument 1: type Int64 is not Struct, Map, or Null", "column notation applied to type bigint, which is not a composite type", "42809"),
            ("Cannot create filter with non-boolean predicate 'Utf8(\"it's\")' returning Utf8", "argument of WHERE must be type boolean, not type text", "42804"),
            ("Join condition must be boolean type, but got Int64", "argument of JOIN/ON must be type boolean, not type bigint", "42804"),
            ("LIMIT must be >= 0, '-1' was provided", "LIMIT must be >= 0, '-1' was provided", "2201W"),
            ("OFFSET must be >=0, '-1' was provided", "OFFSET must be >=0, '-1' was provided", "2201X"),
            ("something the planner refuses in words nobody has read yet", "something the planner refuses in words nobody has read yet", "42000"),
        ] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(said.to_string()).context("type_coercion"));
            assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), (want, code), "{said}");
        }
        for (said, want) in [("Unsupported CAST from List(Int64) to Int32", "cannot cast type bigint[] to integer"), ("Unsupported TRY_CAST from Boolean to Timestamp(µs, \"+00:00\")", "cannot cast type boolean to timestamp with time zone")] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::NotImplemented(said.to_string()));
            assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), (want, "42846"), "{said}");
        }
        let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(trail("pondra_uuid", "Int64", "UserDefined")));
        assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), ("cannot cast type bigint to uuid", "42846"));
        // (what a function says as it runs, and what is the engine's own)
        for (said, code) in [("date_add function requires 2 arguments, got 3", "42883"), ("to_date function unsupported data type at index 1: Int64", "42883"), ("round_even takes a number, not Boolean", "42883"),
            ("Spill file schema mismatch: expected 2, got 3", "XX000"), ("UnionExec requires at least one input", "XX000"), ("Unsupported TopK aggregate value type: Binary", "XX000")] {
            assert_eq!(crate::codes::of(&datafusion::error::DataFusionError::Execution(said.to_string()).into()), code, "{said}");
        }
        // (words that hold no type Arrow writes stay as they are)
        for said in ["Cannot infer common argument type for comparison operation x = y", "no such thing", "CASE types nobody knows"] {
            assert_eq!(told(said.to_string()), said);
        }
    }
}
