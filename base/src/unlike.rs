//! What a statement whose types don't go together is told, in Postgres's words: `1 = [1]` that the "operator does not exist: bigint = bigint[]", a CASE of a
//! number and a list that "CASE types bigint and bigint[] cannot be matched", `sum('a'::text)` that the "function sum(text) does not exist". The planner says
//! each its own way, by Arrow's names of the types, and a few as errors of its own ("likely caused by a bug in DataFusion's code"), so none of them said
//! that the statement is what to change: they were our internal errors (XX000, HTTP 500), which a client may send again. An error's words are read here once,
//! as it is answered (`codes::words`), and `codes::of` reads its code from what they become: a statement that is right pays nothing.

use crate::type_names::name;
use datafusion::arrow::datatypes::DataType;
use regex::Regex;
use std::sync::LazyLock;

/// What DataFusion ends an error of its own with: no door sends a user to its issue tracker.
const THEIR_BUG: &str = "\nThis issue was likely caused by a bug in DataFusion's code. Please help us to resolve this by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";

/// `said`, an error's words, with the planner's of types that don't go together put in Postgres's, and everything else as it is.
pub fn told(said: String) -> String {
    let said = if said.contains(THEIR_BUG) { said.replace(THEIR_BUG, "") } else { said };
    let said = written(if said.contains("Schema error: ") { said.replace("Schema error: ", "") } else { said }); // (a label that says nothing)
    match function(&said).or_else(|| operator(&said)).or_else(|| matched(&said)).or_else(|| value(&said)).or_else(|| other(&said)) {
        Some(told) => told,
        None => given(said),
    }
}

/// `said` with each literal the planner wrote (`Int64(1)`, `Utf8("a")`, `Literal(Boolean(true), None)`) as the statement has it.
fn written(said: String) -> String {
    static LITERAL: LazyLock<Regex> = LazyLock::new(|| {
        let typed = r#"(?:(?:U?Int(?:8|16|32|64)|Float(?:32|64))\((?<n>-?[\d.]+(?:e-?\d+)?)\)|Boolean\((?<b>true|false)\)|(?:Utf8|LargeUtf8|Utf8View)\("(?<s>[^"\\]*)"\))"#;
        Regex::new(&format!(r"\bLiteral\({typed}, None\)|\b{}", typed.replace("<n>", "<m>").replace("<b>", "<c>").replace("<s>", "<t>"))).expect("a regex")
    });
    if !said.contains("(") || !LITERAL.is_match(&said) {
        return said;
    }
    let one = |c: &regex::Captures| match c.name("s").or(c.name("t")) {
        Some(s) => format!("'{}'", s.as_str()),
        None => ["n", "b", "m", "c"].iter().find_map(|g| c.name(g)).map_or(String::new(), |v| v.as_str().to_string()),
    };
    // (inside quotes it is a text of the user's: `invalid input syntax for type integer: "Int64(5)"`)
    LITERAL.replace_all(&said, |c: &regex::Captures| if said[..c.get(0).map_or(0, |m| m.start())].ends_with(['\'', '"']) { c[0].to_string() } else { one(c) }).into_owned()
}

/// The type that `text` begins with, as Arrow writes one, by its name in SQL, and what follows it. None of one that nests deeper than any column's: Arrow
/// reads a level by a call of its own, and an error's words may be the user's.
fn typed(text: &str) -> Option<(String, &str)> {
    let (mut depth, mut quoted, mut escaped, mut end) = (0, false, false, text.len());
    for (at, c) in text.char_indices() {
        match c {
            _ if std::mem::take(&mut escaped) => {}
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            _ if quoted => {}
            '(' | '[' if depth == 64 => return None,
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

/// What a function takes, `ntile(UInt64/Int64)`, with its types named in SQL. One of several in a place is what all of them are.
fn in_sql(one: &str) -> String {
    static TYPES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b[A-Z][A-Za-z0-9]*(?:/[A-Z][A-Za-z0-9]*)*\b").expect("a regex"));
    let name = |t: &str| match t {
        "String" => "text".to_string(),
        "Decimal" => "numeric".to_string(),
        "Duration" => "interval".to_string(),
        "Numeric" => "number".to_string(),
        t => typed(t).map_or_else(|| t.to_lowercase(), |(t, _)| t),
    };
    let one_of = |c: &regex::Captures| {
        let each: Vec<&str> = c[0].split('/').collect();
        let first = name(each[0]);
        match each.iter().all(|t| name(t) == first) {
            true => first,
            false if each.iter().all(|t| t.contains("Int")) => "integer".into(),
            false if each.iter().all(|t| t.contains("Int") || t.contains("Float") || t.contains("Decimal")) => "number".into(),
            false => "any".into(),
        }
    };
    TYPES.replace_all(one, one_of).into_owned()
}

/// `said`, the words of a refusal of ours, with the types it was given named in SQL: `bar takes a number, not Utf8`.
pub fn given(said: String) -> String { last_types(&said).unwrap_or(said) }

/// What was given, said last: `round_even takes a number, not Boolean`, `requires array on right side, not Int64`, `date_sub takes two dates, not
/// Int64 and Int64`, `div takes whole numbers, not Float64: trunc(a / b) …`.
fn last_types(said: &str) -> Option<String> {
    let at = [", got ", ", not ", ", not of "].iter().filter_map(|w| said.rfind(w).map(|at| at + w.len())).max()?;
    let (t, mut rest) = typed(&said[at..])?;
    let mut out = format!("{}{t}", &said[..at]);
    while let Some((sep, (t, more))) = [", ", " and "].iter().find_map(|sep| Some((sep, typed(rest.strip_prefix(sep)?)?))) {
        out += &format!("{sep}{t}");
        rest = more;
    }
    Some(out + rest.strip_suffix('.').unwrap_or(rest))
}

/// Two types that differ, of `all`: the first of them and the next one that is another. The first twice where all are one.
fn unlike(all: &[String]) -> Option<(&String, &String)> {
    let first = all.first()?;
    Some((first, all.iter().find(|t| *t != first).unwrap_or(first)))
}

/// The words before `phrase` in `said`, without DataFusion's or Arrow's label of the error, and those after it.
fn around<'a>(said: &'a str, phrase: &str) -> Option<(&'a str, &'a str)> {
    let (before, after) = said.split_once(phrase)?;
    let label = ["Internal error: ", "Cast error: ", "Invalid argument error: "].iter().find_map(|l| before.strip_suffix(l));
    Some((label.unwrap_or(before), after))
}

/// Two types that no operator takes: "operator does not exist", and an AND, OR or NOT of what is no BOOLEAN.
fn operator(said: &str) -> Option<String> {
    let none = |before: &str, a: &str, op: &str, b: &str| Some(format!("{before}operator does not exist: {a} {op} {b}"));
    // (`Int64 IS DISTINCT FROM Boolean`: the operator is what stands between the two types)
    let sides = |after: &str| {
        let (a, mut rest) = typed(after)?;
        let mut op = vec![];
        while op.len() < 8 {
            rest = rest.trim_start();
            if let Some((b, _)) = typed(rest) {
                return Some((a, op.join(" "), b));
            }
            let (word, more) = rest.split_once(' ')?;
            op.push(word);
            rest = more;
        }
        None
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
        let ours = ours.trim_end().trim_end_matches('.');
        // (`function array_length(Int64) does not exist`)
        let named = ours.split_once('(').and_then(|(f, after)| types(after).map(|(all, rest)| format!("{f}({}{rest}", all.join(", "))));
        return Some(named.unwrap_or_else(|| given(ours.to_string())));
    }
    // (`to_csv(struct[, options]) takes a struct, not string`: the planner's own reasons name its types and candidates alone)
    if let Some((_, ours)) = why.rsplit_once(" failed with: Error during planning: ").filter(|(_, ours)| ours.contains(", not ") || crate::codes::takes(ours)) {
        return Some(given(ours.trim_end().trim_end_matches('.').to_string()));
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
    let f = f.trim_start_matches("pondra_"); // (what a function that is written another way is called within)
    let mut takes: Vec<String> = vec![];
    for one in rest.split_once("Candidate functions:").map_or("", |(_, l)| l).lines().map(str::trim) {
        let one = in_sql(&one.trim_start_matches("pondra_").replace("NullAry()", "").replace("Numeric(1)", "Numeric").replace("Numeric(2)", "Numeric, Numeric"));
        if one.starts_with(f) && !one.ends_with("(userdefined)") && !takes.contains(&one) {
            takes.push(one);
        }
    }
    let takes = if takes.is_empty() { String::new() } else { format!(". It takes {}", takes.join(", ")) };
    Some(format!("function {f}({}) does not exist: no function of that name takes these types, so an argument may need a cast{takes}", all.join(", ")))
}

/// A value that its new type doesn't hold, which Arrow says by its own names of the types: "invalid input syntax for type integer: \"abc\"", or that it is out of
/// range.
fn value(said: &str) -> Option<String> {
    if let Some((before, after)) = around(said, "Cannot cast string '").or_else(|| around(said, "Cannot cast value '")) {
        let (text, after) = after.rsplit_once("' to value of ")?;
        let (t, rest) = typed(after)?;
        let (t, rest) = (t.split('(').next()?.to_string(), rest.strip_prefix(" type").unwrap_or(rest));
        if t == "numeric" && text.eq_ignore_ascii_case("nan") {
            return None; // (what isn't supported, `codes::nan_into_decimal`)
        }
        let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
        let whole = ["smallint", "integer", "bigint", "utinyint", "usmallint", "uinteger", "ubigint", "tinyint"].contains(&t.as_str());
        return Some(match whole && !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            true => format!("{before}value \"{text}\" is out of range for type {t}{rest}"),
            false => format!("{before}invalid input syntax for type {t}: \"{text}\"{rest}"),
        });
    }
    let (before, n, t) = if let Some((before, after)) = around(said, "Can't cast value ") {
        let (n, t) = after.split_once(" to type ")?;
        (before, n, t)
    } else if let Some((before, after)) = around(said, "value of ") {
        let (n, t) = after.split_once(" is out of range ")?;
        (before, n, t)
    } else {
        // (`1000.50 is too large to store in a Decimal128 of precision 4. Max is 99.99`)
        let (before, after) = around(said, " store in a Decimal")?;
        let (before, n) = before.strip_suffix(" is too large to").or_else(|| before.strip_suffix(" is too small to"))?.rsplit_once(' ').unwrap_or(("", before));
        let (digits, most) = after.split_once(" of precision ")?.1.split_once(". ")?;
        let most = most.strip_prefix("Max is ").or_else(|| most.strip_prefix("Min is "))?;
        let before = before.strip_suffix("Invalid argument error:").unwrap_or(before);
        return Some(format!("{before}numeric field overflow: {n} has more digits than a DECIMAL of {digits} holds, whose {} is {most}", if n.starts_with('-') { "least" } else { "greatest" }));
    };
    let (t, rest) = typed(t)?;
    Some(format!("{before}value {n} is out of range for type {t}{rest}"))
}

/// Postgres's types that Pondra has not: a name of no type is another error.
const POSTGRES_TYPES: &[&str] = &["point", "line", "lseg", "box", "path", "polygon", "circle", "money", "bit", "bit varying", "varbit", "macaddr", "macaddr8", "inet", "cidr", "xml",
    "tsvector", "tsquery", "pg_lsn", "pg_snapshot", "geometry", "geography"];

/// What else the planner says by its own names, or as an error of its own, of a call that is the statement's to change.
fn other(said: &str) -> Option<String> {
    // (`Function 'f' user-defined coercion failed with: Error during planning: f(x): x is a number, not text`)
    if let Some((_, why)) = said.rsplit_once(" user-defined coercion failed with: ").filter(|_| said.starts_with("Function '")) {
        let why = ["Error during planning: ", "Execution error: ", "External error: "].iter().find_map(|label| why.strip_prefix(label)).unwrap_or(why);
        return Some(given(why.to_string()));
    }
    if let Some((before, after)) = around(said, "Cannot cast LIST to non-list data type ") {
        return Some(format!("{before}cannot cast a list to type {}", typed(after)?.0));
    }
    if let Some((before, after)) = around(said, "This feature is not implemented: Unsupported SQL type ") {
        let t = after.to_lowercase();
        let theirs = POSTGRES_TYPES.contains(&t.split('(').next().unwrap_or_default().trim_end());
        return Some(format!("{before}type \"{t}\" {}", if theirs { "is not supported" } else { "does not exist" }));
    }
    if let Some((before, after)) = around(said, "This feature is not implemented: Unsupported SQL statement: ") {
        return Some(format!("{before}this statement is not supported: {after}"));
    }
    if let Some((before, after)) = around(said, "Schema contains duplicate unqualified field name ") {
        return Some(format!("{before}column {after} is given more than once"));
    }
    if let Some((before, after)) = around(said, "Schema contains duplicate qualified field name ") {
        let of = after.rfind(".\"").or_else(|| after.rfind('.')).map_or(after, |at| &after[..at]);
        return Some(format!("{before}table name {of} is given more than once: name one of the two otherwise ({of} AS other)"));
    }
    if let Some((before, _)) = around(said, "Too many columns! The subquery should only return one column: ") {
        return Some(format!("{before}subquery must return only one column"));
    }
    if said.contains("Physical plan does not support logical expression WindowFunction(") {
        return Some("window functions are not allowed here, as in a WHERE, which runs before them: write QUALIFY in its place, or name the column in a subquery".into());
    }
    if let Some((before, after)) = said.split_once("Encountered unequal lengths between records on CSV file. Expected ") {
        let (want, after) = after.split_once(" records, found ")?;
        let (got, line) = after.split_once(" records at line ")?;
        return Some(format!("{before}line {line} has {got} fields, not {want} as the lines before it"));
    }
    if said.contains("Physical plan does not support logical expression Wildcard ") {
        return Some("only count takes a *: name the column".into());
    }
    if let Some((before, after)) = said.split_once(" Column names are case sensitive. You can use double quotes to refer to the ") {
        return Some(format!("{before} A name in double quotes keeps its capitals.{}", after.split_once(" configuration.")?.1));
    }
    if said.contains("NTILE requires a positive integer") {
        return Some("argument of ntile must be greater than zero".into());
    }
    if said.contains("Unnest should be rewritten to LogicalPlan::Unnest before type coercion") {
        return Some("set-returning functions are not allowed here, as in a WHERE or in an aggregate: unnest in a subquery of the FROM first".into());
    }
    if let Some((before, after)) = said.split_once("variable [\"") {
        return Some(format!("{before}there is no variable {} ($name = … makes one, and $name is its value)", after.split_once("\"] has no type information")?.0));
    }
    // (a name that no table has, and the ones there are: each once)
    if let Some((before, after)) = said.split_once("Valid fields are ").filter(|(_, after)| !after.contains('"')) {
        let (all, rest) = after.split_once(".\n").or_else(|| after.strip_suffix('.').map(|a| (a, "")))?;
        let mut each: Vec<&str> = vec![];
        all.split(", ").for_each(|f| if !each.contains(&f) { each.push(f) });
        return Some(format!("{before}Valid fields are {}.{rest}", each.join(", "))).filter(|_| each.len() < all.split(", ").count());
    }
    // (a pattern that is no regular expression, drawn with its fault pointed at: the last line says what it is)
    if let Some((before, after)) = said.split_once("Invalid regex\ncaused by\n") {
        return Some(format!("{before}invalid regular expression: {}", after.rsplit_once("error: ")?.1.trim_end()));
    }
    if let Some((before, _)) = around(said, "Substring without for/from is not valid ") {
        return Some(format!("{before}function substring takes where to begin too: substring(name, 2), or substring(name, 2, 5) for five characters"));
    }
    if said.contains(" to grouping function is not in grouping columns") {
        return Some("arguments to GROUPING must be grouping expressions of the associated query level".into());
    }
    let cast = ["This feature is not implemented: Unsupported CAST from ", "This feature is not implemented: Unsupported TRY_CAST from ", "Casting from "];
    if let Some((before, after)) = cast.iter().find_map(|p| around(said, p)) {
        let (a, rest) = typed(after)?;
        return Some(format!("{before}cannot cast type {a} to {}", typed(rest.strip_prefix(" to ")?)?.0));
    }
    // (`WHERE 'a'`; a HAVING and a FILTER too, which the planner doesn't tell apart)
    if let Some((before, after)) = around(said, "Cannot create filter with non-boolean predicate ") {
        return Some(format!("{before}argument of WHERE, HAVING or FILTER must be type boolean, not type {}", typed(after.rsplit_once("' returning ")?.1)?.0));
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
    if let Some(told) = last_types(said) {
        return Some(told);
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

    /// An error's words may be long, and the user's own: they are read in one pass, and what is no type of ours is left as it is.
    #[test]
    fn a_long_error_is_told_as_it_is() {
        for said in [format!("Cannot coerce arithmetic expression {}", "List(".repeat(300_000)), format!("Cannot coerce arithmetic expression Int64 {}", "( ".repeat(100_000)), format!("it was, got {}", "Struct(\"a\": ".repeat(100_000))] {
            let began = std::time::Instant::now();
            assert_eq!(told(said.clone()).len(), said.len());
            assert!(began.elapsed().as_secs() < 5, "{:?}", began.elapsed());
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
            (trail("pondra_date_sub", "Int64", "Any"), "function date_sub(bigint) does not exist: no function of that name takes these types, so an argument may need a cast. It takes date_sub(any)", "42883"),
            (trail("sum", "Utf8View", "Decimal)\n\tsum(Int64)\n\tsum(Int64"),
                "function sum(text) does not exist: no function of that name takes these types, so an argument may need a cast. It takes sum(numeric), sum(bigint)", "42883"),
            ("Function 'kurtosis_pop' user-defined coercion failed with: Error during planning: kurtosis_pop(x): x is a number, not List(Int64)".to_string(), "kurtosis_pop(x): x is a number, not bigint[]", "42883"),
            // (the function's own reason, which says more than that no such one exists)
            ("Function 'spark_to_csv' user-defined coercion failed with: Error during planning: to_csv(struct) takes a struct, not string. No function matches the given name and argument types 'spark_to_csv(Utf8)'. You might need to add explicit type casts.\n\tCandidate functions:\n\tspark_to_csv(UserDefined)".into(),
                "to_csv(struct) takes a struct, not string", "42883"),
            ("Function 'date_sub' user-defined coercion failed with: Error during planning: date_sub takes two dates, not Int64 and List(Utf8). No function matches the given name and argument types 'date_sub(Int64, List(Utf8))'.".into(),
                "date_sub takes two dates, not bigint and text[]", "42883"),
            ("Function 'div' user-defined coercion failed with: Error during planning: div takes whole numbers, not Float64: trunc(a / b) divides two DOUBLEs. No function matches the given name and argument types 'div(Float64)'.".into(),
                "div takes whole numbers, not double precision: trunc(a / b) divides two DOUBLEs", "42883"),
            ("CREATE OR ALTER TABLE takes the table's columns".into(), "CREATE OR ALTER TABLE takes the table's columns", "42000"), // (a statement's words, no function's)
            (trail("ntile", "", "UInt64/Int8"), "function ntile() does not exist: no function of that name takes these types, so an argument may need a cast. It takes ntile(integer)", "42883"),
            (trail("left", "Utf8", "Utf8View, Int64)\n\tleft(String, Int64"), "function left(text) does not exist: no function of that name takes these types, so an argument may need a cast. It takes left(text, bigint)", "42883"),
            ("No field named \"ID\". Did you mean 'id'? Column names are case sensitive. You can use double quotes to refer to the id column or disable the datafusion.sql_parser.enable_ident_normalization configuration. Valid fields are id, name.".to_string(),
                "No field named \"ID\". Did you mean 'id'? A name in double quotes keeps its capitals. Valid fields are id, name.", "42703"),
            ("Function 'array_append' user-defined coercion failed with: External error: types bigint and text cannot be matched. No function matches the given name and argument types 'array_append(List(Int64), Utf8)'. You might need to add explicit type casts.\n\tCandidate functions:\n\tarray_append(UserDefined)".into(),
                "types bigint and text cannot be matched", "42804"),
            ("Function 'pondra_any' user-defined coercion failed with: External error: op ANY/ALL (array) requires array on right side, not Int64. No function matches the given name and argument types 'pondra_any(Int64, Int64, Utf8)'. You might need to add explicit type casts.".to_string(),
                "op ANY/ALL (array) requires array on right side, not bigint", "42809"),
        ] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(said.clone()));
            assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), (want, code), "{said}");
        }
        for (code, want) in [("22023", "k takes a number, not bigint"), ("P0001", "k takes a number, not Int64")] { // (P0001: the user's own words)
            assert_eq!(crate::codes::words(&crate::codes::coded(code, "k takes a number, not Int64")), want);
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
            ("Cannot create filter with non-boolean predicate 'Utf8(\"it's\")' returning Utf8", "argument of WHERE, HAVING or FILTER must be type boolean, not type text", "42804"),
            ("op ANY/ALL (array) requires array on right side, not Int64", "op ANY/ALL (array) requires array on right side, not bigint", "42809"),
            ("array_filter lambda must return boolean, got Int64", "array_filter lambda must return boolean, got bigint", "42804"),
            ("Invalid regex\ncaused by\nExternal error: regex parse error:\n    (\n    ^\nerror: unclosed group", "invalid regular expression: unclosed group", "2201B"),
            ("Join condition must be boolean type, but got Int64", "argument of JOIN/ON must be type boolean, not type bigint", "42804"),
            // (a value that its type doesn't hold)
            ("Cast error: Cannot cast string 'it's' to value of Int32 type", "invalid input syntax for type integer: \"it's\"", "22P02"),
            ("Cast error: Cannot cast string '-99999999999' to value of Int32 type", "value \"-99999999999\" is out of range for type integer", "22003"),
            ("Cast error: Cannot cast string '4.4.5' to value of Decimal128(38, 10) type", "invalid input syntax for type numeric: \"4.4.5\"", "22P02"),
            ("Cast error: Cannot cast value 'abc' to value of Boolean type", "invalid input syntax for type boolean: \"abc\"", "22P02"),
            ("Cast error: Can't cast value 99999 to type Int16", "value 99999 is out of range for type smallint", "22003"),
            ("Cast error: value of 1000000000000000000000000000000 is out of range Int64", "value 1000000000000000000000000000000 is out of range for type bigint", "22003"),
            ("Invalid argument error: 1000.50 is too large to store in a Decimal128 of precision 4. Max is 99.99", "numeric field overflow: 1000.50 has more digits than a DECIMAL of 4 holds, whose greatest is 99.99", "22003"),
            ("Invalid argument error: -1000.50 is too small to store in a Decimal128 of precision 4. Min is -99.99", "numeric field overflow: -1000.50 has more digits than a DECIMAL of 4 holds, whose least is -99.99", "22003"),
            // (names, and what goes where)
            ("Cast error: Casting from Utf8 to Struct(\"x\": Int32, \"y\": Utf8View) not supported", "cannot cast type text to struct(x integer, y text)", "42846"),
            ("z DEFAULT nope: Schema error: No field named nope.", "z DEFAULT nope: No field named nope.", "42703"),
            ("This feature is not implemented: Unsupported SQL statement: KILL 5", "this statement is not supported: KILL 5", "0A000"),
            ("Cast error: Cannot cast LIST to non-list data type Int64", "cannot cast a list to type bigint", "42846"),
            ("This feature is not implemented: Unsupported SQL type INTT", "type \"intt\" does not exist", "42704"),
            ("This feature is not implemented: Unsupported SQL type POINT", "type \"point\" is not supported", "0A000"),
            ("Cast error: Cannot cast string 'Int64(5)' to value of Int32 type", "invalid input syntax for type integer: \"Int64(5)\"", "22P02"),
            ("Schema error: Schema contains duplicate unqualified field name x", "column x is given more than once", "42701"),
            ("Schema error: Schema contains duplicate qualified field name t.id", "table name t is given more than once: name one of the two otherwise (t AS other)", "42712"),
            ("Schema error: No field named nope. Did you mean 't.name'? Valid fields are t.id, t.name, t.id, t.name.", "No field named nope. Did you mean 't.name'? Valid fields are t.id, t.name.", "42703"),
            ("Schema error: No field named t.car.", "No field named t.car.", "42703"),
            ("Schema error: Ambiguous reference to unqualified field id", "Ambiguous reference to unqualified field id", "42702"),
            ("Too many columns! The subquery should only return one column: Int64(1), Int64(2)", "subquery must return only one column", "42601"),
            ("Argument #1 must be an INTEGER, TIMESTAMP, DATE or NULL, got Utf8", "Argument #1 must be an INTEGER, TIMESTAMP, DATE or NULL, got text", "42804"),
            ("Invalid window frame: start bound (1 FOLLOWING) cannot be larger than end bound (1 PRECEDING)", "Invalid window frame: start bound (1 FOLLOWING) cannot be larger than end bound (1 PRECEDING)", "42P20"),
            ("negative count not allowed: -1", "negative count not allowed: -1", "22011"),
            ("invalid Unicode scalar value: -1", "invalid Unicode scalar value: -1", "22023"),
            ("Date part 'nope' not supported", "Date part 'nope' not supported", "22023"),
            ("Third argument must be an interval or NULL, got Literal(Int64(1), None)", "Third argument must be an interval or NULL, got 1", "42804"),
            ("HAVING clause references: t.id > Int64(1) AND t.name = Utf8(\"a\") must appear in the GROUP BY clause or be used in an aggregate function",
                "HAVING clause references: t.id > 1 AND t.name = 'a' must appear in the GROUP BY clause or be used in an aggregate function", "42803"),
            ("Function 'array_length' user-defined coercion failed with: External error: function array_length(Int64, Utf8) does not exist. No function matches the given name and argument types 'array_length(Int64, Utf8)'.",
                "function array_length(bigint, text) does not exist", "42883"),
            ("Unnest should be rewritten to LogicalPlan::Unnest before type coercion",
                "set-returning functions are not allowed here, as in a WHERE or in an aggregate: unnest in a subquery of the FROM first", "0A000"),
            ("map requires key and value lists to have the same length", "map requires key and value lists to have the same length", "22023"),
            ("round_even takes a number, not Boolean", "round_even takes a number, not boolean", "42883"),
            ("list_sum takes a list of numbers, not of Utf8", "list_sum takes a list of numbers, not of text", "42883"),
            ("Csv error: Encountered unequal lengths between records on CSV file. Expected 2 records, found 3 records at line 3", "Csv error: line 3 has 3 fields, not 2 as the lines before it", "22P04"),
            ("Json error: Not valid JSON: expected ident at line 1 column 2", "Json error: Not valid JSON: expected ident at line 1 column 2", "22P04"),
            ("variable [\"@x\"] has no type information", "there is no variable @x ($name = … makes one, and $name is its value)", "42704"),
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
        let twice = datafusion::error::DataFusionError::Plan("Schema contains duplicate unqualified field name x".into()).context("Invalid input plan passed to Analyzer");
        assert_eq!(crate::codes::words(&anyhow::Error::from(twice)), "column x is given more than once");
        let e = anyhow::Error::from(datafusion::error::DataFusionError::Plan(trail("pondra_uuid", "Int64", "UserDefined")));
        assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), ("cannot cast type bigint to uuid", "42846"));
        // (what a function says as it runs, and what is the engine's own)
        for (said, code) in [("date_add function requires 2 arguments, got 3", "42883"), ("to_date function unsupported data type at index 1: Int64", "42883"), ("round_even takes a number, not Boolean", "42883"), ("t has UNIQUE (id): it takes rows through SQL's INSERT", "XX000"), ("InTaskExec takes one child", "XX000"), ("json_tuple requires at least 2 arguments (json_string, field1), got 1", "42883"),
            ("mask's upperChar is one character, not 'ab'", "22023"), ("Failed to decode value using base64pad: Invalid symbol 123, offset 0.", "22023"), ("spark_instant: '-5' isn't a time zone (a region's name, or an offset)", "22023"),
            ("step can't be 0 for function range(start [, stop, step])", "22023"), ("the second parameter of array_sort expects DESC or ASC", "22023"), ("hex got an unexpected argument type: Null", "42883"),
            ("NTILE requires a positive integer", "22014"), ("to_binary: unknown format 'x'; it takes 'hex', 'utf-8' or 'base64'", "22023"), ("`factorial` got an unexpected scalar type: NULL", "42883"),
            ("Spill file schema mismatch: expected 2, got 3", "XX000"), ("UnionExec requires at least one input", "XX000"), ("Unsupported TopK aggregate value type: Binary", "XX000")] {
            assert_eq!(crate::codes::of(&datafusion::error::DataFusionError::Execution(said.to_string()).into()), code, "{said}");
        }
        // (the engine's own faults, though a planner's error says them; what a folder's file has wrong, by its name; and a user's own words, as they are)
        use datafusion::error::DataFusionError as D;
        let own = D::Plan("Plan: [\"SortMergeJoinExec\"] does not satisfy order requirements: [a]. Child-0 order: []".into());
        for e in [own.context("SanityCheckPlan"), D::Plan("sorted by no column".into()).context("EnsureRequirements"), D::Plan("Filter predicate of FilterExec must return BOOLEAN values".into())] {
            assert_eq!(crate::codes::of(&e.into()), "XX000");
        }
        let line = "Encountered unequal lengths between records on CSV file. Expected 2 records, found 3 records at line 3";
        let e = anyhow::Error::from(D::ArrowError(Box::new(datafusion::arrow::error::ArrowError::CsvError(line.into())), None).context("Error when processing CSV file data/two.csv"));
        assert_eq!((crate::codes::words(&e).as_str(), crate::codes::of(&e)), ("data/two.csv: Csv error: line 3 has 3 fields, not 2 as the lines before it", "22P04"));
        let raised = "x, got Null: Schema error: Int64(5)";
        assert_eq!(crate::codes::words(&crate::codes::coded("P0001", raised)), raised);
        // (words that hold no type Arrow writes stay as they are)
        for said in ["Cannot infer common argument type for comparison operation x = y", "no such thing", "CASE types nobody knows"] {
            assert_eq!(told(said.to_string()), said);
        }
    }
}
