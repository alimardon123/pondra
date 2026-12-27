//! PIVOT and UNPIVOT. The standard has them as parts of a FROM; DuckDB has each as a query too, `PIVOT t ON year USING sum(x)`,
//! wherever one may stand, and takes several FORs and a GROUP BY in the standard's. What GenericDialect refuses of these, the
//! hook `read` puts into the standard's, the statement's own tokens in its order, so the tree has one form of each. The walk
//! of the tree then writes a PIVOT as an aggregation, a FILTER for each value (`pivot`, whose values the data may say:
//! `questions`), and an UNPIVOT as lists unnested side by side (`unpivot`).
//!
//! What the standard has no words for is said by calls, which a stored view's text keeps:
//! - `FOR (a, b) IN (pondra_pivot_on(v, …), pondra_pivot_on(…))`: each value of a with each of b, no values being those the data
//!   has; `pondra_pivot_as(v, name)` is a value and its alias;
//! - `pondra_pivot_by(g, …)`, last in that list: what the rows are grouped by, where that isn't every column left unnamed;
//! - `pondra_pivot_of(e)`: what the rows are turned by, where it is no column (`year % 100`);
//! - `pondra_pivot_total(e)`: a total that is more than one call (`sum(x) / 2`).
use super::*;
use crate::passes::{Hook, Parse, Pass, Run};
use crate::text::Solid;
use datafusion::sql::sqlparser::keywords::RESERVED_FOR_TABLE_ALIAS;

const ON: &str = "pondra_pivot_on";
const AS: &str = "pondra_pivot_as";
const BY: &str = "pondra_pivot_by";
const OF: &str = "pondra_pivot_of";
const TOTAL: &str = "pondra_pivot_total";

pub(super) fn pass() -> Pass {
    Pass {
        name: "friendly.pivot",
        order: 30,
        words: vec!["pivot", "unpivot", "pivot_wider", "pivot_longer"],
        marks: vec![],
        literals: true,
        run: Run::Parse(Parse {
            claims: "pivot",
            reads: &[
                "PIVOT t ON g USING sum(x) GROUP BY id",
                "PIVOT t ON g IN ('a', 'b') USING sum(x) AS s ORDER BY 1 LIMIT 3",
                "PIVOT (SELECT * FROM t) ON g",
                "PIVOT t ON a, b % 2 IN (0, 1 AS odd) USING coalesce(sum(x), 0) * 2 AS s, count(*)",
                "UNPIVOT t ON a, b INTO NAME k VALUE v ORDER BY 1",
                "UNPIVOT t ON (a, b) AS one, (c, d) INTO NAME k VALUE v, w",
                "SELECT * FROM (UNPIVOT t ON a, b) AS u",
                "WITH p AS (PIVOT t ON g) SELECT * FROM p",
                "CREATE TABLE p AS PIVOT t ON g USING sum(x)",
                "SELECT * FROM t PIVOT (sum(x) FOR a IN (1, 2) b IN ('x' AS y) GROUP BY id) AS p",
                "SELECT * FROM t PIVOT (sum(x) + 1 FOR a IN (1 one, 2 AS two))",
                "PIVOT_WIDER t ON g",
            ],
            hook: Hook::Statement(read),
        }),
    }
}

/// The statement at `p`'s place with one of its pivots in the standard's form: `spliced` reads it so, and asks again for the
/// next. None: it has none that isn't.
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let solid: Vec<Solid> = (0..r.len()).map(|i| Solid { token: r.token(i), start: i, end: i }).collect();
    // (from the last: one in another's table is written before it)
    let (at, edit) = match (0..r.len()).rev().find(|&i| is_query(&r, &solid, i)) {
        Some(i) => (i, as_factor(&r, i)),
        None => (0..r.len()).rev().find_map(|i| in_one_for(&r, i).map(|edit| (i, edit)))?,
    };
    match edit {
        Ok(edit) => spliced(d, p, vec![edit]),
        // (at its last word: a refusal that reached further than generic's is the one that is told, `parsed::read`)
        Err(e) => Some(Err(ParserError::ParserError(format!("{e}{}", r.ends_at(r.level_end(at + 1).max(1) - 1))))),
    }
}

/// Whether the token at `i` is UNPIVOT, or `pivots`, PIVOT; DuckDB's other names for them are PIVOT_LONGER and PIVOT_WIDER.
fn begins(r: &Rest, i: usize, pivots: bool) -> bool {
    match pivots {
        true => r.is(i, Keyword::PIVOT) || r.named(i, "pivot_wider"),
        false => r.is(i, Keyword::UNPIVOT) || r.named(i, "pivot_longer"),
    }
}

/// Whether the token at `i` begins a PIVOT or an UNPIVOT that is a query: it stands where one may, and a table follows.
fn is_query(r: &Rest, solid: &[Solid], i: usize) -> bool {
    if !begins(r, i, true) && !begins(r, i, false) {
        return false;
    }
    // (a column of that name in brackets, `(pivot IS NULL)`)
    const GO_ON: [Keyword; 11] = [
        Keyword::IS, Keyword::NOTNULL, Keyword::NOT, Keyword::IN, Keyword::BETWEEN, Keyword::LIKE, Keyword::ILIKE, Keyword::SIMILAR, Keyword::AND, Keyword::OR, Keyword::COLLATE,
    ];
    if r.named(i + 1, "isnull") || GO_ON.iter().any(|&k| r.is(i + 1, k)) {
        return false;
    }
    let table = match r.token(i + 1) {
        Token::LParen => !r.level(i + 2).any(|k| r.is(k, Keyword::FOR)), // (`t PIVOT (sum(x) FOR …)`, the standard's)
        Token::Word(w) if w.quote_style.is_none() => !RESERVED_FOR_TABLE_ALIAS.contains(&w.keyword) && !r.is(i + 1, Keyword::FROM) && !r.is(i + 1, Keyword::AS) && !r.is(i + 2, Keyword::NULLS),
        Token::Word(_) | Token::SingleQuotedString(_) => true,
        _ => false,
    };
    // (DuckDB's `CREATE MACRO m() AS TABLE PIVOT …`)
    let macros = i > 1 && r.is(i - 1, Keyword::TABLE) && r.is(i - 2, Keyword::AS);
    table && (macros || crate::whole_table::stands(solid, i))
}

/// The items of a list, `from..to`, by its commas.
fn items(r: &Rest, from: usize, to: usize) -> Vec<(usize, usize)> {
    let commas: Vec<usize> = r.level(from).take_while(|&k| k < to).filter(|&k| *r.token(k) == Token::Comma).collect();
    let starts = std::iter::once(from).chain(commas.iter().map(|k| k + 1));
    starts.zip(commas.iter().copied().chain([to])).filter(|(a, b)| a < b).collect()
}

/// What the rows are turned by, and the values given for it: places of tokens.
struct Said {
    of: (usize, usize),
    values: Option<(usize, usize)>,
}

/// The query at `i` as `SELECT * FROM t PIVOT (…)`, or UNPIVOT, with its ORDER BY and LIMIT left behind it.
fn as_factor(r: &Rest, i: usize) -> Result<Splice, String> {
    let is = |k: usize, words: &[Keyword]| words.iter().enumerate().all(|(n, &w)| r.is(k + n, w));
    let any = |k: usize, all: &[&[Keyword]]| all.iter().any(|words| is(k, words));
    // (a set operation's next query, or what a write says after its own; `* EXCEPT (a)` is a star's)
    let ends = |k: usize| any(k, &[&[Keyword::UNION], &[Keyword::INTERSECT], &[Keyword::RETURNING], &[Keyword::ON, Keyword::CONFLICT]]) || r.is(k, Keyword::EXCEPT) && *r.token(k - 1) != Token::Mul;
    let end = r.level(i + 1).find(|&k| ends(k)).unwrap_or_else(|| r.level_end(i + 1));
    let first = |from: usize, all: &[&[Keyword]]| r.level(i + 1).take_while(|&k| k < end).find(|&k| k >= from && any(k, all));
    let sorts: &[&[Keyword]] = &[&[Keyword::ORDER, Keyword::BY], &[Keyword::LIMIT], &[Keyword::OFFSET], &[Keyword::FETCH]];

    // (its table ends where its clauses begin: an ON or a USING no join before it waits for)
    let (mut waiting, mut joined, mut clauses) = (0, false, end);
    for k in r.level(i + 1).take_while(|&k| k < end) {
        if r.is(k, Keyword::JOIN) {
            joined = true;
            waiting += !(r.is(k - 1, Keyword::CROSS) || (k.saturating_sub(3)..k).any(|b| r.is(b, Keyword::NATURAL))) as usize;
        } else if waiting > 0 && any(k, &[&[Keyword::ON], &[Keyword::USING]]) {
            waiting -= 1;
        } else if any(k, &[&[Keyword::ON], &[Keyword::USING], &[Keyword::INTO], &[Keyword::GROUP, Keyword::BY]]) || any(k, sorts) {
            clauses = k;
            break;
        }
    }
    let tail = first(clauses, sorts).unwrap_or(end);
    let mut out = vec![];
    let text = |t: &str| Piece::Text(t.to_string());
    let table = |out: &mut Vec<Piece>| match joined {
        true => out.extend([text("(SELECT * FROM"), Piece::Same(i + 1, clauses), text(") AS __pivot")]),
        false => out.push(Piece::Same(i + 1, clauses)),
    };
    let on = r.is(clauses, Keyword::ON).then_some(clauses + 1);

    if begins(r, i, false) {
        let Some(on) = on else { return Err("UNPIVOT: ON names the columns (UNPIVOT orders ON qty, amount INTO NAME field VALUE value)".into()) };
        let into = first(on, &[&[Keyword::INTO]]).filter(|&k| k < tail);
        let named = into.is_none_or(|k| r.named(k + 1, "name") && r.named(k + 3, "value") && k + 4 < tail);
        if !named {
            return Err("UNPIVOT … INTO NAME n VALUE v".into());
        }
        out.push(text("SELECT * FROM"));
        table(&mut out);
        out.push(text("UNPIVOT ("));
        match into {
            Some(k) if items(r, k + 4, tail).len() > 1 => out.extend([text("("), Piece::Same(k + 4, tail), text(")")]),
            Some(k) => out.push(Piece::Same(k + 4, tail)),
            None => out.push(text("value")),
        }
        out.push(text("FOR"));
        out.push(into.map_or(text("name"), |k| Piece::Same(k + 2, k + 3)));
        out.push(text("IN ("));
        for (n, (a, b)) in items(r, on, into.unwrap_or(tail)).into_iter().enumerate() {
            out.push(text(if n > 0 { "," } else { "" }));
            match r.token(a) {
                Token::Mul => out.extend([text("COLUMNS("), Piece::Same(a, b), text(")")]), // (`ON * EXCLUDE (id)`)
                _ => out.push(Piece::Same(a, b)),
            }
        }
        out.push(text("))"));
        return Ok(r.splice(i, tail, out));
    }

    let group = first(clauses, &[&[Keyword::GROUP, Keyword::BY]]).filter(|&k| k < tail);
    let using = first(on.unwrap_or(clauses), &[&[Keyword::USING]]).filter(|&k| k < group.unwrap_or(tail));
    let by = group.map(|k| match *r.token(k + 2) == Token::LParen && r.close_of(k + 2) == Some(tail - 1) {
        true => (k + 3, tail - 1),
        false => (k + 2, tail),
    });
    let totals = using.map(|k| items(r, k + 1, group.unwrap_or(tail)));
    let Some(on) = on else {
        // (`PIVOT t USING sum(x) GROUP BY g` turns nothing: a plain GROUP BY)
        if totals.is_none() && by.is_none() {
            return Err("PIVOT: ON names the column (PIVOT orders ON item USING sum(amount))".into());
        }
        out.push(text("SELECT"));
        out.extend(by.map(|(a, b)| Piece::Same(a, b)));
        out.push(text(if by.is_some() && using.is_some() { "," } else { "" }));
        out.extend(using.map(|k| Piece::Same(k + 1, group.unwrap_or(tail))));
        out.push(text("FROM"));
        table(&mut out);
        if let Some((a, b)) = by {
            out.extend([text("GROUP BY"), Piece::Same(a, b)]);
        }
        return Ok(r.splice(i, tail, out));
    };
    let turned: Vec<Said> = items(r, on, using.or(group).unwrap_or(tail)).into_iter().map(|(a, b)| {
        let given = r.level(a).take_while(|&k| k < b).filter(|&k| k > a && r.is(k, Keyword::IN) && !r.is(k - 1, Keyword::NOT) && *r.token(k + 1) == Token::LParen && r.close_of(k + 1) == Some(b - 1));
        match given.last() {
            Some(k) => Said { of: (a, k), values: Some((k + 2, b - 1)) },
            None => Said { of: (a, b), values: None },
        }
    }).collect();
    if turned.is_empty() {
        return Err("PIVOT: ON names the column (PIVOT orders ON item USING sum(amount))".into());
    }
    out.push(text("SELECT * FROM"));
    table(&mut out);
    out.push(text("PIVOT ("));
    match totals {
        Some(totals) => out.extend(totalled(r, totals)),
        None => out.push(text("count(*)")),
    }
    out.push(text("FOR"));
    out.extend(in_list(r, &turned, by)?);
    out.push(text(")"));
    Ok(r.splice(i, tail, out))
}

/// `totals`, a pivot's, each a call as the standard has it (`TOTAL`).
fn totalled(r: &Rest, totals: Vec<(usize, usize)>) -> Vec<Piece> {
    let text = |t: &str| Piece::Text(t.to_string());
    let mut out = vec![];
    for (n, (a, b)) in totals.into_iter().enumerate() {
        out.push(text(if n > 0 { "," } else { "" }));
        match past_call(r, a, b) {
            true => out.push(Piece::Same(a, b)),
            false => {
                let named = r.level(a).take_while(|&k| k < b).filter(|&k| r.is(k, Keyword::AS)).last().unwrap_or(b);
                out.extend([text(TOTAL), text("("), Piece::Same(a, named), text(")"), Piece::Same(named, b)]);
            }
        }
    }
    out
}

/// The alias of a value of an IN's list, `a..b`, and where the value ends: behind AS, or its last word (`'a' one`).
fn alias(r: &Rest, a: usize, b: usize) -> Option<(usize, usize)> {
    if let Some(k) = r.level(a).take_while(|&k| k < b).filter(|&k| r.is(k, Keyword::AS)).last() {
        return Some((k, k + 1));
    }
    let valued = matches!(r.token(b.saturating_sub(2)), Token::Number(..) | Token::SingleQuotedString(_) | Token::RParen | Token::RBracket) || r.is(b.saturating_sub(2), Keyword::NULL);
    let word = matches!(r.token(b - 1), Token::Word(_)) && !r.is(b - 1, Keyword::END) && !r.is(a, Keyword::INTERVAL); // (`INTERVAL 1 DAY`'s is its unit)
    (b - a > 1 && valued && word).then_some((b - 1, b - 1))
}

/// Whether a total, `a..b`, is one call with no more than its FILTER, its WITHIN GROUP and its alias after it: the standard's.
fn past_call(r: &Rest, a: usize, b: usize) -> bool {
    let call = matches!(r.token(a), Token::Word(_)) && *r.token(a + 1) == Token::LParen;
    let Some(mut k) = r.close_of(a + 1).filter(|_| call).map(|c| c + 1) else { return false };
    while r.is(k, Keyword::FILTER) || r.is(k, Keyword::WITHIN) {
        k = r.level(k).find(|&k| *r.token(k) == Token::LParen).and_then(|k| r.close_of(k)).map_or(b, |c| c + 1);
    }
    k >= b || r.is(k, Keyword::AS) || k + 1 == b && matches!(r.token(k), Token::Word(_))
}

/// The standard's `PIVOT (… FOR a IN (…) b IN (…) GROUP BY g)` at `i`, which GenericDialect reads with one FOR alone, as one, with
/// totals that are calls and an AS before each alias. None where it is one that GenericDialect reads.
fn in_one_for(r: &Rest, i: usize) -> Option<Result<Splice, String>> {
    if !r.is(i, Keyword::PIVOT) || *r.token(i + 1) != Token::LParen {
        return None;
    }
    let close = r.close_of(i + 1)?;
    let from = r.level(i + 2).find(|&k| r.is(k, Keyword::FOR))? + 1;
    let (mut turned, mut k) = (vec![], from);
    while k < close && !r.is(k, Keyword::GROUP) {
        let to = r.level(k).find(|&n| r.is(n, Keyword::IN) && *r.token(n + 1) == Token::LParen)?;
        let end = r.close_of(to + 1)?;
        turned.push(Said { of: (k, to), values: Some((to + 2, end)) });
        k = end + 1 + r.is(end + 1, Keyword::FOR) as usize;
    }
    let by = (r.is(k, Keyword::GROUP) && r.is(k + 1, Keyword::BY)).then_some((k + 2, close));
    let totals = items(r, i + 2, from - 1);
    let bare = |s: &Said| s.values.is_some_and(|(a, b)| items(r, a, b).into_iter().any(|(a, b)| alias(r, a, b).is_some_and(|(end, name)| end == name)));
    let read = totals.iter().all(|&(a, b)| past_call(r, a, b)) && !turned.iter().any(bare);
    if k < close && by.is_none() || turned.len() == 1 && by.is_none() && read {
        return None;
    }
    Some(in_list(r, &turned, by).map(|list| {
        let mut all = totalled(r, totals);
        all.push(Piece::Text("FOR".into()));
        all.extend(list);
        r.splice(i + 2, close, all)
    }))
}

/// `value`'s text in a row's, behind the values before it.
fn put(row: &mut Vec<Piece>, later: bool, value: Piece) {
    let text = |t: &str| Piece::Text(t.to_string());
    row.push(text(if later { "|| ', '" } else { "" }));
    row.extend([text("|| coalesce(CAST(("), value, text(") AS VARCHAR), 'NULL')")]);
}

/// `a IN (…)`, or `(a, b) IN (…)` in this module's calls, for what a PIVOT's rows are turned and grouped by.
fn in_list(r: &Rest, turned: &[Said], by: Option<(usize, usize)>) -> Result<Vec<Piece>, String> {
    let text = |t: &str| Piece::Text(t.to_string());
    let of = |s: &Said| -> Result<Vec<Piece>, String> {
        let (a, b) = s.of;
        let name = (b - a) % 2 == 1 && (a..b).all(|k| if (k - a) % 2 == 0 { matches!(r.token(k), Token::Word(_)) } else { *r.token(k) == Token::Period });
        let row = *r.token(a) == Token::LParen && r.close_of(a) == Some(b - 1) && items(r, a + 1, b - 1).len() > 1;
        match s.values {
            // (`ON (a, b)`: the rows the data has, each by its text, `(NL, Amsterdam)`, as DuckDB makes its columns)
            None if row => {
                let mut one = vec![text(OF), text("('('")];
                for (n, (a, b)) in items(r, a + 1, b - 1).into_iter().enumerate() {
                    put(&mut one, n > 0, Piece::Same(a, b));
                }
                one.push(text("|| ')')"));
                Ok(one)
            }
            _ if name || row && turned.len() == 1 && by.is_none() => Ok(vec![Piece::Same(a, b)]),
            _ => Ok(vec![text(OF), text("("), Piece::Same(a, b), text(")")]),
        }
    };
    // (`IN (ANY)`, and `IN (SELECT …)`, which the standard's one column takes)
    let asks = |&(a, _): &(usize, usize)| r.is(a, Keyword::SELECT) || r.is(a, Keyword::WITH) || r.is(a, Keyword::ANY);
    if let ([one], None) = (turned, by) {
        let mut out = of(one)?;
        out.push(text("IN ("));
        match one.values {
            None => out.push(text("ANY")),
            Some((a, b)) if asks(&(a, b)) => out.push(Piece::Same(a, b)),
            Some((a, b)) => {
                for (n, (a, b)) in items(r, a, b).into_iter().enumerate() {
                    out.push(text(if n > 0 { "," } else { "" }));
                    match alias(r, a, b) {
                        Some((end, name)) => out.extend([Piece::Same(a, end), text("AS"), Piece::Same(name, b)]),
                        None => out.push(Piece::Same(a, b)),
                    }
                }
            }
        }
        out.push(text(")"));
        return Ok(out);
    }
    let mut out = vec![text("(")];
    for (n, s) in turned.iter().enumerate() {
        out.push(text(if n > 0 { "," } else { "" }));
        out.extend(of(s)?);
    }
    out.push(text(") IN ("));
    for (n, s) in turned.iter().enumerate() {
        out.push(text(if n > 0 { "," } else { "" }));
        out.extend([text(ON), text("(")]);
        // (`IN (ANY)`: the data's)
        let given = s.values.filter(|&(a, b)| !(r.is(a, Keyword::ANY) && a + 1 == b));
        if given.as_ref().is_some_and(asks) {
            return Err("PIVOT on several columns, or with a GROUP BY: IN (…) lists a column's values one by one, and with no IN they are those the data has".into());
        }
        for (n, (a, b)) in given.map(|(a, b)| items(r, a, b)).unwrap_or_default().into_iter().enumerate() {
            out.push(text(if n > 0 { "," } else { "" }));
            match alias(r, a, b) {
                Some((end, name)) => out.extend([text(AS), text("("), Piece::Same(a, end), text(","), Piece::Same(name, b), text(")")]),
                None => out.push(Piece::Same(a, b)),
            }
        }
        out.push(text(")"));
    }
    if let Some((a, b)) = by {
        out.extend([text(","), text(BY), text("("), Piece::Same(a, b), text(")")]);
    }
    out.push(text(")"));
    Ok(out)
}

/// What the rows of a PIVOT are turned by, and the values that make columns, each with its name: None for those the data has.
struct Turn {
    of: Expr,
    values: Option<Vec<(Expr, String)>>,
}

/// The arguments of `e`, where it is a call of `name`.
fn given<'e>(e: &'e Expr, name: &str) -> Option<Vec<&'e Expr>> {
    match e {
        Expr::Function(f) if function_name(f) == name => Some(args(f)),
        _ => None,
    }
}

/// `e`, or what it is where it is this module's `name(e)`: in brackets, as it may be any expression.
fn unwrapped(e: &Expr, name: &str) -> Expr {
    match given(e, name).as_deref() {
        Some([e @ Expr::Tuple(_)]) => (*e).clone(),
        Some([e]) => Expr::Nested(Box::new((*e).clone())),
        _ => e.clone(),
    }
}

/// A value of an IN's list: a bare name is its own text, `IN (north, south)`, as in DuckDB.
fn valued(e: &Expr) -> Expr {
    match e {
        Expr::Identifier(name) => Expr::Value(Value::SingleQuotedString(name.value.clone()).into()),
        Expr::Tuple(row) => Expr::Tuple(row.iter().map(valued).collect()),
        e => e.clone(),
    }
}

/// The name a value makes a column under: its alias, a text itself (a date's too), a row's values joined.
fn label(value: &Expr, alias: Option<&Ident>) -> String {
    let text = |v: &Value| match v {
        Value::SingleQuotedString(s) => s.clone(),
        v => v.to_string(),
    };
    match (alias, value) {
        (Some(a), _) => a.value.clone(),
        (_, Expr::Value(v) | Expr::TypedString(TypedString { value: v, .. })) => text(&v.value),
        (_, Expr::Cast { expr, .. }) if matches!(&**expr, Expr::Value(_)) => label(expr, None),
        (_, Expr::Tuple(row)) => row.iter().map(|v| label(v, None)).collect::<Vec<_>>().join("_"),
        (_, e) => e.to_string(),
    }
}

/// What a PIVOT's rows are turned by, and what they are grouped by where it says that.
fn turns(value_column: &[Expr], source: &PivotValueSource) -> (Vec<Turn>, Option<Vec<Expr>>) {
    let column = || match value_column {
        [one] => unwrapped(one, OF),
        several => Expr::Tuple(several.to_vec()),
    };
    let PivotValueSource::List(list) = source else { return (vec![Turn { of: column(), values: None }], None) };
    let lists: Vec<Vec<&Expr>> = list.iter().filter_map(|v| given(&v.expr, ON)).collect();
    if lists.is_empty() {
        let values = list.iter().map(|v| (valued(&v.expr), v.alias.as_ref())).map(|(v, alias)| (label(&v, alias), v)).map(|(name, v)| (v, name)).collect();
        return (vec![Turn { of: column(), values: Some(values) }], None);
    }
    let named = |v: &Expr| match given(v, AS).as_deref() {
        Some([v, Expr::Identifier(name)]) => (valued(v), label(v, Some(name))),
        Some([v, name]) => (valued(v), label(name, None)),
        _ => (valued(v), label(&valued(v), None)),
    };
    let turned = value_column.iter().zip(lists).map(|(of, values)| Turn { of: unwrapped(of, OF), values: (!values.is_empty()).then(|| values.into_iter().map(named).collect()) });
    let by = list.iter().find_map(|v| given(&v.expr, BY)).map(|by| by.into_iter().cloned().collect());
    (turned.collect(), by)
}

/// The queries whose answers are the values that `t`, a PIVOT, leaves to the data, in the order `pivot` takes them.
pub(super) fn questions(t: &TableFactor) -> Vec<String> {
    let TableFactor::Pivot { table, value_column, value_source, .. } = t else { return vec![] };
    let order = match value_source {
        PivotValueSource::Subquery(q) => return vec![crate::text::print(&**q)],
        PivotValueSource::Any(order) if !order.is_empty() => order.iter().map(crate::text::print).collect::<Vec<_>>().join(", "),
        _ => "1".to_string(),
    };
    let (turned, _) = turns(value_column, value_source);
    let asked = turned.iter().filter(|t| t.values.is_none()).map(|t| match &t.of {
        Expr::Tuple(row) => row.iter().map(crate::text::print).collect::<Vec<_>>().join(", "),
        e => crate::text::print(e),
    });
    asked.map(|of| format!("SELECT DISTINCT {of} FROM {} ORDER BY {order}", crate::text::print(&**table))).collect()
}

/// The rows of `of` that are `value`: of a row, each of its columns, and a NULL's are those that have none.
fn equal(of: &Expr, value: &Expr) -> Result<String> {
    match (of, value) {
        (Expr::Tuple(of), Expr::Tuple(value)) if of.len() == value.len() => Ok(of.iter().zip(value).map(|(o, v)| equal(o, v)).collect::<Result<Vec<_>>>()?.join(" AND ")),
        (Expr::Tuple(of), _) => bail!(crate::codes::coded("42601", format!("PIVOT … FOR {} columns IN (…): each value is a row of {0}, (1, 'a')", of.len()))),
        (of, value) => Ok(format!("{} {} {}", Printed(of), if is_some(value) { "=" } else { "IS NOT DISTINCT FROM" }, Printed(value))),
    }
}

/// Whether `value` is written out and no NULL.
fn is_some(value: &Expr) -> bool {
    match value {
        Expr::Value(v) => v.value != Value::Null,
        Expr::Cast { expr, .. } | Expr::UnaryOp { expr, .. } => is_some(expr),
        e => matches!(e, Expr::TypedString(_)),
    }
}

/// Refuses a materialized view's query with a PIVOT whose columns are the values that the data has: the view would keep those of
/// the day it is made, and leave a later value's rows out without a word.
pub(super) fn kept(q: &Query) -> Result<()> {
    struct Open(bool);
    impl datafusion::sql::sqlparser::ast::Visitor for Open {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
            self.0 |= !questions(t).is_empty();
            ControlFlow::Continue(())
        }
    }
    let mut open = Open(false);
    let _ = datafusion::sql::sqlparser::ast::Visit::visit(q, &mut open);
    ensure!(!open.0, crate::codes::coded("0A000", "a materialized view's columns stay as they were made, and this PIVOT makes one for each value the data has: list the values, PIVOT … ON g IN ('a', 'b'), or use a plain view (CREATE VIEW), which looks at each read"));
    Ok(())
}

/// The columns of `table` that `exprs` name, each once: `t.g` is t's `g`.
fn columns_in<'e>(table: &TableFactor, exprs: impl IntoIterator<Item = &'e Expr>) -> Vec<Ident> {
    let known = match table {
        TableFactor::Table { alias: None, name, .. } => name.0.last().and_then(|p| p.as_ident()).cloned(),
        TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } | TableFactor::Pivot { alias, .. } | TableFactor::Unpivot { alias, .. } => alias.as_ref().map(|a| a.name.clone()),
        _ => None,
    };
    let mut names: Vec<Ident> = vec![];
    for e in exprs {
        let _ = crate::walk::visit_expressions(e, |e| {
            let column = match e {
                Expr::Identifier(i) => i,
                Expr::CompoundIdentifier(parts) if known.as_ref().is_some_and(|t| ident(t) == ident(&parts[0])) => &parts[1],
                Expr::CompoundIdentifier(parts) => &parts[0],
                _ => return ControlFlow::<()>::Continue(()),
            };
            if !names.iter().any(|n| ident(n) == ident(column)) {
                names.push(column.clone());
            }
            ControlFlow::Continue(())
        });
    }
    names
}

/// A star without `names`.
fn star_without(names: &[Ident]) -> String {
    match names.is_empty() {
        true => "*".to_string(),
        false => format!("* EXCLUDE ({})", names.iter().map(Ident::to_string).collect::<Vec<_>>().join(", ")),
    }
}

/// The standard's PIVOT as an aggregation, a FILTER per value: `(SELECT * EXCLUDE (g, x), sum(x)
/// FILTER (WHERE g = 'a') AS a, … FROM t GROUP BY ALL)`. `found` are the values that `questions` found.
pub(super) fn pivot(t: &TableFactor, found: Vec<Option<Vec<Column>>>) -> Result<TableFactor> {
    let TableFactor::Pivot { table, aggregate_functions, value_column, value_source, default_on_null, alias } = t else { unreachable!() };
    let (turned, by) = turns(value_column, value_source);
    let totals: Vec<(Expr, Option<&Ident>)> = aggregate_functions.iter().map(|a| (unwrapped(&a.expr, TOTAL), a.alias.as_ref())).collect();
    let used = columns_in(table, turned.iter().map(|t| &t.of).chain(totals.iter().map(|(e, _)| e)));
    // (each value of the first with each of the next, `NL_Amsterdam`, `NL_Seattle`, `US_Amsterdam`: the conditions and the name of each)
    let mut found = found.into_iter();
    let mut columns: Vec<(Vec<String>, Vec<String>)> = vec![(vec![], vec![])];
    for Turn { mut of, values } in turned {
        let values = match values {
            Some(values) => values,
            None => {
                // (one column, or an expression: a row's several are written as one text, `in_list`)
                if let Expr::Tuple(row) = &of {
                    let one = row.iter().map(Expr::to_string).collect::<Vec<_>>().join(" || '_' || ");
                    bail!(crate::codes::coded("0A000", format!("PIVOT … FOR {of} IN (ANY): list the rows, IN ((1, 'a'), …), or pivot on one text of them: use a subquery with {one}")));
                }
                let found = found.next().flatten().ok_or_else(|| crate::codes::coded("22023", "PIVOT: no values found"))?;
                if let Some(sql_type) = found.first().map(|c| &c.sql_type).filter(|t| !t.is_empty()) {
                    of = expr(&format!("CAST({} AS {sql_type})", Printed(&of)))?;
                }
                found.into_iter().map(|c| (Expr::Value(Value::SingleQuotedString(c.name.clone()).into()), c.name)).collect()
            }
        };
        let most = crate::asks::VALUES;
        ensure!(columns.len() * values.len() * totals.len().max(1) <= most, crate::codes::coded("54011", format!("PIVOT makes more than {most} columns: name the values with IN (…)")));
        let mut next = vec![];
        for (conditions, names) in &columns {
            for (value, name) in &values {
                next.push(([&conditions[..], &[equal(&of, value)?]].concat(), [&names[..], &[name.clone()]].concat()));
            }
        }
        columns = next;
    }
    let mut items = Vec::new();
    for (conditions, names) in &columns {
        let (only, label) = (conditions.join(" AND "), names.join("_"));
        for (total, alias) in &totals {
            let only = total_where(total, &only)?;
            let made = match default_on_null {
                Some(d) => format!("COALESCE({}, {})", Printed(&only), Printed(d)),
                None => crate::text::print(&only),
            };
            let named = match (alias, totals.len()) {
                (Some(n), _) => format!("{label}_{}", n.value),
                (None, 1) => label.clone(),
                (None, _) => format!("{label}_{total}"),
            };
            items.push(format!("{made} AS {}", name(&named)));
        }
    }
    // (no value, so no column of one: the groups alone)
    let items: String = items.into_iter().flat_map(|i| [", ".to_string(), i]).collect();
    let table = crate::text::print(&**table);
    let q = match by {
        Some(by) => {
            let place = by.iter().find(|e| matches!(e, Expr::Value(_)));
            ensure!(place.is_none(), crate::codes::coded("42601", format!("PIVOT … GROUP BY names columns: {} is none", place.map(Expr::to_string).unwrap_or_default())));
            // (one that is no column is called as it is written, as in any other list)
            let called = |e: &Expr| if crate::headings::column(e).is_none() { format!("{} AS {}", crate::text::print(e), name(&crate::text::print(e))) } else { crate::text::print(e) };
            let list = by.iter().map(called).collect::<Vec<_>>().join(", ");
            let by = by.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
            query(&format!("SELECT {list}{items} FROM {table} GROUP BY {by}"))?
        }
        None => query(&format!("SELECT {}{items} FROM {table} GROUP BY ALL", star_without(&used)))?,
    };
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(q), alias: alias.clone(), sample: None })
}

/// The `COLUMNS(…)` that an UNPIVOT's list has, itself or within an expression (`COLUMNS(*)::TEXT`): its question is the table's columns.
fn columns_within(e: &Expr) -> Option<Pattern> {
    match crate::walk::visit_expressions(e, |e| columns_call(e).map_or(ControlFlow::Continue(()), ControlFlow::Break)) {
        ControlFlow::Break(pattern) => Some(pattern),
        ControlFlow::Continue(()) => None,
    }
}

/// The query whose columns `unpivot` needs to know: that of a `COLUMNS(…)` in its list.
pub(super) fn columns_asked(t: &TableFactor) -> Option<String> {
    let TableFactor::Unpivot { columns, table, .. } = t else { return None };
    columns.iter().any(|c| columns_within(&c.expr).is_some()).then(|| format!("SELECT * FROM {} LIMIT 0", crate::text::print(&**table)))
}

/// The standard's UNPIVOT as lists unnested side by side: `(SELECT * EXCLUDE (a, b), unnest(['a', 'b']) AS name,
/// unnest([a, b]) AS value FROM t)`, a list for each value's name, rows with a NULL value left out unless `INCLUDE NULLS`.
/// `cols` are the table's, for `COLUMNS(…)` in its list.
pub(super) fn unpivot(t: &TableFactor, cols: Option<Vec<Column>>) -> Result<TableFactor> {
    let TableFactor::Unpivot { table, value, name: n, columns, null_inclusion, alias } = t else { unreachable!() };
    let row = |e: &Expr| match e {
        Expr::Tuple(row) => row.clone(),
        Expr::Nested(e) => vec![(**e).clone()],
        e => vec![e.clone()],
    };
    let values = row(value);
    ensure!(values.iter().all(|v| matches!(v, Expr::Identifier(_))), crate::codes::coded("42601", "UNPIVOT (value FOR name IN (…)), or ((v1, v2) FOR name IN ((a, b), (c, d)))"));
    // (each thing listed: its values, and the name of it)
    let mut listed: Vec<(Vec<Expr>, String)> = vec![];
    let mut used: Vec<Ident> = vec![];
    for c in columns {
        let several = match (columns_within(&c.expr), &cols) {
            (Some(pattern), Some(cols)) => matching(&pattern, cols)?.into_iter().map(|col| {
                let mut e = c.expr.clone();
                let column = expr(&name(&col.name))?;
                let _ = crate::walk::visit_expressions_mut(&mut e, |e| {
                    if columns_call(e).is_some() {
                        *e = column.clone();
                    }
                    ControlFlow::<()>::Continue(())
                });
                Ok(e)
            }).collect::<Result<Vec<_>>>()?,
            _ => vec![c.expr.clone()],
        };
        for e in several {
            let given = row(&e);
            ensure!(given.len() == values.len(), crate::codes::coded("42601", format!("UNPIVOT: {} names {} columns for {} values", Printed(&e), given.len(), values.len())));
            let mut names = vec![];
            for e in &given {
                let columns = columns_in(table, [e]);
                ensure!(columns.len() < 2, crate::codes::coded("42601", format!("UNPIVOT: {} is of more than one column: list each, or work it out in a subquery", Printed(e))));
                names.push(columns.first().map_or_else(|| e.to_string(), |c| c.value.clone()));
                for c in columns {
                    if !used.iter().any(|u| ident(u) == ident(&c)) {
                        used.push(c);
                    }
                }
            }
            listed.push((given, c.alias.as_ref().map_or_else(|| names.join("_"), |a| a.value.clone())));
        }
    }
    ensure!(!listed.is_empty(), crate::codes::coded("22023", "UNPIVOT: no columns to unpivot"));
    let labels = listed.iter().map(|(_, l)| quote(l)).collect::<Vec<_>>().join(", ");
    let lists = values.iter().enumerate().map(|(k, v)| format!("unnest([{}]) AS {v}", listed.iter().map(|(e, _)| crate::text::print(&e[k])).collect::<Vec<_>>().join(", "))).collect::<Vec<_>>().join(", ");
    let inner = format!("SELECT {}, unnest([{labels}]) AS {n}, {lists} FROM {}", star_without(&used), crate::text::print(&**table));
    let q = match null_inclusion {
        Some(NullInclusion::IncludeNulls) => inner,
        _ => format!("SELECT * FROM ({inner}) AS __unpivot WHERE {}", values.iter().map(|v| format!("{v} IS NOT NULL")).collect::<Vec<_>>().join(" AND ")),
    };
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(query(&q)?), alias: alias.clone(), sample: None })
}

/// `total`, a PIVOT's, of the rows where `only` holds: the condition is each aggregate's own, wherever it stands in the total
/// (`coalesce(sum(x), 0)`, `round(avg(x), 1)`), beside a FILTER it has. A call the engine has no function for, a user's, is the
/// aggregate where there is no other.
fn total_where(total: &Expr, only: &str) -> Result<Expr> {
    let named = |f: &Function| crate::text::object(&f.name);
    let has = |v: &FunctionArguments, is: &dyn Fn(&Function) -> bool| crate::walk::visit_expressions(v, |e| match e {
        Expr::Function(f) if is(f) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break();
    let aggregate = |f: &Function| crate::engine::own_aggregate(&named(f));
    let users = |f: &Function| !crate::engine::own_functions().contains(&named(f));
    for is in [&aggregate as &dyn Fn(&Function) -> bool, &users] {
        let (mut total, mut found) = (total.clone(), false);
        let narrowed = crate::walk::visit_expressions_mut(&mut total, |e| match e {
            Expr::Function(f) if is(f) && !has(&f.args, is) => {
                found = true;
                or_break((|| {
                    f.filter = Some(Box::new(match f.filter.take() {
                        Some(w) => expr(&format!("({}) AND {only}", Printed(&w)))?,
                        None => expr(only)?,
                    }));
                    Ok(())
                })())
            }
            _ => ControlFlow::Continue(()),
        });
        if let ControlFlow::Break(e) = narrowed {
            return Err(e);
        }
        if found {
            return Ok(total);
        }
    }
    bail!(crate::codes::coded("42803", format!("PIVOT … USING takes a total, sum(x) or round(avg(x), 1): {} adds nothing up", Printed(total))))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pivot's condition is its aggregate's, also inside another call: `coalesce(sum(x), 0) FILTER (…)` was every value's total.
    #[test]
    fn a_pivots_condition_is_its_aggregates() {
        for (total, said) in [
            ("sum(x)", "sum(x) FILTER (WHERE g = 1)"),
            ("coalesce(sum(x), 0)", "coalesce(sum(x) FILTER (WHERE g = 1), 0)"),
            ("round(sum(x) FILTER (WHERE a OR b) / count(*), 1)", "round(sum(x) FILTER (WHERE (a OR b) AND g = 1) / count(*) FILTER (WHERE g = 1), 1)"),
            ("round(my_total(x), 1)", "round(my_total(x) FILTER (WHERE g = 1), 1)"),
            ("string_agg(upper(k), ',')", "string_agg(upper(k), ',') FILTER (WHERE g = 1)"),
        ] {
            assert_eq!(crate::text::print(&total_where(&expr(total).unwrap(), "g = 1").unwrap()), said, "{total}");
        }
        let e = total_where(&expr("round(x, 1)").unwrap(), "g = 1").unwrap_err().to_string();
        assert!(e.contains("round(x, 1) adds nothing up"), "{e}");
    }

    /// DuckDB's PIVOT and UNPIVOT queries read as the standard's, their clauses in any case, wherever a query may stand, a FROM item
    /// of any kind, with a hook's form inside; and what has no words there as this module's calls.
    #[test]
    fn pivots_read_as_the_standards() {
        for (sql, wrote) in [
            ("PIVOT t ON g IN ('a', 'b') USING sum(x) AS s ORDER BY 1 LIMIT 3", "SELECT * FROM t PIVOT (sum(x) AS s FOR g IN ('a', 'b')) ORDER BY 1 LIMIT 3"),
            ("PIVOT (SELECT * FROM t) ON g", "SELECT * FROM (SELECT * FROM t) PIVOT (count(*) FOR g IN (ANY))"),
            ("PIVOT t ON g", "SELECT * FROM t PIVOT (count(*) FOR g IN (ANY))"),
            ("PIVOT s.t AS a ON g USING avg(x)", "SELECT * FROM s.t AS a PIVOT (avg(x) FOR g IN (ANY))"),
            ("PIVOT t ON g USING max(cardinality(list_filter(l, LAMBDA x: x > 1)))", "SELECT * FROM t PIVOT (max(cardinality(list_filter(l, x -> x > 1))) FOR g IN (ANY))"),
            ("pivot t on g using sum(x) as total, max(y) group by id, k order by id", "SELECT * FROM t PIVOT (sum(x) as total, max(y) FOR (g) IN (pondra_pivot_on(), pondra_pivot_by(id, k))) order by id"),
            ("PIVOT t ON a, b % 2 IN (0, 1 AS odd) USING coalesce(sum(x), 0) * 2 AS s, count(*)", "SELECT * FROM t PIVOT (pondra_pivot_total(coalesce(sum(x), 0) * 2) AS s, count(*) FOR (a, pondra_pivot_of(b % 2)) IN (pondra_pivot_on(), pondra_pivot_on(0, pondra_pivot_as(1, odd))))"),
            ("PIVOT t ON (a, b)", "SELECT * FROM t PIVOT (count(*) FOR pondra_pivot_of('(' || coalesce(CAST((a) AS VARCHAR), 'NULL') || ', ' || coalesce(CAST((b) AS VARCHAR), 'NULL') || ')') IN (ANY))"),
            ("PIVOT t ON (a, b) IN ((1, 2), (3, 4) AS s)", "SELECT * FROM t PIVOT (count(*) FOR (a, b) IN ((1, 2), (3, 4) AS s))"),
            ("PIVOT t ON a IN (1) USING sum(x) FILTER (WHERE y > 0) AS s, sum(x) + 1", "SELECT * FROM t PIVOT (sum(x) FILTER (WHERE y > 0) AS s, pondra_pivot_total(sum(x) + 1) FOR a IN (1))"),
            ("PIVOT t USING sum(x) GROUP BY g ORDER BY g", "SELECT g, sum(x) FROM t GROUP BY g ORDER BY g"),
            ("PIVOT t USING sum(x)", "SELECT sum(x) FROM t"),
            ("PIVOT a JOIN b ON a.id = b.id JOIN c USING (k) ON g", "SELECT * FROM (SELECT * FROM a JOIN b ON a.id = b.id JOIN c USING (k)) AS __pivot PIVOT (count(*) FOR g IN (ANY))"),
            ("PIVOT a, b CROSS JOIN c NATURAL JOIN d ON g", "SELECT * FROM (SELECT * FROM a, b CROSS JOIN c NATURAL JOIN d) AS __pivot PIVOT (count(*) FOR g IN (ANY))"),
            ("SELECT * FROM t PIVOT (sum(x) FOR a IN (1, 2) b IN ('x' AS y) GROUP BY id) AS p", "SELECT * FROM t PIVOT (sum(x) FOR (a, b) IN (pondra_pivot_on(1, 2), pondra_pivot_on(pondra_pivot_as('x', y)), pondra_pivot_by(id))) AS p"),
            ("WITH p AS (PIVOT t ON g) SELECT * FROM p WHERE x IN (PIVOT u ON h USING max(y))", "WITH p AS (SELECT * FROM t PIVOT (count(*) FOR g IN (ANY))) SELECT * FROM p WHERE x IN (SELECT * FROM u PIVOT (max(y) FOR h IN (ANY)))"),
            ("WITH p AS (SELECT 1) PIVOT p ON g UNION ALL PIVOT (PIVOT t ON a) ON b", "WITH p AS (SELECT 1) SELECT * FROM p PIVOT (count(*) FOR g IN (ANY)) UNION ALL SELECT * FROM (SELECT * FROM t PIVOT (count(*) FOR a IN (ANY))) PIVOT (count(*) FOR b IN (ANY))"),
            ("CREATE TABLE p AS PIVOT t ON g", "CREATE TABLE p AS SELECT * FROM t PIVOT (count(*) FOR g IN (ANY))"),
            ("PIVOT_WIDER t ON k IS NULL IN (true yes, false)", "SELECT * FROM t PIVOT (count(*) FOR pondra_pivot_of(k IS NULL) IN (true AS yes, false))"),
            ("SELECT * FROM t PIVOT (sum(x) + 1 AS s FOR g IN ('a' one, INTERVAL '1' DAY, CASE WHEN true THEN 1 END))", "SELECT * FROM t PIVOT (pondra_pivot_total(sum(x) + 1) AS s FOR g IN ('a' AS one, INTERVAL '1' DAY, CASE WHEN true THEN 1 END))"),
            ("INSERT INTO s.p PIVOT t ON g RETURNING id", "INSERT INTO s.p SELECT * FROM t PIVOT (count(*) FOR g IN (ANY)) RETURNING id"),
            ("UNPIVOT t ON a, b INTO NAME k VALUE v ORDER BY 1", "SELECT * FROM t UNPIVOT (v FOR k IN (a, b)) ORDER BY 1"),
            ("UNPIVOT t ON a, b", "SELECT * FROM t UNPIVOT (value FOR name IN (a, b))"),
            ("unpivot (SELECT * FROM t) on a, b into name \"K\" value v limit 2", "SELECT * FROM (SELECT * FROM t) UNPIVOT (v FOR \"K\" IN (a, b)) limit 2"),
            ("UNPIVOT t ON a ORDER BY 1 LIMIT 3; SELECT 1", "SELECT * FROM t UNPIVOT (value FOR name IN (a)) ORDER BY 1 LIMIT 3; SELECT 1"),
            ("UNPIVOT t ON * EXCLUDE (id), COLUMNS('q') INTO NAME k VALUE v", "SELECT * FROM t UNPIVOT (v FOR k IN (COLUMNS(* EXCLUDE (id)), COLUMNS('q')))"),
            ("UNPIVOT t ON (a, b) AS one, (c, d) INTO NAME k VALUE v, w", "SELECT * FROM t UNPIVOT ((v, w) FOR k IN ((a, b) AS one, (c, d)))"),
        ] {
            assert_eq!(crate::parsed::read(sql).unwrap(), Parser::parse_sql(&GenericDialect {}, wrote).unwrap(), "{sql}");
        }
        for (sql, said) in [
            ("PIVOT t", "PIVOT: ON names the column (PIVOT orders ON item USING sum(amount)) at Line: 1, Column: 8"),
            ("PIVOT t ON a, b IN (SELECT 1)", "lists a column's values one by one"),
            ("UNPIVOT t", "UNPIVOT: ON names the columns"),
            ("UNPIVOT t ON a INTO k v", "UNPIVOT … INTO NAME n VALUE v"),
        ] {
            let e = crate::parsed::read(sql).unwrap_err().to_string();
            assert!(e.contains(said), "{sql}: {e}");
        }
    }

    /// The aggregation a PIVOT is written as: each value of the first column with each of the next, the first slowest.
    #[test]
    fn a_pivot_is_an_aggregation() {
        let written = |sql: &str, found: Vec<Option<Vec<Column>>>| {
            let Ok([Statement::Query(q)]) = crate::parsed::read(sql).map(|s| <[Statement; 1]>::try_from(s).unwrap()) else { panic!("a query: {sql}") };
            let SetExpr::Select(select) = *q.body else { panic!("a select") };
            match &select.from[0].relation {
                t @ TableFactor::Pivot { .. } => pivot(t, found),
                t => unpivot(t, None),
            }.map(|t| crate::text::print(&t))
        };
        for (sql, wrote) in [
            ("PIVOT t ON a IN (1, 2), b IN ('x' AS y, 'z') USING sum(t.v) GROUP BY id", "(SELECT id, sum(t.v) FILTER (WHERE a = 1 AND b = 'x') AS \"1_y\", sum(t.v) FILTER (WHERE a = 1 AND b = 'z') AS \"1_z\", sum(t.v) FILTER (WHERE a = 2 AND b = 'x') AS \"2_y\", sum(t.v) FILTER (WHERE a = 2 AND b = 'z') AS \"2_z\" FROM t GROUP BY id)"),
            ("PIVOT t ON a IN (1) USING sum(v) GROUP BY t.k, lower(n), d::DATE", "(SELECT t.k, lower(n) AS \"lower(n)\", d::DATE, sum(v) FILTER (WHERE a = 1) AS \"1\" FROM t GROUP BY t.k, lower(n), d::DATE)"),
            ("PIVOT t ON t.a % 2 IN (0) USING max(v) AS m, count(*)", "(SELECT * EXCLUDE (a, v), max(v) FILTER (WHERE (t.a % 2) = 0) AS \"0_m\", count(*) FILTER (WHERE (t.a % 2) = 0) AS \"0_count(*)\" FROM t GROUP BY ALL)"),
            ("PIVOT t ON (a, b) IN ((1, 'x'), (2, 'y') AS s)", "(SELECT * EXCLUDE (a, b), count(*) FILTER (WHERE a = 1 AND b = 'x') AS \"1_x\", count(*) FILTER (WHERE a = 2 AND b = 'y') AS \"s\" FROM t GROUP BY ALL)"),
            ("PIVOT t ON d IN (DATE '2024-01-02', '2024-01-03'::DATE)", "(SELECT * EXCLUDE (d), count(*) FILTER (WHERE d = DATE '2024-01-02') AS \"2024-01-02\", count(*) FILTER (WHERE d = '2024-01-03'::DATE) AS \"2024-01-03\" FROM t GROUP BY ALL)"),
            ("SELECT * FROM t PIVOT (count(*) FOR g IN (NULL, north, -1))", "(SELECT * EXCLUDE (g), count(*) FILTER (WHERE g IS NOT DISTINCT FROM NULL) AS \"NULL\", count(*) FILTER (WHERE g = 'north') AS \"north\", count(*) FILTER (WHERE g = -1) AS \"-1\" FROM t GROUP BY ALL)"),
            ("UNPIVOT t ON (a, b) AS one, (c, t.d) INTO NAME k VALUE v, w", "(SELECT * FROM (SELECT * EXCLUDE (a, b, c, d), unnest(['one', 'c_d']) AS k, unnest([a, c]) AS v, unnest([b, t.d]) AS w FROM t) AS __unpivot WHERE v IS NOT NULL AND w IS NOT NULL)"),
            ("SELECT * FROM t UNPIVOT INCLUDE NULLS (v FOR k IN (a + 1, b))", "(SELECT * EXCLUDE (a, b), unnest(['a', 'b']) AS k, unnest([a + 1, b]) AS v FROM t)"),
        ] {
            assert_eq!(written(sql, vec![]).unwrap(), wrote, "{sql}");
        }
        // (the values the data has, by their texts where a text isn't read back as its value; and none)
        let found = |sql_type: &str, names: &[&str]| vec![Some(names.iter().map(|n| Column { table: None, name: n.to_string(), numeric: false, sql_type: sql_type.into(), nullable: true, fields: vec![] }).collect())];
        for (found, wrote) in [
            (found("", &["1"]), "(SELECT * EXCLUDE (g), count(*) FILTER (WHERE g = '1') AS \"1\" FROM t GROUP BY ALL)"),
            (found("VARCHAR", &["[a, b]"]), "(SELECT * EXCLUDE (g), count(*) FILTER (WHERE CAST(g AS VARCHAR) = '[a, b]') AS \"[a, b]\" FROM t GROUP BY ALL)"),
            (found("", &[]), "(SELECT * EXCLUDE (g) FROM t GROUP BY ALL)"),
        ] {
            assert_eq!(written("PIVOT t ON g", found).unwrap(), wrote);
        }
        let many: Vec<String> = (0..5_001).map(|i| i.to_string()).collect();
        let e = written("PIVOT t ON g USING sum(x), max(x)", found("", &many.iter().map(String::as_str).collect::<Vec<_>>())).unwrap_err().to_string();
        assert!(e.contains("PIVOT makes more than 10000 columns"), "{e}");
        for (sql, said) in [
            ("PIVOT t ON a IN (1) GROUP BY 2", "PIVOT … GROUP BY names columns: 2 is none"),
            ("PIVOT t ON (a, b) IN (1)", "each value is a row of 2"),
            ("UNPIVOT t ON a + b", "is of more than one column"),
            ("UNPIVOT t ON (a, b), c INTO NAME k VALUE v, w", "names 1 columns for 2 values"),
        ] {
            let e = written(sql, vec![]).unwrap_err().to_string();
            assert!(e.contains(said), "{sql}: {e}");
        }
    }
}
