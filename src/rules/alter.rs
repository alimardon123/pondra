//! What an ALTER TABLE asks of a table's columns, and the words its refusals say: a node changes its catalog entry
//! (`ddl::alter_column`, `write::alter_spec`), reading the statement and naming its faults here. Every form is a node's
//! member (a page too, ADR-072), so every form says the same thing.
use crate::text::ident;
use datafusion::sql::sqlparser::{ast, tokenizer::Span};
use std::ops::ControlFlow;

/// Is `e` NULL, through parentheses and casts? `DEFAULT NULL` is no default.
pub fn is_null(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Value(v) => matches!(v.value, ast::Value::Null),
        ast::Expr::Nested(e) | ast::Expr::Cast { expr: e, .. } => is_null(e),
        _ => false,
    }
}

/// Does an ADD COLUMN owe the rows already there a value: NOT NULL, a DEFAULT that isn't NULL, or an identity? A file reads
/// as NULL in a column that came after it, so such a one is another statement than one that says its type alone (ADR-090).
pub fn fills_existing(c: &ast::ColumnDef) -> bool {
    let owes = c.options.iter().any(|o| match &o.option {
        ast::ColumnOption::NotNull => true,
        ast::ColumnOption::Default(e) => !is_null(e),
        _ => false,
    });
    owes || !matches!(super::create::identity_of(c), Ok(None))
}

/// What an ADD COLUMN declares that a column added to a table doesn't take: a CHECK, a key, UNIQUE, a reference, a
/// collation. None when it declares none of them: its type, NULL or NOT NULL, a DEFAULT, an identity.
pub fn beside_type(c: &ast::ColumnDef) -> Option<String> {
    let taken = |o: &ast::ColumnOption| matches!(o, ast::ColumnOption::Null | ast::ColumnOption::NotNull | ast::ColumnOption::Default(_)) || matches!(super::create::counted(&c.name, o), Ok(Some(_)));
    c.options.iter().find(|o| !taken(&o.option)).map(|o| o.option.to_string())
}

/// The refusal of an ADD COLUMN that declares `what`, which one doesn't take (`beside_type`).
pub fn not_alone(table: &str, column: &str, what: &str) -> String {
    format!("ALTER TABLE {table} ADD COLUMN {column} … {what}: a column added to a table takes its type, NOT NULL, a DEFAULT or an identity, no constraint (add it, then ALTER TABLE {table} ADD CONSTRAINT …)")
}

/// A column added, or renamed, under a name the table has.
pub fn has_column(table: &str, column: &str) -> String { format!("{table} already has a column {column}") }

/// A column dropped or renamed that the table doesn't have.
pub fn no_column(table: &str, column: &str) -> String { format!("{table} has no column {column}") }

/// A drop of a column the table is laid out by: its key (`role` "key"), or a node's partition, TTL or order column.
pub fn stays(table: &str, column: &str, role: &str) -> String { format!("{column} is {table}'s {role} column: it stays") }

/// A drop of the table's last column.
pub fn last_column(table: &str, column: &str) -> String { format!("{column} is {table}'s last column (DROP TABLE {table})") }

/// A column renamed, dropped or retyped while `readers` (`view v`, …) name the table's columns, with Postgres's code for a
/// column a view uses: 2BP01 for a drop, 0A000 for a rename or a type.
pub fn used_by(table: &str, readers: &[String], drop: bool) -> anyhow::Error {
    let words = match readers {
        [one] => format!("{table} is used by {one}, which names its columns: drop it first"),
        _ => format!("{table} is used by {}, which name its columns: drop them first", readers.join(", ")),
    };
    coded_for(drop, words)
}

/// A DROP of a column that the row filters of grants read (`labels`: `users::columns_followed`'s), refused: revoke them first.
pub fn filtered_by(table: &str, column: &str, labels: &[String]) -> anyhow::Error {
    let them = if labels.len() == 1 { "it" } else { "them" };
    coded_for(true, format!("{column} of {table} is read by {}: revoke {them} first", labels.join(", ")))
}

/// A RENAME or DROP of a column that grants name, in a transaction (which keeps none of the grants' changes): outside one.
pub fn named_by_grants(table: &str, column: &str, drop: bool) -> anyhow::Error {
    coded_for(drop, format!("{column} of {table} is named by grants on it: alter it outside a transaction"))
}

/// The refusal's code for a DROP (2BP01) or a RENAME (0A000).
fn coded_for(drop: bool, words: String) -> anyhow::Error { crate::codes::coded(if drop { "2BP01" } else { "0A000" }, words) }

/// A name as an identifier, as users type it: bare when it is (`remark`), quoted otherwise (the name as it is, whatever its case).
pub(crate) fn ident_for(name: &str) -> ast::Ident { if crate::objects::ident(name) == name { ast::Ident::new(name) } else { ast::Ident::with_quote('"', name) } }

/// The column `from` named `to` wherever `node` (a CHECK's condition, a whole CREATE TABLE) names it in an expression: a
/// CHECK's condition, and a key's or a UNIQUE's columns, which sqlparser holds as expressions. A column's own definition
/// names it apart (`ColumnDef::name`), so a caller renames that one itself.
pub fn rename_column_in<V: ast::VisitMut>(node: &mut V, from: &str, to: &str) {
    let _ = crate::walk::visit_expressions_mut(node, |x| {
        let named = match x {
            ast::Expr::Identifier(i) => Some(i),
            ast::Expr::CompoundIdentifier(parts) => parts.last_mut(),
            _ => None,
        };
        if let Some(i) = named.filter(|i| ident(i) == from) {
            *i = ident_for(to);
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Whether `node` (a CHECK's condition, a UNIQUE's columns) names the column `column` in an expression.
pub fn names_column<V: ast::Visit>(node: &V, column: &str) -> bool {
    crate::walk::visit_expressions(node, |x| match x {
        ast::Expr::Identifier(i) if ident(i) == column => ControlFlow::Break(()),
        ast::Expr::CompoundIdentifier(parts) if parts.last().is_some_and(|i| ident(i) == column) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// A CHECK's condition once its column `from` is named `to` (`RENAME COLUMN`), as Postgres's checks follow a rename: the
/// condition keeps reading the column it read. A condition that doesn't parse is left as it is.
pub fn check_renamed(condition: &str, from: &str, to: &str) -> String {
    let Some(mut e) = condition_of(condition) else { return condition.to_string() };
    rename_column_in(&mut e, from, to);
    crate::text::print(&e)
}

/// A CHECK's condition by the stored names of its columns (`columns`: SQL's name and the stored one), marked, as no column of SQL's
/// is named: two entries of a table hold one condition where it comes out the same, whatever each calls its columns.
pub fn check_by_stored<'a>(condition: &str, columns: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let Some(mut e) = condition_of(condition) else { return condition.to_string() };
    columns.for_each(|(name, stored)| rename_column_in(&mut e, name, &format!("\u{1}{stored}")));
    crate::text::print(&e)
}

/// Whether a CHECK's condition reads the column `column`: a drop of the column takes the check with it, as in Postgres.
pub fn check_reads(condition: &str, column: &str) -> bool { condition_of(condition).is_some_and(|e| names_column(&e, column)) }

/// A CHECK's condition, read back from its text: the whole text, or None.
fn condition_of(text: &str) -> Option<ast::Expr> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(text).ok()?;
    let condition = crate::parsed::next_expression(&mut parser).ok()?;
    (parser.peek_token().token == Token::EOF).then_some(condition) // (an expression is read up to where it ends: the rest must be nothing)
}

/// Does this query read some table's columns as the table has them: a `*` (`t.*`, `* EXCLUDE …`) or DuckDB's `COLUMNS(…)`,
/// whose columns come in the table's order, or a NATURAL join, which is on every column its sides share (`natural`)? Read
/// by its tokens, so any of Pondra's statements is read, and a `*` that multiplies or counts (`count(*)`) is not one. A
/// table's column moved (`ALTER COLUMN c AFTER b`) or added would change what such a query gives.
pub fn by_position(sql: &str) -> bool {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(tokens) = crate::text::tokens(sql) else { return true }; // (unread: taken as one)
    let tokens = tokens.solid_refs();
    (0..tokens.len()).any(|i| match tokens[i] {
        Token::Mul => i == 0 || matches!(tokens[i - 1], Token::Comma | Token::Period) || ["SELECT", "DISTINCT", "ALL"].iter().any(|w| word(tokens.get(i - 1), w)),
        Token::Word(_) => word(tokens.get(i), "COLUMNS") && tokens.get(i + 1) == Some(&&Token::LParen),
        _ => false,
    }) || natural_at(&tokens)
}

/// Does this query join two tables on every column they share (`NATURAL JOIN`)? A column added to one of them that the
/// other has too would be joined on as well.
pub fn natural(sql: &str) -> bool { crate::text::tokens(sql).is_some_and(|t| natural_at(&t.solid_refs())) }

fn natural_at(tokens: &[&datafusion::sql::sqlparser::tokenizer::Token]) -> bool {
    tokens.windows(2).any(|t| word(Some(&t[0]), "NATURAL") && ["JOIN", "INNER", "LEFT", "RIGHT", "FULL"].iter().any(|w| word(Some(&t[1]), w)))
}

/// Is this token the word `w`, unquoted?
fn word(t: Option<&&datafusion::sql::sqlparser::tokenizer::Token>, w: &str) -> bool {
    matches!(t, Some(datafusion::sql::sqlparser::tokenizer::Token::Word(x)) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w))
}

/// Whether SQL text `sql` (a view's) may read column `column` of a table it reads: it won't parse (we can't tell), reads
/// columns by position or takes them all (`by_position`, and what that misses: a wildcard select item under DISTINCT ON,
/// a join's NATURAL, a table alias with a column list `AS x(a, b)`, PIVOT or UNPIVOT, `TABLE t`), names it in a join's
/// `USING (…)`, or names it as an identifier or as any part of a compound one (`t.a`, a struct's `a.f`). A name another
/// table's column has too counts: cautious, so an ALTER is refused rather than a view broken.
pub fn reads_column(sql: &str, column: &str) -> bool {
    let Ok(statements) = crate::parsed::once(sql) else { return true };
    by_position(sql) || statements.iter().any(|s| crate::walk::visit(s, &mut Reads { column }).is_break())
}

/// What `reads_column` looks for in a parsed statement: the column's name, as SQL resolves the names it is given.
struct Reads<'a> {
    column: &'a str,
}

impl Reads<'_> {
    /// Whether a join's constraint names the column: NATURAL, or a USING list that has it.
    fn joins(&self, joins: &[ast::Join]) -> bool {
        joins.iter().any(|j| match join_constraint(&j.join_operator) {
            Some(ast::JoinConstraint::Natural) => true,
            Some(ast::JoinConstraint::Using(names)) => names.iter().any(|n| n.0.iter().any(|p| p.as_ident().is_some_and(|i| ident(i) == self.column))),
            _ => false,
        })
    }
}

/// The constraint a join holds, if its kind holds one (a CROSS APPLY holds none).
fn join_constraint(op: &ast::JoinOperator) -> Option<&ast::JoinConstraint> {
    use ast::JoinOperator::*;
    match op {
        Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | Semi(c) | LeftSemi(c)
        | RightSemi(c) | Anti(c) | LeftAnti(c) | RightAnti(c) | StraightJoin(c) => Some(c),
        AsOf { constraint, .. } => Some(constraint),
        CrossApply | OuterApply | ArrayJoin | LeftArrayJoin | InnerArrayJoin => None,
    }
}

impl ast::Visitor for Reads<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        stop(matches!(*query.body, ast::SetExpr::Table(_))) // (TABLE t: every column)
    }

    fn pre_visit_select(&mut self, select: &ast::Select) -> ControlFlow<()> {
        let wildcard = select.projection.iter().any(|i| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)));
        stop(wildcard || select.from.iter().any(|t| self.joins(&t.joins)))
    }

    fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
        let names = match factor {
            ast::TableFactor::Table { alias, .. } => alias.as_ref().is_some_and(|a| !a.columns.is_empty()),
            ast::TableFactor::Pivot { .. } | ast::TableFactor::Unpivot { .. } => true,
            ast::TableFactor::NestedJoin { table_with_joins, .. } => self.joins(&table_with_joins.joins),
            _ => false,
        };
        stop(names)
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        let names = match expr {
            ast::Expr::Identifier(i) => ident(i) == self.column,
            ast::Expr::CompoundIdentifier(parts) => parts.iter().any(|p| ident(p) == self.column),
            _ => false,
        };
        stop(names)
    }
}

/// `Break` when `hit`: a walk for `reads_column` ends at its first hit.
fn stop(hit: bool) -> ControlFlow<()> {
    if hit { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
}

/// A view's query `sql` once column `from` of the table `is` names (`is(name)`: a relation name as written, true for the
/// renamed table) is renamed `to`, as written: each reference changed where it stands, comments, spacing and the rest kept.
/// A select item that is the bare column (`c`, `t.c`) keeps its output name (`to AS from`), so the view's columns stay.
/// Some(sql) unchanged where it names neither. None where it can't tell, so the RENAME refuses: a query that isn't one
/// SELECT of plain tables (a subquery, a CTE, a set operation, UNNEST or a table function, LATERAL, a nested join), a join
/// that is NATURAL or USING either name, `by_position`, a wildcard item, an unqualified `to` anywhere or `q.to` on the
/// renamed table, an unqualified `from` while FROM holds another relation too, `from` in a struct's field (`c.f`), a field
/// access chain or a lambda naming it, a function with no parentheses named `from`, an alias of `from` or `to` on anything
/// but the column `from` (ORDER BY resolves aliases first), and an unnamed item naming `from` that isn't the bare column
/// (`upper(c)`: its output name would change).
pub fn column_renamed(sql: &str, is: &dyn Fn(&str) -> bool, from: &str, to: &str) -> Option<String> {
    let statements = crate::parsed::once(sql).ok()?;
    let [ast::Statement::Query(q)] = statements.as_slice() else { return None };
    let ast::SetExpr::Select(s) = q.body.as_ref() else { return None };
    let mut queries = Queries(0);
    let _ = crate::walk::visit(&statements[0], &mut queries);
    if queries.0 != 1 || by_position(sql) || s.projection.iter().any(|i| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..))) {
        return None;
    }
    // (the FROM relations' names: the renamed table's (its alias, else its name's suffixes: `t`, `s.t`, …) and the others')
    let (mut targets, mut others, mut relations) = (Vec::new(), Vec::new(), 0);
    for t in &s.from {
        for j in &t.joins {
            match join_constraint(&j.join_operator) {
                Some(ast::JoinConstraint::Natural) => return None,
                Some(ast::JoinConstraint::Using(names)) if names.iter().any(|n| n.0.iter().any(|p| p.as_ident().is_some_and(|i| ident(i) == from || ident(i) == to))) => return None,
                _ => {}
            }
        }
        for f in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            let ast::TableFactor::Table { name, alias, args: None, .. } = f else { return None };
            if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
                return None;
            }
            let names: Vec<String> = match alias {
                Some(a) => vec![ident(&a.name)],
                None => {
                    let parts = name.0.iter().map(|p| p.as_ident().map(ident)).collect::<Option<Vec<_>>>()?;
                    (0..parts.len()).map(|i| parts[i..].join(".")).collect()
                }
            };
            relations += 1;
            if is(&crate::text::object(name)) { targets.extend(names) } else { others.extend(names) }
        }
    }
    if targets.is_empty() {
        return Some(sql.to_string()); // (it reads no table `is` names, and no query but this one does)
    }
    // (an unnamed item that is the bare column keeps its output name: `c2 AS c`; one naming it otherwise would change it)
    let mut bare = Vec::new();
    for item in &s.projection {
        match item {
            ast::SelectItem::UnnamedExpr(e) => match bare_column(e, from) {
                Some(column) => bare.push(column.span),
                None if names_any(e, from) => return None,
                None => {}
            },
            ast::SelectItem::ExprWithAlias { expr, alias } if [from, to].contains(&ident(alias).as_str()) && bare_column(expr, from).is_none() => return None,
            ast::SelectItem::ExprWithAlias { .. } => {}
            _ => return None,
        }
    }
    let mut rename = Rename { from, to, targets: &targets, others: &others, relations, bare: &bare, edits: Vec::new() };
    if crate::walk::visit(&statements[0], &mut rename).is_break() {
        return None;
    }
    let at = crate::text::Offsets::of(sql);
    let edits = rename.edits.into_iter().map(|(span, with)| at.range(span).map(|(a, b)| (a, b, with))).collect::<Option<Vec<_>>>()?;
    crate::text::spliced(sql, edits)
}

/// `sql` (a query) with the relations that move rewritten to their new stored names: each table factor naming one, at any
/// depth, and each qualifier that names an unaliased one (`t` of `t.c`, `s.t` of `s.t.c`, `t` of `t.*`). `to(name as written)`
/// gives the new stored name of a relation that moves (`t`, `public.t`, `"memory"."public"."t"` as written), None for one that
/// stays. A schema that stays changes only the last part of a name as written (`"lake"."public".` stays as written); a schema
/// that changes writes the whole name. None where it can't tell: an alias or CTE named as a moved relation, a query already
/// using the new name (as a relation, an alias, a CTE or the first part of a compound name: an outer one would be captured),
/// a table function that moves, or a text that isn't one query.
pub fn relations_renamed(sql: &str, to: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    let statements = crate::parsed::once(sql).ok()?;
    let [ast::Statement::Query(_)] = statements.as_slice() else { return None };
    let mut facts = Facts { to, moves: vec![], aliases: vec![], used: vec![], compounds: vec![], unsure: false };
    let _ = crate::walk::visit(&statements[0], &mut facts);
    if facts.unsure {
        return None;
    }
    if facts.moves.is_empty() {
        return Some(sql.to_string());
    }
    // (one that changes its schema alone keeps its last part, and a qualifier of it is then written whole: `s.t.c`)
    let taken = |m: &Move| {
        let (old, (schema, new)) = (m.parts.last().map(ident), crate::text::split(&m.new));
        // (nor may an alias be the new schema's name: `s.t.c` is a field of `x AS s`'s column `t` before it is a column of `s.t`)
        let in_schema = !m.aliased && schema != m.schema() && facts.aliases.iter().any(|a| a == schema);
        in_schema || facts.aliases.iter().any(|a| Some(a) == old.as_ref()) || old.as_deref() != Some(new) && facts.used.iter().any(|u| u == new)
    };
    if facts.moves.iter().any(taken) {
        return None;
    }
    let at = crate::text::Offsets::of(sql);
    let mut edits = vec![];
    for m in &facts.moves {
        edits.push(renamed_part(&at, &m.parts, m)?);
    }
    // (a qualifier names the longest prefix of its name that an unaliased relation that moves ends with)
    for (parts, longest) in &facts.compounds {
        let prefix = (1..=*longest).rev().find_map(|k| facts.moves.iter().find(|m| !m.aliased && ends_with(&m.parts, &parts[..k])).map(|m| (k, m)));
        if let Some((k, m)) = prefix {
            edits.push(renamed_part(&at, &parts[..k], m)?);
        }
    }
    crate::text::spliced(sql, edits)
}

/// A relation that moves, as its factor names it: its parts, whether it is aliased, and its new stored name.
struct Move {
    parts: Vec<ast::Ident>,
    aliased: bool,
    new: String,
}

impl Move {
    /// Its schema as written: `public` for a bare name.
    fn schema(&self) -> String {
        match self.parts.len() {
            1 => crate::text::PUBLIC.to_string(),
            n => ident(&self.parts[n - 2]),
        }
    }
}

/// What `relations_renamed` walks a query for: its moving relations, every alias and CTE name (`aliases`, and with the other
/// names a query uses, `used`), each compound name's parts with how many leading parts may be a qualifier, and whether it
/// can't tell (`unsure`).
struct Facts<'a> {
    to: &'a dyn Fn(&str) -> Option<String>,
    moves: Vec<Move>,
    aliases: Vec<String>,
    used: Vec<String>,
    compounds: Vec<(Vec<ast::Ident>, usize)>,
    unsure: bool,
}

impl Facts<'_> {
    fn qualifier(&mut self, name: &ast::ObjectName, longest: usize) {
        match idents(name) {
            Some(parts) => {
                self.used.extend(parts.first().map(ident));
                self.compounds.push((parts, longest));
            }
            None => self.unsure = true,
        }
    }
}

impl ast::Visitor for Facts<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            self.aliases.push(ident(&cte.alias.name));
            self.used.push(ident(&cte.alias.name));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
        for item in &s.projection {
            if let ast::SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(name), _) = item {
                let n = idents(name).map_or(0, |p| p.len());
                self.qualifier(name, n);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
        match e {
            ast::Expr::CompoundIdentifier(parts) => self.compounds.push((parts.clone(), parts.len().saturating_sub(1))),
            ast::Expr::QualifiedWildcard(name, _) => {
                let n = idents(name).map_or(0, |p| p.len());
                self.qualifier(name, n);
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &ast::TableFactor) -> ControlFlow<()> {
        match f {
            ast::TableFactor::Table { name, alias, args, .. } => {
                if let Some(a) = alias {
                    self.aliases.push(ident(&a.name));
                    self.used.push(ident(&a.name));
                }
                let Some(parts) = idents(name) else {
                    self.unsure = true;
                    return ControlFlow::Continue(());
                };
                self.used.extend(parts.last().map(ident));
                if let Some(new) = (self.to)(&crate::text::object(name)) {
                    self.unsure |= args.is_some(); // (a table function of the name that moves)
                    self.moves.push(Move { parts, aliased: alias.is_some(), new });
                }
            }
            ast::TableFactor::Derived { alias: Some(a), .. } => {
                self.aliases.push(ident(&a.name));
                self.used.push(ident(&a.name));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// A name's parts as identifiers, None for a part that is a function (a dialect's).
fn idents(n: &ast::ObjectName) -> Option<Vec<ast::Ident>> { n.0.iter().map(|p| p.as_ident().cloned()).collect() }

/// Does `whole` end with the parts `part`?
fn ends_with(whole: &[ast::Ident], part: &[ast::Ident]) -> bool {
    whole.len() >= part.len() && whole[whole.len() - part.len()..].iter().zip(part).all(|(a, b)| ident(a) == ident(b))
}

/// The edit that makes the name `parts` (as written: a table's, or a qualifier's) name `m`'s new name: its last part where the
/// schema stays, else the whole name.
fn renamed_part(at: &crate::text::Offsets<'_>, parts: &[ast::Ident], m: &Move) -> Option<(usize, usize, String)> {
    let (schema, table) = crate::text::split(&m.new);
    let (first, last) = (parts.first()?.span, parts.last()?.span);
    if schema == m.schema() {
        let (a, b) = at.range(last)?;
        return Some((a, b, crate::objects::ident(table)));
    }
    let ((a, _), (_, b)) = (at.range(first)?, at.range(last)?);
    Some((a, b, format!("{}.{}", crate::objects::ident(schema), crate::objects::ident(table))))
}

/// A RENAME of `name` (a table, or a view) that a view or a materialized view or streaming task reads by name in a way the rename
/// can't rewrite (`labels`: the readers): refused, 0A000.
pub fn renamed_by_views(name: &str, labels: &[String]) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{} reads {name} by name in a way the rename can't rewrite: change or drop it first", labels.join(", ")))
}

/// The column `column` of an expression that is it bare: `c`, or `q.c` whose qualifier doesn't name it (`c.f` is a field).
fn bare_column<'e>(e: &'e ast::Expr, column: &str) -> Option<&'e ast::Ident> {
    match e {
        ast::Expr::Identifier(i) if ident(i) == column => Some(i),
        ast::Expr::CompoundIdentifier(parts) => {
            let (last, qualifier) = parts.split_last()?;
            (ident(last) == column && !qualifier.iter().any(|p| ident(p) == column)).then_some(last)
        }
        _ => None,
    }
}

/// Whether `e` names `column` anywhere: as an identifier, or as any part of a compound name.
fn names_any(e: &ast::Expr, column: &str) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        ast::Expr::Identifier(i) if ident(i) == column => ControlFlow::Break(()),
        ast::Expr::CompoundIdentifier(parts) if parts.iter().any(|p| ident(p) == column) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// How many queries a statement holds: the one it is, and each subquery and CTE in it.
struct Queries(usize);

impl ast::Visitor for Queries {
    type Break = ();

    fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        self.0 += 1;
        ControlFlow::Continue(())
    }
}

/// What `column_renamed` changes in one query, found by a walk of it: each reference to the column as its span and its
/// new text, and a break where it can't tell.
struct Rename<'a> {
    from: &'a str,
    to: &'a str,
    /// The names the renamed table goes by in the query, and the other FROM relations' names.
    targets: &'a [String],
    others: &'a [String],
    relations: usize,
    /// The spans of the bare columns of unnamed items (`c` of `SELECT c`): renamed as `to AS from`.
    bare: &'a [Span],
    edits: Vec<(Span, String)>,
}

impl Rename<'_> {
    fn rename(&mut self, at: Span) {
        let with = match self.bare.contains(&at) {
            true => format!("{} AS {}", crate::objects::ident(self.to), crate::objects::ident(self.from)),
            false => crate::objects::ident(self.to),
        };
        self.edits.push((at, with));
    }
}

impl ast::Visitor for Rename<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        let refuse = match expr {
            ast::Expr::Identifier(i) => return self.plain(i),
            ast::Expr::CompoundIdentifier(parts) => return self.qualified(parts),
            ast::Expr::Function(f) => matches!(f.args, ast::FunctionArguments::None) && crate::text::object(&f.name) == self.from,
            ast::Expr::Lambda(_) => true,
            ast::Expr::CompoundFieldAccess { .. } => names_any(expr, self.from),
            _ => false,
        };
        stop(refuse)
    }
}

impl Rename<'_> {
    /// An unqualified name: `to` can't be told from the column, and `from` is the column only with one relation in FROM.
    fn plain(&mut self, i: &ast::Ident) -> ControlFlow<()> {
        let name = ident(i);
        if name == self.to {
            return ControlFlow::Break(());
        }
        if name == self.from {
            if self.relations != 1 {
                return ControlFlow::Break(());
            }
            self.rename(i.span);
        }
        ControlFlow::Continue(())
    }

    /// A name `q.c` (or `s.t.c`, a struct's `c.f` among them): the column when its qualifier names the renamed table.
    fn qualified(&mut self, parts: &[ast::Ident]) -> ControlFlow<()> {
        let Some((last, qualifier)) = parts.split_last() else { return ControlFlow::Continue(()) };
        if qualifier.iter().any(|p| ident(p) == self.from) {
            return ControlFlow::Break(()); // (a struct's field, or a field of one)
        }
        let qualifier = qualifier.iter().map(ident).collect::<Vec<_>>().join(".");
        let (target, other) = (self.targets.contains(&qualifier), self.others.contains(&qualifier));
        let name = ident(last);
        if name == self.to && target {
            return ControlFlow::Break(()); // (the renamed table's new name is its own already)
        }
        if name != self.from {
            return ControlFlow::Continue(());
        }
        match (target, other) {
            (true, false) => self.rename(last.span),
            (false, true) => {} // (another relation's column)
            _ => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(())
    }
}

/// Why `column` of view `name` (`kind`: VIEW or MATERIALIZED VIEW) can't move in its query, and the way that always
/// works: the view made again with its columns listed in the order wanted.
pub fn cant_move(name: &str, column: &str, why: &str, kind: &str) -> anyhow::Error {
    let again = if kind == "VIEW" { "" } else { " (its rows worked out again)" };
    crate::codes::coded("0A000", format!("{column} can't move in {name}'s query: {why}. CREATE OR REPLACE {kind} {name} AS … with its columns in the order you want{again}"))
}

/// `sql` (a query) with each table it reads that `is` names, in a subquery too, read as `columns`, in their order: `FROM t
/// AS u` becomes `FROM (SELECT c1, c2, … FROM t) AS u`. Its `*`, `u.*`, EXCLUDE and COLUMNS(…) then list t's columns in that
/// order whatever order t lists them in later, and nothing else about the query changes: its names and what it reads are the
/// same. What reads t by position and keeps what it read stays as it was so while t's columns move (`ddl::keep_readers`).
/// A table read so already is left as it is. None: nothing to change, or `sql` doesn't read back.
pub fn frozen(sql: &str, is: &dyn Fn(&str) -> bool, columns: &[String]) -> Option<String> {
    struct Listed<'a> {
        is: &'a dyn Fn(&str) -> bool,
        list: String,
        /// Whether what is walked is a table read as its columns were (`read_so`).
        read: bool,
        changed: bool,
    }
    impl Listed<'_> {
        /// `(SELECT a, b, … FROM t) AS u`, t one `is` names: a table read as its columns were (by `frozen` before).
        fn read_so(&self, f: &ast::TableFactor) -> bool {
            let ast::TableFactor::Derived { subquery: q, .. } = f else { return false };
            let ast::SetExpr::Select(s) = q.body.as_ref() else { return false };
            let named = s.projection.iter().all(|i| matches!(i, ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(_))));
            named && s.selection.is_none() && matches!(s.from.as_slice(), [ast::TableWithJoins { relation: ast::TableFactor::Table { name, .. }, joins }] if joins.is_empty() && (self.is)(&crate::text::object(name)))
        }
        /// What reads the table `f` as its columns are listed, None for anything else than such a table.
        fn listed(&self, f: &ast::TableFactor) -> Option<ast::TableFactor> {
            let ast::TableFactor::Table { name, alias, args: None, version: None, sample: None, .. } = f else { return None };
            if !(self.is)(&crate::text::object(name)) {
                return None;
            }
            let q = crate::parsed::query(&format!("SELECT * FROM (SELECT {} FROM {name}) AS t", self.list)).ok()?;
            let ast::SetExpr::Select(mut s) = *q.body else { return None };
            let mut t = s.from.pop()?;
            // (its own alias, with any names for its columns; else the table's own name, as its columns are known by)
            let ast::TableFactor::Derived { alias: Some(a), .. } = &mut t.relation else { return None };
            match alias {
                Some(was) => (a.name, a.columns) = (was.name.clone(), was.columns.clone()),
                None => a.name = name.0.last()?.as_ident()?.clone(),
            }
            Some(t.relation)
        }
    }
    impl ast::VisitorMut for Listed<'_> {
        type Break = ();
        fn pre_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
            self.read |= self.read_so(f);
            ControlFlow::Continue(())
        }
        // (after what is in it, so that a table put in isn't walked again)
        fn post_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
            if self.read {
                self.read = !self.read_so(f);
            } else if let Some(t) = self.listed(f) {
                (*f, self.changed) = (t, true);
            }
            ControlFlow::Continue(())
        }
    }
    let mut q = crate::parsed::query(sql).ok()?;
    let mut listed = Listed { is, list: columns.iter().map(|c| crate::objects::ident(c)).collect::<Vec<_>>().join(", "), read: false, changed: false };
    let _ = crate::walk::visit_mut(&mut q, &mut listed);
    listed.changed.then(|| crate::text::print(&q))
}

/// `sql` (a query) with `extra` left out of each `*` of its own select list (`* EXCLUDE (…)`, joined to one it has): the
/// columns added to what a materialized view made with a `*` reads, which it hasn't, so that SHOW CREATE makes the same
/// view again (`ddl::keep_readers`, which proves it). None: no `*` there, or `sql` doesn't read back.
pub fn excluding(sql: &str, extra: &[String]) -> Option<String> {
    let mut q = crate::parsed::query(sql).ok()?;
    let mut changed = false;
    body(&mut q.body, extra, &mut changed);
    return changed.then(|| crate::text::print(&q));

    fn body(b: &mut ast::SetExpr, extra: &[String], changed: &mut bool) {
        match b {
            ast::SetExpr::Select(s) => {
                for item in &mut s.projection {
                    let (ast::SelectItem::Wildcard(o) | ast::SelectItem::QualifiedWildcard(_, o)) = item else { continue };
                    let mut out = match o.opt_exclude.take() {
                        Some(ast::ExcludeSelectItem::Single(n)) => vec![n],
                        Some(ast::ExcludeSelectItem::Multiple(n)) => n,
                        None => vec![],
                    };
                    out.extend(extra.iter().map(|c| ast::ObjectName::from(vec![ident_for(c)])));
                    o.opt_exclude = Some(ast::ExcludeSelectItem::Multiple(out));
                    *changed = true;
                }
            }
            ast::SetExpr::Query(q) => body(&mut q.body, extra, changed),
            ast::SetExpr::SetOperation { left, right, .. } => {
                body(left, extra, changed);
                body(right, extra, changed);
            }
            _ => {}
        }
    }
}

/// A view's query with its outputs in a new order (`ALTER VIEW v ALTER COLUMN c AFTER b`): `order[i]` is the place, in
/// the outputs as they are, of the one that comes `i`-th. Each SELECT list is put in that order (every branch of a
/// UNION, INTERSECT or EXCEPT, and every row of a VALUES, so their columns still pair up), and what names an output by
/// its place follows it (`ORDER BY 2`, `GROUP BY 1`); a `SELECT *` of one subquery moves that subquery's outputs and its
/// alias's names. Nothing else in the query changes. Err: why this query can't be moved so (its outputs come from a
/// table's `*`, a branch matched BY NAME, an ORDER BY ALL, …), for the caller to say with the way round it. The caller
/// proves the result (`ddl::place_view_column`: it plans to the same columns, in the new order).
pub fn moved(sql: &str, order: &[usize]) -> Result<String, String> {
    let mut q = crate::parsed::query(sql).map_err(|e| format!("its query doesn't read back ({e})"))?;
    query(&mut q, order)?;
    return Ok(crate::text::print(&q));

    fn query(q: &mut ast::Query, order: &[usize]) -> Result<(), String> {
        body(&mut q.body, order)?;
        // (`ORDER BY ALL` is read as a column `all` here, and made positions as the query runs: `friendly::order_by_all`)
        let all = |e: &ast::Expr| matches!(e, ast::Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("all"));
        match q.order_by.as_mut().map(|o| &mut o.kind) {
            Some(ast::OrderByKind::All(_)) => Err("its ORDER BY ALL sorts by the columns in their order: write them out (ORDER BY a, b, …)".into()),
            Some(ast::OrderByKind::Expressions(by)) if matches!(by.as_slice(), [b] if all(&b.expr)) => Err("its ORDER BY ALL sorts by the columns in their order: write them out (ORDER BY a, b, …)".into()),
            Some(ast::OrderByKind::Expressions(by)) => by.iter_mut().try_for_each(|b| place(&mut b.expr, order)),
            None => Ok(()),
        }
    }
    fn body(b: &mut ast::SetExpr, order: &[usize]) -> Result<(), String> {
        use ast::SetQuantifier as Q;
        match b {
            ast::SetExpr::Select(s) => select(s, order),
            ast::SetExpr::Query(q) => query(q, order),
            ast::SetExpr::SetOperation { set_quantifier: Q::ByName | Q::AllByName | Q::DistinctByName, .. } => Err("its branches are matched BY NAME, in the first one's order".into()),
            ast::SetExpr::SetOperation { left, right, .. } => body(left, order).and_then(|_| body(right, order)),
            ast::SetExpr::Values(v) => v.rows.iter_mut().try_for_each(|r| put(&mut r.content, order)),
            _ => Err("its query isn't a SELECT".into()),
        }
    }
    fn select(s: &mut ast::Select, order: &[usize]) -> Result<(), String> {
        let star = |i: &ast::SelectItem| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..));
        if s.exclude.is_some() || s.projection.iter().any(|i| matches!(i, ast::SelectItem::ExprWithAliases { .. })) {
            return Err("its SELECT list doesn't name one column an item".into());
        }
        if s.projection.iter().any(star) {
            // (`SELECT * FROM (subquery) [AS] x [(names)]`: the subquery's outputs are its outputs, as it lists them)
            let plain = |o: &ast::WildcardAdditionalOptions| o.opt_ilike.is_none() && o.opt_exclude.is_none() && o.opt_except.is_none() && o.opt_replace.is_none() && o.opt_rename.is_none();
            let one = matches!(s.projection.as_slice(), [ast::SelectItem::Wildcard(o)] if plain(o)) && s.from.len() == 1 && s.from[0].joins.is_empty();
            let Some(ast::TableFactor::Derived { subquery, alias, .. }) = s.from.first_mut().map(|f| &mut f.relation).filter(|_| one) else {
                return Err("its `*` lists the columns of what it reads, in their order".into());
            };
            query(subquery, order)?;
            if let Some(a) = alias.as_mut().filter(|a| !a.columns.is_empty()) {
                put(&mut a.columns, order)?;
            }
        } else {
            put(&mut s.projection, order)?;
        }
        match &mut s.group_by {
            ast::GroupByExpr::Expressions(by, _) => by.iter_mut().try_for_each(|e| place(e, order)),
            ast::GroupByExpr::All(_) => Ok(()), // (every column that isn't an aggregate: the same set in any order)
        }
    }
    /// `items` in `order`: as many as there are outputs, or it isn't one item a column.
    fn put<T: Clone>(items: &mut Vec<T>, order: &[usize]) -> Result<(), String> {
        if items.len() != order.len() {
            return Err("its SELECT list doesn't name one column an item".into());
        }
        *items = order.iter().map(|&i| items[i].clone()).collect();
        Ok(())
    }
    /// An output named by its place (`ORDER BY 2`): the place it has now.
    fn place(e: &mut ast::Expr, order: &[usize]) -> Result<(), String> {
        if let ast::Expr::Value(v) = e {
            if let ast::Value::Number(n, _) = &mut v.value {
                if let Some(was) = n.parse::<usize>().ok().and_then(|n| n.checked_sub(1)).filter(|&n| n < order.len()) {
                    *n = (order.iter().position(|&i| i == was).expect("a permutation") + 1).to_string();
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_column_added_is_left_out_of_a_star_by_name() {
        let f = |sql: &str, extra: &[&str]| super::excluding(sql, &extra.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        assert_eq!(f("SELECT * FROM t WHERE g > 0", &["z"]).as_deref(), Some("SELECT * EXCLUDE (z) FROM t WHERE g > 0"));
        assert_eq!(f("SELECT *, x + y AS s FROM t", &["z", "W"]).as_deref(), Some("SELECT * EXCLUDE (z, \"W\"), x + y AS s FROM t"));
        assert_eq!(f("SELECT * EXCLUDE (y) FROM t", &["z"]).as_deref(), Some("SELECT * EXCLUDE (y, z) FROM t"));
        assert_eq!(f("SELECT u.* FROM t AS u UNION ALL SELECT * FROM v", &["z"]).as_deref(), Some("SELECT u.* EXCLUDE (z) FROM t AS u UNION ALL SELECT * EXCLUDE (z) FROM v"));
        assert_eq!(f("SELECT g, x FROM t", &["z"]), None);
    }

    #[test]
    fn a_table_read_by_position_is_read_as_its_columns_were() {
        let t = |n: &str| n == "t";
        let cols = ["g".to_string(), "x".to_string(), "Y".to_string()];
        let f = |sql: &str| super::frozen(sql, &t, &cols);
        assert_eq!(f("SELECT * FROM t WHERE g > 0").as_deref(), Some("SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t WHERE g > 0"));
        assert_eq!(f("SELECT u.*, v.n FROM t AS u JOIN v ON u.g = v.g").as_deref(), Some("SELECT u.*, v.n FROM (SELECT g, x, \"Y\" FROM t) AS u JOIN v ON u.g = v.g"));
        assert_eq!(f("SELECT * FROM t AS u (p, q, r)").as_deref(), Some("SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS u (p, q, r)"));
        assert_eq!(f("SELECT * FROM (SELECT * FROM t) AS pv").as_deref(), Some("SELECT * FROM (SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t) AS pv")); // (a view written in)
        assert_eq!(f("WITH w AS (SELECT * EXCLUDE (x) FROM t) SELECT * FROM w UNION ALL SELECT * FROM t").as_deref(),
            Some("WITH w AS (SELECT * EXCLUDE (x) FROM (SELECT g, x, \"Y\" FROM t) AS t) SELECT * FROM w UNION ALL SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t"));
        assert_eq!(f("SELECT g FROM u WHERE g IN (SELECT * FROM t) AND EXISTS (SELECT 1 FROM t AS w WHERE w.x = u.x)").as_deref(),
            Some("SELECT g FROM u WHERE g IN (SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t) AND EXISTS (SELECT 1 FROM (SELECT g, x, \"Y\" FROM t) AS w WHERE w.x = u.x)"));
        let once = f("SELECT * FROM t").unwrap();
        assert_eq!(super::frozen(&once, &t, &["x".to_string(), "g".to_string()]), None); // (read so already: as it was)
        assert_eq!(f("SELECT * FROM u"), None);
        assert_eq!(f("SELECT * FROM t.t"), None); // (another schema's)
    }

    #[test]
    fn a_query_reads_columns_by_position_with_a_star_or_columns() {
        for sql in ["SELECT * FROM t", "SELECT a, * FROM t", "SELECT t.* FROM t JOIN u ON true", "SELECT DISTINCT * FROM t", "SELECT * EXCLUDE (a) FROM t",
            "WITH x AS (SELECT * FROM t) SELECT a FROM x", "SELECT a FROM t natural LEFT JOIN u", "SELECT COLUMNS('a|b') FROM t", "SELECT a FROM t UNION ALL SELECT * FROM u"] {
            assert!(by_position(sql), "{sql}");
        }
        for sql in ["SELECT a, b FROM t", "SELECT count(*) FROM t", "SELECT a * b, 2 * a FROM t", "SELECT '*' AS s, a FROM t", "SELECT a FROM t -- *", "SELECT x.columns FROM t x", "SELECT natural FROM t natural"] {
            assert!(!by_position(sql), "{sql}");
        }
    }

    #[test]
    fn a_view_reads_a_column_it_names_or_takes_all_of() {
        let r = |sql: &str, column: &str| super::reads_column(sql, column);
        assert!(r("SELECT a FROM t", "a"));
        assert!(!r("SELECT b FROM t", "a"));
        assert!(r("SELECT t.a FROM t", "a"));
        assert!(r("SELECT id FROM t WHERE a > 0", "a"));
        assert!(r("SELECT id FROM t GROUP BY a", "a"));
        assert!(r("SELECT id FROM t ORDER BY a", "a"));
        assert!(r("SELECT abs(a) FROM t", "a"));
        assert!(r("SELECT * FROM t", "a"));
        assert!(r("SELECT t.* FROM t", "a"));
        assert!(!r("SELECT count(*) FROM t", "a"));
        assert!(r("SELECT COLUMNS('x') FROM t", "a"));
        assert!(r("SELECT DISTINCT ON (b) * FROM t", "a"));
        assert!(r("SELECT id FROM t NATURAL JOIN u", "a"));
        assert!(r("SELECT id FROM t JOIN u USING (a)", "a"));
        assert!(r("SELECT id FROM t LEFT JOIN u USING (a)", "a"));
        assert!(r("SELECT id FROM t AS x(p, a)", "a"));
        assert!(r("SELECT s.f FROM t", "s"));
        assert!(!r("SELECT id FROM t", "s"));
        assert!(r("SELECT id FROM t PIVOT (count(id) FOR b IN ('x'))", "a"));
        assert!(r("TABLE t", "a"));
        assert!(r("SELECT id FROM t UNION ALL SELECT * FROM u", "a"));
        assert!(r("SELECT id FROM (SELECT a FROM t) s", "a"));
        assert!(!r("SELECT \"A\" FROM t", "a"));
        assert!(r("SELECT \"A\" FROM t", "A"));
        assert!(!r("SELECT a FROM t", "A"));
        assert!(r("not sql (", "a"));
    }

    use super::*;

    #[test]
    fn a_check_follows_its_columns_rename_and_goes_with_its_drop() {
        assert_eq!(check_renamed("n > 0", "n", "m"), "m > 0");
        assert_eq!(check_renamed("t.n > 0 AND nn < 2", "n", "Big One"), "t.\"Big One\" > 0 AND nn < 2");
        assert_eq!(check_renamed("n <> 'x'", "n", "remark"), "remark <> 'x'");
        assert_eq!(check_renamed("\"N\" > 0", "n", "m"), "\"N\" > 0"); // (a quoted N is another column)
        assert_eq!(check_renamed("not sql (", "n", "m"), "not sql (");
        assert!(check_reads("n > 0 AND m < 3", "m"));
        assert!(check_reads("abs(t.m) < 3", "m"));
        assert!(!check_reads("nm > 0", "m"));
        assert!(!check_reads("'m' <> name", "m"));
    }

    #[test]
    fn a_rename_rewrites_the_relations_a_query_names() {
        let r = |sql: &str, moves: &[(&str, &str)]| {
            let to = |w: &str| crate::text::local_in("memory", w).and_then(|n| moves.iter().find(|(f, _)| *f == n).map(|(_, t)| t.to_string()));
            super::relations_renamed(sql, &to)
        };
        let t = [("t", "u")];
        assert_eq!(r("SELECT id FROM t", &t).as_deref(), Some("SELECT id FROM u"));
        assert_eq!(r("SELECT id FROM public.t", &t).as_deref(), Some("SELECT id FROM public.u"));
        assert_eq!(r("SELECT id FROM \"memory\".\"public\".\"t\"", &t).as_deref(), Some("SELECT id FROM \"memory\".\"public\".u"));
        assert_eq!(r("SELECT id FROM s.t", &[("s.t", "s2.u")]).as_deref(), Some("SELECT id FROM s2.u"));
        // (a move to another schema keeps the table's own name, SET SCHEMA's)
        let s = [("t", "s.t")];
        assert_eq!(r("SELECT id, n FROM t", &s).as_deref(), Some("SELECT id, n FROM s.t"));
        assert_eq!(r("SELECT t.id, public.t.n, t.* FROM public.t WHERE t.id IN (SELECT id FROM t)", &s).as_deref(), Some("SELECT s.t.id, s.t.n, s.t.* FROM s.t WHERE s.t.id IN (SELECT id FROM s.t)"));
        assert_eq!(r("SELECT x.id FROM t AS x JOIN v ON x.id = v.id", &s).as_deref(), Some("SELECT x.id FROM s.t AS x JOIN v ON x.id = v.id"));
        assert_eq!(r("SELECT s.t.id FROM s.t", &[("s.t", "t")]).as_deref(), Some("SELECT public.t.id FROM public.t"));
        assert_eq!(r("SELECT t.id FROM t AS t", &s), None);
        assert_eq!(r("SELECT t.id FROM t JOIN x AS s ON t.id = s.id", &s), None);
        assert_eq!(r("SELECT y.id FROM t AS y JOIN x AS s ON y.id = s.id", &s).as_deref(), Some("SELECT y.id FROM s.t AS y JOIN x AS s ON y.id = s.id"));
        assert_eq!(r("WITH t AS (SELECT 1 AS id) SELECT id FROM t", &s), None);
        assert_eq!(r("SELECT x.id FROM t AS x", &t).as_deref(), Some("SELECT x.id FROM u AS x"));
        assert_eq!(r("SELECT t.c FROM t", &t).as_deref(), Some("SELECT u.c FROM u"));
        assert_eq!(r("WITH w AS (SELECT id FROM t) SELECT id FROM w WHERE id IN (SELECT id FROM t)", &t).as_deref(), Some("WITH w AS (SELECT id FROM u) SELECT id FROM w WHERE id IN (SELECT id FROM u)"));
        assert_eq!(r("SELECT t.id, v.c FROM t JOIN v ON t.id = v.id", &[("t", "u"), ("v", "w")]).as_deref(), Some("SELECT u.id, w.c FROM u JOIN w ON u.id = w.id"));
        assert_eq!(r("SELECT /* the id */ t.id -- all\nFROM t", &t).as_deref(), Some("SELECT /* the id */ u.id -- all\nFROM u"));
        assert_eq!(r("SELECT id FROM other", &t).as_deref(), Some("SELECT id FROM other"));
        assert_eq!(r("SELECT t.id FROM t AS t", &t), None);
        assert_eq!(r("SELECT id FROM u WHERE id IN (SELECT id FROM t)", &t), None);
        assert_eq!(r("WITH u AS (SELECT 1 AS id) SELECT id FROM t", &t), None);
        assert_eq!(r("SELECT FROM", &t), None);
    }

    #[test]
    fn a_column_rename_rewrites_a_view_as_written() {
        let t = |n: &str| n == "t";
        let r = |sql: &str, from: &str, to: &str| super::column_renamed(sql, &t, from, to);
        assert_eq!(r("SELECT c FROM t", "c", "c2").as_deref(), Some("SELECT c2 AS c FROM t"));
        assert_eq!(r("SELECT c + 1 AS x FROM t WHERE c > 0 ORDER BY c", "c", "c2").as_deref(), Some("SELECT c2 + 1 AS x FROM t WHERE c2 > 0 ORDER BY c2"));
        assert_eq!(r("SELECT /* the id */ c\nFROM t -- all", "c", "c2").as_deref(), Some("SELECT /* the id */ c2 AS c\nFROM t -- all"));
        assert_eq!(r("SELECT t.c FROM t", "c", "c2").as_deref(), Some("SELECT t.c2 AS c FROM t"));
        assert_eq!(r("SELECT x.c FROM t AS x", "c", "c2").as_deref(), Some("SELECT x.c2 AS c FROM t AS x"));
        assert_eq!(r("SELECT t.c, u.d FROM t JOIN u ON t.id = u.id", "c", "c2").as_deref(), Some("SELECT t.c2 AS c, u.d FROM t JOIN u ON t.id = u.id"));
        assert_eq!(r("SELECT u.c FROM t JOIN u ON t.id = u.id", "c", "c2").as_deref(), Some("SELECT u.c FROM t JOIN u ON t.id = u.id"));
        assert_eq!(r("SELECT d FROM t", "c", "c2").as_deref(), Some("SELECT d FROM t"));
        assert_eq!(r("SELECT \"C\" FROM t", "C", "c2").as_deref(), Some("SELECT c2 AS \"C\" FROM t"));
        assert_eq!(r("SELECT \"C\" FROM t", "c", "c2").as_deref(), Some("SELECT \"C\" FROM t"));
        assert_eq!(r("SELECT c FROM t", "c", "Order Id").as_deref(), Some("SELECT \"Order Id\" AS c FROM t"));
        assert_eq!(r("SELECT c FROM t JOIN u ON t.id = u.id", "c", "c2"), None);
        for sql in ["SELECT * FROM t", "SELECT c FROM t JOIN u USING (c)", "SELECT c FROM t NATURAL JOIN u", "SELECT id FROM t WHERE c IN (SELECT c FROM t)",
            "WITH w AS (SELECT c FROM t) SELECT c FROM w", "SELECT c FROM t UNION ALL SELECT c FROM t", "SELECT upper(c) FROM t", "SELECT d AS c FROM t ORDER BY c",
            "SELECT c2 FROM t", "SELECT c.f FROM t", "SELECT t.c.f FROM t", "SELECT c FROM t AS x(p, q)", "SELECT c FROM t, (SELECT 1 AS k) AS x"] {
            assert_eq!(r(sql, "c", "c2"), None, "{sql}");
        }
        assert_eq!(r("SELECT current_date FROM t", "current_date", "d2"), None);
        assert_eq!(r("SELECT x -> c FROM t", "c", "c2"), None);
        assert_eq!(r("not sql (", "c", "c2"), None);
    }

    #[test]
    fn a_views_outputs_move_with_what_names_them_by_place() {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let read = |sql: &str| Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_query()).unwrap().to_string();
        for (sql, order, want) in [
            ("SELECT a, b AS x, c + 1 FROM t", vec![2, 0, 1], "SELECT c + 1, a, b AS x FROM t"),
            ("SELECT a, b, count(*) FROM t GROUP BY 1, 2 ORDER BY 3 DESC, 1 LIMIT 5", vec![2, 0, 1], "SELECT count(*), a, b FROM t GROUP BY 2, 3 ORDER BY 1 DESC, 2 LIMIT 5"),
            ("SELECT a, b FROM t UNION ALL SELECT c, d FROM u ORDER BY 2", vec![1, 0], "SELECT b, a FROM t UNION ALL SELECT d, c FROM u ORDER BY 1"),
            ("SELECT a, b FROM t EXCEPT (SELECT c, d FROM u)", vec![1, 0], "SELECT b, a FROM t EXCEPT (SELECT d, c FROM u)"),
            ("VALUES (1, 'x'), (2, 'y')", vec![1, 0], "VALUES ('x', 1), ('y', 2)"),
            ("SELECT * FROM (VALUES (1, 'x')) AS v (n, s)", vec![1, 0], "SELECT * FROM (VALUES ('x', 1)) AS v (s, n)"),
            ("SELECT * FROM (SELECT a, b FROM t ORDER BY 1) AS s", vec![1, 0], "SELECT * FROM (SELECT b, a FROM t ORDER BY 2) AS s"),
            ("WITH w AS (SELECT * FROM t) SELECT a, b FROM w GROUP BY ALL", vec![1, 0], "WITH w AS (SELECT * FROM t) SELECT b, a FROM w GROUP BY ALL"),
            ("SELECT a, b FROM t ORDER BY a + 1, 9", vec![1, 0], "SELECT b, a FROM t ORDER BY a + 1, 9"),
        ] {
            assert_eq!(moved(sql, &order).as_deref(), Ok(read(want).as_str()), "{sql}");
        }
        for sql in ["SELECT * FROM t", "SELECT a, * FROM t", "SELECT t.* FROM t", "SELECT a, b FROM t ORDER BY ALL", "SELECT a, b FROM t ORDER BY ALL DESC LIMIT 2", "SELECT * FROM (SELECT a, b FROM t ORDER BY all) s", "SELECT a, b FROM t UNION BY NAME SELECT b, a FROM u",
            "SELECT * EXCLUDE (c) FROM (SELECT a, b, c FROM t) s", "SELECT * FROM (SELECT a FROM t) x JOIN (SELECT b FROM u) y ON true", "SELECT a FROM t", "INSERT INTO t VALUES (1, 2)"] {
            assert!(moved(sql, &[1, 0]).is_err(), "{sql}");
        }
    }

    #[test]
    fn an_added_column_owes_the_rows_there_a_value_or_not_and_takes_no_constraint() {
        let column = |sql: &str| {
            use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
            let Ok(statements) = Parser::parse_sql(&GenericDialect {}, &format!("ALTER TABLE t ADD COLUMN {sql}")) else { panic!("{sql}") };
            let ast::Statement::AlterTable(a) = &statements[0] else { panic!("{sql}") };
            let ast::AlterTableOperation::AddColumn { column_def, .. } = &a.operations[0] else { panic!("{sql}") };
            column_def.clone()
        };
        for (sql, owes) in [("c INT", false), ("c INT NULL", false), ("c INT DEFAULT NULL", false), ("c INT NOT NULL", true), ("c INT DEFAULT 7", true), ("c INT GENERATED ALWAYS AS IDENTITY", true)] {
            assert_eq!(fills_existing(&column(sql)), owes, "{sql}");
        }
        for sql in ["c INT DEFAULT NULL", "c INT NOT NULL DEFAULT 0", "c SERIAL", "c INT GENERATED ALWAYS AS IDENTITY", "c INT GENERATED BY DEFAULT AS IDENTITY (START WITH 100) NOT NULL"] {
            assert_eq!(beside_type(&column(sql)), None, "{sql}");
        }
        assert_eq!(beside_type(&column("c SERIAL PRIMARY KEY")).as_deref(), Some("PRIMARY KEY"));
        assert_eq!(beside_type(&column("c INT CHECK (c > 0)")).as_deref(), Some("CHECK (c > 0)"));
        assert!(beside_type(&column("c INT UNIQUE")).is_some());
    }
}
