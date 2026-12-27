//! What a write's words say: each is done, or refused by its name, never read and dropped (`unread`): `DELETE … LIMIT 1`
//! deleted every row its WHERE holds. Each statement's fields are named one by one, with no `..`, so a word the parser learns
//! doesn't build until it is given its place here. And several columns set at once, `SET (a, b) = (x, y)`, as one assignment a
//! column (`set_apart`), so whatever reads an assignment after it (an UPDATE's, an ON CONFLICT's, a MERGE's) meets one column.
use crate::text::{ident, object, print};
use anyhow::{ensure, Result};
use datafusion::sql::sqlparser::ast::{self, Assignment, AssignmentTarget, Expr, Statement};

/// Several tables or a join where a write takes one, and how it is written instead.
fn joined<'a>(tables: &'a [ast::TableWithJoins], named: &[ast::ObjectName], what: &str, clause: &str) -> Result<&'a ast::TableFactor> {
    let [one] = tables else { return Err(no(format!("{what} takes one table: {}", tables.iter().map(|t| print(&t.relation)).collect::<Vec<_>>().join(", ")))) };
    ensure!(one.joins.is_empty() && named.is_empty(), no(format!("{what} … JOIN is MySQL's: write {what}{} {} {clause} other WHERE … (the join's condition in the WHERE)", if what == "DELETE" { " FROM" } else { "" }, one.relation)));
    Ok(&one.relation)
}

fn no(said: String) -> anyhow::Error { crate::codes::coded("0A000", said) }

/// The table a write is of says no more than its name and its alias's: `DELETE FROM t PARTITION (p)` deleted every row of t.
fn whole(what: &str, table: &ast::TableFactor) -> Result<()> {
    let ast::TableFactor::Table { name, alias, partitions, with_ordinality, .. } = table else { return Ok(()) };
    ensure!(partitions.is_empty(), no(format!("{what} {name} PARTITION (…) is MySQL's: name the partition's values in the WHERE")));
    ensure!(!with_ordinality, no(format!("{what} {name} WITH ORDINALITY: only a function's rows are numbered so")));
    ensure!(alias.as_ref().is_none_or(|a| a.columns.is_empty()), crate::codes::coded("42601", format!("{what} {name} AS a(…): the alias of the table that is written names no columns")));
    Ok(())
}

/// `what … LIMIT n`: MySQL's and SQLite's batches. Which rows it means, written so that each is changed once.
fn cut(what: &str, table: &ast::TableFactor, order_by: &[ast::OrderByExpr], limit: &Option<Expr>) -> Result<()> {
    if order_by.is_empty() && limit.is_none() {
        return Ok(());
    }
    let said = if limit.is_some() { "LIMIT" } else { "ORDER BY" };
    Err(no(format!("{what} … {said} isn't taken: name the rows in the WHERE, {} WHERE id IN (SELECT id FROM {table} WHERE … ORDER BY … LIMIT n)", if what == "DELETE" { format!("DELETE FROM {table}") } else { format!("UPDATE {table} SET …") })))
}

fn output(what: &str, o: &Option<ast::OutputClause>) -> Result<()> {
    match o {
        None => Ok(()),
        Some(ast::OutputClause::Returning { .. }) => Err(no(format!("{what} … RETURNING isn't taken: read the rows with a SELECT after it"))),
        Some(_) => Err(no(format!("{what} … OUTPUT is SQL Server's: write RETURNING, or read the rows with a SELECT after it"))),
    }
}

/// The columns a SET names are the target's own: `SET u.v = 1` set `t.v`, and a struct's field, `SET s.a = 1`, a column `a`.
fn ours(what: &str, table: &ast::TableFactor, set: &[Assignment]) -> Result<()> {
    let ast::TableFactor::Table { name, alias, .. } = table else { return Ok(()) };
    let own = |q: &[ast::ObjectNamePart]| {
        let q = object(&ast::ObjectName(q.to_vec()));
        let name = object(name);
        q == name || name.ends_with(&format!(".{q}")) || alias.as_ref().is_some_and(|a| ident(&a.name) == q)
    };
    for a in set {
        let AssignmentTarget::ColumnName(ast::ObjectName(parts)) = &a.target else { continue };
        if let [q @ .., column] = &parts[..] {
            ensure!(q.is_empty() || own(q), no(format!("{what} … SET {}: only {}'s own columns are set, each whole ({column} = …)", a.target, name)));
        }
    }
    Ok(())
}

/// Refuses a write that says something no path of ours does (0A000), naming it and what to write instead. (`INSERT OVERWRITE`,
/// RETURNING, ON DUPLICATE KEY and a MERGE's own clauses are refused where they are read: `write::parse`, `change::merge_refused`.)
pub fn unread(s: &Statement) -> Result<()> {
    match s {
        Statement::Update(ast::Update { update_token: _, optimizer_hints: _, table, assignments, from, selection: _, returning: _, output: o, or, order_by, limit }) => {
            let t = match from {
                Some(_) => &table.relation, // (its joins are refused with its FROM, `write::parse`)
                None => joined(std::slice::from_ref(table), &[], "UPDATE", "SET … FROM")?,
            };
            whole("UPDATE", t)?;
            ensure!(or.is_none(), no(format!("UPDATE OR … is SQLite's: write UPDATE {t} SET … (a row that breaks a rule refuses the statement)")));
            output("UPDATE", o)?;
            cut("UPDATE", t, order_by, limit)?;
            ours("UPDATE", t, assignments)
        }
        Statement::Delete(ast::Delete { delete_token: _, optimizer_hints: _, tables, from, using: _, selection: _, returning: _, output: o, order_by, limit }) => {
            let (ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from)) = from;
            let t = joined(from, tables, "DELETE", "USING")?;
            whole("DELETE FROM", t)?;
            output("DELETE", o)?;
            cut("DELETE", t, order_by, limit)
        }
        Statement::Truncate(ast::Truncate { table_names, partitions, table: _, if_exists: _, identity: _, cascade: _, on_cluster }) => {
            let t = table_names.iter().map(|t| object(&t.name)).collect::<Vec<_>>().join(", ");
            ensure!(partitions.is_none(), no(format!("TRUNCATE … PARTITION is Hive's: write DELETE FROM {t} WHERE …, naming the partition's values")));
            ensure!(on_cluster.is_none(), no(format!("TRUNCATE … ON CLUSTER is ClickHouse's: write TRUNCATE {t}, which empties it for every node")));
            Ok(()) // (IF EXISTS, RESTART IDENTITY, CASCADE: `write::Emptied`)
        }
        Statement::Insert(ast::Insert {
            insert_token: _, optimizer_hints: _, or: _, ignore: _, into: _, table, table_alias: _, columns: _, overwrite: _, source: _, assignments: _, partitioned, after_columns: _,
            has_table_keyword: _, on, returning: _, output: o, replace_into, priority: _, insert_alias: _, settings: _, format_clause: _, multi_table_insert_type, multi_table_into_clauses,
            multi_table_when_clauses, multi_table_else_clause,
        }) => {
            ensure!(partitioned.is_none(), no(format!("INSERT … PARTITION (…) is Hive's: give the partition's column its value in the rows, INSERT INTO {table} (…, day) SELECT …, DATE '2026-01-01' …")));
            ensure!(!replace_into, no(format!("REPLACE INTO is MySQL's: write INSERT OR REPLACE INTO {table} …, or INSERT INTO {table} … ON CONFLICT (key) DO UPDATE SET …")));
            let several = multi_table_insert_type.is_some() || !multi_table_into_clauses.is_empty() || !multi_table_when_clauses.is_empty() || multi_table_else_clause.is_some();
            ensure!(!several, no("INSERT ALL and INSERT FIRST are Snowflake's and Oracle's: write one INSERT a table, in BEGIN … COMMIT for all of them or none".into()));
            output("INSERT", o)?;
            match (table, on) {
                (ast::TableObject::TableName(name), Some(ast::OnInsert::OnConflict(ast::OnConflict { action: ast::OnConflictAction::DoUpdate(u), .. }))) => {
                    for a in &u.assignments {
                        let AssignmentTarget::ColumnName(ast::ObjectName(parts)) = &a.target else { continue };
                        ensure!(parts.len() < 2, no(format!("ON CONFLICT … DO UPDATE SET {}: only {name}'s own columns are set, each whole and by its name alone", a.target)));
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        }
        Statement::CreateTable(c) => made(c),
        Statement::AlterTable(ast::AlterTable { name, if_exists: _, only: _, operations, location, on_cluster, table_type: _, end_token: _ }) => {
            ensure!(on_cluster.is_none(), no(format!("ALTER TABLE {name} ON CLUSTER … is ClickHouse's: a table is every node's; leave it out")));
            ensure!(location.is_none(), no(format!("ALTER TABLE {name} … SET LOCATION is Hive's: a lake's tables keep their files in the lake; leave it out")));
            operations.iter().try_for_each(|o| match o {
                ast::AlterTableOperation::AddColumn { column_def, .. } => said_once(column_def, name),
                ast::AlterTableOperation::AlterColumn { op: ast::AlterColumnOperation::SetDefault { value }, .. } => crate::dropped_clauses::refused_in(value),
                _ => Ok(()),
            })
        }
        Statement::CreateView(v) => viewed(v),
        Statement::CreateSchema { schema_name, if_not_exists: _, with: _, options, default_collate_spec, clone } => {
            ensure!(options.is_none(), no(format!("CREATE SCHEMA {schema_name} OPTIONS (…) is BigQuery's: run COMMENT ON SCHEMA {schema_name} IS '…' for its description, and leave the rest out")));
            ensure!(default_collate_spec.is_none(), no(format!("CREATE SCHEMA {schema_name} DEFAULT COLLATE …: every text is compared byte by byte; leave it out")));
            let Some(from) = clone else { return Ok(()) };
            Err(no(format!("CREATE SCHEMA {schema_name} CLONE {from}: a schema isn't cloned by itself; write CREATE DATABASE dev CLONE prod WITH (schemas = ({from})), or a CREATE TABLE … CLONE for each table")))
        }
        Statement::Merge(ast::Merge { merge_token: _, optimizer_hints: _, into: _, table, source: _, on: _, clauses: _, output: o }) => {
            whole("MERGE INTO", table)?;
            output("MERGE", o)
        }
        _ => Ok(()),
    }
}

/// Whether Postgres's view option `name`, set to `value` (none written: on), says what every view here is anyway: it reads with its
/// reader's rights. None for any other option.
pub(crate) fn view_is(name: &str, value: Option<&str>) -> Option<bool> {
    let on = value.is_none_or(|v| ["true", "on", "1"].contains(&v.trim_matches('\'').to_lowercase().as_str()));
    match name.to_ascii_lowercase().as_str() {
        "security_invoker" => Some(on),
        "security_barrier" => Some(!on),
        _ => None,
    }
}

/// A CREATE [MATERIALIZED] VIEW's clauses: `CREATE MATERIALIZED VIEW m TO dest AS …` left `dest` empty. (What Pondra's own words say
/// comes in the options: `view_clauses::carried`.)
fn viewed(v: &ast::CreateView) -> Result<()> {
    let ast::CreateView {
        // (read by `write::parse`; OR ALTER by `core_statements`)
        or_alter: _, or_replace: _, materialized, name, name_before_not_exists: _, columns, query: _, options, if_not_exists: _, temporary: _, secure, cluster_by, comment, with_no_schema_binding, copy_grants, to, params,
    } = v;
    let kind = if *materialized { "MATERIALIZED VIEW" } else { "VIEW" };
    if let Some(to) = to {
        return Err(no(format!("CREATE {kind} {name} TO {to} is ClickHouse's: a view keeps its own rows; write CREATE MATERIALIZED VIEW {to} AS …")));
    }
    ensure!(comment.is_none(), no(format!("CREATE {kind} {name} COMMENT …: run COMMENT ON {kind} {name} IS '…' after it")));
    ensure!(cluster_by.is_empty(), no(format!("CREATE {kind} {name} CLUSTER BY …: a view's rows are kept by its groups or its key; leave it out")));
    ensure!(params.is_none(), no(format!("CREATE {kind} {name} with ALGORITHM, DEFINER or SQL SECURITY is MySQL's: a view reads with its reader's rights; leave them out")));
    ensure!(!secure && !copy_grants && !with_no_schema_binding, no(format!("CREATE {kind} {name} with SECURE, COPY GRANTS or NO SCHEMA BINDING isn't taken: leave them out")));
    for c in columns {
        ensure!(c.options.is_none(), no(format!("CREATE {kind} {name} ({} …): run COMMENT ON COLUMN {name}.{} IS '…' after it, and leave the rest out", c.name, c.name)));
        ensure!(c.data_type.is_none(), no(format!("CREATE {kind} {name} ({} type): a view's columns have its query's types; cast them there", c.name)));
    }
    let options = match options {
        ast::CreateTableOptions::None => return Ok(()),
        ast::CreateTableOptions::With(_) | ast::CreateTableOptions::Options(_) if *materialized => return Ok(()), // (each is read, or refused by its name: `views::create`)
        ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o) | ast::CreateTableOptions::Plain(o) | ast::CreateTableOptions::TableProperties(o) => o,
    };
    let is = |o: &ast::SqlOption| match o {
        ast::SqlOption::Ident(name) => view_is(&name.value, None) == Some(true),
        ast::SqlOption::KeyValue { key, value } => view_is(&key.value, Some(&value.to_string())) == Some(true),
        _ => false,
    };
    match options.iter().find(|o| !crate::view_clauses::is_carried(o) && !is(o)) {
        Some(o) => Err(no(format!("CREATE {kind} {name} WITH ({o}): a view takes no such option; leave it out (a view reads with its reader's rights)"))),
        None => Ok(()),
    }
}

/// A CREATE TABLE's clauses, each read by `write::parse` and `rules::create`, taken for what a table here is anyway (STRICT, WITHOUT ROWID,
/// TRANSIENT), or refused: `PARTITION OF t FOR VALUES …` made a table with no column, and `(a INT) PRIMARY KEY (a)` one with no key.
fn made(c: &ast::CreateTable) -> Result<()> {
    let ast::CreateTable {
        // (read: the columns and their constraints, the options, the query, and those that `write::parse` refuses itself)
        or_replace, temporary, external: _, global, if_not_exists: _, name, columns, constraints: _, hive_formats: _, table_options: _, file_format: _, location: _, query: _,
        like: _, clone, version, on_commit: _, partition_by: _, cluster_by: _,
        // (what a table here is anyway)
        transient: _, strict: _, without_rowid: _,
        // (read by a dialect that no door parses with)
        dynamic: _, volatile: _, iceberg: _, snapshot: _, comment: _, copy_grants: _, enable_schema_evolution: _, change_tracking: _, data_retention_time_in_days: _,
        max_data_extension_time_in_days: _, default_ddl_collation: _, with_aggregation_policy: _, with_row_access_policy: _, with_storage_lifecycle_policy: _, with_tags: _, external_volume: _,
        base_location: _, catalog: _, catalog_sync: _, storage_serialization_policy: _, target_lag: _, warehouse: _, refresh_mode: _, initialize: _, require_user: _,
        hive_distribution, on_cluster, primary_key, order_by, clustered_by, inherits, partition_of, for_values, diststyle, distkey, sortkey, backup,
    } = c;
    let whole = "one table holds all the rows, and PARTITION BY (column) or CLUSTER BY (column) puts those of a value together";
    if let Some(from) = clone {
        // (`CREATE TABLE [IF NOT EXISTS] c [SHALLOW] CLONE t` is read ahead of this tree (`core_statements::clone_table`): what comes here says a word more,
        // and the table made of it had neither columns nor rows, in place of the one that OR REPLACE names. TRANSIENT alone changes nothing)
        let (replace, temp) = (if *or_replace { " OR REPLACE" } else { "" }, if *temporary { " TEMP" } else { "" });
        ensure!(!or_replace && !temporary && global.is_none() && version.is_none() && columns.is_empty(), no(format!("CREATE TABLE {name} CLONE {from} takes no other word but TRANSIENT and IF NOT EXISTS: write CREATE{replace}{temp} TABLE {name} AS SELECT * FROM {from}, or DROP TABLE {name} first")));
    }
    ensure!(inherits.is_none(), no(format!("CREATE TABLE {name} … INHERITS: no table inherits another's columns or rows; write the columns, or CREATE TABLE {name} LIKE parent")));
    ensure!(partition_of.is_none() && for_values.is_none(), no(format!("CREATE TABLE {name} PARTITION OF …: a partition isn't a table of its own here; {whole}")));
    ensure!(primary_key.is_none(), no(format!("CREATE TABLE {name} (…) PRIMARY KEY … is ClickHouse's: write the key among the columns, (…, PRIMARY KEY (column))")));
    ensure!(order_by.is_none(), no(format!("CREATE TABLE {name} (…) ORDER BY … is ClickHouse's: write CLUSTER BY (column)")));
    ensure!(on_cluster.is_none(), no(format!("CREATE TABLE {name} ON CLUSTER … is ClickHouse's: a table is every node's; leave it out")));
    ensure!(clustered_by.is_none() && matches!(hive_distribution, ast::HiveDistributionStyle::NONE), no(format!("CREATE TABLE {name} … CLUSTERED BY … INTO n BUCKETS is Hive's: write PARTITION BY (bucket(n, column))")));
    columns.iter().try_for_each(|c| said_once(c, name))?;
    for (column, o) in columns.iter().flat_map(|c| c.options.iter().map(|o| (&c.name, &o.option))) {
        use ast::ColumnOption as O;
        let instead = match o {
            O::Null | O::NotNull | O::Default(_) | O::PrimaryKey(_) | O::Unique(_) | O::ForeignKey(_) | O::Check(_) | O::Generated { .. } | O::Identity(_) => continue,
            O::DialectSpecific(_) | O::CharacterSet(_) | O::Collation(_) => continue, // (AUTO_INCREMENT, and SQLite's ASC beside a key; every text is UTF-8)
            O::Comment(_) => format!("run COMMENT ON COLUMN {name}.{column} IS '…' after it"),
            O::Materialized(_) | O::Ephemeral(_) | O::Alias(_) => "work it out in a view, or as the rows go in".into(),
            O::OnUpdate(_) => "set it in the UPDATE".into(),
            O::Options(_) | O::OnConflict(_) | O::Policy(_) | O::Tags(_) | O::Srid(_) | O::Invisible => "leave it out".into(),
        };
        return Err(no(format!("CREATE TABLE {name} ({column} … {o}) isn't taken: {instead}")));
    }
    ensure!(diststyle.is_none() && distkey.is_none() && sortkey.is_none() && backup.is_none(), no(format!("CREATE TABLE {name} … DISTSTYLE, DISTKEY, SORTKEY and BACKUP are Redshift's: write CLUSTER BY (column) for a sort key, and leave the others out")));
    Ok(())
}

/// The name of the one column that each query of a `(a, b) = (SELECT x, y …)` gives.
pub const ONE_OF: &str = "__one_of";

/// Each `(a, b) = …` of a write's SET as one assignment a column. Its values are a row, `(x, y)` or `ROW (x, y)`, or a query's
/// one row, `(SELECT x, y …)`, read once a column.
pub fn set_apart(s: &mut Statement) -> Result<()> {
    match s {
        Statement::Update(u) => each(&mut u.assignments),
        Statement::Insert(ast::Insert { on: Some(ast::OnInsert::OnConflict(ast::OnConflict { action: ast::OnConflictAction::DoUpdate(u), .. })), .. }) => each(&mut u.assignments),
        Statement::Merge(m) => m.clauses.iter_mut().try_for_each(|c| match &mut c.action {
            ast::MergeAction::Update(u) => each(&mut u.assignments),
            _ => Ok(()),
        }),
        _ => Ok(()),
    }
}

/// A column of `table`, made or added, says each thing once: one DEFAULT, NULL or NOT NULL, in Postgres's words. (Its DEFAULT has no
/// clause that its functions don't take, either.)
pub(super) fn said_once(c: &ast::ColumnDef, table: &ast::ObjectName) -> Result<()> {
    use ast::ColumnOption as O;
    let many = |is: fn(&O) -> bool| c.options.iter().filter(|o| is(&o.option)).count();
    let twice = |said: &str| crate::codes::coded("42601", format!("{said} for column \"{}\" of table \"{table}\"", ident(&c.name)));
    ensure!(many(|o| matches!(o, O::Default(_))) <= 1, twice("multiple default values specified"));
    ensure!(many(|o| matches!(o, O::Null)) == 0 || many(|o| matches!(o, O::NotNull)) == 0, twice("conflicting NULL/NOT NULL declarations"));
    c.options.iter().try_for_each(|o| if let O::Default(e) = &o.option { crate::dropped_clauses::refused_in(e) } else { Ok(()) })
}

/// One SET's columns apart (`apart`), and each set once: a column set twice is refused (42601), as Postgres refuses it.
fn each(set: &mut Vec<Assignment>) -> Result<()> {
    apart(set)?;
    let mut seen: Vec<String> = vec![];
    for a in set {
        let AssignmentTarget::ColumnName(ast::ObjectName(parts)) = &a.target else { continue };
        let Some(column) = parts.last().and_then(|p| p.as_ident()).map(ident) else { continue };
        ensure!(!seen.contains(&column), crate::codes::coded("42601", format!("multiple assignments to same column \"{column}\"")));
        seen.push(column);
    }
    Ok(())
}

fn apart(set: &mut Vec<Assignment>) -> Result<()> {
    if !set.iter().any(|a| matches!(a.target, AssignmentTarget::Tuple(_))) {
        return Ok(());
    }
    for a in std::mem::take(set) {
        match a.target {
            AssignmentTarget::ColumnName(_) => set.push(a),
            AssignmentTarget::Tuple(columns) => {
                let values = values(a.value, columns.len())?;
                set.extend(columns.into_iter().zip(values).map(|(c, value)| Assignment { target: AssignmentTarget::ColumnName(c), value }));
            }
        }
    }
    Ok(())
}

/// The `n` values of `(a, b) = value`, one a column.
fn values(value: Expr, n: usize) -> Result<Vec<Expr>> {
    let count = |given: usize| match given == n {
        true => Ok(()),
        false => Err(crate::codes::coded("42601", format!("SET ({n} columns) = ({given} values): number of columns does not match number of values"))),
    };
    match value {
        Expr::Tuple(v) => count(v.len()).map(|()| v),
        Expr::Nested(e) if n == 1 => Ok(vec![*e]),
        Expr::Function(f) if object(&f.name) == "row" => {
            let ast::FunctionArguments::List(l) = f.args else { return count(0).map(|()| vec![]) };
            count(l.args.len())?;
            l.args.into_iter().map(|a| match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Ok(e),
                a => Err(crate::codes::coded("42601", format!("SET (…) = ROW (…, {a}): a value for each column"))),
            }).collect()
        }
        Expr::Subquery(q) => (0..n).map(|i| Ok(Expr::Subquery(Box::new(column(&q, i, n)?)))).collect(),
        e => Err(crate::codes::coded("42601", format!("SET (…) = {}: a value for each column, (x, y), ROW (x, y) or (SELECT x, y …)", print(&e)))),
    }
}

/// What a SET's query is called where it is read whole, its columns named for the places they go to: as many as those
/// (`short_lists::named`), or a value would be left out unsaid.
pub(crate) const WHOLE: &str = "__pondra_row";

/// The 42601 for a SET's query that gives another number of columns than the SET names.
pub(crate) fn width_refused(names: usize, given: usize) -> datafusion::error::DataFusionError {
    crate::codes::refused("42601", format!("SET ({names} columns) = (SELECT {given} …): number of columns does not match number of values"))
}

/// Column `i` of the `n` that query `q` gives, as a query of it alone. A plain SELECT gives its `i`th item, so that a query of
/// the row being changed (`WHERE u.id = t.id`) stays one; any other is read whole, and its `i`th column picked. Cut to some
/// rows (LIMIT), it is put in the order of all its columns last, so that every column is of the same row. An item beside a
/// total, `(SELECT max(v), 'k' FROM u)`, stays one of the one row that the total makes of them all. Its column is named
/// `ONE_OF`, by which its plan refuses a value drawn anew for each (`change::draws_apart`).
fn column(q: &ast::Query, i: usize, n: usize) -> Result<ast::Query> {
    let mut q = q.clone();
    let cut = q.limit_clause.is_some() || q.fetch.is_some();
    let place = |e: &Expr| matches!(e, Expr::Value(_)); // (`ORDER BY 2`: the query's second column)
    let sorted = match &q.order_by {
        None => true,
        Some(o) => matches!(&o.kind, ast::OrderByKind::Expressions(e) if !e.iter().any(|e| place(&e.expr))),
    };
    if let (true, ast::SetExpr::Select(s)) = (sorted, q.body.as_mut()) {
        // (an item named, a DISTINCT or a place reads the other items: read whole)
        let items: Option<Vec<Expr>> = s.projection.iter().map(|p| match p {
            ast::SelectItem::UnnamedExpr(e) => Some(e.clone()),
            _ => None,
        }).collect();
        let grouped = matches!(&s.group_by, ast::GroupByExpr::Expressions(g, m) if m.is_empty() && !g.iter().any(place));
        if let (Some(items), true) = (items, grouped && s.distinct.is_none() && s.top.is_none() && s.exclude.is_none()) {
            ensure!(items.len() == n, width_refused(n, items.len()));
            let total = |e: &Expr| crate::meant::holds(e, &|f| f.over.is_none() && crate::engine::own_aggregate(&object(&f.name)));
            let expr = match items.iter().any(total) && !total(&items[i]) {
                true => crate::parsed::expression(&format!("CASE WHEN count(*) >= 0 THEN {} END", print(&items[i])))?, // (true of no rows too)
                false => items[i].clone(),
            };
            s.projection = vec![ast::SelectItem::ExprWithAlias { expr, alias: ast::Ident::new(ONE_OF) }];
            if cut {
                let last = items.into_iter().filter(|e| !place(e)).map(|expr| ast::OrderByExpr { expr, options: ast::OrderByOptions::default(), with_fill: None });
                let first = q.order_by.take().map(|o| o.kind);
                let mut order = if let Some(ast::OrderByKind::Expressions(e)) = first { e } else { vec![] };
                order.extend(last);
                q.order_by = (!order.is_empty()).then_some(ast::OrderBy { kind: ast::OrderByKind::Expressions(order), interpolate: None });
            }
            return Ok(q);
        }
    }
    if cut {
        let first = match q.order_by.as_ref().map(|o| &o.kind) {
            Some(ast::OrderByKind::Expressions(e)) => e.iter().map(print).collect(),
            _ => vec![], // (ORDER BY ALL: by its columns, as the places are)
        };
        let order = first.into_iter().chain((1..=n).map(|p| p.to_string())).collect::<Vec<_>>().join(", ");
        q.order_by = parsed(&format!("SELECT 1 ORDER BY {order}"))?.order_by;
    }
    let names = (0..n).map(|c| format!("c{c}")).collect::<Vec<_>>().join(", ");
    parsed(&format!("SELECT c{i} AS {ONE_OF} FROM ({}) AS {WHOLE}({names})", print(&q)))
}

fn parsed(sql: &str) -> Result<ast::Query> {
    match crate::parsed::read(sql)?.pop() {
        Some(Statement::Query(q)) => Ok(*q),
        _ => anyhow::bail!("not a query: {sql}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(sql: &str) -> Statement { crate::parsed::read(sql).unwrap().pop().unwrap() }

    /// What a write says beside its table, its values and its WHERE is done or refused, never dropped.
    #[test]
    fn a_word_no_path_does_is_refused_by_name() {
        for (sql, said) in [
            ("DELETE FROM t WHERE id > 1 ORDER BY id LIMIT 1", "DELETE … LIMIT isn't taken: name the rows in the WHERE, DELETE FROM t WHERE id IN (SELECT id FROM t"),
            ("DELETE FROM t LIMIT 0", "DELETE … LIMIT"),
            ("DELETE FROM t ORDER BY id", "DELETE … ORDER BY"),
            ("DELETE FROM t USING u WHERE t.id = u.id LIMIT 1", "DELETE … LIMIT"),
            ("DELETE FROM t JOIN u ON t.id = u.id", "write DELETE FROM t USING other WHERE"),
            ("DELETE FROM t, u WHERE t.id = u.id", "DELETE takes one table: t, u"),
            ("UPDATE t SET v = 0 WHERE id > 1 ORDER BY id LIMIT 1", "UPDATE … LIMIT"),
            ("UPDATE t SET v = 0 FROM u WHERE t.id = u.id LIMIT 1", "UPDATE … LIMIT"),
            ("UPDATE t JOIN u ON t.id = u.id SET v = 0", "write UPDATE t SET … FROM other WHERE"),
            ("UPDATE OR REPLACE t SET v = 0", "UPDATE OR … is SQLite's"),
            ("UPDATE t SET u.v = 1", "only t's own columns are set"),
            ("UPDATE t SET s.a = 1", "only t's own columns are set"),
            ("UPDATE t AS x SET t2.v = 1", "only t's own columns are set"),
            ("TRUNCATE TABLE t PARTITION (id = 1)", "write DELETE FROM t WHERE"),
            ("TRUNCATE TABLE t ON CLUSTER c", "write TRUNCATE t, which empties it for every node"),
            ("INSERT INTO t PARTITION (id = 7) VALUES (9)", "INSERT … PARTITION"),
            ("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET t.v = 1", "by its name alone"),
            ("MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE RETURNING t.id", "MERGE … RETURNING"),
            ("CREATE TABLE t (a INT) INHERITS (p)", "CREATE TABLE t LIKE parent"),
            ("CREATE OR REPLACE TABLE t CLONE p", "write CREATE OR REPLACE TABLE t AS SELECT * FROM p, or DROP TABLE t first"),
            ("CREATE TEMP TABLE t CLONE s.p", "write CREATE TEMP TABLE t AS SELECT * FROM s.p"),
            ("CREATE OR REPLACE TRANSIENT TABLE t CLONE p", "takes no other word but TRANSIENT and IF NOT EXISTS"),
            ("CREATE LOCAL TABLE t CLONE p", "takes no other word but TRANSIENT and IF NOT EXISTS"),
            ("CREATE SCHEMA s CLONE p", "WITH (schemas = (p))"),
            ("CREATE TABLE t PARTITION OF p FOR VALUES FROM (1) TO (9)", "a partition isn't a table of its own here"),
            ("CREATE TABLE t PARTITION OF p DEFAULT", "a partition isn't a table of its own here"),
            ("CREATE TABLE t ON CLUSTER c (a INT)", "a table is every node's"),
            ("CREATE TABLE t (a INT) PRIMARY KEY (a)", "write the key among the columns"),
            ("CREATE TABLE t (a INT) ORDER BY (a)", "write CLUSTER BY (column)"),
            ("CREATE TABLE t (a INT) CLUSTERED BY (a) INTO 4 BUCKETS", "PARTITION BY (bucket(n, column))"),
            ("CREATE TABLE t (a INT) DISTSTYLE KEY DISTKEY(a) SORTKEY(a)", "are Redshift's"),
            ("CREATE TABLE t (a INT) BACKUP NO", "are Redshift's"),
            ("CREATE TABLE t (a INT) SORTKEY(a) AS SELECT 1 AS a", "are Redshift's"),
            ("CREATE TABLE t (a INT, at TIMESTAMP DEFAULT now() ON UPDATE now())", "set it in the UPDATE"),
            ("CREATE TABLE t (a INT, b TEXT COMMENT 'x')", "run COMMENT ON COLUMN t.b"),
            ("CREATE TABLE t (a INT, b INT MATERIALIZED a + 1)", "work it out in a view"),
            ("CREATE TABLE t (a INT, b INT ALIAS a)", "work it out in a view"),
            ("CREATE TABLE t (a INT NOT NULL ON CONFLICT FAIL)", "leave it out"),
            ("CREATE TABLE t (a INT INVISIBLE)", "leave it out"),
        ] {
            let e = unread(&one(sql)).expect_err(sql);
            assert!(e.to_string().contains(said), "{sql}: {e}");
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
        }
        for sql in [
            "DELETE FROM t WHERE id IN (SELECT id FROM t ORDER BY id LIMIT 1)", "DELETE FROM s.t AS x WHERE x.id = 1", "UPDATE t SET t.v = 1, v = 2", "UPDATE s.t AS x SET x.v = 1, t.v = 2, s.t.w = 3",
            "UPDATE \"T\" SET \"T\".v = 1", "TRUNCATE a, b RESTART IDENTITY CASCADE", "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = 1", "INSERT INTO TABLE t SELECT 1",
            "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN UPDATE SET t.v = 1",
        ] {
            unread(&one(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    /// `SET (a, b) = …` is one assignment a column, in an UPDATE, an ON CONFLICT and a MERGE.
    #[test]
    fn several_columns_set_at_once_are_set_one_by_one() {
        for (sql, apart) in [
            ("UPDATE t SET x = 9, (v, w) = (1, 2) WHERE id = 5", "UPDATE t SET x = 9, v = 1, w = 2 WHERE id = 5"),
            ("UPDATE t SET (v, w) = ROW(1, w + 1)", "UPDATE t SET v = 1, w = w + 1"),
            ("UPDATE t SET (v) = (1)", "UPDATE t SET v = 1"),
            ("UPDATE t SET (v, w) = (SELECT u.v, max(u.w) FROM u WHERE u.id = t.id)", "UPDATE t SET v = (SELECT CASE WHEN count(*) >= 0 THEN u.v END AS __one_of FROM u WHERE u.id = t.id), w = (SELECT max(u.w) AS __one_of FROM u WHERE u.id = t.id)"),
            ("UPDATE t SET (v, w) = (SELECT u.v, max(u.w) FROM u GROUP BY u.v)", "UPDATE t SET v = (SELECT CASE WHEN count(*) >= 0 THEN u.v END AS __one_of FROM u GROUP BY u.v), w = (SELECT max(u.w) AS __one_of FROM u GROUP BY u.v)"),
            ("UPDATE t SET (v, w) = (SELECT (SELECT max(w) FROM u), 'k')", "UPDATE t SET v = (SELECT (SELECT max(w) FROM u) AS __one_of), w = (SELECT 'k' AS __one_of)"),
            ("UPDATE t SET (v, w) = (SELECT * FROM u)", "UPDATE t SET v = (SELECT c0 AS __one_of FROM (SELECT * FROM u) AS __pondra_row (c0, c1)), w = (SELECT c1 AS __one_of FROM (SELECT * FROM u) AS __pondra_row (c0, c1))"),
            (
                "UPDATE t SET (v, w) = (SELECT u.a, u.b FROM u WHERE u.id = t.id ORDER BY u.z DESC LIMIT 1)",
                "UPDATE t SET v = (SELECT u.a AS __one_of FROM u WHERE u.id = t.id ORDER BY u.z DESC, u.a, u.b LIMIT 1), w = (SELECT u.b AS __one_of FROM u WHERE u.id = t.id ORDER BY u.z DESC, u.a, u.b LIMIT 1)",
            ),
            (
                "UPDATE t SET (v, w) = (SELECT a, b AS z FROM u ORDER BY 2 DESC LIMIT 1)",
                "UPDATE t SET v = (SELECT c0 AS __one_of FROM (SELECT a, b AS z FROM u ORDER BY 2 DESC, 1, 2 LIMIT 1) AS __pondra_row (c0, c1)), w = (SELECT c1 AS __one_of FROM (SELECT a, b AS z FROM u ORDER BY 2 DESC, 1, 2 LIMIT 1) AS __pondra_row (c0, c1))",
            ),
            ("INSERT INTO t VALUES (1, 2, 3) ON CONFLICT (id) DO UPDATE SET (v, w) = (excluded.v, 0)", "INSERT INTO t VALUES (1, 2, 3) ON CONFLICT (id) DO UPDATE SET v = excluded.v, w = 0"),
            ("MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN UPDATE SET (v, w) = (u.v, u.w)", "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN UPDATE SET v = u.v, w = u.w"),
        ] {
            let mut s = one(sql);
            set_apart(&mut s).unwrap();
            assert_eq!(s.to_string(), one(apart).to_string(), "{sql}");
        }
        for (sql, said) in [
            ("UPDATE t SET (v, w) = (1, 2, 3)", "number of columns does not match"),
            ("UPDATE t SET (v, w) = (SELECT 1)", "number of columns does not match"),
            ("UPDATE t SET (v, w) = 1", "a value for each column"),
        ] {
            let e = set_apart(&mut one(sql)).expect_err(sql);
            assert!(e.to_string().contains(said), "{sql}: {e}");
            assert_eq!(crate::codes::of(&e), "42601", "{sql}");
        }
    }
}
