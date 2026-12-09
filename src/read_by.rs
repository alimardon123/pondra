//! Who read a column lately (Q4, safe changes: reviews/data-quality-governance-2026-11-08.md). A change that breaks a
//! column's readers (a DROP or a RENAME: a TYPE only widens, which every reader still reads) is refused in a protected
//! database while the history holds statements that read the column (`pondra.history`'s `columns`), naming who ran them
//! and how many, as the views and tasks that read it are named (`rules::alter::used_by`). A `deprecated` tag holding a date
//! that has passed, on the column or on its table, lifts it: its readers were told (`about::deprecated`), and had until
//! then. A branch (`CREATE DATABASE dev CLONE prod`) is never protected: there they are told of, and it goes ahead.
use crate::ddl::Change;
use crate::store::{Lake, TableMeta};
use anyhow::Result;

/// The refusal, or the notice, for a change to `column` of `table` (its name in the lake, `m` its entry).
pub(crate) async fn check(lake: &Lake, table: &str, m: &TableMeta, column: &str, change: &Change) -> Result<()> {
    if !matches!(change, Change::Drop { .. } | Change::Rename(_)) {
        return Ok(());
    }
    let protected = crate::protect::protected(lake).await?;
    if !protected && !crate::branch::is_clone(lake).await? {
        return Ok(()); // (readers seen block only in a protected database: elsewhere a change is a developer's to make)
    }
    let today = chrono::DateTime::from_timestamp_millis(crate::log::now_ms() as i64).map(|d| d.date_naive());
    let tags = m.col(m.stored(column).unwrap_or(column)).and_then(|c| c.about.as_deref()).into_iter().chain([&m.about]);
    if protected && tags.filter_map(deprecated_on).any(|on| today.is_some_and(|t| on <= t)) {
        return Ok(());
    }
    let seen = readers(lake, table, column).await?;
    if seen.is_empty() {
        return Ok(());
    }
    let days: u64 = crate::env::value("PONDRA_HISTORY_DAYS");
    let said = format!("{column} of {table} was read in the last {days} days by {}", by(&seen));
    if protected {
        let mark = format!("ALTER TABLE {} ALTER COLUMN {} SET TAG deprecated = 'YYYY-MM-DD'", crate::objects::name_sql(table), crate::objects::ident(column));
        return Err(crate::codes::coded("2BP01", format!("{said}: tell them first, {mark}, and change it once that day has passed")));
    }
    crate::routines::heard(crate::answer::Notice::notice(format!("{said}: in a protected database this waits for a deprecated date to pass")));
    Ok(())
}

/// Each user who ran a statement that read `column` of `table` and went well, in the history kept, and how many: most first.
pub(crate) async fn readers(lake: &Lake, table: &str, column: &str) -> Result<Vec<(String, i64)>> {
    if lake.cat.meta(&crate::store::table_key(crate::history::TABLE)).await?.is_none_or(|m| !m.columns().any(|(c, _)| c == "columns")) {
        return Ok(vec![]); // (no history yet, or one kept before it noted columns: none seen)
    }
    // (every row, whoever asks: work no door started reads as the node, as `learned::read` does)
    let ctx = crate::query::session_for(lake, "SELECT * FROM pondra.history", "", None, &crate::auth::Principal::node().scope).await?;
    let history = ctx.table_provider("pondra.history").await?;
    readers_in(&ctx, history, table, column).await
}

/// `readers` over a history's rows.
async fn readers_in(ctx: &datafusion::prelude::SessionContext, history: std::sync::Arc<dyn datafusion::catalog::TableProvider>, table: &str, column: &str) -> Result<Vec<(String, i64)>> {
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion::functions_nested::expr_fn::array_has;
    use datafusion::prelude::{col, lit};
    let read = col("outcome").eq(lit("ok")).and(array_has(col("columns"), lit(format!("{table}.{column}"))));
    let batches = ctx.read_table(history)?.filter(read)?.aggregate(vec![col("user")], vec![count(lit(1)).alias("n")])?.collect().await?;
    let mut seen = vec![];
    for b in &batches {
        let users = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8)?;
        let users = datafusion::arrow::array::AsArray::as_string::<i32>(&users);
        let counts = datafusion::arrow::compute::cast(b.column(1), &datafusion::arrow::datatypes::DataType::Int64)?;
        let counts = datafusion::arrow::array::AsArray::as_primitive::<datafusion::arrow::datatypes::Int64Type>(&counts);
        seen.extend((0..b.num_rows()).map(|i| (users.value(i).to_string(), counts.value(i))));
    }
    seen.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(seen)
}

/// Who, as the refusal says them: `bi_reader (412 statements) and etl (31)`, the first five and how many more.
fn by(seen: &[(String, i64)]) -> String {
    let shown: Vec<String> = seen.iter().take(5).enumerate().map(|(i, (user, n))| {
        let user = if user.is_empty() { "the node" } else { user };
        match (i, n) {
            (0, 1) => format!("{user} (1 statement)"),
            (0, _) => format!("{user} ({n} statements)"),
            _ => format!("{user} ({n})"),
        }
    }).collect();
    let more = seen.len().saturating_sub(shown.len());
    match (&shown[..], more) {
        ([one], 0) => one.clone(),
        (_, 0) => format!("{} and {}", shown[..shown.len() - 1].join(", "), shown[shown.len() - 1]),
        _ => format!("{} and {more} more", shown.join(", ")),
    }
}

/// The day a `deprecated` tag says (`deprecated = '2026-12-31'`, or words after it: `'2026-12-31, use orders_v2'`).
fn deprecated_on(about: &crate::store::About) -> Option<chrono::NaiveDate> {
    let (_, said) = crate::store::tags(about).find(|(t, _)| t.eq_ignore_ascii_case("deprecated"))?;
    let day = said?.trim().get(..10)?;
    let [y, m, d] = <[&str; 3]>::try_from(day.split('-').collect::<Vec<_>>()).ok()?;
    chrono::NaiveDate::from_ymd_opt(y.parse().ok()?, m.parse().ok()?, d.parse().ok()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readers_are_said_most_first_five_at_most() {
        let s = |v: &[(&str, i64)]| by(&v.iter().map(|(u, n)| (u.to_string(), *n)).collect::<Vec<_>>());
        assert_eq!(s(&[("ann", 1)]), "ann (1 statement)");
        assert_eq!(s(&[("bi_reader", 412), ("etl", 31)]), "bi_reader (412 statements) and etl (31)");
        assert_eq!(s(&[("a", 9), ("b", 8), ("c", 7), ("d", 6), ("e", 5), ("f", 4), ("g", 3)]), "a (9 statements), b (8), c (7), d (6), e (5) and 2 more");
        assert_eq!(s(&[("", 2)]), "the node (2 statements)");
    }

    /// Who read a column: the users whose statements that went well named it, by how many, most first; a failed one, a
    /// column of the same name in another table, and a row with no columns (a write's) are no reader.
    #[tokio::test]
    async fn readers_are_who_read_the_column_and_went_well() -> Result<()> {
        use datafusion::arrow::array::{ListBuilder, StringArray, StringBuilder};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let rows: [(&str, &str, Option<&[&str]>); 6] = [("ann", "ok", Some(&["t.x", "t.y"])), ("ann", "ok", Some(&["t.x"])), ("bob", "ok", Some(&["t.x"])),
            ("bob", "failed", Some(&["t.x"])), ("cy", "ok", Some(&["s.t.x", "u.x"])), ("dan", "ok", None)];
        let mut columns = ListBuilder::new(StringBuilder::new());
        for (_, _, named) in &rows {
            match named {
                Some(named) => {
                    named.iter().for_each(|c| columns.values().append_value(c));
                    columns.append(true);
                }
                None => columns.append(false),
            }
        }
        let schema = Arc::new(Schema::new(vec![Field::new("user", DataType::Utf8, false), Field::new("outcome", DataType::Utf8, false),
            Field::new("columns", DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))), true)]));
        let batch = datafusion::arrow::array::RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))), Arc::new(columns.finish())])?;
        let history = Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]])?);
        let ctx = datafusion::prelude::SessionContext::new();
        assert_eq!(readers_in(&ctx, history.clone(), "t", "x").await?, [("ann".to_string(), 2), ("bob".to_string(), 1)]);
        assert_eq!(readers_in(&ctx, history.clone(), "t", "y").await?, [("ann".to_string(), 1)]);
        assert_eq!(readers_in(&ctx, history, "t", "z").await?, []);
        Ok(())
    }

    #[test]
    fn a_deprecated_tag_says_its_day() {
        let tagged = |v: serde_json::Value| {
            let mut a = crate::store::About::new();
            a.insert(crate::store::TAGS.into(), v);
            a
        };
        let day = |y, m, d| chrono::NaiveDate::from_ymd_opt(y, m, d);
        assert_eq!(deprecated_on(&tagged(serde_json::json!({"deprecated": "2026-12-31"}))), day(2026, 12, 31));
        assert_eq!(deprecated_on(&tagged(serde_json::json!({"deprecated": "2027-01-15, use orders_v2"}))), day(2027, 1, 15));
        assert_eq!(deprecated_on(&tagged(serde_json::json!({"deprecated": "use orders_v2"}))), None, "words, no day: never lifts it");
        assert_eq!(deprecated_on(&tagged(serde_json::json!({"deprecated": null}))), None);
        assert_eq!(deprecated_on(&crate::store::About::new()), None);
    }
}
