//! The names in what a statement says as a text: the options of a table or a view that name its columns (`ttl = 'seen:3600'`,
//! `delete_when = 'op = ''D'''`), and a view's clauses, which its options carry (`view_clauses.rs`).
use super::*;
use crate::text::{list_of, listed, names, unquoted};
use datafusion::sql::sqlparser::ast::{CreateTableOptions, CreateView, SqlOption, Value};

impl Names<'_> {
    /// The options of a new table or view whose rows are `of`.
    pub(super) fn made_with(&mut self, options: &mut CreateTableOptions, of: &Rel) {
        if let CreateTableOptions::With(o) | CreateTableOptions::Options(o) | CreateTableOptions::TableProperties(o) = options {
            self.options(o, of);
        }
    }

    /// The options that name `of`'s columns, each as its reader reads it: a name as it is, a list of them, or expressions.
    pub(super) fn options(&mut self, options: &mut [SqlOption], of: &Rel) {
        for option in options {
            let SqlOption::KeyValue { key, value } = option else { continue };
            let key = key.value.to_lowercase();
            if !["cluster_by", "delete_when", "merge", "order_by", "partition_by", "sequence_by", "time", "track", "ttl"].contains(&key.as_str()) {
                continue;
            }
            let text = match &*value {
                Expr::Value(v) => match &v.value {
                    Value::SingleQuotedString(s) => s.clone(),
                    _ => continue,
                },
                Expr::Identifier(i) if key == "order_by" => ident(i),
                _ => {
                    self.in_scope(std::slice::from_ref(of), |s| s.reads(value));
                    continue;
                }
            };
            let with = match key.as_str() {
                "order_by" => as_in(of, &text),
                "ttl" => text.rsplit_once(':').map_or_else(|| text.clone(), |(c, secs)| format!("{}:{secs}", as_in(of, c))),
                "cluster_by" | "time" => list_of(&names(&text).iter().map(|c| as_in(of, c)).collect::<Vec<_>>()),
                "merge" => {
                    let each = names(&text).into_iter().map(|m| m.rsplit_once(':').map(|(c, how)| format!("{}:{how}", listed(&as_in(of, &unquoted(c))))).unwrap_or(m));
                    each.collect::<Vec<_>>().join(", ")
                }
                _ => self.expressions(&text, of),
            };
            if with != text {
                *value = Expr::value(Value::SingleQuotedString(with));
                self.changed = true;
            }
        }
    }

    /// What a view says before its query, of its own rows `of`: its key, its checks and its facts. (The tasks it follows are left.)
    pub(super) fn clauses(&mut self, v: &mut CreateView, of: &Rel) {
        crate::view_clauses::placed(v, |said| {
            let before = std::mem::take(&mut self.changed);
            let columns = said.key.iter_mut().chain(said.facts.iter_mut().flat_map(|f| &mut f.columns));
            for c in columns {
                let stored = as_in(of, c);
                self.changed |= stored != *c;
                *c = stored;
            }
            for e in &mut said.expect {
                e.check = self.expressions(&e.check, of);
            }
            for (table, columns) in said.facts.iter_mut().filter_map(|f| f.references.as_mut()) {
                let mut name = ObjectName(table.split('.').map(|p| ObjectNamePart::Identifier(Ident::with_quote('"', p))).collect());
                let (names, cols) = self.stored(&mut name);
                *table = crate::text::object(&name);
                let of = Rel::new(names, cols);
                columns.iter_mut().for_each(|c| *c = as_in(&of, c));
            }
            self.changed |= before;
        });
    }

    /// Expressions, separated by commas, over `of`; as they are where nothing changes, or where they can't be read.
    pub(super) fn expressions(&mut self, text: &str, of: &Rel) -> String {
        let Ok(mut all) = crate::layout::exprs(text) else { return text.to_string() };
        let before = std::mem::take(&mut self.changed);
        self.in_scope(std::slice::from_ref(of), |s| {
            for e in &mut all {
                s.reads(e);
                let _ = crate::walk::visit_mut(e, &mut Called(s));
            }
        });
        let changed = std::mem::replace(&mut self.changed, before);
        self.changed |= changed;
        if changed { all.iter().map(crate::text::print).collect::<Vec<_>>().join(", ") } else { text.to_string() }
    }
}

/// `column` as `of` has it; as it is, where it has none.
fn as_in(of: &Rel, column: &str) -> String {
    match one(std::slice::from_ref(of), &Ident::with_quote('"', column)) {
        Found::As(stored) => stored,
        _ => column.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::as_stored::tests::written_of;

    /// An option's columns are written as their readers read them: a name as it is, an expression's in quotes.
    #[test]
    fn options_name_their_columns_as_they_are_stored() {
        for (sql, want) in [
            (
                "CREATE TABLE T (Id INT, Seen TIMESTAMP, \"A,b\" INT) WITH (ttl = 'seen:3600', order_by = 'SEEN', cluster_by = 'id, \"a,B\"', partition_by = 'day(seen)', merge = 'ID:sum', publish = 'delta')",
                r#"CREATE TABLE "T" ("Id" INT, "Seen" TIMESTAMP, "A,b" INT) WITH (ttl = 'Seen:3600', order_by = 'Seen', cluster_by = 'Id, "A,b"', partition_by = 'day("Seen")', merge = 'Id:sum', publish = 'delta')"#,
            ),
            ("CREATE TABLE T (Id INT) WITH (order_by = id)", r#"CREATE TABLE "T" ("Id" INT) WITH (order_by = 'Id')"#),
            ("CREATE TABLE T (Id INT) WITH (cluster_by = (id))", r#"CREATE TABLE "T" ("Id" INT) WITH (cluster_by = ("Id"))"#),
            ("ALTER TABLE orders SET (cluster_by = 'customerid')", r#"ALTER TABLE "Orders" SET (cluster_by = 'CustomerID')"#),
            (
                "CREATE MATERIALIZED VIEW V WITH (sequence_by = total, delete_when = 'total = 0') AS SELECT * FROM orders",
                r#"CREATE MATERIALIZED VIEW "V" WITH (sequence_by = "Total", delete_when = '"Total" = 0') AS SELECT * FROM "Orders""#,
            ),
            // one that isn't there, and one no reader could read
            ("CREATE TABLE T (Id INT) WITH (ttl = 'gone:60', partition_by = 'day(')", r#"CREATE TABLE "T" ("Id" INT) WITH (ttl = 'gone:60', partition_by = 'day(')"#),
        ] {
            assert_eq!(written_of(sql).unwrap().0, want, "{sql}");
        }
    }
}
