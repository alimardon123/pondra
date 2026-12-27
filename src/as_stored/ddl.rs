//! The names a statement gives what it makes, kept as written, and those of what is there, as they are stored.
use super::*;
use datafusion::sql::sqlparser::ast::{
    ColumnOption, CopySource, CreateIndex, CreateTable, CreateTableLikeKind, CreateView, ForeignKeyConstraint, IndexColumn, ObjectType, TableConstraint,
};

impl Names<'_> {
    /// A new schema's name: a schema the catalog has, in its spelling; else as written.
    pub(super) fn created_schema(&mut self, name: &mut ObjectName) {
        let [ObjectNamePart::Identifier(i)] = &mut name.0[..] else { return };
        if self.known.schemas.iter().any(|s| same(s, &i.value)) {
            self.schema(i);
        } else {
            self.spelt(i);
        }
    }

    /// A new table: its name and columns as spelt, its query's columns under its list, its options and constraints read in its own scope.
    pub(super) fn create_table(&mut self, t: &mut CreateTable) {
        let names = self.named_anew(&mut t.name, t.temporary);
        let mut list = vec![];
        let mut known = true; // (each table a `LIKE t` in the list names has columns the lake knows)
        for c in &mut t.columns {
            match crate::rules::create::like_mut(c) {
                Some(table) => match self.stored(table).1 {
                    Some(cols) => list.extend(cols),
                    None => known = false,
                },
                None => list.push(self.spelt(&mut c.name)),
            }
        }
        let made = match &mut t.query {
            Some(q) => Scopes::query(self, q).and_then(|cols| renamed(Some(names_of(cols)), list.clone())),
            None => known.then(|| renamed(None, list.clone())).flatten(),
        };
        self.once(made.as_deref().unwrap_or(&list[..]));
        let like = t.like.as_mut().map(|(CreateTableLikeKind::Parenthesized(l) | CreateTableLikeKind::Plain(l))| &mut l.name);
        for n in like.into_iter().chain(&mut t.clone).chain(t.inherits.iter_mut().flatten()).chain(&mut t.partition_of) {
            self.stored(n);
        }
        let own = Rel::new(names, made);
        self.in_scope(std::slice::from_ref(&own), |s| {
            t.columns.iter_mut().flat_map(|c| &mut c.options).for_each(|o| s.option(&mut o.option, &own));
            t.constraints.iter_mut().for_each(|k| s.constraint(k, &own));
            s.reads(&mut t.partition_by);
            s.reads(&mut t.cluster_by);
            s.reads(&mut t.order_by);
            s.reads(&mut t.primary_key);
            s.reads(&mut t.distkey);
            s.reads(&mut t.sortkey);
        });
        self.made_with(&mut t.table_options, &own);
    }

    /// A new view: its name as spelt, its query first (it doesn't see itself), its columns under its list, its clauses and
    /// options in its own scope, and its TO.
    pub(super) fn create_view(&mut self, v: &mut CreateView) {
        self.named_anew(&mut v.name, v.temporary);
        let answer = Scopes::query(self, &mut v.query);
        let list = v.columns.iter_mut().map(|c| self.spelt(&mut c.name)).collect::<Vec<_>>();
        let made = answer.and_then(|cols| renamed(Some(names_of(cols)), list.clone()));
        self.once(made.as_deref().unwrap_or(&list[..]));
        let own = Rel::new(vec![], made);
        self.star_all(&mut v.cluster_by, &own);
        self.made_with(&mut v.options, &own);
        self.clauses(v, &own);
        if let Some(to) = &mut v.to {
            self.stored(to);
        }
    }

    /// A new index: its table as stored, and with it in scope its columns, its predicate and its INCLUDE; its own name is left.
    pub(super) fn create_index(&mut self, i: &mut CreateIndex) {
        let (names, cols) = self.stored(&mut i.table_name);
        let table = Rel::new(names, cols);
        self.in_scope(std::slice::from_ref(&table), |s| {
            s.index_cols(&mut i.columns);
            s.reads(&mut i.predicate);
        });
        self.star_all(&mut i.include, &table);
    }

    /// What a DROP names: a relation as stored, a schema by its spelling; any other kind is left.
    pub(super) fn dropped(&mut self, what: ObjectType, names: &mut [ObjectName]) {
        for name in names {
            match what {
                ObjectType::Table | ObjectType::View | ObjectType::MaterializedView => _ = self.stored(name),
                ObjectType::Schema => {
                    if let Some(ObjectNamePart::Identifier(i)) = name.0.last_mut() {
                        self.schema(i);
                    }
                }
                _ => {}
            }
        }
    }

    /// What a COPY names: a table as stored with its columns, or a query.
    pub(super) fn copied(&mut self, source: &mut CopySource) {
        match source {
            CopySource::Table { table_name, columns } => {
                let (names, cols) = self.stored(table_name);
                self.star_all(columns, &Rel::new(names, cols));
            }
            CopySource::Query(q) => _ = Scopes::query(self, q),
        }
    }

    /// `fresh`'s name of a table or view that is made, or a session's own, which is in lower case: it hides the lake's of that name.
    fn named_anew(&mut self, name: &mut ObjectName, temporary: bool) -> Vec<String> {
        if !temporary {
            return self.fresh(name);
        }
        self.folded(name);
        name.0.iter().filter_map(|p| p.as_ident()).map(ident).collect()
    }

    /// A new relation's name, given as written and then written: one the catalog knows is written as `stored` writes it; else its last
    /// part as spelt, and the part before it as a schema. Gives its parts, as written now.
    pub(super) fn fresh(&mut self, name: &mut ObjectName) -> Vec<String> {
        let key: Vec<String> = name.0.iter().filter_map(|p| p.as_ident()).map(ident).collect();
        if self.known_as(&key).is_some() {
            self.stored(name);
        } else {
            let mut parts: Vec<&mut Ident> = name.0.iter_mut().filter_map(|p| if let ObjectNamePart::Identifier(i) = p { Some(i) } else { None }).collect();
            let n = parts.len();
            if let Some(last) = parts.last_mut() {
                self.spelt(&mut **last);
            }
            if n >= 2 {
                self.schema(&mut *parts[n - 2]);
            }
        }
        name.0.iter().filter_map(|p| p.as_ident()).map(ident).collect()
    }

    /// A schema's name in the spelling the catalog has, the exact one first; a schema the catalog doesn't have is left as written.
    pub(super) fn schema(&mut self, i: &mut Ident) {
        let known = self.known;
        let found = known.schemas.iter().find(|s| **s == i.value).or_else(|| known.schemas.iter().find(|s| same(s, &i.value)));
        if let Some(stored) = found.cloned() {
            self.put(i, &stored);
        }
    }

    /// Refuses two of some names the same, in lower case: 42701. An empty name (an answer's with no name) is never the same as another.
    fn once(&mut self, names: &[String]) {
        let twice = names.iter().enumerate().find(|(i, n)| !n.is_empty() && names[..*i].iter().any(|m| same(m, n)));
        if let Some((_, n)) = twice {
            self.refuse(crate::friendly::given_twice(n));
        }
    }

    /// Each of `idents` is one of `star`'s columns, written as it is stored.
    pub(super) fn star_all(&mut self, idents: &mut [Ident], star: &Rel) {
        for i in idents {
            self.star_ident(i, star);
        }
    }

    /// The columns of an index or a key: each is an expression, which a bare name reads as a column of the table in scope.
    fn index_cols(&mut self, cols: &mut [IndexColumn]) {
        for c in cols {
            self.reads(&mut c.column.expr);
        }
    }

    /// One option of a column, read in the new table's scope; a key's columns and a FOREIGN KEY are as their own rules say.
    pub(super) fn option(&mut self, o: &mut ColumnOption, own: &Rel) {
        match o {
            ColumnOption::PrimaryKey(p) => self.index_cols(&mut p.columns),
            ColumnOption::Unique(u) => self.index_cols(&mut u.columns),
            ColumnOption::ForeignKey(f) => self.foreign(f, own),
            ColumnOption::Check(c) => self.reads(&mut *c.expr),
            ColumnOption::Default(e) | ColumnOption::Materialized(e) | ColumnOption::Alias(e) | ColumnOption::OnUpdate(e) => self.reads(e),
            ColumnOption::Ephemeral(e) => e.iter_mut().for_each(|e| self.reads(e)),
            ColumnOption::Generated { generation_expr, .. } => generation_expr.iter_mut().for_each(|e| self.reads(e)),
            _ => {} // (a collation, a comment, options in WITH (...) and the like are left as written)
        }
    }

    /// One table constraint, read as `option` reads a column's.
    pub(super) fn constraint(&mut self, k: &mut TableConstraint, own: &Rel) {
        match k {
            TableConstraint::Unique(u) => self.index_cols(&mut u.columns),
            TableConstraint::PrimaryKey(p) => self.index_cols(&mut p.columns),
            TableConstraint::Index(i) => self.index_cols(&mut i.columns),
            TableConstraint::Check(c) => self.reads(&mut *c.expr),
            TableConstraint::ForeignKey(f) => self.foreign(f, own),
            _ => {}
        }
    }

    /// A FOREIGN KEY: its columns are the new table's; its table is the new table itself where it names it, else as stored; its
    /// referred columns are that table's.
    fn foreign(&mut self, f: &mut ForeignKeyConstraint, own: &Rel) {
        self.star_all(&mut f.columns, own);
        let written: Vec<String> = f.foreign_table.0.iter().filter_map(|p| p.as_ident()).map(ident).collect();
        let tail = &own.names[own.names.len().saturating_sub(written.len())..];
        // (by its last name alone, where no table there has it)
        let known = self.known_as(&written).is_some();
        let itself = written.len() == tail.len() && written.iter().zip(tail).all(|(a, b)| same(a, b)) && (written.len() == own.names.len() || written.len() == 1 && !known);
        if itself {
            for (p, stored) in f.foreign_table.0.iter_mut().zip(tail) {
                if let ObjectNamePart::Identifier(i) = p {
                    self.put(i, stored);
                }
            }
            self.star_all(&mut f.referred_columns, own);
        } else {
            let (names, cols) = self.stored(&mut f.foreign_table);
            self.star_all(&mut f.referred_columns, &Rel::new(names, cols));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::as_stored::tests::written_of;

    #[test]
    fn names_are_written_as_they_are_stored() {
        let mut apart = vec![];
        for (sql, want) in [
            // a new table: its name and columns keep their spelling, a referred table is as stored (rules 1 and 5)
            (
                r#"CREATE TABLE Invoices (InvoiceID INT PRIMARY KEY, "Total" INT CHECK (total > 0), CustomerID INT REFERENCES customers (customerid))"#,
                r#"CREATE TABLE "Invoices" ("InvoiceID" INT PRIMARY KEY, "Total" INT CHECK ("Total" > 0), "CustomerID" INT REFERENCES "Customers" ("CustomerID"))"#,
            ),
            (
                concat!(
                    "CREATE TABLE Lines (OrderID INT, LineNo INT, Qty INT, CONSTRAINT pk PRIMARY KEY (orderid, lineno), ",
                    "UNIQUE (qty), CHECK (qty > 0), FOREIGN KEY (orderid) REFERENCES orders (orderid))",
                ),
                concat!(
                    r#"CREATE TABLE "Lines" ("OrderID" INT, "LineNo" INT, "Qty" INT, CONSTRAINT pk PRIMARY KEY ("OrderID", "LineNo"), "#,
                    r#"UNIQUE ("Qty"), CHECK ("Qty" > 0), FOREIGN KEY ("OrderID") REFERENCES "Orders"("OrderID"))"#,
                ),
            ),
            // a foreign key to the table itself, by its bare name and with its schema
            (
                "CREATE TABLE Parts (Id INT, Parent INT REFERENCES parts (id))",
                r#"CREATE TABLE "Parts" ("Id" INT, "Parent" INT REFERENCES "Parts" ("Id"))"#,
            ),
            (
                "CREATE TABLE sales.Parts (Id INT, Parent INT REFERENCES sales.parts (ID))",
                r#"CREATE TABLE sales."Parts" ("Id" INT, "Parent" INT REFERENCES sales."Parts" ("Id"))"#,
            ),
            // a table that isn't there is no other's name
            ("CREATE TABLE Parts (Id INT REFERENCES Nosuch (id))", r#"CREATE TABLE "Parts" ("Id" INT REFERENCES nosuch (id))"#),
            // the one that is there, not itself
            (
                "CREATE TABLE sales.Customers (Id INT REFERENCES customers (customerid))",
                r#"CREATE TABLE sales."Customers" ("Id" INT REFERENCES "Customers" ("CustomerID"))"#,
            ),
            // a table as a query's answer
            (
                "CREATE TABLE Copied AS SELECT customerid, total AS Sum FROM orders",
                r#"CREATE TABLE "Copied" AS SELECT "CustomerID", "Total" AS "Sum" FROM "Orders""#,
            ),
            (
                "CREATE TABLE J AS SELECT * FROM orders JOIN customers USING (customerid)",
                r#"CREATE TABLE "J" AS SELECT * FROM "Orders" JOIN "Customers" USING("CustomerID")"#,
            ),
            // a name that is replaced, and schemas (rule 5 and the schemas the catalog has)
            ("CREATE OR REPLACE TABLE orders (Id INT)", r#"CREATE OR REPLACE TABLE "Orders" ("Id" INT)"#),
            ("CREATE TABLE crm.Leads (Id INT)", r#"CREATE TABLE "Crm"."Leads" ("Id" INT)"#),
            ("CREATE TABLE MyLake.crm.Leads (Id INT)", r#"CREATE TABLE MyLake."Crm"."Leads" ("Id" INT)"#),
            ("CREATE SCHEMA crm", r#"CREATE SCHEMA "Crm""#),
            ("CREATE SCHEMA Hr", r#"CREATE SCHEMA "Hr""#),
            // another table's columns and rules, beside its own, in whose scope its options and constraints are
            (
                "CREATE TABLE Later (LIKE orders INCLUDING ALL, Extra INT, CHECK (total > 0), UNIQUE (extra))",
                r#"CREATE TABLE "Later" (LIKE "Orders"(including, all), "Extra" INT, CHECK ("Total" > 0), UNIQUE ("Extra"))"#,
            ),
            // a view: its columns, and its query's names under them
            (
                "CREATE VIEW V (A, B) AS SELECT customerid, total FROM orders",
                r#"CREATE VIEW "V" ("A", "B") AS SELECT "CustomerID", "Total" FROM "Orders""#,
            ),
            (
                "CREATE MATERIALIZED VIEW Totals AS SELECT customerid, sum(total) AS Total FROM orders GROUP BY customerid",
                r#"CREATE MATERIALIZED VIEW "Totals" AS SELECT "CustomerID", sum("Total") AS "Total" FROM "Orders" GROUP BY "CustomerID""#,
            ),
            // an index: its table, and its columns and predicate read in it
            (
                "CREATE INDEX i ON orders (customerid, (total + 1)) WHERE TOTAL > 1",
                r#"CREATE INDEX i ON "Orders"("CustomerID", ("Total" + 1)) WHERE "Total" > 1"#,
            ),
            // drops, a truncate, a copy, an explain
            ("DROP TABLE IF EXISTS ORDERS, \"customers\"", r#"DROP TABLE IF EXISTS "Orders", "Customers""#),
            ("DROP SCHEMA crm", r#"DROP SCHEMA "Crm""#),
            ("TRUNCATE orders", r#"TRUNCATE "Orders""#),
            ("COPY orders (customerid) TO 'f.csv'", r#"COPY "Orders" ("CustomerID") TO 'f.csv'"#),
            ("COPY (SELECT total FROM orders) TO 'f.csv'", r#"COPY (SELECT "Total" FROM "Orders") TO 'f.csv'"#),
            ("EXPLAIN SELECT total FROM orders", r#"EXPLAIN SELECT "Total" FROM "Orders""#),
        ] {
            let (got, _) = written_of(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            if got != want {
                apart.push(format!("{sql}\n  {got}\n  {want}"));
            }
        }
        assert!(apart.is_empty(), "{}", apart.join("\n"));
    }

    #[test]
    fn a_name_that_cannot_be_written_is_refused_by_its_sqlstate() {
        for (sql, code) in [
            // two of one new table's columns, or of a view's, the same (42701)
            ("CREATE TABLE t (Id INT, \"ID\" INT)", "42701"),
            ("CREATE TABLE d AS SELECT id AS A, 1 AS a FROM customers", "42701"),
            ("CREATE VIEW W (A, a) AS SELECT customerid, total FROM orders", "42701"),
            // a bare name with two spellings in one relation (42702, as a query's)
            ("CREATE INDEX i ON twice (id)", "42702"),
        ] {
            let e = written_of(sql).err().unwrap_or_else(|| panic!("{sql}: refused"));
            assert_eq!(crate::codes::of(&e), code, "{sql}");
        }
    }

    #[test]
    fn a_create_in_lower_case_says_false() {
        for sql in [
            "CREATE TABLE t2 (id INT PRIMARY KEY, n INT CHECK (n > 0))",
            "CREATE VIEW v2 AS SELECT p FROM lower",
            "CREATE INDEX ix ON lower (p)",
            "DROP TABLE t2",
        ] {
            let (_, changed) = written_of(sql).unwrap();
            assert!(!changed, "{sql}");
        }
    }
}
