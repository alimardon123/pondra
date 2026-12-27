//! The names of a write, as they are stored: its target, the columns it names, and all that reads them.
use super::*;
use datafusion::sql::sqlparser::ast::{
    Assignment, AssignmentTarget, ConflictTarget, Delete, FromTable, Insert, Merge, MergeAction, MergeClause, MergeClauseKind, OnConflict, OnConflictAction,
    OnInsert, OutputClause, TableObject, Update, UpdateTableFromKind,
};

impl Names<'_> {
    /// An INSERT: its source query first, then its target and columns, its conflict clause, its SET and its RETURNING.
    pub(super) fn insert(&mut self, i: &mut Insert) -> Option<Vec<Col>> {
        if let Some(source) = &mut i.source {
            Scopes::query(self, source);
        }
        let alias = i.table_alias.as_mut().map(|a| self.spelt(&mut a.alias));
        let target = match &mut i.table {
            TableObject::TableName(name) => self.target(name, alias),
            other => {
                self.reads(other);
                self.untold()
            }
        };
        i.columns.iter_mut().for_each(|c| self.into(&target, c));
        if let (TableObject::TableName(table), Some(OnInsert::OnConflict(OnConflict { conflict_target: Some(ConflictTarget::OnConstraint(name)), .. }))) = (&i.table, &mut i.on) {
            if let Some(ObjectNamePart::Identifier(name)) = name.0.last_mut() {
                self.rule(table, name);
            }
        }
        if let Some(on) = &mut i.on {
            self.insert_on(on, &target);
        }
        self.in_scope(std::slice::from_ref(&target), |s| i.assignments.iter_mut().for_each(|a| s.set(&target, a)));
        let shown = [target.clone()];
        i.returning.as_mut().and_then(|items| self.in_scope(&shown, |s| s.returned(items, &shown)))
    }

    /// An UPDATE: its target, then its FROM beside it, under which its SET, WHERE and RETURNING are read. The target's joins, ORDER BY
    /// and LIMIT (MySQL's) are left as written: a later step refuses them.
    pub(super) fn update(&mut self, u: &mut Update) -> Option<Vec<Col>> {
        let target = self.target_of(&mut u.table.relation);
        let from = match &mut u.from {
            Some(UpdateTableFromKind::BeforeSet(items) | UpdateTableFromKind::AfterSet(items)) => self.sources(items),
            None => vec![],
        };
        let shown = [vec![target.clone()], from].concat();
        self.apart(&shown);
        self.state.scopes.push(own_name(&u.table.relation, &target));
        let answer = self.in_scope(&shown, |s| {
            u.assignments.iter_mut().for_each(|a| s.set(&target, a));
            if let Some(e) = &mut u.selection {
                s.reads(e);
            }
            u.returning.as_mut().and_then(|items| s.returned(items, &shown))
        });
        self.state.scopes.pop();
        answer
    }

    /// A DELETE: its first FROM item is the target; its USING beside it, under which its WHERE and RETURNING are read. The target's
    /// joins, the FROM's other items, TABLES, ORDER BY and LIMIT are left as written: a later step refuses them.
    pub(super) fn delete(&mut self, d: &mut Delete) -> Option<Vec<Col>> {
        let items = match &mut d.from {
            FromTable::WithFromKeyword(items) | FromTable::WithoutKeyword(items) => items,
        };
        let (target, own) = match items.first_mut() {
            Some(first) => {
                let target = self.target_of(&mut first.relation);
                let own = own_name(&first.relation, &target);
                (target, own)
            }
            None => (self.untold(), vec![]),
        };
        let using = match &mut d.using {
            Some(u) => self.sources(u),
            None => vec![],
        };
        let shown = [vec![target], using].concat();
        self.apart(&shown);
        self.state.scopes.push(own);
        let answer = self.in_scope(&shown, |s| {
            if let Some(e) = &mut d.selection {
                s.reads(e);
            }
            d.returning.as_mut().and_then(|items| s.returned(items, &shown))
        });
        self.state.scopes.pop();
        answer
    }

    /// A MERGE: its target and source may not share a last name (42712). Its ON reads both; each WHEN clause sees what its kind says;
    /// its RETURNING reads both, the source first.
    pub(super) fn merge(&mut self, m: &mut Merge) -> Option<Vec<Col>> {
        let target = self.target_of(&mut m.table);
        let source = self.factor(&mut m.source, &[]);
        let both = [source.clone(), vec![target.clone()]].concat();
        self.apart(&both);
        if let Some(name) = source.iter().find(|s| same_last(s, &target)).and_then(|s| s.names.last()) {
            self.refuse(crate::codes::coded("42712", format!("name \"{name}\" specified more than once")));
        }
        self.in_scope(&both, |s| s.reads(&mut *m.on));
        for c in &mut m.clauses {
            let seen = match c.clause_kind {
                MergeClauseKind::Matched => both.clone(),
                MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => source.clone(),
                MergeClauseKind::NotMatchedBySource => vec![target.clone()],
            };
            self.in_scope(&seen, |s| s.merge_clause(c, &target));
        }
        let items = m.output.as_mut().map(items_of);
        items.and_then(|items| self.in_scope(&both, |s| s.returned(items, &both)))
    }

    /// A write's target: a table as stored (never a WITH query's), its alias's name alone where it has one.
    fn target(&mut self, name: &mut ObjectName, alias: Option<String>) -> Rel {
        let (names, cols) = self.stored(name);
        Rel::new(alias.map_or(names, |a| vec![a]), cols)
    }

    /// A write's target as a factor: a plain table (its alias written by `named`); any other factor is read, its columns not known.
    fn target_of(&mut self, f: &mut TableFactor) -> Rel {
        match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                let alias = alias.as_mut().map(|a| {
                    self.named(a);
                    a.name.value.clone()
                });
                self.target(name, alias)
            }
            other => {
                self.reads(other);
                self.untold()
            }
        }
    }

    /// A write's RETURNING, under `shown` (the caller has pushed it): each item's names read, and what it answers.
    fn returned(&mut self, items: &mut [SelectItem], shown: &[Rel]) -> Option<Vec<Col>> {
        items.iter_mut().for_each(|item| self.item(item, shown));
        answer_names(items, shown).map(as_cols)
    }

    /// An assignment: the target's columns it names, by `into`; then its value's names, read.
    fn set(&mut self, target: &Rel, a: &mut Assignment) {
        match &mut a.target {
            AssignmentTarget::ColumnName(name) => self.into(target, name),
            AssignmentTarget::Tuple(names) => names.iter_mut().for_each(|n| self.into(target, n)),
        }
        self.reads(&mut a.value);
    }

    /// A name a write gives as a column of `target`, by its first part. Where that is no column but the target's own last name,
    /// and a part follows, the first is the target's name and the second its column; `SET items.City` writes only `items`.
    fn into(&mut self, target: &Rel, name: &mut ObjectName) {
        let [ObjectNamePart::Identifier(first), rest @ ..] = &mut name.0[..] else { return };
        let is_name = target.names.last().is_some_and(|n| same(n, &first.value))
            && matches!(one(std::slice::from_ref(target), first), Found::No | Found::Unsure);
        match rest.first_mut() {
            Some(ObjectNamePart::Identifier(col)) if is_name => {
                let name = target.names.last().cloned().unwrap_or_default();
                self.put(first, &name);
                self.star_ident(col, target);
            }
            _ => self.star_ident(first, target),
        }
    }

    /// An INSERT's conflict clause: the target and EXCLUDED (the row it tried) are in scope, and so is MySQL's ON DUPLICATE KEY UPDATE.
    fn insert_on(&mut self, on: &mut OnInsert, target: &Rel) {
        let excluded = Rel::new(vec!["excluded".to_string()], target.columns.clone());
        self.in_scope(&[target.clone(), excluded], |s| match on {
            OnInsert::DuplicateKeyUpdate(assignments) => assignments.iter_mut().for_each(|a| s.set(target, a)),
            OnInsert::OnConflict(c) => s.conflict(c, target),
            _ => {}
        });
    }

    /// An ON CONFLICT clause: its columns of the target; its DO UPDATE's SET and WHERE.
    fn conflict(&mut self, c: &mut OnConflict, target: &Rel) {
        if let Some(ConflictTarget::Columns(cols)) = &mut c.conflict_target {
            cols.iter_mut().for_each(|i| self.star_ident(i, target));
        }
        if let OnConflictAction::DoUpdate(d) = &mut c.action {
            d.assignments.iter_mut().for_each(|a| self.set(target, a));
            if let Some(e) = &mut d.selection {
                self.reads(e);
            }
        }
    }

    /// One WHEN clause: its predicate; an INSERT's columns and values and WHERE; an UPDATE's SET and two WHEREs; a DELETE has none.
    fn merge_clause(&mut self, c: &mut MergeClause, target: &Rel) {
        if let Some(p) = &mut c.predicate {
            self.reads(p);
        }
        match &mut c.action {
            MergeAction::Insert(ins) => {
                ins.columns.iter_mut().for_each(|n| self.into(target, n));
                self.reads(&mut ins.kind);
                if let Some(p) = &mut ins.insert_predicate {
                    self.reads(p);
                }
            }
            MergeAction::Update(up) => {
                up.assignments.iter_mut().for_each(|a| self.set(target, a));
                if let Some(p) = &mut up.update_predicate {
                    self.reads(p);
                }
                if let Some(p) = &mut up.delete_predicate {
                    self.reads(p);
                }
            }
            MergeAction::Delete { .. } => {}
        }
    }
}

/// Whether two relations' last names are the same, whatever their schemas.
fn same_last(a: &Rel, b: &Rel) -> bool { matches!((a.names.last(), b.names.last()), (Some(x), Some(y)) if same(x, y)) }

/// A write's output items, whether it says OUTPUT or RETURNING.
fn items_of(o: &mut OutputClause) -> &mut Vec<SelectItem> {
    match o {
        OutputClause::Output { select_items, .. } | OutputClause::Returning { select_items, .. } => select_items,
    }
}

/// A write's target by its own name, which its alias hides: seen last, so that what still says it is written as stored and refused by
/// that name (42P01, `friendly.rs`).
fn own_name(target: &TableFactor, shown: &Rel) -> Vec<Rel> {
    match target {
        TableFactor::Table { name, alias: Some(_), .. } => vec![Rel::new(words(name), shown.columns.clone())],
        _ => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::written_of;

    #[test]
    fn names_are_written_as_they_are_stored() {
        let mut apart = vec![];
        for (sql, want) in [
            // INSERT: the target and its columns (rule 2), the source query, a conflict clause, RETURNING
            ("INSERT INTO orders (customerid, TOTAL) SELECT id, 1 FROM customers", r#"INSERT INTO "Orders" ("CustomerID", "Total") SELECT id, 1 FROM "Customers""#),
            ("INSERT INTO orders (total) VALUES (1)", r#"INSERT INTO "Orders" ("Total") VALUES (1)"#),
            ("INSERT INTO sales.orders (total) VALUES (1)", r#"INSERT INTO sales."Orders" ("Total") VALUES (1)"#),
            (
                concat!(
                    "INSERT INTO orders (total) VALUES (1) ON CONFLICT (orderid) DO UPDATE SET total = orders.total + EXCLUDED.total ",
                    "WHERE Orders.total > 1 RETURNING orderid AS Id, total"
                ),
                concat!(
                    r#"INSERT INTO "Orders" ("Total") VALUES (1) ON CONFLICT("OrderID") DO UPDATE SET "Total" = "Orders"."Total" + excluded."Total" "#,
                    r#"WHERE "Orders"."Total" > 1 RETURNING "OrderID" AS "Id", "Total""#
                ),
            ),
            (
                "INSERT INTO orders (total) VALUES (1) ON CONFLICT (customerid) DO NOTHING",
                r#"INSERT INTO "Orders" ("Total") VALUES (1) ON CONFLICT("CustomerID") DO NOTHING"#,
            ),
            (
                "INSERT INTO orders (total) VALUES (1) ON CONFLICT ON CONSTRAINT orders_pkey DO NOTHING",
                r#"INSERT INTO "Orders" ("Total") VALUES (1) ON CONFLICT ON CONSTRAINT "Orders_pkey" DO NOTHING"#,
            ),
            (
                "INSERT INTO orders (customerid) VALUES (1) ON CONFLICT (customerid) DO UPDATE SET total = 2 WHERE total > 0",
                r#"INSERT INTO "Orders" ("CustomerID") VALUES (1) ON CONFLICT("CustomerID") DO UPDATE SET "Total" = 2 WHERE "Total" > 0"#,
            ),
            (
                "WITH orders AS (SELECT 1 AS a) INSERT INTO orders (total) SELECT a FROM ORDERS",
                r#"WITH orders AS (SELECT 1 AS a) INSERT INTO "Orders" ("Total") SELECT a FROM orders"#,
            ),
            // UPDATE: the target, its FROM beside it, the SET, WHERE and RETURNING (rules 1, 2, 3, 6)
            (
                "UPDATE orders SET total = total + 1 WHERE customerid IN (SELECT id FROM customers)",
                r#"UPDATE "Orders" SET "Total" = "Total" + 1 WHERE "CustomerID" IN (SELECT id FROM "Customers")"#,
            ),
            (
                concat!(
                    "UPDATE orders AS o SET total = c.items FROM customers C WHERE c.customerid = O.customerid ",
                    "RETURNING *"
                ),
                r#"UPDATE "Orders" AS o SET "Total" = c."Items" FROM "Customers" c WHERE c."CustomerID" = o."CustomerID" RETURNING *"#,
            ),
            // (its own name, which its alias hides: refused by it)
            ("UPDATE orders AS o SET total = Orders.total + 1", r#"UPDATE "Orders" AS o SET "Total" = "Orders"."Total" + 1"#),
            ("UPDATE orders SET total = DEFAULT", r#"UPDATE "Orders" SET "Total" = DEFAULT"#),
            ("UPDATE orders SET (customerid, total) = (1, 2)", r#"UPDATE "Orders" SET ("CustomerID", "Total") = (1, 2)"#),
            ("UPDATE orders SET orders.total = 1", r#"UPDATE "Orders" SET "Orders"."Total" = 1"#),
            ("UPDATE public.orders SET total = 1 FROM sales.orders", r#"UPDATE public."Orders" SET "Total" = 1 FROM sales."Orders""#),
            (
                "UPDATE orders SET total = c.items FROM customers AS c WHERE c.customerid = orders.customerid",
                r#"UPDATE "Orders" SET "Total" = c."Items" FROM "Customers" AS c WHERE c."CustomerID" = "Orders"."CustomerID""#,
            ),
            (
                "UPDATE orders SET total = 1 WHERE customerid = 1 RETURNING total AS t, customerid",
                r#"UPDATE "Orders" SET "Total" = 1 WHERE "CustomerID" = 1 RETURNING "Total" AS t, "CustomerID""#,
            ),
            // DELETE: the target, its USING beside it, the WHERE and RETURNING (rules 1, 2, 3)
            (
                "DELETE FROM orders USING customers AS c WHERE c.customerid = orders.customerid",
                r#"DELETE FROM "Orders" USING "Customers" AS c WHERE c."CustomerID" = "Orders"."CustomerID""#,
            ),
            ("DELETE FROM orders WHERE total > 1 RETURNING customerid", r#"DELETE FROM "Orders" WHERE "Total" > 1 RETURNING "CustomerID""#),
            ("DELETE FROM Orders AS o WHERE o.Total = 1", r#"DELETE FROM "Orders" AS o WHERE o."Total" = 1"#),
            (
                "DELETE FROM orders USING customers WHERE customers.name = 'x' RETURNING customers.name",
                r#"DELETE FROM "Orders" USING "Customers" WHERE "Customers"."Name" = 'x' RETURNING "Customers"."Name""#,
            ),
            // MERGE: the target and source, the ON, each WHEN clause as its kind sees (rules 2, 3, 5)
            (
                "MERGE INTO y USING x ON y.id = x.id WHEN NOT MATCHED THEN INSERT (id, m) VALUES (id, n)",
                r#"MERGE INTO y USING x ON y."ID" = x."Id" WHEN NOT MATCHED THEN INSERT ("ID", "M") VALUES ("Id", "N")"#,
            ),
            (
                concat!(
                    "MERGE INTO orders USING customers ON orders.customerid = customers.customerid ",
                    "WHEN MATCHED THEN UPDATE SET total = customers.items"
                ),
                r#"MERGE INTO "Orders" USING "Customers" ON "Orders"."CustomerID" = "Customers"."CustomerID" WHEN MATCHED THEN UPDATE SET "Total" = "Customers"."Items""#,
            ),
            (
                "MERGE INTO orders USING customers ON TRUE WHEN NOT MATCHED BY SOURCE AND total > 1 THEN DELETE",
                r#"MERGE INTO "Orders" USING "Customers" ON true WHEN NOT MATCHED BY SOURCE AND "Total" > 1 THEN DELETE"#,
            ),
            (
                "MERGE INTO orders USING customers ON TRUE WHEN NOT MATCHED THEN INSERT (customerid) VALUES (customerid)",
                r#"MERGE INTO "Orders" USING "Customers" ON true WHEN NOT MATCHED THEN INSERT ("CustomerID") VALUES ("CustomerID")"#,
            ),
            (
                "MERGE INTO orders USING customers ON TRUE WHEN MATCHED THEN DELETE RETURNING customers.name, total",
                r#"MERGE INTO "Orders" USING "Customers" ON true WHEN MATCHED THEN DELETE RETURNING "Customers"."Name", "Total""#,
            ),
            (
                concat!(
                    "MERGE INTO orders AS o USING customers AS c ON o.customerid = c.customerid WHEN MATCHED AND c.items > 1 THEN UPDATE SET total = 1 ",
                    "WHEN NOT MATCHED THEN INSERT (customerid, total) VALUES (c.customerid, 1)"
                ),
                concat!(
                    r#"MERGE INTO "Orders" AS o USING "Customers" AS c ON o."CustomerID" = c."CustomerID" WHEN MATCHED AND c."Items" > 1 "#,
                    r#"THEN UPDATE SET "Total" = 1 WHEN NOT MATCHED THEN INSERT ("CustomerID", "Total") VALUES (c."CustomerID", 1)"#
                ),
            ),
        ] {
            let (got, _) = written_of(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            if got != want {
                apart.push(format!("{sql}\n  {got}\n  {want}"));
            }
        }
        assert!(apart.is_empty(), "{}", apart.join("\n"));
    }

    #[test]
    fn a_write_is_refused_by_its_sqlstate() {
        for (sql, code) in [
            // a column that two spellings of the target have, none exact (rule 2)
            ("INSERT INTO twice (id) VALUES (1)", "42702"),
            ("INSERT INTO twice (Id) VALUES (1) ON CONFLICT (id) DO NOTHING", "42702"),
            ("UPDATE twice SET id = 1", "42702"),
            // a relation named twice in one write (rule 5, and MERGE's last names)
            (r#"UPDATE orders AS "O" SET total = 1 FROM customers AS o"#, "42712"),
            (r#"DELETE FROM orders AS "O" USING customers AS o"#, "42712"),
            (r#"MERGE INTO orders AS o USING customers AS "O" ON TRUE WHEN MATCHED THEN DELETE"#, "42712"),
        ] {
            let e = written_of(sql).err().unwrap_or_else(|| panic!("{sql}: refused"));
            assert_eq!(crate::codes::of(&e), code, "{sql}");
        }
    }

    #[test]
    fn lower_case_writes_over_lower_case_tables_say_false() {
        for sql in [
            "INSERT INTO lower (p) VALUES (1)",
            "INSERT INTO lower (p, q) SELECT p, q FROM lower",
            "UPDATE lower SET q = p WHERE p > 1",
            "DELETE FROM lower WHERE q = 1 RETURNING p",
        ] {
            let (_, changed) = written_of(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(!changed, "{sql}");
        }
    }
}
