//! The names of a statement that changes what is there (ALTER, COMMENT, GRANT, a policy), as they are stored; a name it gives anew,
//! as written.
use super::*;
use datafusion::sql::sqlparser::ast::{
    Action, AlterColumnOperation, AlterPolicyOperation, AlterSchemaOperation, AlterTable, AlterTableOperation, CommentObject, GrantObjects, MySQLColumnPosition, Privileges, RenameTableNameKind,
};

impl Names<'_> {
    /// An ALTER TABLE: its table as stored, and each change's names in it, a change seeing the columns those before it made.
    pub(super) fn alter_table(&mut self, a: &mut AlterTable) {
        let (names, cols) = self.stored(&mut a.name);
        let mut table = Rel::new(names, cols);
        for op in &mut a.operations {
            self.change(op, &mut table);
            match op {
                AlterTableOperation::DropConstraint { name, .. } | AlterTableOperation::ValidateConstraint { name } => self.rule(&a.name, name),
                AlterTableOperation::RenameConstraint { old_name, new_name } => {
                    self.rule(&a.name, old_name);
                    self.fold(new_name);
                }
                _ => {}
            }
        }
    }

    fn change(&mut self, op: &mut AlterTableOperation, table: &mut Rel) {
        let seen = table.clone();
        match op {
            AlterTableOperation::AddConstraint { constraint, .. } => self.in_scope(std::slice::from_ref(&seen), |s| s.constraint(constraint, &seen)),
            AlterTableOperation::AddColumn { column_def, column_position, .. } => {
                self.after(column_position, &seen);
                let name = self.unlike(&mut column_def.name, &seen, None);
                table.columns.iter_mut().for_each(|c| c.push(name.clone()));
                let made = table.clone();
                self.in_scope(std::slice::from_ref(&made), |s| column_def.options.iter_mut().for_each(|o| s.option(&mut o.option, &made)));
            }
            AlterTableOperation::DropColumn { column_names, .. } => {
                self.star_all(column_names, &seen);
                let gone: Vec<String> = column_names.iter().map(ident).collect();
                table.columns.iter_mut().for_each(|c| c.retain(|c| !gone.contains(c)));
            }
            AlterTableOperation::RenameColumn { old_column_name: old, new_column_name: new } | AlterTableOperation::ChangeColumn { old_name: old, new_name: new, .. } => {
                self.star_ident(old, &seen);
                let (old, new) = (ident(old), self.unlike(new, &seen, Some(old)));
                table.columns.iter_mut().flatten().filter(|c| **c == old).for_each(|c| *c = new.clone());
            }
            AlterTableOperation::ModifyColumn { col_name, column_position, .. } => {
                self.star_ident(col_name, &seen);
                self.after(column_position, &seen);
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                self.star_ident(column_name, &seen);
                match op {
                    AlterColumnOperation::SetDefault { value: e } | AlterColumnOperation::SetDataType { using: Some(e), .. } => {
                        self.in_scope(std::slice::from_ref(&seen), |s| s.reads(e));
                    }
                    _ => {}
                }
            }
            AlterTableOperation::RenameTable { table_name: RenameTableNameKind::As(name) | RenameTableNameKind::To(name) } => self.renamed_to(name, &seen.names),
            AlterTableOperation::SwapWith { table_name } => _ = self.stored(table_name),
            AlterTableOperation::ClusterBy { exprs } | AlterTableOperation::AlterSortKey { columns: exprs } => {
                self.in_scope(std::slice::from_ref(&seen), |s| exprs.iter_mut().for_each(|e| s.reads(e)));
            }
            AlterTableOperation::SetOptionsParens { options } | AlterTableOperation::SetTblProperties { table_properties: options } => self.options(options, &seen),
            _ => {} // (a trigger's or a partition's name is left as written)
        }
    }

    /// `AFTER c`: the column one is put after.
    fn after(&mut self, at: &mut Option<MySQLColumnPosition>, table: &Rel) {
        if let Some(MySQLColumnPosition::After(column)) = at {
            self.star_ident(column, table);
        }
    }

    /// A column's new name, kept as written; one another column has but for its case is written as that column's, which the change
    /// refuses as there already. `itself`: the column renamed, which may take its own name in other letters.
    fn unlike(&mut self, new: &mut Ident, table: &Rel, itself: Option<&Ident>) -> String {
        let itself = itself.map(ident);
        match table.columns.iter().flatten().find(|c| same(c, &new.value) && itself.as_ref() != Some(*c)).cloned() {
            Some(there) => self.put(new, &there),
            None => _ = self.spelt(new),
        }
        ident(new)
    }

    /// The name a RENAME gives: another relation's in its spelling, which the rename refuses; else kept as written, its schema as
    /// stored. `old` may take its own name in other letters.
    pub(super) fn renamed_to(&mut self, name: &mut ObjectName, old: &[String]) {
        let written: Vec<String> = name.0.iter().filter_map(|p| p.as_ident()).map(ident).collect();
        let itself = old.len() >= written.len() && old[old.len() - written.len()..].iter().zip(&written).all(|(a, b)| same(a, b));
        if itself {
            if let Some(ObjectNamePart::Identifier(i)) = name.0.last_mut() {
                self.spelt(i);
            }
        } else {
            self.fresh(name);
        }
    }

    /// `COMMENT ON TABLE | VIEW | COLUMN | SCHEMA …`; the name of anything else is left.
    pub(super) fn comment(&mut self, what: &CommentObject, name: &mut ObjectName) {
        match what {
            CommentObject::Table | CommentObject::View | CommentObject::MaterializedView => _ = self.stored(name),
            CommentObject::Schema => self.last_schema(name),
            CommentObject::Column => {
                let Some(ObjectNamePart::Identifier(mut column)) = name.0.pop() else { return };
                let (names, cols) = self.stored(name);
                self.star_ident(&mut column, &Rel::new(names, cols));
                name.0.push(ObjectNamePart::Identifier(column));
            }
            _ => {}
        }
    }

    /// What a GRANT or a REVOKE names: its tables and schemas, and the columns an action names of the one table.
    pub(super) fn granted(&mut self, privileges: &mut Privileges, on: &mut Option<GrantObjects>) {
        let mut only = None;
        match on {
            Some(GrantObjects::Tables(names) | GrantObjects::Views(names)) => {
                let tables: Vec<Rel> = names.iter_mut().map(|n| self.stored(n)).map(|(names, cols)| Rel::new(names, cols)).collect();
                only = <[Rel; 1]>::try_from(tables).ok();
            }
            Some(
                GrantObjects::Schemas(names)
                | GrantObjects::AllTablesInSchema { schemas: names }
                | GrantObjects::AllViewsInSchema { schemas: names }
                | GrantObjects::AllMaterializedViewsInSchema { schemas: names }
                | GrantObjects::AllSequencesInSchema { schemas: names }
                | GrantObjects::AllFunctionsInSchema { schemas: names }
                | GrantObjects::FutureTablesInSchema { schemas: names }
                | GrantObjects::FutureViewsInSchema { schemas: names },
            ) => names.iter_mut().for_each(|n| self.last_schema(n)),
            _ => {}
        }
        if let (Some([table]), Privileges::Actions(actions)) = (only, privileges) {
            for a in actions {
                if let Action::Select { columns: Some(c) } | Action::Insert { columns: Some(c) } | Action::Update { columns: Some(c) } | Action::References { columns: Some(c) } = a {
                    self.star_all(c, &table);
                }
            }
        }
    }

    /// A policy's table, and its conditions, which read that table's columns.
    pub(super) fn policy(&mut self, table: &mut ObjectName, conditions: [&mut Option<Expr>; 2]) {
        let (names, cols) = self.stored(table);
        self.in_scope(&[Rel::new(names, cols)], |s| conditions.into_iter().flatten().for_each(|e| s.reads(e)));
    }

    /// `ALTER POLICY`: `policy`, where it says its conditions again.
    pub(super) fn altered_policy(&mut self, table: &mut ObjectName, op: &mut AlterPolicyOperation) {
        match op {
            AlterPolicyOperation::Apply { using, with_check, .. } => self.policy(table, [using, with_check]),
            AlterPolicyOperation::Rename { .. } => _ = self.stored(table),
        }
    }

    /// `ALTER SCHEMA s RENAME TO t`: s as stored, t as written.
    pub(super) fn alter_schema(&mut self, name: &mut ObjectName, ops: &mut [AlterSchemaOperation]) {
        self.last_schema(name);
        for op in ops {
            if let AlterSchemaOperation::Rename { name: to } = op {
                match (name.0.last().and_then(|p| p.as_ident()), &mut to.0[..]) {
                    (Some(old), [ObjectNamePart::Identifier(i)]) if same(&old.value, &i.value) => _ = self.spelt(i),
                    _ => self.created_schema(to),
                }
            }
        }
    }

    /// A schema's name, its lake's before it or not, as stored.
    pub(super) fn last_schema(&mut self, name: &mut ObjectName) {
        if let Some(ObjectNamePart::Identifier(i)) = name.0.last_mut() {
            self.schema(i);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::as_stored::tests::written_of;

    #[test]
    fn a_changes_names_are_written_as_they_are_stored() {
        let mut apart = vec![];
        for (sql, want) in [
            // a column added keeps its spelling, and one renamed its new one; one there already is written as it is there
            ("ALTER TABLE orders ADD COLUMN ShipCity TEXT", r#"ALTER TABLE "Orders" ADD COLUMN "ShipCity" TEXT"#),
            ("ALTER TABLE orders ADD COLUMN Note TEXT NOT NULL DEFAULT 'a' AFTER total", r#"ALTER TABLE "Orders" ADD COLUMN "Note" TEXT NOT NULL DEFAULT 'a' AFTER "Total""#),
            ("ALTER TABLE orders ADD COLUMN IF NOT EXISTS TOTAL INT", r#"ALTER TABLE "Orders" ADD COLUMN IF NOT EXISTS "Total" INT"#),
            ("ALTER TABLE ORDERS RENAME COLUMN total TO Amount", r#"ALTER TABLE "Orders" RENAME COLUMN "Total" TO "Amount""#),
            ("ALTER TABLE orders RENAME COLUMN total TO TOTAL", r#"ALTER TABLE "Orders" RENAME COLUMN "Total" TO "TOTAL""#),
            ("ALTER TABLE orders RENAME COLUMN total TO orderid", r#"ALTER TABLE "Orders" RENAME COLUMN "Total" TO "OrderID""#),
            ("ALTER TABLE orders DROP COLUMN total", r#"ALTER TABLE "Orders" DROP COLUMN "Total""#),
            (
                "ALTER TABLE orders ALTER COLUMN total TYPE INT USING total * 2, ALTER COLUMN customerid SET NOT NULL",
                r#"ALTER TABLE "Orders" ALTER COLUMN "Total" TYPE INT USING "Total" * 2, ALTER COLUMN "CustomerID" SET NOT NULL"#,
            ),
            // a change sees what those before it made
            (
                "ALTER TABLE orders ADD COLUMN Tax INT, ADD CHECK (tax > 0 AND total > 0)",
                r#"ALTER TABLE "Orders" ADD COLUMN "Tax" INT, ADD CHECK ("Tax" > 0 AND "Total" > 0)"#,
            ),
            (
                "ALTER TABLE orders ADD CONSTRAINT fk FOREIGN KEY (customerid) REFERENCES customers (customerid)",
                r#"ALTER TABLE "Orders" ADD CONSTRAINT fk FOREIGN KEY ("CustomerID") REFERENCES "Customers"("CustomerID")"#,
            ),
            // a table renamed: its own name in other letters, another's, and a new one
            // (a constraint of the table's, by its name in any letters; a new name in lower case)
            ("ALTER TABLE orders DROP CONSTRAINT ORDERS_PKEY", r#"ALTER TABLE "Orders" DROP CONSTRAINT "Orders_pkey""#),
            ("ALTER TABLE orders RENAME CONSTRAINT Low TO High", r#"ALTER TABLE "Orders" RENAME CONSTRAINT low TO high"#),
            ("ALTER TABLE orders RENAME TO ORDERS", r#"ALTER TABLE "Orders" RENAME TO "ORDERS""#),
            ("ALTER TABLE orders RENAME TO customers", r#"ALTER TABLE "Orders" RENAME TO "Customers""#),
            ("ALTER TABLE orders RENAME TO Sold", r#"ALTER TABLE "Orders" RENAME TO "Sold""#),
            ("ALTER SCHEMA crm RENAME TO Clients", r#"ALTER SCHEMA "Crm" RENAME TO "Clients""#),
            ("COMMENT ON TABLE orders IS 'x'", r#"COMMENT ON TABLE "Orders" IS 'x'"#),
            ("COMMENT ON COLUMN orders.total IS 'x'", r#"COMMENT ON COLUMN "Orders"."Total" IS 'x'"#),
            ("GRANT SELECT (total), INSERT ON orders TO bob", r#"GRANT SELECT ("Total"), INSERT ON "Orders" TO bob"#),
            ("GRANT USAGE ON SCHEMA crm TO bob", r#"GRANT USAGE ON SCHEMA "Crm" TO bob"#),
            ("REVOKE SELECT ON orders FROM bob", r#"REVOKE SELECT ON "Orders" FROM bob"#),
            ("CREATE POLICY p ON orders USING (customerid = 1)", r#"CREATE POLICY p ON "Orders" USING ("CustomerID" = 1)"#),
            ("PREPARE q AS SELECT total FROM orders WHERE customerid = $1", r#"PREPARE q AS SELECT "Total" FROM "Orders" WHERE "CustomerID" = $1"#),
        ] {
            let (got, _) = written_of(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            if got != want {
                apart.push(format!("{sql}\n  {got}\n  {want}"));
            }
        }
        assert!(apart.is_empty(), "{}", apart.join("\n"));
    }
}
