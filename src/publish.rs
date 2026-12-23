//! Publishers (semantic layer S1-8, Trellis T3): `SHOW CREATE SCHEMA s WITH (format = '…')` writes a schema another way
//! than as the SQL that makes it again. Each is an entry of the registry's publishers section (`objects::Publisher`),
//! which the core's `SHOW CREATE` reads; `sql` stays the core's own and the default.
//!
//! - `format = 'mermaid'`: one `erDiagram`. `level = 'conceptual'` (its default) draws the tables and views that have a key
//!   or a link, and their links; `level = 'logical'` draws every table and view of the schema with its columns, their
//!   types, and which are keys (PK, UK) and links (FK), and a view's measures with their expressions.
//!
//! What is drawn is what the caller may see: the schema's objects as `pondra.objects` lists them for it, and their parts
//! as `pondra.parts` does (`find::parts`), so a column it may not read, or a key or link written in code it may not see,
//! is not drawn either. Keys and links are read from their definitions as `pondra.parts` writes them.

use pondra_base::sorts::Sorts;
use crate::find::PartRow;
use crate::objects::{Object, Publisher};
use crate::rights::Scope;
use crate::store::{About, Lake};
use crate::text::PUBLIC;
use anyhow::Result;
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};

/// `format = 'mermaid'`: a schema as one Mermaid `erDiagram`.
pub static MERMAID: Publisher = Publisher {
    format: "mermaid",
    kinds: &["schema"],
    levels: &["conceptual", "logical"],
    about: "a schema's tables and views as one Mermaid entity-relationship diagram; at level conceptual (the default) the keyed and linked ones with their links, at level logical every one with its columns, keys and measures",
    also: &["ER diagram", "entity-relationship diagram", "erDiagram"],
    write: write_mermaid,
};

fn write_mermaid<'a>(lake: &'a Lake, o: &'a Object, level: &'a str, scope: &'a Scope) -> BoxFuture<'a, Result<String>> {
    Box::pin(async move { Ok(mermaid(&model(lake, o, scope, false).await?, level == "logical")) })
}

/// `format = 'ossie'`: a schema, or one view, as an Apache Ossie semantic model (`ossie.rs`).
pub static OSSIE: Publisher = Publisher {
    format: "ossie",
    kinds: &["schema", "view"],
    levels: &[],
    about: "a schema, or one view, as an Apache Ossie semantic model in YAML (datasets, fields, metrics and relationships, with the statements that make each one here); `pondra.from_ossie` reads one in",
    also: &["semantic model", "semantic layer file"],
    write: write_ossie,
};

fn write_ossie<'a>(lake: &'a Lake, o: &'a Object, _level: &'a str, scope: &'a Scope) -> BoxFuture<'a, Result<String>> {
    Box::pin(async move {
        let mut m = model(lake, o, scope, true).await?;
        if o.kind != "schema" {
            m.entities.retain(|e| e.name == o.name); // (one view's model: its links to the others are left out, and said)
        }
        crate::ossie::ossie(&m)
    })
}

/// A schema as its publishers read it: its tables and views, in name order.
#[derive(Debug, Default, PartialEq)]
pub struct Model {
    pub lake: String,
    pub schema: String,
    pub comment: Option<String>,
    pub about: Option<About>,
    /// Its questions' words (`questions.rs`).
    pub questions: Vec<String>,
    pub entities: Vec<Entity>,
}

/// A table or view of the schema.
#[derive(Debug, Default, PartialEq)]
pub struct Entity {
    pub name: String,
    pub kind: String,
    pub comment: Option<String>,
    pub about: Option<About>,
    pub columns: Vec<Column>,
    /// Its primary key's columns (empty when it has none).
    pub key: Vec<String>,
    /// Its unique keys' columns.
    pub unique: Vec<Vec<String>>,
    pub links: Vec<Link>,
    /// A view's questions' words.
    pub questions: Vec<String>,
    /// A view's query as kept (`ddl::StoredView`), for a caller who may see code: read for a model file only.
    pub sql: Option<String>,
    /// The statements that make it again (`objects::script`), for a caller who may see them: read for a model file only.
    pub script: Option<String>,
}

/// A column, or a view's measure (`measure`: its expression, for a caller who may see code).
#[derive(Debug, Default, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: Option<String>,
    pub comment: Option<String>,
    pub about: Option<About>,
    pub is_measure: bool,
    pub measure: Option<String>,
}

/// A link (a FOREIGN KEY, NOT ENFORCED): its columns refer to `to`'s, as written (`to_columns` empty: its key).
#[derive(Debug, Default, PartialEq)]
pub struct Link {
    pub name: String,
    pub columns: Vec<String>,
    /// The table it refers to: its name when it is in this schema (`inside`), else as written.
    pub to: String,
    pub inside: bool,
    pub to_columns: Vec<String>,
}

/// The schema `o` (or the schema of the view `o`) as the caller may see it: its tables and views (`pondra.objects`) and
/// their parts (`find::parts`). `full`: each one's statements and a view's query too, for a model file.
pub async fn model(lake: &Lake, o: &Object, scope: &Scope, full: bool) -> Result<Model> {
    let schema = match o.kind {
        "schema" => o.name.clone(),
        _ => o.schema.clone().unwrap_or_else(|| PUBLIC.to_string()),
    };
    let all = crate::objects::list(lake, scope).await?;
    let mut relations = vec![];
    let mut own = None;
    for x in all {
        if x.lake != o.lake {
            continue;
        }
        match x.kind {
            "schema" if x.name == schema => own = Some(x),
            "table" | "view" | "materialized view" | "external table" if x.schema.as_deref().unwrap_or(PUBLIC) == schema => relations.push(x),
            _ => {}
        }
    }
    let mut parts = crate::find::parts(lake, &relations, scope).await?;
    parts.extend(crate::find::parts(lake, own.as_slice(), scope).await?); // (the schema's own questions)
    let mut m = model_of(&o.lake, &schema, &relations, &parts);
    m.comment = own.as_ref().and_then(|s| s.comment.clone());
    m.about = own.as_ref().and_then(|s| s.about.clone());
    if full {
        let here = crate::naming::lake_name(lake);
        for (e, r) in m.entities.iter_mut().filter_map(|e| relations.iter().find(|r| r.name == e.name).map(|r| (e, r))) {
            e.script = crate::objects::script(lake, r, &r.local(), scope).await.ok();
            if r.lake == here && r.kind == "view" && scope.shows_code() {
                e.sql = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&r.local())).await?.map(|v| v.sql);
            }
        }
    }
    Ok(m)
}

/// The model of a schema's relations and their parts: what `model` reads, kept apart so it is tested alone.
pub fn model_of(lake: &str, schema: &str, relations: &[Object], parts: &[PartRow]) -> Model {
    let mut entities: Vec<Entity> = relations.iter().map(|r| Entity { name: r.name.clone(), kind: r.kind.to_string(), comment: r.comment.clone(), about: r.about.clone(), ..Entity::default() }).collect();
    entities.order_by(|a, b| a.name.cmp(&b.name));
    let mut questions = vec![];
    let names: BTreeSet<String> = entities.iter().map(|e| e.name.clone()).collect();
    for p in parts {
        if p.object_kind == "schema" {
            questions.extend((p.kind == "question").then(|| p.comment.clone()).flatten());
            continue;
        }
        let Some(e) = entities.iter_mut().find(|e| e.name == p.object) else { continue };
        match p.kind {
            "column" | "measure" => e.columns.push(Column {
                name: p.name.clone(), ty: p.ty.clone(), comment: p.comment.clone(), about: p.about.clone(),
                is_measure: p.kind == "measure", measure: (p.kind == "measure").then(|| p.definition.clone()).flatten(),
            }),
            "question" => e.questions.extend(p.comment.clone()),
            "key" | "link" => match p.definition.as_deref().and_then(constraint) {
                Some(Fact::Key(c)) => e.key = c,
                Some(Fact::Unique(c)) => e.unique.push(c),
                Some(Fact::Link { columns, to, to_columns }) => {
                    let inside = inside(&to, lake, schema).filter(|n| names.contains(n));
                    e.links.push(Link { name: p.name.clone(), columns, inside: inside.is_some(), to: inside.unwrap_or(to), to_columns });
                }
                None => {}
            },
            _ => {}
        }
    }
    Model { lake: lake.to_string(), schema: schema.to_string(), questions, entities, ..Model::default() }
}

/// A key or link as `pondra.parts` writes it (`PRIMARY KEY (a)`, `FOREIGN KEY (a) REFERENCES t(b) NOT ENFORCED`).
enum Fact {
    Key(Vec<String>),
    Unique(Vec<String>),
    Link { columns: Vec<String>, to: String, to_columns: Vec<String> },
}

fn constraint(def: &str) -> Option<Fact> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(def).ok()?;
    let names = |c: &[ast::IndexColumn]| c.iter().map(|i| match &i.column.expr {
        ast::Expr::Identifier(i) => Some(crate::text::ident(i)),
        _ => None,
    }).collect::<Option<Vec<_>>>();
    Some(match p.parse_optional_table_constraint().ok()?? {
        ast::TableConstraint::PrimaryKey(k) => Fact::Key(names(&k.columns)?),
        ast::TableConstraint::Unique(u) => Fact::Unique(names(&u.columns)?),
        ast::TableConstraint::ForeignKey(f) => Fact::Link {
            columns: f.columns.iter().map(crate::text::ident).collect(),
            to: crate::text::object(&f.foreign_table),
            to_columns: f.referred_columns.iter().map(crate::text::ident).collect(),
        },
        _ => return None,
    })
}

/// The name in `schema` of lake `lake` that a link's table (as written) names, if it names one there: a bare name,
/// `schema.name` or `lake.schema.name`.
fn inside(to: &str, lake: &str, schema: &str) -> Option<String> {
    match to.split('.').collect::<Vec<_>>().as_slice() {
        [n] => Some(n.to_string()),
        [s, n] if *s == schema => Some(n.to_string()),
        [l, s, n] if *l == lake && *s == schema => Some(n.to_string()),
        _ => None,
    }
}

// ---------------------------------------------------------------- Mermaid

/// The model as one `erDiagram`: entities in name order, then links. `logical` adds each entity's columns.
pub fn mermaid(m: &Model, logical: bool) -> String {
    let linked: BTreeSet<&str> = m.entities.iter().flat_map(|e| e.links.iter().filter(|l| l.inside).map(|l| l.to.as_str())).collect();
    let drawn: Vec<&Entity> = m.entities.iter().filter(|e| logical || !e.key.is_empty() || !e.unique.is_empty() || !e.links.is_empty() || linked.contains(e.name.as_str())).collect();
    // Each entity's id: its name where Mermaid reads it bare, else a made one with the name as its label.
    let mut ids = Ids::default();
    for e in &drawn {
        ids.of(&e.name);
    }
    let outside: BTreeSet<&str> = drawn.iter().flat_map(|e| e.links.iter().filter(|l| !l.inside).map(|l| l.to.as_str())).collect();
    for o in &outside {
        ids.of(o);
    }
    let mut out = vec!["erDiagram".to_string()];
    for e in &drawn {
        let head = ids.head(&e.name);
        if !logical {
            out.push(format!("    {head}"));
            continue;
        }
        if e.columns.is_empty() {
            out.push(format!("    {head}"));
            continue;
        }
        out.push(format!("    {head} {{"));
        let linked: BTreeSet<&str> = e.links.iter().flat_map(|l| l.columns.iter().map(String::as_str)).collect();
        let unique: BTreeSet<&str> = e.unique.iter().flatten().map(String::as_str).collect();
        for c in &e.columns {
            let marks: Vec<&str> = [(e.key.contains(&c.name), "PK"), (unique.contains(c.name.as_str()), "UK"), (linked.contains(c.name.as_str()), "FK")]
                .into_iter().filter_map(|(on, m)| on.then_some(m)).collect();
            let name = attribute(&c.name);
            let mut said = vec![];
            if name != c.name {
                said.push(c.name.clone()); // (a name Mermaid can't read bare: written plain, and in full here)
            }
            match &c.measure {
                Some(x) => said.push(format!("measure {x}")),
                None if c.is_measure => said.push("measure".into()),
                None => {}
            }
            said.extend(c.comment.clone());
            let ty = c.ty.as_deref().map_or_else(|| if c.is_measure { "measure".to_string() } else { "unknown".to_string() }, kind_word);
            let mut line = format!("        {ty} {name}");
            if !marks.is_empty() {
                line.push_str(&format!(" {}", marks.join(", ")));
            }
            if !said.is_empty() {
                line.push_str(&format!(" \"{}\"", quoted(&said.join("; "))));
            }
            out.push(line);
        }
        out.push("    }".into());
    }
    for o in &outside {
        out.push(format!("    {}", ids.head(o)));
    }
    for e in &drawn {
        for l in &e.links {
            // Many rows refer to one (one when the link's columns are its own key's); drawn solid when its key holds them.
            let key = |cols: &[String]| !cols.is_empty() && l.columns.len() == cols.len() && l.columns.iter().all(|c| cols.contains(c));
            let one = key(&e.key) || e.unique.iter().any(|u| key(u));
            let solid = !e.key.is_empty() && l.columns.iter().all(|c| e.key.contains(c));
            let (from, to) = (ids.id(&e.name), ids.id(&l.to));
            out.push(format!("    {from} {}{}|| {to} : \"{}\"", if one { "|o" } else { "}o" }, if solid { "--" } else { ".." }, quoted(&l.name)));
        }
    }
    out.join("\n") + "\n"
}

/// Entity ids: a name Mermaid reads bare is its own id; another gets `e1`, `e2`, … with its name as a label.
#[derive(Default)]
struct Ids(BTreeMap<String, String>);

impl Ids {
    fn of(&mut self, name: &str) {
        if self.0.contains_key(name) {
            return;
        }
        let id = match bare(name) && !self.0.values().any(|v| v == name) {
            true => name.to_string(),
            false => (1..).map(|i| format!("e{i}")).find(|i| !self.0.values().any(|v| v == i) && !self.0.contains_key(i)).expect("a free id"),
        };
        self.0.insert(name.to_string(), id);
    }
    fn id<'a>(&'a self, name: &'a str) -> &'a str { self.0.get(name).map_or(name, String::as_str) }
    /// How an entity is first written: its id, and its name as a label when they differ.
    fn head(&self, name: &str) -> String {
        match self.id(name) {
            id if id == name => id.to_string(),
            id => format!("{id}[\"{}\"]", quoted(name)),
        }
    }
}

/// Whether Mermaid reads a name bare: a letter or `_`, then letters, digits, `_` and `-`.
fn bare(name: &str) -> bool {
    let mut c = name.chars();
    c.next().is_some_and(|f| f.is_ascii_alphabetic() || f == '_') && c.all(|x| x.is_ascii_alphanumeric() || x == '_' || x == '-')
}

/// A column's name as an attribute's: what Mermaid can't read bare is `_`.
fn attribute(name: &str) -> String {
    let s: String = name.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect();
    if s.starts_with(|c: char| c.is_ascii_digit()) { format!("_{s}") } else { s }
}

/// A type as an attribute's type word: lower case, `<>` as `()`, a space as `_` (`timestamp_with_time_zone`).
fn kind_word(ty: &str) -> String {
    ty.to_lowercase().chars().filter_map(|c| match c {
        '<' => Some('('),
        '>' => Some(')'),
        ' ' => Some('_'),
        c if c.is_ascii_alphanumeric() || "_(),[]-".contains(c) => Some(c),
        _ => None,
    }).collect()
}

/// Text inside a Mermaid string: its `"` as `'`, on one line.
fn quoted(s: &str) -> String { s.replace('"', "'").replace(['\n', '\r'], " ") }

#[cfg(test)]
mod tests {
    use super::*;

    fn part(object: &str, kind: &'static str, name: &str, ty: Option<&str>, definition: Option<&str>) -> PartRow {
        PartRow {
            kind, lake: "lake".into(), schema: Some("shop".into()), object: object.into(), object_kind: "table", name: name.into(), position: None,
            ty: ty.map(String::from), comment: None, definition: definition.map(String::from), about: None,
        }
    }

    fn shop() -> Model {
        let parts = vec![
            part("customers", "column", "id", Some("BIGINT"), None),
            part("customers", "column", "email", Some("VARCHAR"), None),
            part("customers", "key", "customers_pkey", None, Some("PRIMARY KEY (id)")),
            part("customers", "key", "customers_email_key", None, Some("UNIQUE (email) NOT ENFORCED")),
            part("orders", "column", "id", Some("BIGINT"), None),
            part("orders", "column", "customer_id", Some("BIGINT"), None),
            part("orders", "column", "amount", Some("DECIMAL(10,2)"), None),
            part("orders", "key", "orders_pkey", None, Some("PRIMARY KEY (id) NOT ENFORCED")),
            part("orders", "link", "orders_customer_id_fkey", None, Some("FOREIGN KEY (customer_id) REFERENCES customers(id) NOT ENFORCED")),
            part("orders", "link", "orders_store_fkey", None, Some("FOREIGN KEY (id) REFERENCES other.stores NOT ENFORCED")),
            part("lines", "column", "order_id", Some("BIGINT"), None),
            part("lines", "column", "n", Some("INT"), None),
            part("lines", "key", "lines_pkey", None, Some("PRIMARY KEY (order_id, n) NOT ENFORCED")),
            part("lines", "link", "lines_order_id_fkey", None, Some("FOREIGN KEY (order_id) REFERENCES shop.orders NOT ENFORCED")),
            part("sales", "column", "region", Some("VARCHAR"), None),
            part("sales", "measure", "revenue", Some("DECIMAL(20,2)"), Some("sum(amount)")),
            part("Odd Name", "column", "1st value", Some("TIMESTAMP WITH TIME ZONE"), None),
        ];
        let relation = |name: &str, kind: &'static str| Object { kind, lake: "lake".into(), schema: Some("shop".into()), name: name.into(), comment: None, definition: None, about: None, entry: None, id: None };
        let relations = [relation("orders", "table"), relation("customers", "table"), relation("lines", "table"), relation("sales", "view"), relation("Odd Name", "view")];
        model_of("lake", "shop", &relations, &parts)
    }

    #[test]
    fn a_model_of_keys_and_links() {
        let m = shop();
        assert_eq!(m.entities.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["Odd Name", "customers", "lines", "orders", "sales"]);
        let orders = &m.entities[3];
        assert_eq!(orders.key, ["id"]);
        assert_eq!(orders.links[0], Link { name: "orders_customer_id_fkey".into(), columns: vec!["customer_id".into()], to: "customers".into(), inside: true, to_columns: vec!["id".into()] });
        assert_eq!((orders.links[1].to.as_str(), orders.links[1].inside), ("other.stores", false), "a table of another schema is named as written");
        assert_eq!((m.entities[2].links[0].to.as_str(), m.entities[2].links[0].inside), ("orders", true), "shop.orders is this schema's orders");
        assert_eq!(m.entities[1].unique, [vec!["email".to_string()]]);
        assert_eq!(m.entities[4].columns[1].measure.as_deref(), Some("sum(amount)"));
    }

    #[test]
    fn a_conceptual_diagram_draws_keys_and_links() {
        assert_eq!(mermaid(&shop(), false), "erDiagram
    customers
    lines
    orders
    e1[\"other.stores\"]
    lines }o--|| orders : \"lines_order_id_fkey\"
    orders }o..|| customers : \"orders_customer_id_fkey\"
    orders |o--|| e1 : \"orders_store_fkey\"
");
    }

    #[test]
    fn a_logical_diagram_adds_columns() {
        let text = mermaid(&shop(), true);
        for line in [
            "    e1[\"Odd Name\"] {\n        timestamp_with_time_zone _1st_value \"1st value\"\n    }",
            "    customers {\n        bigint id PK\n        varchar email UK\n    }",
            "    orders {\n        bigint id PK, FK\n        bigint customer_id FK\n        decimal(10,2) amount\n    }",
            "    sales {\n        varchar region\n        decimal(20,2) revenue \"measure sum(amount)\"\n    }",
            "    e2[\"other.stores\"]",
            "    lines }o--|| orders : \"lines_order_id_fkey\"",
        ] {
            assert!(text.contains(line), "{line} in\n{text}");
        }
    }

    #[test]
    fn show_create_takes_a_format_and_a_level() {
        let options = |sql: &str| {
            let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).unwrap();
            p.parse_options(datafusion::sql::sqlparser::keywords::Keyword::WITH).unwrap()
        };
        let written = |sql: &str, kind: &str| crate::objects::written_as(&options(sql), kind).map(|w| w.map(|(p, l)| (p.format, l)));
        let code = |sql: &str, kind: &str| Some(crate::codes::of(&written(sql, kind).unwrap_err()).to_string());
        assert_eq!(written("", "schema").unwrap(), None);
        assert_eq!(written("WITH (format = 'sql')", "schema").unwrap(), None);
        assert_eq!(written("WITH (format = 'mermaid')", "schema").unwrap(), Some(("mermaid", "conceptual")));
        assert_eq!(written("WITH (FORMAT = 'Mermaid', level = 'logical')", "schema").unwrap(), Some(("mermaid", "logical")));
        assert_eq!(code("WITH (level = 'logical')", "schema").as_deref(), Some("42601"), "a level is a diagram's");
        assert_eq!(code("WITH (format = 'png')", "schema").as_deref(), Some("22023"));
        assert_eq!(code("WITH (format = 'mermaid', level = 'physical')", "schema").as_deref(), Some("22023"));
        assert_eq!(code("WITH (format = 'mermaid')", "table").as_deref(), Some("0A000"));
        assert_eq!(code("WITH (format = mermaid)", "schema").as_deref(), Some("42601"));
        assert_eq!(code("WITH (colour = 'red')", "schema").as_deref(), Some("42601"));
        assert_eq!(code("WITH (format = 'mermaid', format = 'sql')", "schema").as_deref(), Some("42601"));
    }

    #[test]
    fn the_formats_are_listed_beside_the_kinds_and_found() {
        let rows = crate::objects::kinds();
        let formats: Vec<(&str, &serde_json::Value)> =
            rows.as_array().expect("rows").iter().filter(|r| r["is"] == "format").map(|r| (r["kind"].as_str().unwrap_or(""), &r["statements"])).collect();
        assert!(formats.contains(&("mermaid", &serde_json::json!(["SHOW CREATE SCHEMA"]))), "{formats:?}");
        assert!(formats.contains(&("ossie", &serde_json::json!(["SHOW CREATE SCHEMA", "SHOW CREATE VIEW"]))), "{formats:?}");
        let found = crate::find::found("ER diagram", None, &[], &[]);
        assert!(found.iter().any(|f| f.is == "format" && f.kind == "mermaid"), "ER diagram finds mermaid");
    }
}
