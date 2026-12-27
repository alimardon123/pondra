//! The casts a statement's text gets for uuid, json, jsonb and enums, and the functions they call. Every form builds
//! it, so `engine::session` can register those functions in every session (a page's too).

use crate::pg_json::json_of;
use crate::pg_trace::{makes_json, JSON_MAKERS};
use crate::text::{function, is_uuid, tokens, Tokens};
use anyhow::Result;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::sql::sqlparser::ast::{self, Statement, VisitorMut};
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::LazyLock;

pub(crate) use crate::table_record::quoted;

/// Any spelling of a uuid Postgres takes (upper case, braces, no hyphens), written the one way;
/// refused as Postgres refuses it (22P02).
pub fn uuid_of(s: &str) -> Result<String> {
    uuid_spelled(s).ok_or_else(|| crate::codes::coded("22P02", format!("invalid input syntax for type uuid: \"{s}\"")))
}

/// `uuid_of`'s uuid, or None where `s` spells none: what a look at a statement's strings asks (`pg_trace::rewrite`), which
/// makes no error to drop (with `RUST_BACKTRACE` set, each took a backtrace: 0.3 ms a TPC-H query).
///
/// Postgres's own rule: 32 digits, a hyphen after any four of them, in braces or none (the uuid crate wants the hyphens all or
/// none, braces only beside them, and takes `urn:uuid:` too).
pub fn uuid_spelled(s: &str) -> Option<String> {
    let bare = match s.strip_prefix('{') {
        Some(rest) => rest.strip_suffix('}')?,
        None => s,
    };
    let (mut digits, mut n, mut hyphen) = ([0; 32], 0, true);
    for b in bare.bytes() {
        match b {
            b'-' if !hyphen && n % 4 == 0 => hyphen = true,
            _ if n < 32 && b.is_ascii_hexdigit() => {
                digits[n] = b;
                (n, hyphen) = (n + 1, false);
            }
            _ => return None,
        }
    }
    let read = (n == 32 && !hyphen).then(|| uuid::Uuid::try_parse_ascii(&digits))?;
    read.ok().map(|u| u.hyphenated().to_string())
}

pub(crate) struct Casts {
    pub(crate) types: HashMap<String, Vec<String>>, // the names found and their enums' labels, by their name as written (`text::object`)
    pub(crate) named: Vec<String>,
    pub(crate) labelled: Vec<String>, // the types `enum_range` and its kin name, which must be there
    pub(crate) typed: bool,         // a cast to uuid, json or jsonb was found
    pub(crate) collecting: bool,    // the first pass, which only finds what is named
    pub(crate) failed: Option<anyhow::Error>,
}

impl Casts {
    fn custom(t: &ast::DataType) -> Option<String> {
        match t {
            ast::DataType::Custom(name, args) if args.is_empty() => Some(crate::text::object(name)),
            _ => None,
        }
    }

    /// `NULL::t` or `CAST(NULL AS t)`: the type it names.
    fn null_of(e: &ast::Expr) -> Option<String> {
        match e {
            ast::Expr::Cast { data_type, .. } => Self::custom(data_type),
            _ => None,
        }
    }
}

impl VisitorMut for Casts {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if self.failed.is_some() {
            return ControlFlow::Break(());
        }
        let collecting = self.collecting;
        if let ast::Expr::Cast { data_type, expr, kind, .. } = e {
            // (a list's items each as its type's cast reads one: `x::uuid[]` is `pondra_uuids(x)`)
            let listed = matches!(data_type, ast::DataType::Array(_));
            if let Some(to) = held_cast(data_type).or_else(|| held_items(data_type)) {
                if collecting {
                    self.typed = true;
                    return ControlFlow::Continue(());
                }
                let trying = matches!(kind, ast::CastKind::TryCast | ast::CastKind::SafeCast);
                let literal = if listed { None } else { crate::untyped::quoted(expr) };
                let written = match literal.map(|text| one_way(to, text)) {
                    // (a json literal stays a call of its type's function: a projection names `'{}'::json` and
                    // `'{}'::jsonb` apart, as Postgres does, where two equal literals would clash)
                    Some(Ok(v)) if to == "uuid" => ast::Expr::value(ast::Value::SingleQuotedString(v)),
                    Some(Ok(v)) => function(&format!("pondra_{to}"), vec![ast::Expr::value(ast::Value::SingleQuotedString(v))]),
                    Some(Err(_)) if trying => ast::Expr::value(ast::Value::Null),
                    Some(Err(err)) => {
                        self.failed = Some(err);
                        return ControlFlow::Break(());
                    }
                    None => {
                        let mut args = vec![std::mem::replace(expr.as_mut(), ast::Expr::value(ast::Value::Null))];
                        if trying {
                            args.push(ast::Expr::value(ast::Value::Boolean(true)));
                        }
                        function(&format!("pondra_{to}{}", if listed { "s" } else { "" }), args)
                    }
                };
                *e = written;
                return ControlFlow::Continue(());
            }
        }
        if let ast::Expr::Function(f) = e {
            let word = f.name.to_string().to_lowercase();
            if matches!(word.as_str(), "enum_range" | "enum_first" | "enum_last") {
                let ast::FunctionArguments::List(args) = &f.args else { return ControlFlow::Continue(()) };
                let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg))] = &args.args[..] else { return ControlFlow::Continue(()) };
                let Some(name) = Self::null_of(arg) else { return ControlFlow::Continue(()) };
                if collecting {
                    self.labelled.push(name.clone());
                    self.named.push(name);
                    return ControlFlow::Continue(());
                }
                let Some(labels) = self.types.get(&name) else { return ControlFlow::Continue(()) };
                let text = match word.as_str() {
                    "enum_range" => format!("make_array({})", quoted(labels)),
                    "enum_first" => quoted(&labels[..1]),
                    _ => quoted(&labels[labels.len() - 1..]),
                };
                *e = crate::parsed::expression(&text).expect("labels as SQL");
                return ControlFlow::Continue(());
            }
        }
        if let ast::Expr::Cast { data_type, expr, .. } = e {
            let Some(name) = Self::custom(data_type) else { return ControlFlow::Continue(()) };
            if collecting {
                self.named.push(name);
                return ControlFlow::Continue(());
            }
            let Some(labels) = self.types.get(&name) else { return ControlFlow::Continue(()) };
            if let Some(s) = crate::untyped::quoted(expr).filter(|s| !labels.iter().any(|l| l == s)) {
                self.failed = Some(crate::codes::coded("22P02", format!("invalid input value for enum {name}: \"{s}\" (its labels: {})", quoted(labels))));
                return ControlFlow::Break(());
            }
            *data_type = ast::DataType::Varchar(None);
        }
        ControlFlow::Continue(())
    }
}

/// The front's tree pass (`front::Trees`): JSON's set functions, uuid and json casts, `pg_typeof`, a lateral
/// `generate_series` (and DuckDB's LATERAL without the word: `lateral::implicit`), array literals and an enum's casts as text (`rewrite`).
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "pg_casts.rewrite", order: 50, looks: &["pg_casts.names_a_type", "lateral.implicit", "pg_casts.placed"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> { Box::pin(rewrite(front, stmts)) }

/// Where SQL comes in: a cast to an enum type is a cast to text (a literal one of its labels, or
/// refused as Postgres refuses it), and `enum_range(NULL::t)`, `enum_first`, `enum_last` its
/// labels. A cast to `uuid` is the uuid written the one way a column holds it: a literal at once
/// (`'A0EE…'::uuid` is `'a0ee…'`), anything else by `pondra_uuid(x)` (`TRY_CAST`: `pondra_uuid(x,
/// true)`, NULL for what isn't one). A string compared with a uuid or written into one is read as one, and
/// `pg_typeof(x)` of one is 'uuid' (`pg_trace::rewrite`), before the casts it may read are written out.
/// Whether anything changed.
pub(crate) async fn rewrite<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement]) -> Result<bool> {
    let mut read = false;
    for s in stmts.iter_mut() {
        // (Postgres's FROM calls as DataFusion plans them: `pg_catalog.generate_series(…)`, `unnest`, `pg_options_to_table`,
        // `pg_partition_tree`; first, so the passes below see bare names and UNNEST)
        read |= crate::pg_functions::from_calls(s);
        read |= crate::pg_json_sets::populated(host, s).await?; // (a document's rows as a table's: its columns, from the catalog)
        // (a bare name of a JSON call's rows is its value unless a relation has a column of that name: the catalog is asked
        // only for a statement with such a name)
        let columns = match crate::pg_json_sets::bare_aliases(s) {
            true => crate::pg_trace::columns_named(host, s).await,
            false => None,
        };
        read |= crate::pg_json_sets::sets(s, columns.as_ref())?; // (set-returning functions: a document's rows, or a text's parts, before the casts they may read)
        read |= crate::friendly::lists_as_ins(s); // (`id = ANY('{…}')` over a list written out, whose strings are read as an IN's are)
        read |= crate::pg_trace::rewrite(host, s).await?; // (strings read as uuids, pg_typeof, JSON makers' arguments)
    }
    for s in stmts.iter_mut() {
        read |= crate::lateral::functions(s)?; // (`generate_series(1, t.n)` in a FROM: a LATERAL subquery it can plan)
    }
    for s in stmts.iter_mut() {
        read |= crate::pg_text::array_literals(s)?; // (a string cast to an array type reads as Postgres reads an array literal)
    }
    let mut f = Casts { types: HashMap::new(), named: vec![], labelled: vec![], typed: false, collecting: true, failed: None };
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut f); // (the first pass only collects the names)
    }
    if f.named.is_empty() && !f.typed {
        return Ok(read);
    }
    for n in std::mem::take(&mut f.named) {
        if let Some(labels) = host.enum_labels(&n).await {
            f.types.insert(n, labels);
        }
    }
    if let Some(n) = f.labelled.iter().find(|n| !f.types.contains_key(*n)) {
        return Err(crate::codes::coded("42704", format!("type \"{n}\" does not exist"))); // (not DataFusion's "Invalid function 'enum_range'")
    }
    if f.types.is_empty() && !f.typed {
        return Ok(read);
    }
    f.collecting = false;
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut f);
    }
    match f.failed {
        Some(e) => Err(e),
        None => Ok(true),
    }
}

/// A stored text in Postgres's words again, where it has the engine's (what `rewrite` and the front wrote for it), so that a dump of it
/// is read there: `pondra_jsonb('{}')` is `'{}'::jsonb`, an array's `make_array('a')` is `ARRAY['a']`, `DOUBLE` is `DOUBLE PRECISION`,
/// and the label in `m <> 'sad'::VARCHAR` is a bare `'sad'`, which Postgres reads as the enum m is of: it compares none with a
/// varchar. Whether anything changed.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a stored text's: a lake-less build has none)
pub(crate) fn in_postgres(s: &mut Statement) -> bool {
    use ast::BinaryOperator::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    let mut changed = false;
    let _ = crate::walk::visit_expressions_mut(s, |e| {
        changed |= match e {
            ast::Expr::BinaryOp { left, op: Eq | NotEq | Lt | LtEq | Gt | GtEq, right } => bare(left) | bare(right),
            ast::Expr::InList { list, .. } => list.iter_mut().fold(false, |any, e| bare(e) | any),
            // (`m = ANY(ARRAY['ok'::mood])`, as Postgres says an IN: its array of bare strings would be of text, which it compares no enum with)
            ast::Expr::AnyOp { left, compare_op: Eq, right, .. } => match labels(right) {
                Some(list) => {
                    let expr = std::mem::replace(left, Box::new(ast::Expr::value(ast::Value::Null)));
                    *e = ast::Expr::InList { expr, list, negated: false };
                    true
                }
                None => false,
            },
            ast::Expr::Between { low, high, .. } => bare(low) | bare(high),
            ast::Expr::IsDistinctFrom(left, right) | ast::Expr::IsNotDistinctFrom(left, right) => bare(left) | bare(right),
            ast::Expr::Case { operand: Some(_), conditions, .. } => conditions.iter_mut().fold(false, |any, when| bare(&mut when.condition) | any),
            ast::Expr::Cast { data_type, .. } if matches!(data_type, ast::DataType::Double(ast::ExactNumberInfo::None)) => {
                *data_type = ast::DataType::DoublePrecision;
                true
            }
            ast::Expr::Cast { expr, data_type, .. } if crate::meant::is_cast_to(expr, data_type) => {
                *e = std::mem::replace(expr.as_mut(), ast::Expr::value(ast::Value::Null));
                true
            }
            ast::Expr::Function(f) => match literal_of(f) {
                Some(literal) => {
                    *e = literal;
                    true
                }
                None => false,
            },
            _ => false,
        };
        ControlFlow::<()>::Continue(())
    });
    changed
}

/// Makes a string cast to text, `'sad'::VARCHAR`, the string alone. Whether `e` was one.
fn bare(e: &mut ast::Expr) -> bool {
    let ast::Expr::Cast { expr, data_type: ast::DataType::Varchar(None), .. } = e else { return false };
    if crate::untyped::quoted(expr).is_none() {
        return false;
    }
    *e = std::mem::replace(expr.as_mut(), ast::Expr::value(ast::Value::Null));
    true
}

/// The items of an array with a string cast to text among them, each such string alone. None: `e` is none.
fn labels(e: &mut ast::Expr) -> Option<Vec<ast::Expr>> {
    let ast::Expr::Array(of) = e else { return None };
    let any = of.elem.iter_mut().fold(false, |any, e| bare(e) | any);
    any.then(|| std::mem::take(&mut of.elem))
}

/// The cast, the array literal or the set function that a call of the engine's stands for. None: it is another's.
fn literal_of(f: &ast::Function) -> Option<ast::Expr> {
    let ast::FunctionArguments::List(list) = &f.args else { return None };
    let data_type = match (crate::text::object(&f.name).as_str(), list.args.len()) {
        (crate::meant::ROUNDED, 2) => return crate::meant::cast_of(f),
        ("unnest", 1) => return crate::pg_json_sets::set_call(&list.args[0]),
        ("make_array", _) => None,
        ("pondra_uuid", 1) => Some(ast::DataType::Uuid),
        ("pondra_json", 1) => Some(ast::DataType::JSON),
        ("pondra_jsonb", 1) => Some(ast::DataType::JSONB),
        ("pondra_uuids", 1) => Some(list_type(ast::DataType::Uuid)),
        ("pondra_jsons", 1) => Some(list_type(ast::DataType::JSON)),
        ("pondra_jsonbs", 1) => Some(list_type(ast::DataType::JSONB)),
        _ => return None,
    };
    // (copied only now: a call in a call in a call would be copied once a level)
    let mut args = list.args.iter().map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    }).collect::<Option<Vec<_>>>()?;
    let Some(data_type) = data_type else { return Some(ast::Expr::Array(ast::Array { elem: args, named: true })) };
    let of = args.remove(0);
    let kind = if matches!(of, ast::Expr::Value(_)) { ast::CastKind::DoubleColon } else { ast::CastKind::Cast }; // (`CAST(a || b AS JSONB)`)
    Some(ast::Expr::Cast { kind, expr: Box::new(of), data_type, array: false, format: None })
}

/// The type a cast writes its value as, when the lake holds the value as text that is checked: "uuid",
/// "json" or "jsonb" (the function that writes it is `pondra_{type}`).
fn held_cast(t: &ast::DataType) -> Option<&'static str> {
    match t {
        ast::DataType::Uuid => Some("uuid"),
        ast::DataType::JSON => Some("json"),
        ast::DataType::JSONB => Some("jsonb"),
        _ => None,
    }
}

/// The type a cast writes a list's items as, where they are of one of `held_cast`'s (`uuid[]`: the function is `pondra_uuids`).
fn held_items(t: &ast::DataType) -> Option<&'static str> {
    match t {
        ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(item, _)) => held_cast(item),
        _ => None,
    }
}

/// `item[]`.
fn list_type(item: ast::DataType) -> ast::DataType { ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(Box::new(item), None)) }

/// `text` written as a value of `to` ("uuid", "json" or "jsonb"): the one way the lake holds it, or Postgres's refusal.
fn one_way(to: &str, text: &str) -> Result<String> {
    match to {
        "uuid" => uuid_of(text),
        _ => json_of(text),
    }
}

/// The functions every session has for these types: `gen_random_uuid()` and `uuidv4()` (DataFusion's
/// `uuid()` by Postgres's names), `uuidv7()`, `pondra_uuid(text [, try])`, `pondra_json(text [, try])` and
/// `pondra_jsonb(text [, try])` (a cast to uuid, json or jsonb: `rewrite`), `pondra_uuids`, `pondra_jsons` and `pondra_jsonbs`
/// of a list, or of a text that writes one (a cast to a list of them) and `pg_typeof(x)`.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    use datafusion::logical_expr::{Signature, TypeSignature, Volatility};
    let uuid = datafusion::functions::string::uuid();
    ctx.register_udf(uuid.as_ref().clone().with_aliases(["gen_random_uuid", "uuidv4", "uuid_generate_v4"]));
    ctx.register_udf(made("uuidv7", Signature::nullary(Volatility::Volatile), |_, n| {
        Ok(std::sync::Arc::new(datafusion::arrow::array::StringArray::from_iter_values((0..n).map(|_| uuid::Uuid::now_v7().hyphenated().to_string()))))
    }));
    let text = || TypeSignature::String(1);
    let trying = || TypeSignature::Exact(vec![DataType::Utf8, DataType::Boolean]);
    // (its answers are marked uuid, so the Postgres port sends a uuid result as Postgres's uuid, whatever query it is in)
    ctx.register_udf(made_marked("pondra_uuid", Signature::one_of(vec![text(), trying()], Volatility::Immutable), "uuid", |a, _| cast_each(a, uuid_text)));
    // (`pondra_jsonb` is its own function, so a projection names a cast to each apart; its text is jsonb as Postgres prints it)
    let cast_sig = || Signature::one_of(vec![text(), trying()], Volatility::Immutable);
    ctx.register_udf(made_marked("pondra_json", cast_sig(), "json", |a, _| cast_each(a, json_text)));
    ctx.register_udf(made_marked("pondra_jsonb", cast_sig(), "jsonb", |a, _| cast_each(a, crate::pg_json_make::jsonb_text)));
    let lists: [(&'static str, Reads); 3] = [("pondra_uuids", uuid_text), ("pondra_jsons", json_text), ("pondra_jsonbs", crate::pg_json_make::jsonb_text)];
    for (name, of) in lists {
        let each = Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable);
        ctx.register_udf(crate::pg_functions::function(name, each, |_| texts(), move |a, _| cast_items(a, of)));
    }
    ctx.register_udf(made("pg_typeof", Signature::any(1, Volatility::Immutable), |a, n| {
        let name = crate::type_names::type_of(a[0].data_type());
        Ok(std::sync::Arc::new(datafusion::arrow::array::StringArray::from_iter_values((0..n).map(|_| name.clone()))))
    }));
}

type Body = fn(&[datafusion::arrow::array::ArrayRef], usize) -> datafusion::error::Result<datafusion::arrow::array::ArrayRef>;

/// A function of `register`'s: text out, its rows' count known (a function of no arguments needs it). `mark` is the
/// type its answers are ("json", "jsonb" or "uuid"), if the column they make should say so.
#[derive(Debug)]
struct Made {
    name: &'static str,
    signature: datafusion::logical_expr::Signature,
    mark: Option<&'static str>,
    body: Body,
}

// (one of each name: its name says which, never its code's address)
impl PartialEq for Made {
    fn eq(&self, other: &Self) -> bool { self.name == other.name }
}

impl Eq for Made {}

impl std::hash::Hash for Made {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name.hash(h) }
}

impl datafusion::logical_expr::ScalarUDFImpl for Made {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &datafusion::logical_expr::Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(DataType::Utf8) }
    // (the mark rides on the field, so a projection of the answer keeps it and the port sends it as that type)
    fn return_field_from_args(&self, _: datafusion::logical_expr::ReturnFieldArgs) -> datafusion::error::Result<datafusion::arrow::datatypes::FieldRef> {
        let field = datafusion::arrow::datatypes::Field::new(self.name, DataType::Utf8, true);
        Ok(std::sync::Arc::new(match self.mark {
            Some(mark) => field.with_metadata([(crate::pg_functions::MARK.to_string(), mark.to_string())].into()),
            None => field,
        }))
    }
    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::error::Result<Vec<_>>>()?;
        Ok(datafusion::logical_expr::ColumnarValue::Array((self.body)(&arrays, n)?))
    }
}

fn made(name: &'static str, signature: datafusion::logical_expr::Signature, body: Body) -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::ScalarUDF::new_from_impl(Made { name, signature, mark: None, body })
}

/// `made`, whose answers are text of the type `mark` names ("json", "jsonb" or "uuid").
fn made_marked(name: &'static str, signature: datafusion::logical_expr::Signature, mark: &'static str, body: Body) -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::ScalarUDF::new_from_impl(Made { name, signature, mark: Some(mark), body })
}

/// The second argument of `pondra_uuid(x, true)` and `pondra_json(x, true)`: a TRY_CAST, which answers
/// NULL for a value it refuses instead of failing.
fn is_trying(a: &[datafusion::arrow::array::ArrayRef]) -> bool { a.get(1).is_some_and(|t| t.as_boolean_opt().is_some_and(|t| !t.is_empty() && t.is_valid(0) && t.value(0))) }

/// `s` as the uuid it spells (`uuid_of`), its refusal a query error with its SQLSTATE (22P02).
fn uuid_text(s: &str) -> datafusion::error::Result<String> {
    uuid_of(s).map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
}

/// `s` as the json text the lake keeps (`json_of`), its refusal a query error with its SQLSTATE (22P02).
fn json_text(s: &str) -> datafusion::error::Result<String> {
    json_of(s).map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
}

/// What a cast reads one text as, or its refusal.
type Reads = fn(&str) -> datafusion::error::Result<String>;

/// A cast of each text to uuid, json or jsonb: `of` answers each value, or refuses it with its own error. A `TRY_CAST`
/// answers NULL for a refusal instead.
fn cast_each(a: &[datafusion::arrow::array::ArrayRef], of: Reads) -> datafusion::error::Result<datafusion::arrow::array::ArrayRef> {
    let text = datafusion::arrow::compute::cast(&a[0], &DataType::Utf8)?;
    let out = text.as_string::<i32>().iter().map(|v| match v.map(of) {
        Some(Ok(j)) => Ok(Some(j)),
        Some(Err(_)) if is_trying(a) => Ok(None),
        Some(Err(e)) => Err(e),
        None => Ok(None),
    }).collect::<datafusion::error::Result<datafusion::arrow::array::StringArray>>()?;
    Ok(std::sync::Arc::new(out))
}

/// A list of texts: what the lake holds a list of uuids, jsons or jsonbs as.
fn texts() -> DataType { DataType::new_list(DataType::Utf8, true) }

/// `cast_each` of the items of a list, or of the list a text writes (`{a,b}`), each read as a write reads it into a list of
/// texts (`rules::fit::strict`). Under a TRY_CAST a text that writes none is NULL.
fn cast_items(a: &[ArrayRef], of: Reads) -> datafusion::error::Result<ArrayRef> {
    let read = |c: &ArrayRef| crate::leaves::cast_as(c, &texts(), false); // (a DataFusion error already, with its own code)
    let list = match read(&a[0]) {
        Err(_) if is_trying(a) => {
            let rows = (0..a[0].len()).map(|i| read(&a[0].slice(i, 1)).unwrap_or_else(|_| new_null_array(&texts(), 1))).collect::<Vec<_>>();
            datafusion::arrow::compute::concat(&rows.iter().map(|r| r.as_ref()).collect::<Vec<_>>())?
        }
        list => list?,
    };
    pondra_base::nested::rebuilt(&list, &texts(), &|items, _| {
        let args: Vec<_> = std::iter::once(items).chain(&a[1..]).cloned().collect();
        cast_each(&args, of)
    })
}

/// Is `v`, a string compared with a jsonb column, read as jsonb's text (`pg_trace::rewrite`)? A document, or JSON jsonb writes
/// otherwise than as written (`1e2` is 100, ` 100 ` too). A canonical scalar (`100`, `"x"`, `true`) compares as it is written,
/// and a string that isn't JSON (`x`, `alice`) is not read at all.
fn read_as_jsonb(v: &str) -> bool { v.trim_start().starts_with(['{', '[']) || crate::pg_json_make::jsonb_text_if(v).is_some_and(|text| text != v) }

/// Would a uuid column read `v`, a string sent apart from its statement, otherwise than as it is written, were it written
/// there (`own_value_reads`)? A uuid spelled otherwise than uuids are written (`A0EE…`, `{a0ee…}`). Not a string that is
/// not one: one written there isn't read either, so `'nope'` compared with a uuid finds no row both ways.
fn uuid_reads(v: &str) -> bool { uuid_spelled(v).is_some_and(|u| u != v) }

/// Does every column read `v`, a string in a statement, as it is written there: no uuid spelled otherwise, no document, no JSON jsonb
/// writes otherwise? Then what the front makes of a statement doesn't depend on it (`forms::write`).
pub(crate) fn read_as_written(v: &str) -> bool { !uuid_reads(v) && !read_as_jsonb(v) }

/// The values sent apart from the statement whose front runs here that a uuid or a jsonb column would read otherwise than as
/// written (`uuid_reads`, `read_as_jsonb`), by the placeholder's name without its `$` ("1", "doc").
#[derive(Clone, Default)]
pub(crate) struct Read { pub uuid: Vec<String>, pub jsonb: Vec<String> }

impl Read {
    /// The values of `params` that read: each string lands in the list of each column it reads as (a braced uuid in both).
    pub(crate) fn of(params: &crate::engine::Params) -> Read {
        use datafusion::scalar::ScalarValue as S;
        let mut read = Read::default();
        for (name, v) in params {
            if let S::Utf8(Some(t)) | S::LargeUtf8(Some(t)) | S::Utf8View(Some(t)) = v {
                if uuid_reads(t) { read.uuid.push(name.clone()); }
                if read_as_jsonb(t) { read.jsonb.push(name.clone()); }
            }
        }
        read
    }

    /// Does any value of the statement read, as a uuid or as jsonb?
    fn any(&self) -> bool { !self.uuid.is_empty() || !self.jsonb.is_empty() }

    /// Is the value of placeholder `name` one that a uuid column (`uuid`) or a jsonb one reads?
    fn reads(&self, name: &str, uuid: bool) -> bool { (if uuid { &self.uuid } else { &self.jsonb }).iter().any(|n| n == name) }
}

tokio::task_local! {
    /// Which values sent apart from the statement whose front runs here would be read were they written in their place
    /// (`Read`): only then is a placeholder compared with a column read as one (`placed`, `pg_trace::rewrite`), as such a
    /// string written there is. `statement::one_statement` builds it from a request's values.
    pub(crate) static PLACED_READ: Read;
}

/// Whether any value of the running front's statement reads (`Read::any`), else false outside one.
pub(crate) fn placed_read() -> bool { PLACED_READ.try_with(|r| r.any()).unwrap_or(false) }

/// Does the value sent as placeholder `name` read, as a uuid column (`uuid`) or a jsonb one reads it? False outside a front's
/// statement. A placeholder is read by its own value, not by the others sent beside it.
pub(crate) fn own_value_reads(name: &str, uuid: bool) -> bool { PLACED_READ.try_with(|r| r.reads(name, uuid)).unwrap_or(false) }

/// Every set function a FROM call may be of, each once: those `lateral::functions` writes over a column, those `from_calls`
/// writes, and JSON's and a text's (`pg_json_sets`). The pass's words and the text's look for a set function are both made of it.
fn set_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = vec![];
    for n in crate::lateral::SET_FUNCTIONS.iter().chain(crate::pg_functions::FROM_CALLS).copied().chain(crate::pg_json_sets::set_names()) {
        if !names.contains(&n) {
            names.push(n);
        }
    }
    names
}

/// The front's pass for `names_a_type` (`passes.rs`): triggered by an array type's `[]`, a set function (`set_names`), a
/// JSON maker, `||`, a string, `::`, a cast, the enum functions, and a list's ANY, SOME or ALL.
pub(crate) fn types_pass() -> crate::passes::Pass {
    let mut words = set_names();
    words.extend(["enum_range", "enum_first", "enum_last", "pg_typeof", "cast", "try_cast", "safe_cast", "any", "some", "all"]);
    words.extend(JSON_MAKERS.iter().copied());
    crate::passes::Pass { name: "pg_casts.names_a_type", order: 80, words, marks: vec![&["[]"], &["||"], &["'"], &["::"]], literals: true, run: crate::passes::Run::Wants(names_a_type) }
}

/// `uuid '…'`, `jsonb '…'`, Postgres's typed constant, as the cast it is, `'…'::uuid`, which the passes after `from_calls`, whose walk
/// asks this, read: DataFusion has no type for sqlparser's typed string of one. Whether `e` was one.
pub(crate) fn typed_constant(e: &mut ast::Expr) -> bool {
    let ast::Expr::TypedString(t) = e else { return false };
    if held_cast(&t.data_type).is_none() {
        return false;
    }
    let expr = Box::new(ast::Expr::Value(t.value.clone()));
    *e = ast::Expr::Cast { kind: ast::CastKind::DoubleColon, expr, data_type: t.data_type.clone(), array: false, format: None };
    true
}

/// The front's pass for `placed` (`passes.rs`): triggered by a `$`.
pub(crate) fn placed_pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "pg_casts.placed", order: 79, words: vec![], marks: vec![&["$"]], literals: true, run: crate::passes::Run::Wants(placed) }
}

/// Is a placeholder compared with a column, `id = $1`, `$1 <> doc`, `id < $1`, `doc IN ($1, …)`, `CASE id WHEN $1`, while a
/// value sent with the statement would be read were it written there (`placed_read`, asked first)? A uuid or a jsonb column
/// reads it as it reads that string (`pg_trace::rewrite`). A statement whose values are read as written (a number, `'alice'`,
/// a uuid as uuids are written) is not parsed for it.
pub fn placed(sql: &str) -> bool {
    static PLACED: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)(?:[=<>]|\bdistinct\s+from|\bwhen|\bin\s*\([^)]*)\s*\$\w|\$\w+\s*[=<>!]").expect("a regex"));
    placed_read() && PLACED.is_match(sql)
}

/// Could `sql` name a type of one's own, in a cast or one of the enum functions? (Only then is
/// it parsed for one: the built-in types' names are left alone.) A cast to uuid, json or jsonb,
/// an array type, a set function (which may read a column: `lateral::functions`; Postgres's `pg_options_to_table` and
/// `pg_partition_tree` are among them, as `from_calls` writes them), a JSON maker's call, a `||` that may meet a jsonb
/// document, a string compared with a column that reads it as jsonb (a document, or JSON written otherwise than jsonb
/// writes it), a list written out (`= ANY ('{…}')`) are parsed too (a compared placeholder: `placed`).
pub fn names_a_type(sql: &str) -> bool { names_a_type_with(sql, true) }

/// `names_a_type`'s body, with its two first looks where `first_looks` (`no_string_reads_as_jsonb`, `may_name_a_type`): the
/// tests hold the answer the same either way.
fn names_a_type_with(sql: &str, first_looks: bool) -> bool {
    // (the text's shape, each literal's content taken out (`text::shape`), for what reads no literal: a bulk INSERT's strings
    // are most of its bytes, and a `[]`, a call, an `as` or a `::` in one is none. What a literal holds is read in the text
    // itself: a string compared with a column, and a uuid's text, below)
    let shape = crate::text::shape(sql);
    let code = shape.as_str();
    // (an array type: a string cast to one reads as a Postgres array literal, `pg_text::array_literals`; one of a size,
    // `REAL[3]`, and `VECTOR(3)`, which is one, where a string may be cast to it)
    static SIZED: crate::text::Look = crate::text::Look::new(&["[", "vector"], || regex::Regex::new(r"(?i)\[\s*\d+\s*\]|\bvector\s*\(").expect("a regex"));
    if code.contains("[]") || (code.contains('\'') && SIZED.is_match(code)) {
        return true;
    }
    // (a list written out, `id = ANY ('{…}')`, `id <> ALL (ARRAY[…])`: the IN it is, whose strings are read as the column they are
    // compared with reads them, `friendly::lists_as_ins`)
    static LISTED: crate::text::Look = crate::text::Look::new(&["any", "some", "all"], || regex::Regex::new(r"(?i)\b(?:any|some|all)\s*\([(\s]*(?:'|\[|array\b)").expect("a regex"));
    if LISTED.is_match(code) {
        return true;
    }
    // (a set function, `set_names`: one in a FROM that reads a column is LATERAL's, `lateral::functions`; JSON's give a
    // document's rows and a text's its parts, `pg_json_sets::sets`; Postgres's `pg_options_to_table` and `pg_partition_tree` are the FROM calls
    // `from_calls` writes)
    static SET_FUNCTIONS: LazyLock<std::collections::HashSet<&str>> = LazyLock::new(|| set_names().into_iter().collect());
    if crate::text::calls_any(code, |name| SET_FUNCTIONS.contains(name)) || makes_json(code) {
        return true;
    }
    // (`||` merges two jsonb documents: a statement with one is read when it may name a table or JSON, since a
    // `SELECT 'n' || 5` has no document in it and is text's)
    static TABLE_OR_JSON: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\b(?:from|update|into)\b|json").expect("a regex"));
    if code.contains("||") && TABLE_OR_JSON.is_match(code) {
        return true;
    }
    // (a string compared with a column, `doc = '…'`, `'…' <> doc`, `doc IN ('…', …)`, `CASE doc WHEN '…'`, `doc IS DISTINCT FROM '…'`:
    // a jsonb column reads it as jsonb's text (`pg_trace::rewrite`) when it is a document, or JSON jsonb writes otherwise than
    // as written: `doc = '1e2'` finds 100, `doc = ' 100 '` too. A canonical scalar (`'100'`, `'"x"'`, `'true'`) compares as it is
    // written, and a string that isn't JSON (`'x'`, `'alice'`) is not read at all, so a statement with only those is not parsed
    // for it. A document written into a column isn't read: `VALUES (1, '{…}')` stays unparsed)
    static COMPARED: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)(?:=|<>|!=|\bdistinct\s+from|\bwhen)\s*'((?:[^']|'')*)'|'((?:[^']|'')*)'\s*(?:=|<>|!=)|\bin\s*\(((?:\s*'(?:[^']|'')*'\s*,?)*)\s*\)").expect("a regex")
    });
    static STRING: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"'((?:[^']|'')*)'").expect("a regex"));
    let read_as_jsonb = |written: &str| match written.contains("''") {
        true => read_as_jsonb(&written.replace("''", "'")),
        false => read_as_jsonb(written),
    };
    // (a string is compared with something in the shape, where it stands as `''`, before the strings compared are read)
    // (an ASCII text with no string jsonb could read (`no_string_reads_as_jsonb`) has none compared as one: the captures are skipped)
    let compared = if first_looks && sql.is_ascii() && no_string_reads_as_jsonb(sql) {
        false
    } else {
        COMPARED.is_match(code) && COMPARED.captures_iter(sql).any(|c| match c.get(3) {
            Some(list) => STRING.captures_iter(list.as_str()).any(|s| read_as_jsonb(&s[1])),
            None => c.get(1).or(c.get(2)).is_some_and(|s| read_as_jsonb(s.as_str())),
        })
    };
    if compared {
        return true;
    }
    // (`'A0EE…'`: a uuid's text written otherwise than as `uuid` writes it, read as a uuid where one is compared with it or
    // written into one. Each quote's text is looked at by its length first: a bulk INSERT's ids, hundreds of them written as
    // `uuid` writes them, cost a regex's captures each)
    let odd_uuid = sql.match_indices('\'').any(|(at, _)| {
        let rest = &sql.as_bytes()[at + 1..];
        let Some(len) = rest.iter().take(39).position(|&b| b == b'\'') else { return false };
        (32..=38).contains(&len) && uuid_shaped(&rest[..len]) && std::str::from_utf8(&rest[..len]).is_ok_and(|text| !is_uuid(text))
    });
    if odd_uuid {
        return true;
    }
    // (`uuid '…'`, `jsonb '…'`: the cast `typed_constant` writes)
    static CONSTANT: crate::text::Look = crate::text::Look::new(&["uuid", "json"], || regex::Regex::new(r"(?i)\b(?:uuid|jsonb?)\s*e?'").expect("a regex"));
    if CONSTANT.is_match(code) {
        return true;
    }
    static NAMED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r#"(?i)(?:::|\bas)\s*"?([^\W\d]\w*)"?\s*(?:[.]\s*"?([^\W\d]\w*))?|\b(?:enum_(?:range|first|last)|pg_typeof)\s*\("#));
    const BUILT_IN: &[&str] = &["int", "integer", "bigint", "smallint", "tinyint", "int2", "int4", "int8", "hugeint", "ubigint", "uinteger", "usmallint", "utinyint", "float", "float4",
        "float8", "real", "double", "decimal", "numeric", "dec", "text", "varchar", "char", "character", "string", "bpchar", "bool", "boolean", "date", "time", "timestamp", "timestamptz",
        "datetime", "interval", "json", "jsonb", "uuid", "bytea", "blob", "binary", "varbinary", "bytes", "regclass", "regtype", "regproc", "regnamespace", "oid", "name", "variant", "bit"];
    // (a name after AS is a type only in a cast's parentheses: `SELECT x AS mood` names a column, `CAST(x AS mood)` a type)
    // (and only a text with a cast's call is tokenized to tell, once for all its AS: most have none)
    static CAST_CALL: crate::text::Look = crate::text::Look::new(&["cast"], || crate::text::look(r"(?i)\b(?:try_|safe_)?cast\s*\("));
    let calls = std::cell::OnceCell::new();
    let mut casts: Option<CastAses> = None;
    let mut a_type = |c: &regex::Captures| c.get(0).is_some_and(|m| m.as_str().starts_with("::") || (*calls.get_or_init(|| CAST_CALL.is_match(sql)) && casts.get_or_insert_with(|| CastAses::of(sql)).as_at(m.start())));
    // (an ASCII text with no `::`, cast or enum function names none: the captures are skipped, `may_name_a_type`)
    if first_looks && sql.is_ascii() && !may_name_a_type(sql) {
        return false;
    }
    // (a name after `::` or AS in the shape, before each is read in the text, where an AS's place tells a cast's from an alias)
    NAMED.is_match(code) && NAMED.captures_iter(sql).any(|c| match (c.get(1), c.get(2)) {
        (None, _) => true, // (enum_range(…), pg_typeof(…))
        (Some(_), Some(_)) => a_type(&c),
        // (a built-in type's name is looked at first: `CAST(x AS VARCHAR)` asks nothing more; uuid, json and jsonb are written as text)
        (Some(n), None) => (["uuid", "json", "jsonb"].iter().any(|t| n.as_str().eq_ignore_ascii_case(t)) || !BUILT_IN.contains(&n.as_str().to_lowercase().as_str())) && a_type(&c),
    })
}

/// The chars a string may begin with, after whitespace, for `read_as_jsonb` to read it: `{` and `[` (its own), then what
/// `jsonb_text_if` reads as a JSON value (jiter's: a string, a number starting `-` or a digit, `true`, `false`, `null`). Not
/// `N` or `I` (NaN and Infinity, refused without `allow_inf_nan`), nor `+` or `.`, which no number may start with.
const JSONB_STARTS: &[char] = &['{', '[', '"', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 't', 'f', 'n'];

/// True when no string of `sql` (ASCII) could be read as jsonb: a string begins right after its `'`, so none is read when
/// each `'` is followed, after whitespace (`trim_start`'s), by a char outside `JSONB_STARTS`. (A `''` in a string makes a
/// `'` where it began, which no start is; an empty string is read as nothing.)
fn no_string_reads_as_jsonb(sql: &str) -> bool {
    sql.match_indices('\'').all(|(at, _)| match sql[at + 1..].chars().find(|c| !c.is_whitespace()) {
        Some(c) => !JSONB_STARTS.contains(&c),
        None => true,
    })
}

/// Could `sql` (ASCII) name a type after `::` or AS, or call an enum function, that `NAMED` reads? Only if it holds `::`,
/// `enum_`, `pg_typeof` or `cast` in any case: an AS names a type only in a cast's call (`a_type`). (Only ASCII is looked at:
/// `(?i)` folds `ſ` and the Kelvin sign onto `s` and `k`, so a non-ASCII text could match without these.)
fn may_name_a_type(sql: &str) -> bool {
    sql.contains("::") || crate::text::contains_any_ci(sql, &["enum_", "pg_typeof", "cast"])
}

/// Is `t` a uuid's text in one of the shapes `uuid_of` reads: 32 hex digits in groups of 8, 4, 4, 4 and 12, a `-` after any
/// of the first four, in braces or not (`{a0ee…}`, `A0EEBC999C0B…`)?
fn uuid_shaped(t: &[u8]) -> bool {
    let mut i = usize::from(t.first() == Some(&b'{'));
    for (n, dash) in [(8, true), (4, true), (4, true), (4, true), (12, false)] {
        if t.len() < i + n || !t[i..i + n].iter().all(u8::is_ascii_hexdigit) {
            return false;
        }
        i += n;
        if dash && t.get(i) == Some(&b'-') {
            i += 1;
        }
    }
    i += usize::from(t.get(i) == Some(&b'}'));
    i == t.len()
}

/// Whether each `AS` of a text, asked in the order they come, is a cast's (`CAST(x AS t)`, `TRY_CAST`, `SAFE_CAST`): the
/// innermost parenthesis open there follows one of those words. Not an alias's, a CREATE's or a WITH query's. The tokens are
/// walked once for all of them: walked from the start for each, a `pondra.find` over 1,000 tables (a VALUES of nine casts a
/// row, past `parsed::LONGEST` so tokenized for each too) took minutes. When the tokenizer refuses the text, yes, so the
/// parser is the one to say.
struct CastAses {
    tokens: Option<std::sync::Arc<Tokens>>,
    next: usize,     // (the first token not walked yet)
    open: Vec<bool>, // (each open parenthesis: a cast's?)
    after_cast: bool, // (the last token walked, whitespace aside, is the word cast, try_cast or safe_cast)
}

impl CastAses {
    fn of(sql: &str) -> CastAses {
        CastAses { tokens: tokens(sql), next: 0, open: vec![], after_cast: false }
    }

    /// Whether the `AS` at byte `at` is a cast's: `at` comes after every place asked before.
    fn as_at(&mut self, at: usize) -> bool {
        let Some(t) = &self.tokens else { return true };
        while self.next < t.toks.len() && t.start[self.next] < at {
            match &t.toks[self.next] {
                Token::Whitespace(_) => {}
                Token::LParen => {
                    self.open.push(self.after_cast);
                    self.after_cast = false;
                }
                Token::RParen => {
                    self.open.pop();
                    self.after_cast = false;
                }
                Token::Word(w) => self.after_cast = w.quote_style.is_none() && ["cast", "try_cast", "safe_cast"].iter().any(|k| w.value.eq_ignore_ascii_case(k)),
                _ => self.after_cast = false,
            }
            self.next += 1;
        }
        self.open.last().copied().unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stored text's casts and arrays as Postgres 16 reads them, and a label compared with an enum column bare: it refuses
    /// `m <> 'sad'::varchar` of an enum m (42883). A string cast to text that is compared with nothing keeps its cast.
    #[test]
    fn a_stored_texts_words_are_postgress_again() {
        for (sql, said) in [
            (r#"SELECT pondra_jsonb('{"a": 1}'), pondra_json('[]')"#, r#"SELECT '{"a": 1}'::JSONB, '[]'::JSON"#),
            ("SELECT pondra_json(a || 'x'), pondra_uuid(b)", "SELECT CAST(a || 'x' AS JSON), CAST(b AS UUID)"),
            ("SELECT make_array('a', 'b'), make_array(make_array(1), make_array(2))", "SELECT ARRAY['a', 'b'], ARRAY[ARRAY[1], ARRAY[2]]"),
            ("SELECT 1 FROM t WHERE m <> 'sad'::VARCHAR AND 'ok'::VARCHAR = n AND k IN ('ok'::VARCHAR, 'sad')", "SELECT 1 FROM t WHERE m <> 'sad' AND 'ok' = n AND k IN ('ok', 'sad')"),
            ("SELECT 1 FROM t WHERE m BETWEEN 'ok'::VARCHAR AND 'sad'::VARCHAR AND CASE m WHEN 'ok'::VARCHAR THEN 'a'::VARCHAR ELSE 'b' END = n AND m IS DISTINCT FROM 'sad'::VARCHAR",
                "SELECT 1 FROM t WHERE m BETWEEN 'ok' AND 'sad' AND CASE m WHEN 'ok' THEN 'a'::VARCHAR ELSE 'b' END = n AND m IS DISTINCT FROM 'sad'"),
            ("SELECT 1 FROM t WHERE m = ANY(make_array('ok'::VARCHAR, 'sad'::VARCHAR)) AND k = ANY(make_array(1, 2))", "SELECT 1 FROM t WHERE m IN ('ok', 'sad') AND k = ANY(ARRAY[1, 2])"),
            ("SELECT CAST(a AS DOUBLE)", "SELECT CAST(a AS DOUBLE PRECISION)"),
            ("SELECT pondra_uuids(make_array('x')), pondra_jsonbs(a)", "SELECT CAST(ARRAY['x'] AS UUID[]), CAST(a AS JSONB[])"),
            ("SELECT CAST(pondra_in_places(now()::TIMESTAMP(6), 0) AS TIMESTAMP(0)), pondra_in_places(CAST(a AS TIMESTAMP(6) WITH TIME ZONE), 2)", "SELECT now()::TIMESTAMP(0), CAST(a AS TIMESTAMP(2) WITH TIME ZONE)"),
            ("SELECT pondra_in_places(a::TIME, 2)", "SELECT a::TIME(2)"),
            ("SELECT CAST(pondra_in_places(pondra_in_places(a::TIMESTAMP(6), 1)::TIMESTAMP(6), 3) AS TIMESTAMP(3)), b::TIMESTAMP(1)::TIMESTAMP(0)", "SELECT a::TIMESTAMP(1)::TIMESTAMP(3), b::TIMESTAMP(1)::TIMESTAMP(0)"),
            ("SELECT (unnest(pondra_regexp_matches(a, '(b)', 'g')))[1], unnest(pondra_jsonb_object_keys(c)), unnest(string_to_array(a, ','))", "SELECT (regexp_matches(a, '(b)', 'g'))[1], jsonb_object_keys(c), unnest(string_to_array(a, ','))"),
            ("SELECT 'sad'::VARCHAR AS m, a::VARCHAR <> b, pondra_json(a, true) FROM t", "SELECT 'sad'::VARCHAR AS m, a::VARCHAR <> b, pondra_json(a, true) FROM t"),
        ] {
            let mut stmts = crate::parsed::once(sql).unwrap();
            assert_eq!((in_postgres(&mut stmts[0]), crate::text::sql(&stmts[0]).as_str()), (sql != said, said));
        }
    }

    /// The one text `sql` answers, through the functions `register` makes.
    async fn one(sql: &str) -> String {
        let ctx = datafusion::prelude::SessionContext::new();
        register(&ctx);
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0].column(0).as_string::<i32>().value(0).to_string()
    }

    /// A long text's type look reads its shape where a statement runs, as a release node does, unchecked (L1's review of
    /// #1797): `[]`, a set function, a JSON maker, `||` and `::mood` standing only inside strings make nothing, while a string
    /// compared with a column (the shape's `= ''`, then the text) and an odd uuid's text are still read in the text.
    #[test]
    fn a_long_texts_type_look_reads_its_shape_and_still_its_strings() {
        let long = |tail: &str| {
            let mut sql = String::from("INSERT INTO t (id, doc) VALUES ");
            for i in 0.. {
                if sql.len() > crate::text::SHAPED + 64 {
                    break;
                }
                sql.push_str(&format!("{}({i}, 'a int[] b generate_series(1, 2) json_build_object(1, 2) || c::mood')", if i == 0 { "" } else { ", " }));
            }
            sql + tail
        };
        crate::context::sync_scope(|| {
            let plain = long("");
            assert!(crate::text::shape(&plain).as_str().len() < plain.len() / 2, "the strings' contents out of its shape");
            assert!(!names_a_type(&plain), "what stands only inside strings is none");
            assert!(names_a_type(&long(r#" ON CONFLICT (id) DO UPDATE SET doc = 1 WHERE doc = '{"a": 1}'"#)), "a document compared with a column");
            assert!(names_a_type(&long(", (9999, 'A0EEBC999C0B4EF8BB6D6BB9BD380A11')")), "an odd uuid's text");
        });
    }

    #[tokio::test]
    async fn jsonb_is_written_as_postgres_prints_it_and_json_as_it_was_written() {
        assert_eq!(one(r#"SELECT pondra_jsonb('{"b":1,"a":2}')"#).await, r#"{"a": 2, "b": 1}"#);
        assert_eq!(one(r#"SELECT pondra_json('{"b":1,"a":2}')"#).await, r#"{"b":1,"a":2}"#);
    }

    /// A cast to a list of uuids, jsons or jsonbs reads each item as a cast of a lone text does, refused in the same words, or
    /// NULL under a TRY_CAST. A NULL item and a NULL list stay NULL, and a list of none empty.
    #[tokio::test]
    async fn a_lists_items_are_read_as_their_type_reads_a_text() {
        for (call, said) in [
            ("pondra_uuids(make_array('A0EEBC999C0B4EF8BB6D6BB9BD380A11', NULL))", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|NULL"),
            (r#"pondra_jsonbs(make_array('{"b":1,"a":2}', '1'))"#, r#"{"a": 2, "b": 1}|1"#),
            (r#"pondra_jsons(make_array('{"b":1,"a":2}'))"#, r#"{"b":1,"a":2}"#),
            ("pondra_uuids(make_array('nope', 'A0EEBC999C0B4EF8BB6D6BB9BD380A11'), true)", "NULL|a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            ("pondra_uuids(make_array())", ""),
            ("pondra_uuids(NULL)", "none"),
            (r#"pondra_jsonbs('{"{\"b\":1,\"a\":2}",NULL}')"#, r#"{"a": 2, "b": 1}|NULL"#),
            ("pondra_jsonbs('{}')", ""),
            ("pondra_uuids('A0EEBC999C0B4EF8BB6D6BB9BD380A11', true)", "none"),
        ] {
            assert_eq!(one(&format!("SELECT arrow_cast(coalesce(array_to_string({call}, '|', 'NULL'), 'none'), 'Utf8')")).await, said, "{call}");
        }
        let ctx = datafusion::prelude::SessionContext::new();
        register(&ctx);
        for (call, said) in [("pondra_uuids(make_array('nope'))", r#"invalid input syntax for type uuid: "nope""#), ("pondra_uuids('nope')", r#"malformed array literal: "nope""#)] {
            let e = ctx.sql(&format!("SELECT {call}")).await.unwrap().collect().await.unwrap_err();
            assert!(e.to_string().contains(said), "{e}");
        }
        let none = std::sync::Arc::new(datafusion::arrow::array::BooleanArray::from(Vec::<bool>::new())) as ArrayRef;
        assert!(!is_trying(&[none.clone(), none]), "a batch of no rows, whose list may have items no row holds");
    }

    /// The look that makes no error answers as `uuid_of` does: the uuid written the one way, or None where it refuses.
    #[test]
    fn uuid_spelled_is_uuid_of_without_its_error() {
        for s in ["A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", "a0eebc999c0b4ef8bb6d6bb9bd380a11", "x", "", "a0eebc99-9c0b"] {
            assert_eq!(uuid_spelled(s), uuid_of(s).ok(), "{s}");
        }
        // (each shape Postgres 16 takes, and near ones it refuses)
        for s in ["A0EEBC999C0B4EF8BB6D6BB9BD380A11", "{a0eebc999c0b4ef8bb6d6bb9bd380a11}", "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11", "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}"] {
            assert_eq!(uuid_spelled(s).as_deref(), Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), "{s}");
        }
        for s in ["{a0eebc999c0b4ef8bb6d6bb9bd380a11", "a0eebc999c0b4ef8bb6d6bb9bd380a11}", "a0eebc9-99c0b4ef8bb6d6bb9bd380a11", "a0ee--bc999c0b4ef8bb6d6bb9bd380a11", "a0eebc999c0b4ef8bb6d6bb9bd380a11-", "-a0eebc999c0b4ef8bb6d6bb9bd380a11", "urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"] {
            assert_eq!(uuid_spelled(s), None, "{s}");
        }
    }

    /// A uuid's text written otherwise than as `uuid` writes it is read, in any shape `uuid_of` takes; one written as `uuid`
    /// writes it, or a text of another length, is not: a VALUES of hundreds of ids asks nothing more.
    #[test]
    fn a_uuid_written_otherwise_is_read_and_one_written_as_uuid_writes_it_is_not() {
        for s in ["A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", "a0eebc999c0b4ef8bb6d6bb9bd380a11", "{a0eebc999c0b4ef8bb6d6bb9bd380a11}", "a0eebc99-9c0b4ef8-bb6d6bb9bd380a11"] {
            assert!(uuid_shaped(s.as_bytes()) && names_a_type(&format!("INSERT INTO t VALUES (1, '{s}')")), "{s}");
        }
        for s in ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11x", "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11", ""] {
            assert!(!uuid_shaped(s.as_bytes()), "{s}");
        }
        let ids: Vec<String> = (0..500).map(|i| format!("({i}, 'a0eebc99-9c0b-4ef8-bb6d-{i:012}', 'some words')")).collect();
        assert!(!names_a_type(&format!("INSERT INTO t VALUES {}", ids.join(", "))), "ids as uuid writes them");
        assert!(names_a_type(&format!("INSERT INTO t VALUES {}, (9, 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', 'x')", ids.join(", "))), "and one written otherwise, last");
    }

    #[test]
    fn a_concatenation_is_parsed_only_when_it_may_meet_a_document() {
        for sql in ["SELECT 'n' || 5", "SELECT 'a' || 'b' || 'c'", "SELECT name || 'x'"] {
            assert!(!names_a_type(sql), "{sql}");
        }
        for sql in ["SELECT 'n' || name FROM t", "UPDATE t SET doc = doc || '{}'", "INSERT INTO t SELECT 'a' || 'b'", "SELECT '{}' || '{}'::jsonb", "SELECT to_jsonb(1) || '{}'"] {
            assert!(names_a_type(sql), "{sql}");
        }
        assert!(names_a_type("SELECT json_agg(x) FROM t") && names_a_type("SELECT * FROM generate_series(1, t.n)") && names_a_type("SELECT * FROM jsonb_each(t.doc)") && names_a_type("SELECT '{a}'::text[]"));
        assert!(names_a_type("SELECT '[1,2,3]'::vector(3)") && names_a_type("SELECT CAST('{1,2}' AS FLOAT[2])"), "a string cast to a VECTOR or a sized array");
        assert!(!names_a_type("CREATE TABLE t (v VECTOR(3), f FLOAT[2])"), "no string to cast");
    }

    /// A placeholder compared with something is parsed for while a value sent with it would be read there (`placed`:
    /// `pg_trace::rewrite` reads one a uuid or a jsonb is compared with as that column reads a string); one anywhere else,
    /// or with values read as written, is not.
    #[test]
    fn a_placeholder_is_parsed_for_only_where_it_is_compared() {
        let read = |sql: &str| PLACED_READ.sync_scope(Read { uuid: vec!["1".into()], ..Default::default() }, || placed(sql));
        for sql in ["SELECT * FROM t WHERE id = $1", "SELECT * FROM t WHERE $1<>doc", "SELECT * FROM t WHERE id >= $2", "SELECT * FROM t WHERE doc IN ('x', $1)",
            "SELECT CASE id WHEN $u THEN 1 END FROM t", "SELECT * FROM t WHERE id IS DISTINCT FROM $1", "SELECT * FROM t WHERE $1 != id"] {
            assert!(read(sql), "{sql}");
            assert!(!placed(sql) && !names_a_type(sql), "{sql}: no value sent with it would be read there");
        }
        for sql in ["SELECT $1", "SELECT f($1, $2) FROM t", "INSERT INTO t VALUES ($1, $2)", "SELECT * FROM t LIMIT $1", "SELECT x FROM t WHERE y = 1"] {
            assert!(!read(sql), "{sql}");
        }
        // (a value is read where the same string written there would be: a uuid spelled otherwise, JSON jsonb writes otherwise)
        use datafusion::scalar::ScalarValue as S;
        for v in ["A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", r#"{ "b" : 1, "a" : 2 }"#, "[1,2]", "1e2", " 100 ", "{nope"] {
            assert!(Read::of(&[("1".into(), S::Utf8(Some(v.into())))]).any(), "{v}");
        }
        for v in ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "nope", "alice", "100", r#""x""#, "true", ""] {
            assert!(!Read::of(&[("1".into(), S::Utf8(Some(v.into())))]).any(), "{v}");
        }
    }

    /// `Read::of` names the placeholders whose values read, by the column each reads them as: an upper-case uuid as a uuid,
    /// a document as jsonb, a braced uuid as both, and a number or a plain string as neither.
    #[test]
    fn read_names_the_values_that_read_by_their_placeholder() {
        use datafusion::scalar::ScalarValue as S;
        let read = Read::of(&[("1".into(), S::Utf8(Some("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11".into()))), ("2".into(), S::Utf8(Some("nope".into()))),
            ("3".into(), S::Utf8(Some(r#"{ "a" : 1 }"#.into()))), ("4".into(), S::Int64(Some(5)))]);
        assert_eq!((read.uuid, read.jsonb), (vec!["1".to_string()], vec!["3".to_string()]));
        let both = Read::of(&[("u".into(), S::LargeUtf8(Some("{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}".into())))]);
        assert_eq!((both.uuid, both.jsonb), (vec!["u".to_string()], vec!["u".to_string()]));
    }

    #[test]
    fn a_name_after_as_is_a_type_only_in_a_cast() {
        // (a column's or a table's alias, a CREATE's AS and a WITH query's name send no statement through the parser)
        for sql in ["SELECT 77 AS k", "SELECT g AS mood, count(*) AS n FROM t AS a GROUP BY g", "SELECT x AS uuid FROM t", "CREATE TABLE c AS SELECT 1",
            "WITH q AS MATERIALIZED (SELECT 1) SELECT * FROM q", "SELECT CAST(x AS INT) AS mood FROM t", "SELECT f(x) AS mood FROM t", "SELECT 'cast(x as mood)' AS a"] {
            assert!(!names_a_type(sql), "{sql}");
        }
        for sql in ["SELECT CAST(x AS mood) FROM t", "SELECT try_cast(x AS mood)", "SELECT SAFE_CAST(x AS s.mood)", "SELECT CAST((x) AS mood)", "SELECT CAST(f(x, y) AS mood) AS m",
            "SELECT upper(CAST(CAST(x AS mood) AS TEXT))", "SELECT x::mood AS m", "SELECT CAST(x AS uuid) AS id", "SELECT CAST(x AS jsonb)"] {
            assert!(names_a_type(sql), "{sql}");
        }
        assert!(names_a_type("SELECT CAST(x AS mood), 'open"), "the tokenizer refuses an unclosed string: the parser is the one to say");
        assert!(names_a_type("SELECT CAST(a AS INT) AS m1, f(CAST(b AS s.mood)) AS m2"), "the second cast, after an alias");
        assert!(!names_a_type("SELECT CAST(CAST(a AS INT) AS TEXT) AS mood, (b) AS m, CAST((c) AS VARCHAR) AS t"));
        // (a long text with an AS in each of thousands of items, as `pondra.find`'s rows are: its tokens walked once, not once an AS)
        let items: Vec<String> = (0..crate::parsed::LONGEST / 30).map(|i| format!("CAST(f(a, '{i}') AS VARCHAR) AS c{i}")).collect();
        let long = format!("SELECT {} FROM t", items.join(", "));
        assert!(long.len() > crate::parsed::LONGEST);
        let started = std::time::Instant::now();
        assert!(!names_a_type(&long), "built-in types and aliases only");
        assert!(names_a_type(&format!("{long} WHERE CAST(x AS mood) = 'happy'")), "and a type of one's own at its end");
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    }

    #[test]
    fn a_document_compared_with_a_column_is_parsed_and_one_written_into_a_column_is_not() {
        for sql in [r#"SELECT 1 FROM t WHERE doc = '{ "a" : 1 }'"#, r#"DELETE FROM t WHERE doc <> '[1]'"#, r#"SELECT 1 FROM t WHERE doc IN ('{"a":1}', 'x')"#,
            r#"SELECT 1 FROM t WHERE '{"a": 1}' = doc"#, r#"SELECT 1 FROM t WHERE doc IS DISTINCT FROM '{}'"#] {
            assert!(names_a_type(sql), "{sql}");
        }
        for sql in [r#"INSERT INTO t VALUES (1, '{"a": 1}')"#, r#"INSERT INTO t (id, doc) VALUES (1, '[1, 2]'), (2, '{}')"#, "SELECT 1 FROM t WHERE name = 'x'"] {
            assert!(!names_a_type(sql), "{sql}");
        }
    }

    #[test]
    fn a_string_compared_with_a_column_is_parsed_when_jsonb_reads_it_otherwise_than_as_written() {
        for sql in ["SELECT 1 FROM t WHERE doc = '1e2'", "SELECT 1 FROM t WHERE '1e2' = doc", "SELECT 1 FROM t WHERE doc IN ('x', ' 100 ')",
            "SELECT CASE doc WHEN '1e2' THEN 1 END FROM t", "SELECT 1 FROM t WHERE doc IS DISTINCT FROM ' 1'"] {
            assert!(names_a_type(sql), "{sql}");
        }
        // (a canonical scalar compares as written, and a string that isn't JSON is not read)
        assert!(names_a_type("SELECT 1 FROM t WHERE id = any ( '{a,b}')") && names_a_type("SELECT 1 FROM t WHERE id <> ALL(( [1, 2]))") && names_a_type("SELECT 1 FROM t WHERE id = ANY (ARRAY[1])"), "a list written out");
        for sql in ["SELECT 1 FROM t WHERE id = ANY(tags)", "SELECT 1 FROM t WHERE doc = 'x'", "SELECT 1 FROM t WHERE doc = '100'", r#"SELECT 1 FROM t WHERE doc = '"x"'"#,
            "SELECT 1 FROM t WHERE name = 'it''s'", "INSERT INTO t VALUES (1, '1e2')"] {
            assert!(!names_a_type(sql), "{sql}");
        }
    }

    /// The two first looks change no answer over the repository's SQL (`passes::tests::corpus`); the texts each look skips
    /// are counted.
    #[test]
    fn the_type_looks_first_looks_change_no_answer() {
        let corpus = crate::passes::tests::corpus();
        let (mut compared, mut named) = (0, 0);
        for t in &corpus {
            assert_eq!(names_a_type_with(t, true), names_a_type_with(t, false), "{t}");
            compared += usize::from(t.is_ascii() && no_string_reads_as_jsonb(t));
            named += usize::from(t.is_ascii() && !may_name_a_type(t));
        }
        eprintln!("names_a_type first looks: COMPARED skips {compared} of {} texts, NAMED skips {named}", corpus.len());
    }

    /// Each first look answers as the capture it skips would, and `names_a_type` keeps its answer.
    #[test]
    fn the_type_looks_answer_as_the_captures_do() {
        let skipped = "SELECT id, v * 2 AS w FROM t WHERE name = 'alice' AND id > 0 ORDER BY id";
        assert!(no_string_reads_as_jsonb(skipped) && !may_name_a_type(skipped), "both looks rule it out");
        for (sql, want) in [
            (skipped, false),
            (r#"SELECT * FROM t WHERE doc = '{"a": 1}'"#, true),
            ("SELECT * FROM t WHERE doc = ' 100 '", true),
            ("SELECT * FROM t WHERE doc IN ('x', '[1]')", true),
            ("SELECT CAST(x AS mood) FROM t", true),
            ("SELECT x::mood FROM t", true),
            ("SELECT enum_range(NULL::mood)", true),
            ("SELECT 'it''s' = name FROM t", false),
            ("SELECT x AS mood FROM t", false),
            ("SELECT 'é' = name FROM t", false),
        ] {
            assert_eq!(names_a_type_with(sql, true), names_a_type_with(sql, false), "{sql}");
            assert_eq!(names_a_type(sql), want, "{sql}");
        }
    }
}
