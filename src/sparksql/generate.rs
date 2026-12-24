//! Spark's generators as one list of structs: `spark_generate(x, 'explode' | 'explode_outer' | 'posexplode' |
//! 'posexplode_outer' | 'inline' | 'inline_outer')` is, for each row, the rows the generator makes, each a struct whose
//! fields are its columns as Spark names them: `col` for an array's element, `key` and `value` for a map's entry, an
//! array of structs' own fields for inline, and `pos` (from 0) first for posexplode. A NULL or empty source makes no rows,
//! or one of NULLs for an `_outer` one. Spark SQL's LATERAL VIEW and PySpark's `F.explode` and its kin select each field
//! of its `unnest` (`get_field`), so a map's two columns and inline's are named by the source's type, through both doors.
use datafusion::arrow::array::{make_array, Array, ArrayRef, AsArray, Int32Array, ListArray, StructArray, UInt32Array};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(crate) const NAME: &str = "spark_generate";
/// The column Spark names an array's element, a map entry's two, and posexplode's position.
pub(crate) const COL: &str = "col";
pub(crate) const KEY: &str = "key";
pub(crate) const VALUE: &str = "value";
pub(crate) const POS: &str = "pos";

/// Which generator: its position column, whether a NULL or empty source keeps its row, whether an element's fields are
/// the columns (inline).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Kind {
    pub pos: bool,
    pub outer: bool,
    pub inline: bool,
}

impl Kind {
    /// A generator's name as Spark spells it; None: not one of these.
    pub(crate) fn of(name: &str) -> Option<Kind> {
        let outer = name.ends_with("_outer");
        let k = |pos, inline| Some(Kind { pos, outer, inline });
        match name.trim_end_matches("_outer") {
            "explode" => k(false, false),
            "posexplode" => k(true, false),
            "inline" => k(false, true),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkGenerate {
    signature: Signature,
}

impl SparkGenerate {
    pub(super) fn new() -> Self {
        SparkGenerate { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// The generator `args` names (its second argument, a literal).
fn kind_of(v: Option<&ScalarValue>) -> Result<Kind> {
    match v {
        Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s))) => match Kind::of(&s.to_lowercase()) {
            Some(k) => Ok(k),
            None => plan_err!("{NAME}(x, '{s}'): the generator is explode, posexplode or inline (or one's _outer)"),
        },
        _ => plan_err!("{NAME}(x, kind): the kind is a literal text, 'explode'"),
    }
}

/// The columns a generator of `kind` makes of a source of type `t`, in order.
fn columns(t: &DataType, kind: Kind) -> Result<Fields> {
    let mut out: Vec<Field> = kind.pos.then(|| Field::new(POS, DataType::Int32, true)).into_iter().collect();
    match (t, kind.inline) {
        (DataType::Map(entries, _), false) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => {
                out.push(Field::new(KEY, kv[0].data_type().clone(), true));
                out.push(Field::new(VALUE, kv[1].data_type().clone(), true));
            }
            other => return plan_err!("{NAME}: a map's entries are a key and a value, not {other}"),
        },
        (DataType::List(f), false) => out.push(Field::new(COL, f.data_type().clone(), true)),
        (DataType::List(f), true) => match f.data_type() {
            DataType::Struct(fs) => out.extend(fs.iter().map(|f| f.as_ref().clone().with_nullable(true))),
            DataType::Null => {} // (an array of NULLs: no fields, as a NULL literal's)
            other => return plan_err!("inline takes an array of structs, not an array of {other}"),
        },
        (other, true) => return plan_err!("inline takes an array of structs, not {other}"),
        (other, false) => return plan_err!("explode takes an array or a map, not {other}"),
    }
    Ok(Fields::from(out))
}

impl ScalarUDFImpl for SparkGenerate {
    fn name(&self) -> &str {
        NAME
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [x, _] = types else { return plan_err!("{NAME} takes a source and a kind: {NAME}(x, 'explode')") };
        let x = match x {
            DataType::LargeList(f) | DataType::FixedSizeList(f, _) => DataType::List(f.clone()),
            DataType::Null => DataType::List(Arc::new(Field::new_list_field(DataType::Null, true))), // (a NULL: no rows)
            other => other.clone(),
        };
        Ok(vec![x, DataType::Utf8])
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("{NAME}'s type is its source's and kind's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let kind = kind_of(args.scalar_arguments.get(1).copied().flatten())?;
        let Some(x) = args.arg_fields.first() else { return plan_err!("{NAME}(x, kind): its source") };
        let row = DataType::Struct(columns(x.data_type(), kind)?);
        Ok(Arc::new(Field::new(NAME, DataType::List(Arc::new(Field::new_list_field(row, true))), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let kind = match args.args.get(1) {
            Some(ColumnarValue::Scalar(v)) => kind_of(Some(v))?,
            _ => return exec_err!("{NAME}(x, kind): the kind is a literal text"),
        };
        let DataType::List(item) = args.return_field.data_type() else { return exec_err!("{NAME}: a list of rows") };
        let DataType::Struct(fields) = item.data_type() else { return exec_err!("{NAME}: rows of structs") };
        let x = args.args[0].to_array(n)?;
        // (each row's elements as a range of `parts`: a map's entries, or a list's values; a NULL row has none)
        let (offsets, parts): (Vec<(usize, usize)>, Vec<ArrayRef>) = match x.data_type() {
            DataType::Map(..) => {
                let m = x.as_map();
                let o = m.value_offsets();
                let ranges = (0..n).map(|r| if m.is_null(r) { (0, 0) } else { (o[r] as usize, o[r + 1] as usize) }).collect();
                (ranges, vec![m.keys().clone(), m.values().clone()])
            }
            DataType::List(_) => {
                let l = x.as_list::<i32>();
                let o = l.value_offsets();
                let ranges = (0..n).map(|r| if l.is_null(r) { (0, 0) } else { (o[r] as usize, o[r + 1] as usize) }).collect();
                let values = l.values().clone();
                let parts = match (kind.inline, values.data_type()) {
                    (true, DataType::Struct(_)) => {
                        let s = values.as_struct();
                        // (a NULL struct's fields are NULL: its children may hold anything there)
                        s.columns().iter().map(|c| with_nulls(c, s.nulls())).collect::<Result<_>>()?
                    }
                    (true, _) => vec![],
                    (false, _) => vec![values],
                };
                (ranges, parts)
            }
            other => return exec_err!("{NAME}: an array or a map, not {other}"),
        };
        let mut lengths = Vec::with_capacity(n);
        let (mut at, mut pos): (Vec<Option<u32>>, Vec<Option<i32>>) = (vec![], vec![]);
        for &(start, end) in &offsets {
            if start == end && kind.outer {
                at.push(None); // (a NULL or empty source's one row, of NULLs)
                pos.push(None);
                lengths.push(1);
                continue;
            }
            at.extend((start..end).map(|i| Some(i as u32)));
            pos.extend((0..(end - start) as i32).map(Some));
            lengths.push(end - start);
        }
        let at = UInt32Array::from(at);
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(fields.len());
        if kind.pos {
            cols.push(Arc::new(Int32Array::from(pos)));
        }
        for p in &parts {
            cols.push(take(p.as_ref(), &at, None)?);
        }
        if cols.len() != fields.len() {
            return exec_err!("{NAME}: {} columns for {} fields", cols.len(), fields.len());
        }
        let rows = match fields.is_empty() {
            true => StructArray::new_empty_fields(at.len(), None),
            false => StructArray::try_new(fields.clone(), cols, None)?,
        };
        let list = ListArray::try_new(item.clone(), OffsetBuffer::from_lengths(lengths), Arc::new(rows), None)?;
        Ok(ColumnarValue::Array(Arc::new(list)))
    }
}

/// `c` with its parent's NULLs too.
fn with_nulls(c: &ArrayRef, parent: Option<&NullBuffer>) -> Result<ArrayRef> {
    if parent.is_none_or(|p| p.null_count() == 0) {
        return Ok(c.clone());
    }
    Ok(make_array(c.to_data().into_builder().nulls(NullBuffer::union(c.nulls(), parent)).build()?))
}

/// A generator alone in a select's list, as the Spark turn and pondra.spark write it (12-02 audit M7, one rule for both
/// doors): `spark_generator('explode', make_array('name', …), x)` (and `posexplode`, `inline`, each one's `_outer`), or
/// `spark_generator('stack', make_array('name', …), n, v1, …)`, the names an alias gave it (`AS (k, v)`, `.alias("k",
/// "v")`), or none. The front's pass `sparksql.generators` writes it out as the generator's columns, each a field of the
/// one `unnest` of `spark_generate(x, kind)` named by the source's type (`columns`): an array's `col` (its `unnest` as it
/// is, for explode), a map's `key` and `value`, an array of structs' fields, posexplode's `pos` first, stack's `col0`, ….
pub(crate) const MARKER: &str = crate::headings::GENERATOR;

/// The front's look of the pass: `spark_generator` in the text.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "sparksql.generators", order: 8, words: vec![MARKER], marks: vec![], literals: true, run: crate::passes::Run::Wants(|sql| crate::text::contains_ci(sql, MARKER)) }
}

/// The front's tree pass: after the expander (a view's generators) and Spark's rules (`rules.rs`, which a source may call),
/// so the source's type can be planned.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "sparksql.generators", order: 36, looks: &["sparksql.generators"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, anyhow::Result<bool>> {
    Box::pin(async move {
        let mut any = false;
        // (one select at a time, the innermost first, so a FROM's own generators are columns when its type is planned)
        while let Some(found) = find(stmts, None)? {
            let columns = found.columns(front).await?;
            find(stmts, Some(columns))?;
            any = true;
        }
        Ok(any)
    })
}

/// A generator found: its kind, the names given, its arguments, and the select's FROM and the WITHs around it, to plan its
/// source's type over.
struct Found {
    kind: String,
    names: Vec<String>,
    args: Vec<String>,
    from: String,
    with: String,
    /// The select's other columns: a name, or a `*` (`t.*`: its qualifier), whose names are the FROM's.
    others: Vec<Result<String, String>>,
}

/// A select item's name where it is plain (a column, an alias), or `Err` with a wildcard's qualifier ("" for `*`).
fn named(item: &ast::SelectItem) -> Option<Result<String, String>> {
    match item {
        ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(i)) | ast::SelectItem::ExprWithAlias { alias: i, .. } => Some(Ok(i.value.clone())),
        ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(parts)) => parts.last().map(|i| Ok(i.value.clone())),
        ast::SelectItem::Wildcard(_) => Some(Err(String::new())),
        ast::SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), _) => Some(Err(format!("{n}."))),
        _ => None,
    }
}

/// The first select of `stmts` (the innermost first) that holds a generator: found (`put` None), or its generator
/// replaced by `put`'s columns (then None). A definition (a view's, a macro's) keeps its generators for where it is used.
fn find(stmts: &mut [ast::Statement], put: Option<Vec<ast::SelectItem>>) -> anyhow::Result<Option<Found>> {
    let kept = |s: &ast::Statement| matches!(s, ast::Statement::CreateMacro { .. } | ast::Statement::CreateFunction(_) | ast::Statement::CreateView(ast::CreateView { materialized: false, .. }));
    let putting = put.is_some();
    let mut walk = Walk { withs: vec![], put, found: None };
    for s in stmts.iter_mut().filter(|s| !kept(s)) {
        match crate::walk::visit_mut(s, &mut walk) {
            ControlFlow::Break(Some(e)) => return Err(e),
            ControlFlow::Break(None) => break,
            ControlFlow::Continue(()) => {}
        }
    }
    anyhow::ensure!(!putting || walk.put.is_none(), "{MARKER}: the generator to write out is not where it was found");
    Ok(walk.found)
}

struct Walk {
    withs: Vec<(bool, Vec<String>)>, // (each query's WITH, the outermost first: recursive, and its tables)
    put: Option<Vec<ast::SelectItem>>,
    found: Option<Found>,
}

impl ast::VisitorMut for Walk {
    type Break = Option<anyhow::Error>; // (None: done)

    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        // (a WITH's tables up to the first that holds a generator: the ones a table holding it may read, as a later one
        // may read it, and its type isn't known yet)
        let upto = |w: &ast::With| w.cte_tables.iter().map(crate::text::print).take_while(|t| !crate::text::contains_ci(t, MARKER)).collect();
        self.withs.push(q.with.as_ref().map_or((false, vec![]), |w| (w.recursive, upto(w))));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        let with = {
            // (the WITHs' tables this select may read, `pre_visit_query`)
            let tables = self.withs.iter().flat_map(|(_, t)| t.iter().cloned()).collect::<Vec<_>>();
            let recursive = self.withs.iter().any(|(r, _)| *r);
            if tables.is_empty() { String::new() } else { format!("WITH {}{} ", if recursive { "RECURSIVE " } else { "" }, tables.join(", ")) }
        };
        self.withs.pop();
        let (put, mut found) = (&mut self.put, None);
        let mut done = false;
        let walked = super::selects(&mut q.body, &mut |s| {
            if done {
                return Ok(());
            }
            let at = s.projection.iter().enumerate().filter_map(|(i, item)| marked(item).map(|m| (i, m))).collect::<Vec<_>>();
            let ((i, (kind, names, args)), more) = match &at[..] {
                [] => return Ok(()),
                [one] => (one.clone(), false),
                [..] => (at[0].clone(), true),
            };
            if more {
                let said = format!("[UNSUPPORTED_GENERATOR.MULTI_GENERATOR] only one generator allowed per select clause but found {}: write the others in a subquery", at.len());
                return Err(crate::codes::coded("42K0E", said)); // (Spark's SQLSTATE)
            }
            done = true;
            match put.take() {
                Some(columns) => {
                    s.projection.splice(i..=i, columns);
                }
                None => {
                    let from = s.from.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
                    let others = s.projection.iter().enumerate().filter(|&(j, _)| j != i).filter_map(|(_, item)| named(item)).collect();
                    found = Some(Found { kind, names, args, from: if from.is_empty() { from } else { format!(" FROM {from}") }, with: with.clone(), others });
                }
            }
            Ok(())
        });
        match walked {
            Err(e) => ControlFlow::Break(Some(e)),
            Ok(()) if done => {
                self.found = found;
                ControlFlow::Break(None)
            }
            Ok(()) => ControlFlow::Continue(()),
        }
    }
}

/// A select item that is a generator's marker: its kind, the names given, and its arguments.
fn marked(item: &ast::SelectItem) -> Option<(String, Vec<String>, Vec<String>)> {
    let ast::SelectItem::UnnamedExpr(ast::Expr::Function(f)) = item else { return None };
    if f.name.0.len() != 1 || !crate::text::object(&f.name).eq_ignore_ascii_case(MARKER) {
        return None;
    }
    let ast::FunctionArguments::List(l) = &f.args else { return None };
    let text = |e: &ast::Expr| match e {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    };
    let exprs = l.args.iter().map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }).collect::<Option<Vec<_>>>()?;
    let [kind, ast::Expr::Function(names), args @ ..] = &exprs[..] else { return None };
    let names = match &names.args {
        ast::FunctionArguments::List(n) => n.args.iter().map(|a| match a {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => text(e),
            _ => None,
        }).collect::<Option<Vec<_>>>()?,
        _ => vec![],
    };
    Some((text(kind)?.to_lowercase(), names, args.iter().map(|a| crate::text::print(*a)).collect()))
}

/// A string of Pondra's SQL.
fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

impl Found {
    /// The generator's columns, as select items: its source's type planned over the select's FROM.
    async fn columns(&self, front: &(dyn crate::front::Front + 'static)) -> anyhow::Result<Vec<ast::SelectItem>> {
        let (kind, args) = (self.kind.as_str(), &self.args[..]);
        let made: Vec<(String, String)> = match (kind, args) {
            ("stack", [n, values @ ..]) if !values.is_empty() => {
                let rows = n.parse::<usize>().ok().filter(|&n| n >= 1).ok_or_else(|| anyhow::anyhow!("stack({n}, …): its rows are a number, at least 1"))?;
                let width = values.len().div_ceil(rows);
                let slot = |i: usize, j: usize| values.get(i * width + j).map_or("NULL", String::as_str);
                (0..width).map(|j| (format!("col{j}"), format!("unnest(make_array({}))", (0..rows).map(|i| slot(i, j)).collect::<Vec<_>>().join(", ")))).collect()
            }
            (_, [x]) => {
                let Some(k) = Kind::of(kind) else { anyhow::bail!("{MARKER}('{kind}', …): the generator is explode, posexplode, inline (or one's _outer), or stack") };
                let typed = front.ask(&format!("{}SELECT {x} AS x{} LIMIT 0", self.with, self.from)).await?;
                let t = match typed.schema().field(0).data_type() {
                    DataType::LargeList(f) | DataType::FixedSizeList(f, _) => DataType::List(f.clone()),
                    DataType::Null => DataType::List(Arc::new(Field::new_list_field(DataType::Null, true))),
                    t => t.clone(),
                };
                let fields = columns(&t, k)?;
                let rows = format!("unnest({NAME}({x}, {}))", quoted(kind)); // (one unnest: its fields paired row by row)
                match (kind, &fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>()[..]) {
                    ("explode", [COL]) => vec![(COL.into(), format!("unnest({x})"))], // (an array's element: its unnest as it is)
                    _ => fields.iter().map(|f| (f.name().clone(), format!("get_field({rows}, {})", quoted(f.name())))).collect(),
                }
            }
            _ => anyhow::bail!("{MARKER}('{kind}', …): {} arguments", args.len()),
        };
        if !self.names.is_empty() && self.names.len() != made.len() {
            let theirs = made.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
            anyhow::bail!(crate::codes::coded("42802", format!("[UDTF_ALIAS_NUMBER_MISMATCH] {kind} gives {} columns ({theirs}), and the alias names {}", made.len(), self.names.len())));
        }
        // (a name the select has already: Spark keeps both columns, and a select here keeps one of each name, so the
        // generator's gets the next free `a_1`, `a_2`…, as the friendly rules name a later `AS a`; pondra.spark shows `a`)
        let mut have = vec![];
        for other in &self.others {
            match other {
                Ok(name) => have.push(name.to_lowercase()),
                Err(of) => have.extend(front.ask(&format!("{}SELECT {of}*{} LIMIT 0", self.with, self.from)).await?.schema().fields().iter().map(|f| f.name().to_lowercase())),
            }
        }
        let names: Vec<String> = made.iter().enumerate().map(|(i, (n, _))| self.names.get(i).unwrap_or(n).clone()).collect();
        have.extend(names.iter().map(|n| n.to_lowercase()));
        made.into_iter().zip(names).map(|((_, sql), name)| {
            let name = if have.iter().filter(|h| **h == name.to_lowercase()).count() > 1 {
                let fresh = (1..).map(|k| format!("{name}_{k}")).find(|n| !have.contains(&n.to_lowercase())).expect("a free name");
                have.push(fresh.to_lowercase());
                fresh
            } else {
                name
            };
            Ok(ast::SelectItem::ExprWithAlias { expr: super::expr(&sql)?, alias: ast::Ident::with_quote('"', name) })
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, MapArray};
    use datafusion::arrow::datatypes::Int32Type;

    fn generate(x: ArrayRef, kind: &str) -> ListArray {
        let f = SparkGenerate::new();
        let arg = Arc::new(Field::new("x", x.data_type().clone(), true));
        let k = ScalarValue::Utf8(Some(kind.into()));
        let ret = f.return_field_from_args(ReturnFieldArgs { arg_fields: &[arg.clone(), Arc::new(Field::new("k", DataType::Utf8, false))], scalar_arguments: &[None, Some(&k)] }).unwrap();
        let out = f
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(x.clone()), ColumnarValue::Scalar(k)],
                arg_fields: vec![arg, Arc::new(Field::new("k", DataType::Utf8, false))],
                number_rows: x.len(),
                return_field: ret,
                config_options: Arc::new(Default::default()),
            })
            .unwrap();
        let ColumnarValue::Array(a) = out else { panic!("an array") };
        a.as_list::<i32>().clone()
    }

    #[test]
    fn explode_posexplode_and_outer() {
        let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), Some(2)]), Some(vec![]), None]));
        let l = generate(a.clone(), "explode");
        assert_eq!(l.value_offsets(), &[0, 2, 2, 2]);
        let l = generate(a.clone(), "posexplode_outer");
        assert_eq!(l.value_offsets(), &[0, 2, 3, 4]);
        let rows = l.values().as_struct();
        assert_eq!(rows.column_names(), vec!["pos", "col"]);
        let pos = rows.column(0).as_primitive::<Int32Type>();
        assert_eq!(pos.iter().collect::<Vec<_>>(), vec![Some(0), Some(1), None, None]);
    }

    #[test]
    fn a_maps_key_and_value() {
        let values = Int64Array::from(vec![Some(1), None, Some(3)]);
        let m: ArrayRef = Arc::new(MapArray::new_from_strings(["a", "b", "c"].into_iter(), &values, &[0, 2, 3]).unwrap());
        let l = generate(m, "explode");
        let rows = l.values().as_struct();
        assert_eq!(rows.column_names(), vec!["key", "value"]);
        assert_eq!(rows.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect::<Vec<_>>(), vec![Some(1), None, Some(3)]);
        assert_eq!(l.value_offsets(), &[0, 2, 3]);
    }
    /// A select's generator, through Spark SQL's text or Pondra's marker, is written out by the front as its columns, named
    /// by its source's type planned over the select's FROM (a WITH's table too): a map's key and value, an array of
    /// structs' fields, posexplode's pos first, an array's element as its `unnest`, stack's col0…; an alias names them, and
    /// one of another count is refused, as are two generators in one select. A view keeps its marker for where it is used.
    #[tokio::test]
    async fn a_select_s_generator_is_its_columns_by_its_source_s_type() -> anyhow::Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://gen-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        let (host, views) = (crate::host::Asking::of(&lake, &scope), std::collections::HashMap::new());
        let text = |sql: &'static str| {
            let (host, views) = (&host, &views);
            async move { crate::context::scope(crate::front::expand_front(host, sql, views)).await.map(|f| f.text) }
        };
        let got = text("SELECT * FROM spark_sql('SELECT id, explode(m) FROM (SELECT 1 AS id, map(''a'', 1) AS m) t')").await?;
        assert!(got.starts_with(r#"SELECT id, get_field(unnest(spark_generate(m, 'explode')), 'key') AS "key", get_field(unnest(spark_generate(m, 'explode')), 'value') AS "value" FROM ("#), "{got}");
        let got = text("SELECT * FROM spark_sql('WITH t AS (SELECT array(named_struct(''a'', 1, ''b'', ''x'')) AS s) SELECT inline(s) AS (p, q) FROM t')").await?;
        assert!(got.ends_with(r#"SELECT get_field(unnest(spark_generate(s, 'inline')), 'a') AS "p", get_field(unnest(spark_generate(s, 'inline')), 'b') AS "q" FROM t"#), "{got}");
        assert_eq!(text("SELECT spark_generator('posexplode', make_array(), make_array(1, 2))").await?,
            r#"SELECT get_field(unnest(spark_generate(make_array(1, 2), 'posexplode')), 'pos') AS "pos", get_field(unnest(spark_generate(make_array(1, 2), 'posexplode')), 'col') AS "col""#);
        assert_eq!(text("SELECT spark_generator('explode', make_array('v'), make_array(1, 2))").await?, r#"SELECT unnest(make_array(1, 2)) AS "v""#);
        // (Spark's named source, `explode(collection => …)`, is the positional one's generator: an array's element)
        let got = text("SELECT * FROM spark_sql('SELECT explode(collection => array(10, 20))')").await?;
        assert!(got.contains(r#"unnest(array(CAST(10 AS INT), CAST(20 AS INT))) AS "col""#), "{got}");
        assert_eq!(text("SELECT spark_generator('stack', make_array(), 2, 1, 2, 3)").await?, r#"SELECT unnest(make_array(1, 3)) AS "col0", unnest(make_array(2, NULL)) AS "col1""#);
        // (in a WITH's table that a later one reads: its type planned over the tables before it, as pondra.spark's frames are)
        let got = text("WITH a AS (SELECT make_array(1, 2) AS xs), b AS (SELECT spark_generator('explode', make_array('v'), xs) FROM a), c AS (SELECT v FROM b) SELECT v FROM c").await?;
        assert!(got.contains(r#"b AS (SELECT unnest(xs) AS "v" FROM a)"#), "{got}");
        // (a name the select has already: Spark keeps both columns, so the generator's is the next free one, `a_1`)
        let got = text("SELECT *, spark_generator('inline', make_array(), s) FROM (SELECT [named_struct('a', 1, 'b', 2)] AS s, 1 AS a, 3 AS a_1) t").await?;
        assert!(got.starts_with(r#"SELECT *, get_field(unnest(spark_generate(s, 'inline')), 'a') AS "a_2", get_field(unnest(spark_generate(s, 'inline')), 'b') AS "b" FROM"#), "{got}");
        for (sql, said) in [
            ("SELECT spark_generator('explode', make_array('a', 'b'), make_array(1))", "[UDTF_ALIAS_NUMBER_MISMATCH] explode gives 1 columns (col), and the alias names 2"),
            ("SELECT * FROM spark_sql('SELECT explode(array(1)), explode(array(2))')", "only one generator allowed per select clause but found 2"),
            ("SELECT spark_generator('explode', make_array(), 1)", "explode takes an array or a map, not Int64"),
            ("SELECT * FROM spark_sql('SELECT stack(0, 1)')", "stack(0, …): its rows are a number, at least 1"),
            ("SELECT * FROM spark_sql('SELECT stack(n, 1) FROM (SELECT 2 AS n) t')", "stack(n, …): its rows are a number, at least 1"),
        ] {
            let e = text(sql).await.err().map(|e| format!("{e:#}")).unwrap_or_default();
            assert!(e.contains(said), "{sql}: {e}");
        }
        Ok(())
    }
}
