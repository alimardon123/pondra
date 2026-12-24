//! A table's FOREIGN KEYs, checked on each write's rows (step 9 T4). A FOREIGN KEY is a link: each write's new rows are checked
//! against its parent, whether it is said NOT ENFORCED (counted or left out, as its clause says) or not (Pondra enforces it: refused, with
//! the parent's side in `links.rs`). A FOREIGN KEY written NOT ENFORCED in the table's
//! definition and checked here when a link is set (`TableMeta::to_rules` makes `Table::links` from the constraints that have
//! `on`): a row whose key no parent row holds is counted, left out or refused, as its clause says; a row with a NULL in any
//! key column passes (MATCH SIMPLE, Postgres's default); a MATCH FULL link (`Link::full`) breaks on a row whose key is part
//! NULL, without asking its parent, and passes only an all-NULL one; and each link reads its parent once per write, through `Host::held`. Nothing
//! here names a lake module: rules are in every build, a page's too. A DEFERRABLE key whose transaction says it waits (`Host::waits`)
//! is not asked here, so the rows it kept are checked at COMMIT (`links::again`), a MATCH FULL's half NULL too.
//!
//! A self-reference of a statement's rows is checked over all of them, as Postgres checks it after the statement: a bulk
//! write that spans batches (`Host::spans`) leaves it to `write::settled`, and an enforced key's parent to one look at the
//! files it wrote (`links::files_met`). A door's stream (Kafka, `/append`, DoPut, a COPY
//! past 32 MB outside a transaction, which commits chunk by chunk) is one write per batch, so there a parent comes in the same
//! batch or before it.
use super::keys;
use super::{Expected, Host, Link, OnViolation, Table};
use anyhow::{ensure, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, UInt32Array};
use datafusion::arrow::compute::{filter, filter_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;

/// The distinct rows of `arrays`, and for each row of theirs, which of those it is.
pub(crate) fn distinct(arrays: Vec<ArrayRef>, rows: usize) -> datafusion::common::Result<(Vec<ArrayRef>, Option<(usize, datafusion::arrow::array::UInt32Array)>)> {
    use datafusion::arrow::row::{RowConverter, SortField};
    if arrays.is_empty() {
        return Ok((arrays, Some((1, vec![0u32; rows].into())))); // (no arguments: one call)
    }
    let converted = RowConverter::new(arrays.iter().map(|a| SortField::new(a.data_type().clone())).collect())?.convert_columns(&arrays)?;
    let (mut seen, mut firsts, mut which) = (std::collections::HashMap::<&[u8], u32>::new(), vec![], Vec::with_capacity(rows));
    for i in 0..rows {
        let at = *seen.entry(converted.row(i).data()).or_insert_with(|| {
            firsts.push(i as u32);
            firsts.len() as u32 - 1
        });
        which.push(at);
    }
    if firsts.len() == rows {
        return Ok((arrays, None)); // (all different: nothing to save)
    }
    let firsts = UInt32Array::from(firsts);
    let arrays = arrays.iter().map(|a| datafusion::arrow::compute::take(a, &firsts, None)).collect::<Result<Vec<_>, _>>()?;
    Ok((arrays, Some((firsts.len(), which.into()))))
}

/// The 23503 refusal for a row whose key no parent holds: Postgres's words, `shown` the key's values as `keys::shown` makes them
/// (its columns are not quoted, as in Postgres).
pub(crate) fn not_present(name: &str, link: &Link, shown: &str) -> anyhow::Error {
    broken(name, link, &format!("Key ({})=({shown}) is not present in table \"{}\"", link.columns.join(", "), crate::text::split(&link.parent).1))
}

/// Is row `i`'s key part NULL and part not?
pub(crate) fn half(key: &[ArrayRef], i: usize) -> bool { key.iter().any(|c| c.is_valid(i)) && key.iter().any(|c| c.is_null(i)) }

/// The 23503 for a MATCH FULL key that mixes NULL and non-NULL values, in Postgres's words. Also the COMMIT's proof of its keys
/// (`links::proved`) says it: no parent can fix such a row, so it is refused the same way.
pub(crate) fn half_null(name: &str, link: &Link) -> anyhow::Error { broken(name, link, "MATCH FULL does not allow mixing of null and nonnull key values.") }

/// The 23503 a row of the table `name` that breaks `link` gives, in Postgres's words, which name a table with no schema (that is in
/// a field of its own: `About`): `why`, its DETAIL.
fn broken(name: &str, link: &Link, why: &str) -> anyhow::Error {
    let e = crate::codes::Violation(format!("insert or update on table \"{}\" violates foreign key constraint \"{}\": {why}", crate::text::split(name).1, link.rule.name), "23503");
    crate::codes::About::constraint(name, &link.rule.name).on(e.into())
}

/// The columns `names` (a link's keys, in the parent's names) hold, as one batch.
pub(crate) fn named(names: &[String], columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    let fields = names.iter().zip(&columns).map(|(n, c)| Field::new(n, c.data_type().clone(), true)).collect::<Vec<_>>();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Which of `keys` the link's parent holds (`Host::held`). An enforced link's says as of which commit in `found`, taken before the look, so that a key let go
/// after it sends the rows back; and a key not held is asked once more where this node was behind its leader.
pub(crate) async fn look<H: Host>(link: &Link, keys: RecordBatch, found: &mut Expected, host: &H) -> Result<BooleanArray> {
    if !link.enforced {
        return host.held(&link.parent, &link.keys, keys).await;
    }
    let mut at = host.reads_at();
    let mut held = host.held(&link.parent, &link.keys, keys.clone()).await?;
    if held.true_count() < held.len() && host.caught_up(at).await? {
        at = host.reads_at();
        held = host.held(&link.parent, &link.keys, keys).await?; // (every key again, so the later commit is true of them all)
    }
    super::earliest(&mut found.parents, [(link.parent.clone(), at)]);
    Ok(held)
}

/// The links of `t`, the table `name`, in the order a write's rows meet them: as they were made, but those that name the table itself
/// and are enforced last. Such a link's rows may be held by rows of their own write, which another link may leave out (DROP ROW).
pub(crate) fn in_order<'a>(t: &'a Table, name: &'a str) -> impl Iterator<Item = &'a Link> {
    let last = move |l: &&Link| l.enforced && l.parent == name;
    t.links.iter().filter(move |l| !last(l)).chain(t.links.iter().filter(last))
}

/// Each of `t`'s FOREIGN KEY links over `rows`, in order (`in_order`), as a write's rows meet them. For each link:
/// 0. with `full`, a live row whose key is part NULL is bad from the start, asked of no one: Fail refuses at once, in
///    Postgres's MATCH FULL words.
/// a. the candidates are the rows not marked `_deleted` (a NULL marker counts as not deleted) with every link column non-null, but
///    those a change left with the key they had, of an enforced link (`Host::left`), as in Postgres;
/// b. the candidates' link columns make the distinct tuples `values` (named by the link's keys), each candidate's tuple found;
/// c. a self-reference (the parent is this table) takes its own batch first: a tuple a row of this batch holds is held here;
/// d. the other tuples are asked of `host` once (`Host::held`), and a NULL answer counts as not held;
/// e. a candidate whose tuple isn't held is bad, and what its clause says follows: Fail refuses the write (23503, as Postgres
///    words it), Keep counts the bad rows, Drop counts them and leaves them out of `rows`, for the links after it too.
///
/// A self-reference that isn't enforced keeps a row held only by a row of the same batch that the link then leaves out (there is no
/// second pass); an enforced one is asked after every link that leaves rows out (`in_order`). A self-reference of a write that spans batches waits for `write::settled`, which checks it over all the write's
/// rows after the table's other links, so a row that breaks both is counted or left out under the other link (only step 0
/// is done here). A key that waits for COMMIT (`Host::waits`) is looked at in nothing here, a MATCH FULL's half NULL neither. The errors come before a key given twice (`keys::once`), which Postgres raises first, since its FOREIGN KEY checks
/// run after the row: accepted.
pub(crate) async fn check<H: Host>(t: &Table, name: &str, mut rows: RecordBatch, found: &mut Expected, host: &H) -> Result<RecordBatch> {
    for link in in_order(t, name) {
        let n = rows.num_rows();
        let gone = rows.column_by_name("_deleted").and_then(|d| d.as_boolean_opt()).cloned();
        let deleted = |i: usize| gone.as_ref().is_some_and(|d| d.is_valid(i) && d.value(i));
        let key_columns = link.columns.iter().map(|c| rows.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))).collect::<Result<Vec<ArrayRef>>>()?;
        // (a key that waits for its transaction's COMMIT, which looks at the rows it kept: `links::again`)
        let put_off = host.waits(name, link);
        let left = if link.enforced && !put_off { host.left(link, &rows)? } else { None };
        let left = |i: usize| left.as_ref().is_some_and(|l| l.value(i));
        let candidate: Vec<bool> = (0..n).map(|i| !deleted(i) && !left(i) && key_columns.iter().all(|c| c.is_valid(i))).collect();
        // (MATCH FULL: a live row whose key is part NULL breaks the link, asked of no one; all NULL passes)
        let mut bad: Vec<bool> = (0..n).map(|i| link.full && !put_off && !deleted(i) && half(&key_columns, i)).collect();
        if link.rule.on == OnViolation::Fail && bad.contains(&true) {
            return Err(half_null(name, link));
        }
        // (a write that spans batches: a self-reference waits for `write::settled`, as its parent may be in another batch, and an
        // enforced key's parent is asked once, of the files: `crate::links::files_met`)
        let waits = (host.spans() && (link.enforced || link.parent == name)) || put_off;
        let cand_rows: Vec<usize> = (0..n).filter(|&i| candidate[i] && !waits).collect();
        if !cand_rows.is_empty() {
            let asked = key_columns.iter().map(|c| filter(c.as_ref(), &BooleanArray::from(candidate.clone()))).collect::<Result<Vec<_>, _>>()?;
            let (tuples, back) = distinct(asked.clone(), cand_rows.len())?;
            let which: Vec<usize> = match &back {
                Some((_, w)) => w.values().iter().map(|&x| x as usize).collect(),
                None => (0..cand_rows.len()).collect(),
            };
            let values = named(&link.keys, tuples)?;
            // (a self-reference: this batch's own rows, not deleted, hold their keys; a tuple one of them holds needs no probe)
            let mut held = vec![false; values.num_rows()];
            if link.parent == name {
                let live = BooleanArray::from((0..n).map(|i| !deleted(i)).collect::<Vec<bool>>());
                let own = filter_record_batch(&rows, &live)?;
                held = keys::absent(&values, &own, &link.keys)?.iter().map(|a| a == Some(false)).collect();
            }
            let probe: Vec<usize> = (0..held.len()).filter(|&t| !held[t]).collect();
            if !probe.is_empty() {
                let to_probe = take_record_batch(&values, &UInt32Array::from(probe.iter().map(|&t| t as u32).collect::<Vec<_>>()))?;
                let answer = look(link, to_probe, found, host).await?;
                ensure!(answer.len() == probe.len(), "a reference to {} answered {} keys of {}", link.parent, answer.len(), probe.len());
                for (j, &t) in probe.iter().enumerate() {
                    held[t] = answer.is_valid(j) && answer.value(j);
                }
            }
            let mut first = None;
            for (j, &i) in cand_rows.iter().enumerate() {
                if !held[which[j]] {
                    bad[i] = true;
                    first.get_or_insert(j);
                }
            }
            if let (Some(first), OnViolation::Fail) = (first, link.rule.on) {
                return Err(not_present(name, link, &keys::shown(&asked, first)));
            }
        }
        let broke = bad.iter().filter(|b| **b).count() as i64;
        if broke == 0 {
            continue;
        }
        let rule = link.rule.clone();
        match rule.on {
            // (Fail has refused above)
            OnViolation::Keep | OnViolation::Fail => found.add(Expected { counts: vec![(rule, broke)], dropped: None, wholes: vec![], ..Default::default() })?,
            OnViolation::Drop => {
                let kept = filter_record_batch(&rows, &BooleanArray::from(bad.iter().map(|b| !b).collect::<Vec<bool>>()))?;
                let dropped = filter_record_batch(&rows, &BooleanArray::from(bad))?;
                found.add(Expected { counts: vec![(rule.clone(), broke)], dropped: Some((dropped, vec![rule; broke as usize])), wholes: vec![], ..Default::default() })?;
                rows = kept;
            }
        }
    }
    Ok(rows)
}
