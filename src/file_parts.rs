//! Many small files read by one plan, each one's rows apart (ADR-159): a COPY INTO's (`copy::copy_into`), which says of each file how
//! many rows came of it and records it by itself, though all of them are planned, written and committed once.
use datafusion::dataframe::DataFrame;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::common::spawn_buffered;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The files read ahead of the one whose rows are taken: what a bucket's answers are waited for side by side, and a core each is
/// decoded on. Each holds a batch or two.
const AHEAD: usize = 16;

/// A session's word that its query wants each file it reads in a part of its own (`apart`), and how many files that is: its tables of
/// files are planned in sessions of their own (`query::Pruned`), which take it from it.
#[derive(Clone, Copy)]
pub(crate) struct Apart(pub usize);

/// `ctx` plans the files its next query reads a part each, up to that many, and leaves each part its own file.
pub(crate) fn apart(ctx: &SessionContext, files: Apart) {
    let state = ctx.state_ref();
    let mut state = state.write();
    let options = state.config_mut().options_mut();
    options.execution.target_partitions = files.0.max(options.execution.target_partitions);
    options.execution.enable_file_stream_work_stealing = false; // (a part would take whichever file is next)
    options.optimizer.repartition_file_scans = false;
    state.config_mut().set_extension(Arc::new(files));
}

/// `df`'s rows, a stream for each of `files` (their URLs), in that order, to be read one after the other: each file is read
/// `AHEAD` of its turn, in a task of its own. None: `df`, planned in a session told so (`apart`), doesn't read just these files, a
/// part each, working out no more than columns of each row.
pub(crate) async fn streams(df: DataFrame, files: impl ExactSizeIterator<Item = &str>) -> anyhow::Result<Option<Vec<SendableRecordBatchStream>>> {
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await?;
    let Some(read) = file_of_each(&plan).filter(|read| read.len() == files.len()) else { return Ok(None) };
    let mut parts: HashMap<String, usize> = read.into_iter().enumerate().map(|(part, file)| (file, part)).collect();
    let mut order = Vec::with_capacity(files.len());
    for f in files {
        let at = datafusion::datasource::listing::ListingTableUrl::parse(crate::ext_names::as_url(f))?;
        let Some(part) = parts.remove(at.prefix().as_ref()) else { return Ok(None) };
        order.push(part);
    }
    let (schema, n) = (plan.schema(), order.len());
    let ahead = Arc::new(Mutex::new((0, VecDeque::with_capacity(AHEAD))));
    let start = move |turn: usize| {
        let mut ahead = ahead.lock().unwrap_or_else(|e| e.into_inner());
        while ahead.0 < (turn + AHEAD).min(n) {
            let next = ahead.0;
            let part = plan.execute(order[next], task.clone())?;
            ahead.1.push_back(crate::spawns::starts_on_queries(|| spawn_buffered(part, 1)));
            ahead.0 += 1;
        }
        ahead.1.pop_front().ok_or_else(|| datafusion::error::DataFusionError::Internal("a file's rows taken twice".into()))
    };
    let start = Arc::new(start);
    Ok(Some((0..n).map(|turn| {
        let start = start.clone();
        Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::once(async move { start(turn) }).try_flatten())) as SendableRecordBatchStream
    }).collect()))
}

/// The one file each part of `plan` reads, whole; None where a part's rows aren't just one file's, each row by itself.
fn file_of_each(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<String>> {
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
        let files = scan.data_source().downcast_ref::<FileScanConfig>()?;
        return files.file_groups.iter().map(|g| match g.files() {
            [one] if one.range.is_none() && files.limit.is_none() => Some(one.object_meta.location.to_string()),
            _ => None,
        }).collect();
    }
    match (plan.name(), &plan.children()[..]) {
        ("UnionExec", folders) => folders.iter().map(|f| file_of_each(f)).collect::<Option<Vec<_>>>().map(|f| f.concat()),
        ("ProjectionExec" | "CooperativeExec", [under]) => file_of_each(under),
        _ => None,
    }
}

/// `streams` one after the other, as one (none of none), and how many rows each gave, once it is read.
pub(crate) fn in_turn(streams: Vec<SendableRecordBatchStream>) -> (Vec<SendableRecordBatchStream>, Vec<Arc<AtomicU64>>) {
    let each: Vec<Arc<AtomicU64>> = streams.iter().map(|_| Default::default()).collect();
    let schema = streams.first().map(|s| s.schema());
    let counted: Vec<_> = streams.into_iter().zip(each.clone()).map(|(rows, n)| rows.inspect_ok(move |b| _ = n.fetch_add(b.num_rows() as u64, Ordering::Relaxed))).collect();
    let one = schema.map(|schema| Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(counted).flatten())) as SendableRecordBatchStream);
    (one.into_iter().collect(), each)
}
