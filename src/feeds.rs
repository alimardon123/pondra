//! Feeds (ADR-026): a materialized view over another Kafka cluster's topic
//! (`CREATE MATERIALIZED VIEW orders_in AS SELECT … FROM k.orders`) is kept up to date as records
//! arrive. Each partition of the topic is a shard, run on one live node (`place::Shards`: dealt evenly):
//! it fetches the records after the offset its view has, runs the view's query over them (it
//! may join the lake's tables), and appends the rows with the offset it read up to as its
//! producer's seq (`feed:{view}:{partition}`), the offset it started from as `prev`. The rows and
//! the offset commit together, so every record lands once, whichever node runs the shard or
//! restarts; a run that lost the race is refused and starts again from what was committed.
//! No feed, no work: the loop looks at the catalog only when it changes.
use crate::app::App;
use crate::store::{json, producer_key, table_key, Lake, TableMeta};
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;
use std::sync::Arc;
use crate::views::{feed_key, Feed}; // (the record is the views': `ddl` keeps it with its view)
use std::time::Duration;

/// What makes a topic's view, in the registry (`views::Feeders`): `create`.
pub(crate) const FEEDER: crate::views::Feeder = crate::views::Feeder { create: |lake, name, sql, topic, options| Box::pin(create(lake, name, sql, topic, options)) };

/// The feeds' records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "fd/", owner: "feeds", holds: "a view's feed: where its consumers read from (feed_key)" }];

/// A view's feed keeps it (`objects::KeptViews`): its statement, its topic named as SQL named it.
pub const KEPT: crate::objects::KeptView = crate::objects::KeptView {
    prefix: "fd/",
    written: |name, record| {
        let f: Feed = serde_json::from_value(record.clone()).ok()?;
        let query = crate::ext_names::readable(&f.sql);
        let with = if f.latest { " WITH (start = 'latest')" } else { "" };
        Some((format!("CREATE MATERIALIZED VIEW {name}{with} AS\n{query}"), query))
    },
};

/// Leader: make the view's table and its feed (`CREATE MATERIALIZED VIEW` over a topic).
pub async fn create(lake: &Lake, name: &str, sql: &str, topic: &str, options: &std::collections::BTreeMap<String, String>) -> Result<()> {
    ensure!(lake.cat.get::<TableMeta>(&table_key(name)).await?.is_none(), crate::codes::coded("42P07", format!("table {name} already exists")));
    let start = options.get("start").map(|s| s.to_lowercase()).unwrap_or_else(|| "earliest".into());
    ensure!(["earliest", "latest"].contains(&start.as_str()), crate::codes::coded("22023", format!("start = '{start}': earliest or latest")));
    ensure!(options.keys().all(|k| k == "start"), crate::codes::coded("22023", "a view over a topic takes one option: start = 'earliest' | 'latest'"));
    let feed = Feed { topic: topic.into(), sql: sql.into(), latest: start == "latest" };
    if let Some(had) = lake.cat.get::<Feed>(&feed_key(name)).await? {
        let same = crate::headings::same(&had.sql, &feed.sql) && (&had.topic, had.latest) == (&feed.topic, feed.latest);
        ensure!(same, crate::codes::coded("42P07", format!("view {name} already exists, with other SQL or options")));
        return Ok(());
    }
    let offsets = crate::ddl::feed_offsets(lake, name).await?; // (left by another feed of this name: the new one starts over)
    // Its columns: the query planned over the topic's (no records needed).
    let schema = crate::answer::schema(&crate::kafka_client::columns())?;
    // (in the node's time zone, as its records are: its maker's isn't theirs)
    let (ctx, plan) = crate::set::of_node(Box::pin(over(lake, &feed, datafusion::arrow::record_batch::RecordBatch::new_empty(schema)))).await?;
    let columns: Vec<(String, String)> = crate::query::run_schema(&ctx, plan.logical_plan())?.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect(); // (the types as the query runs)
    let meta = { let mut entry = TableMeta::with_columns(columns); entry.publish = crate::store::default_publish(); entry.ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry };
    lake.cat.commit(vec![(table_key(name), json(&meta)), (feed_key(name), json(&feed))], &offsets).await?;
    crate::log::forget_producers(lake, offsets.into_iter().map(|k| k[2..].to_string())); // (the log forgets the old seqs, or the new feed's first append is refused)
    crate::jobs::records_changed(lake, PREFIXES[0].prefix); // (its consumers start now)
    Ok(())
}

/// The consumers this node runs, by (view, partition): each one's reader, until it is aborted (`look`).
#[derive(Default)]
pub struct Feeding(std::sync::Mutex<HashMap<(String, i32), tokio::task::JoinHandle<()>>>);

impl crate::lake_state::LakeState for Feeding {
    const NAME: &'static str = "feeds";
    const ABOUT: &'static str = "the topic partitions this node reads into views, each one's reader";
    fn make() -> Self { Feeding::default() }
}

/// The feeds' job kind (added by the `kafka` extension): on every node that writes, a look at the feeds when a commit
/// comes, and at least every 5 s (`look`).
pub(crate) const KIND: crate::jobs::Kind = crate::jobs::Kind { name: "feeds", wakes: crate::jobs::Wakes::CommitsOr(Duration::from_secs(5)), on: crate::jobs::On::Writers, counted: "tasks", extension: "kafka", backups: false, vital: false, looks_at: &[PREFIXES[0].prefix], run: |a| Box::pin(look(a)) };

/// One look at the feeds (the runner's turn, every node: this node's shards of every feed run, and the others stopped, as
/// feeds come and go and as nodes join and leave).
pub(crate) async fn look(app: App) -> Result<()> {
    let feeding = app.lake.state::<Feeding>()?;
    let feeds = app.lake.cat.scan::<Feed>("fd/", "fd0").await?;
    let node = crate::auth::Principal::node().scope; // (whom its topics are read for)
    let mut wanted = std::collections::HashSet::new();
    for (key, feed) in &feeds {
        let view = key[3..].to_string();
        let url = match crate::ext_names::spec(&feed.topic) {
            Some(s) => s.urls[0].clone(),
            None => continue,
        };
        let parts = match partitions(&app.lake, &url, &node).await {
            Ok(p) => p,
            Err(e) => {
                eprintln!("feed {view}: {e:#}");
                continue;
            }
        };
        let shards = crate::place::Shards::here(&*app.members, &format!("feed:{view}"), parts.iter().max().map_or(0, |p| *p as usize + 1));
        for p in parts {
            if shards.runs(p as u32) {
                wanted.insert((view.clone(), p));
            }
        }
    }
    // (the lock is taken once, after the awaits: no guard is held across one)
    let mut running = feeding.0.lock().unwrap_or_else(|e| e.into_inner());
    running.retain(|k, h| {
        let keep = wanted.contains(k) && !h.is_finished();
        if !keep {
            h.abort();
        }
        keep
    });
    for (view, p) in wanted {
        if running.contains_key(&(view.clone(), p)) {
            continue;
        }
        let (a, v, node) = (app.clone(), view.clone(), node.clone());
        running.insert((view, p), app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            if let Err(e) = shard(a, v.clone(), p, &node).await {
                eprintln!("feed {v}[{p}]: {e:#}");
                tokio::time::sleep(Duration::from_secs(2)).await; // (then the next look starts it again)
            }
        }));
    }
    Ok(())
}

async fn partitions(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<Vec<i32>> {
    let (_, topic) = crate::kafka_client::parse(url)?;
    Ok(crate::kafka_client::client(lake, url, scope).await?.partitions(&topic).await?.into_iter().map(|(p, _)| p).collect())
}

/// One partition of a feed, for as long as this node runs it.
async fn shard(app: App, view: String, p: i32, scope: &crate::rights::Scope) -> Result<()> {
    let lake = app.lake.clone();
    let feed: Feed = lake.cat.get(&feed_key(&view)).await?.context("the feed is gone")?;
    let url = crate::ext_names::spec(&feed.topic).context("a feed's topic")?.urls[0].clone();
    let (_, topic) = crate::kafka_client::parse(&url)?;
    let client = crate::kafka_client::client(&lake, &url, scope).await?;
    let producer = format!("feed:{view}:{p}");
    let schema = crate::answer::schema(&crate::kafka_client::columns())?;
    let mut leader = String::new();
    let mut at: Option<i64> = None; // (where this node reads next: past records that gave no rows)
    loop {
        if leader.is_empty() {
            leader = client.partitions(&topic).await?.into_iter().find(|(i, _)| *i == p).map(|(_, l)| l).context("the partition is gone")?;
        }
        let done: u64 = lake.cat.get(&producer_key(&producer)).await?.unwrap_or(0);
        let from = match (at, done) {
            (Some(a), d) if a as u64 >= d => a,
            (_, 0) => client.offset(&leader, &topic, p, if feed.latest { -1 } else { -2 }).await?,
            (_, d) => d as i64,
        };
        let (recs, next, _) = match client.fetch(&leader, &topic, p, from, 1000).await {
            Ok(r) => r,
            Err(e) => {
                leader.clear(); // (a new leader, maybe: ask again)
                return Err(e);
            }
        };
        // (made again, detached or dropped meanwhile: this run ends, and the loop starts the feed as
        // it is now; an append already made against the old offsets is refused by its `prev`)
        if lake.cat.get::<Feed>(&feed_key(&view)).await?.as_ref() != Some(&feed) {
            return Ok(());
        }
        at = Some(next.max(from));
        if recs.is_empty() {
            continue;
        }
        let batch = crate::kafka_client::batch(&schema, p, &recs)?;
        let (ctx, df) = over(&lake, &feed, batch).await?;
        // (the batches the query gives have the types it runs with, as the table's columns do)
        let out_schema = Arc::new(crate::query::run_schema(&ctx, df.logical_plan())?.as_arrow().clone());
        let rows = datafusion::arrow::compute::concat_batches(&out_schema, &df.collect().await?)?;
        let target = lake.cat.get::<TableMeta>(&table_key(&view)).await?.context("the view's table is gone")?.schema()?;
        let rows = crate::query::cast_as(&rows, &target)?;
        let src = crate::log::Src { producer: producer.clone(), seq: next as u64, prev: Some(done), door: false, for_table: None, by: None, keys: None }; // (the rows and the offset, if the offset is still `done`)
        let ack = app.log()?.append(view.clone(), src, rows).await?;
        if ack.conflict || ack.duplicate {
            at = None; // (another run got there first: on from what it committed)
        }
    }
}

/// The view's query over these records (in its topic's place).
async fn over(lake: &Lake, feed: &Feed, batch: datafusion::arrow::record_batch::RecordBatch) -> Result<(datafusion::prelude::SessionContext, datafusion::prelude::DataFrame)> {
    const HERE: &str = "__pondra_records";
    let sql = feed.sql.replace(&format!("\"{}\"", feed.topic), &format!("\"{HERE}\"")); // (the session never lists the topic)
    let ctx = crate::query::session_for(lake, &sql, "", None, &crate::auth::Principal::node().scope).await?;
    ctx.register_batch(HERE, batch)?;
    let df = crate::engine::sql(&ctx, &sql).await?;
    Ok((ctx, df))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A feed's offsets are its own: a view made over a topic takes the offsets another feed left under its name, and a
    /// dropped feed leaves none.
    #[tokio::test]
    async fn a_new_feed_starts_without_the_offsets_another_left() {
        async {
            let lake = Lake::open(&format!("memory://feeds-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            // (the topic by its table's name, as the front names it before the catalog sees the statement)
            let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: Default::default() });
            let run = |sql: String| {
                let (lake, topic) = (lake.clone(), topic.clone());
                async move {
                    let named = sql.replace("'kafka://127.0.0.1:9/clicks'", &format!("\"{topic}\""));
                    let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&named) else { panic!("{sql}") };
                    for d in ds {
                        crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await.unwrap();
                    }
                }
            };
            // (a clone's copy: prod's offsets for `clicks` and `clicks_b`, where no feed of `clicks` is yet)
            lake.cat.commit(vec![(producer_key("feed:clicks:0"), json(&42u64)), (producer_key("feed:clicks_b:0"), json(&7u64))], &[]).await.unwrap();
            run("CREATE MATERIALIZED VIEW clicks AS SELECT key, value FROM 'kafka://127.0.0.1:9/clicks'".into()).await;
            assert!(lake.cat.get::<u64>(&producer_key("feed:clicks:0")).await.unwrap().is_none(), "the offset another feed left is cleared");
            assert_eq!(lake.cat.get::<u64>(&producer_key("feed:clicks_b:0")).await.unwrap(), Some(7), "another view's offset stays");
            lake.cat.commit(vec![(producer_key("feed:clicks:1"), json(&5u64))], &[]).await.unwrap();
            assert_eq!(crate::ddl::feed_offsets(&lake, "clicks").await.unwrap(), [producer_key("feed:clicks:1")]);
            run("DROP MATERIALIZED VIEW clicks".into()).await;
            assert!(crate::ddl::feed_offsets(&lake, "clicks").await.unwrap().is_empty(), "a dropped feed leaves no offsets");
        }
        .await;
    }
}
