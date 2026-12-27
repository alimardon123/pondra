//! The counters `CREATE SEQUENCE` and identity columns keep (`sq/{name}`), as the leader's sequencer moves them inside its
//! commits (`log.rs`); what a sequence is and how a node hands values out is seq.rs's.
use crate::log::{Ack, Outcome};
use crate::store::{json, Lake};
use crate::table_record::Opt;
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

pub fn key(name: &str) -> String { format!("sq/{name}") }

/// A sequence as the catalog keeps it.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Sequence {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub declared: Vec<Opt>,
    pub last: i64,    // Postgres's last_value…
    pub called: bool, // …and is_called: the next value is `last` (false) or the one after it
    pub version: u64, // the commit that made or last changed it: a node's block from before goes
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned: Option<String>, // `table.column`: an identity column's
}

impl Opt {
    pub fn rank(&self) -> usize { [matches!(self, Opt::As(_)), matches!(self, Opt::Increment(_)), matches!(self, Opt::Min(_)), matches!(self, Opt::Max(_)), matches!(self, Opt::Start(_)), matches!(self, Opt::Cache(_)), matches!(self, Opt::Cycle(_))].iter().position(|m| *m).unwrap_or(0) }
    fn sql(&self) -> String {
        match self {
            Opt::As(t) => format!("AS {t}"),
            Opt::Increment(n) => format!("INCREMENT BY {n}"),
            Opt::Min(Some(n)) => format!("MINVALUE {n}"),
            Opt::Min(None) => "NO MINVALUE".into(),
            Opt::Max(Some(n)) => format!("MAXVALUE {n}"),
            Opt::Max(None) => "NO MAXVALUE".into(),
            Opt::Start(n) => format!("START WITH {n}"),
            Opt::Cache(n) => format!("CACHE {n}"),
            Opt::Cycle(true) => "CYCLE".into(),
            Opt::Cycle(false) => "NO CYCLE".into(),
        }
    }
}

/// The options as SQL, each kind once (the last written), in Postgres's order.
pub fn options_sql(declared: &[Opt]) -> String {
    let last: Vec<&Opt> = (0..7).filter_map(|r| declared.iter().rev().find(|o| o.rank() == r)).collect();
    last.iter().map(|o| o.sql()).collect::<Vec<_>>().join(" ")
}

/// What a sequence's options come to.
pub struct Shape {
    pub start: i64,
    pub increment: i64,
    pub min: i64,
    pub max: i64,
    pub cache: i64,
    pub cycle: bool,
    pub as_type: &'static str, // its type: BIGINT, INTEGER or SMALLINT (the catalog's `seqtypid`)
}

/// The options worked out, Postgres's defaults where none is given, and checked.
pub fn shape(declared: &[Opt]) -> Result<Shape> {
    let last = |f: fn(&Opt) -> Option<Option<i64>>| declared.iter().rev().find_map(f);
    let as_type = match declared.iter().rev().find_map(|o| if let Opt::As(t) = o { Some(t.to_lowercase()) } else { None }).as_deref() {
        None | Some("bigint" | "int8" | "long") => "BIGINT",
        Some("integer" | "int" | "int4") => "INTEGER",
        Some("smallint" | "int2" | "short") => "SMALLINT",
        Some(t) => bail!(crate::codes::coded("22023", format!("a sequence counts in smallint, integer or bigint, not {t}"))),
    };
    let (lo, hi) = match as_type {
        "SMALLINT" => (i16::MIN as i64, i16::MAX as i64),
        "INTEGER" => (i32::MIN as i64, i32::MAX as i64),
        _ => (i64::MIN, i64::MAX),
    };
    let increment = last(|o| if let Opt::Increment(n) = o { Some(Some(*n)) } else { None }).flatten().unwrap_or(1);
    ensure!(increment != 0, crate::codes::coded("22023", "INCREMENT must not be zero"));
    let min = last(|o| if let Opt::Min(n) = o { Some(*n) } else { None }).flatten().unwrap_or(if increment > 0 { 1 } else { lo });
    let max = last(|o| if let Opt::Max(n) = o { Some(*n) } else { None }).flatten().unwrap_or(if increment > 0 { hi } else { -1 });
    ensure!(lo <= min && max <= hi, crate::codes::coded("22023", format!("MINVALUE ({min}) and MAXVALUE ({max}) must be within {as_type}'s range")));
    ensure!(min < max, crate::codes::coded("22023", format!("MINVALUE ({min}) must be less than MAXVALUE ({max})")));
    let start = last(|o| if let Opt::Start(n) = o { Some(Some(*n)) } else { None }).flatten().unwrap_or(if increment > 0 { min } else { max });
    ensure!((min..=max).contains(&start), crate::codes::coded("22023", format!("START value ({start}) must be between MINVALUE ({min}) and MAXVALUE ({max})")));
    let cache = last(|o| if let Opt::Cache(n) = o { Some(Some(*n)) } else { None }).flatten().unwrap_or(1);
    ensure!(cache >= 1, crate::codes::coded("22023", format!("CACHE ({cache}) must be greater than zero")));
    let cycle = declared.iter().rev().find_map(|o| if let Opt::Cycle(c) = o { Some(*c) } else { None }).unwrap_or(false);
    Ok(Shape { start, increment, min, max, cache, cycle, as_type })
}

impl Sequence {
    /// One made as `declared` says, in commit `version`.
    pub fn made(declared: Vec<Opt>, owned: Option<String>, version: u64) -> Result<Sequence> {
        let start = shape(&declared)?.start;
        Ok(Sequence { object_id: Default::default(), declared, last: start, called: false, version, owned })
    }

    /// It with the options `declared` added, and started again where `restart` says (None in it: at its first value), in commit `version`.
    pub fn altered(mut self, declared: &[Opt], restart: Option<Option<i64>>, version: u64) -> Result<Sequence> {
        self.declared.extend_from_slice(declared);
        let shape = shape(&self.declared)?;
        if let Some(at) = restart {
            let at = at.unwrap_or(shape.start);
            ensure!((shape.min..=shape.max).contains(&at), crate::codes::coded("22023", format!("RESTART value ({at}) must be between MINVALUE ({}) and MAXVALUE ({})", shape.min, shape.max)));
            (self.last, self.called) = (at, false);
        }
        self.version = version;
        Ok(self)
    }
}

/// What the sequencer is asked to do to the counters.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Take { name: String, count: u64 },                                      // a block of values
    Make { name: String, declared: Vec<Opt>, owned: Option<String> },        // made anew (one there replaced)
    Alter { name: String, declared: Vec<Opt>, restart: Option<Option<i64>> }, // options added; RESTART [WITH n]
    Set { name: String, value: i64, called: bool },                         // setval
    Rename { name: String, to: String },
    Drop { name: String },
}

/// The sequencer's copy of the counters it has touched (it alone writes `sq/`), and which this
/// commit changed.
#[derive(Default)]
pub struct Held {
    known: HashMap<String, Option<Sequence>>,
    touched: BTreeSet<String>,
}

impl Held {
    async fn get(&mut self, lake: &Lake, name: &str) -> Result<&mut Option<Sequence>> {
        if !self.known.contains_key(name) {
            let s = lake.cat.get::<Sequence>(&key(name)).await?;
            self.known.insert(name.to_string(), s);
        }
        Ok(self.known.get_mut(name).expect("loaded"))
    }

    /// Carry out one op as commit `version`: its answer (a block's first value, how many and its
    /// step: `block`), or why not.
    pub async fn apply(&mut self, lake: &Lake, op: Op, version: u64) -> Result<Outcome> {
        let refused = |e: String| Ok(Outcome::Refused(e));
        let name = match &op {
            Op::Take { name, .. } | Op::Make { name, .. } | Op::Alter { name, .. } | Op::Set { name, .. } | Op::Rename { name, .. } | Op::Drop { name } => name.clone(),
        };
        let slot = self.get(lake, &name).await?;
        let (first, n, step) = match (op, slot.as_mut()) {
            (Op::Make { declared, owned, .. }, _) => {
                *slot = match Sequence::made(declared, owned, version) {
                    Ok(s) => Some(s),
                    Err(e) => return refused(format!("{e:#}")),
                };
                (0, 0, 0)
            }
            (_, None) => return refused(format!("relation \"{name}\" does not exist")),
            (Op::Take { count, .. }, Some(s)) => match take(s, &name, count) {
                Ok(b) => b,
                Err(e) => return refused(e),
            },
            (Op::Alter { declared, restart, .. }, Some(s)) => {
                *s = match s.clone().altered(&declared, restart, version) {
                    Ok(s) => s,
                    Err(e) => return refused(format!("{e:#}")),
                };
                (0, 0, 0)
            }
            (Op::Set { value, called, .. }, Some(s)) => {
                if let Err(e) = set(s, &name, value, called) {
                    return refused(e);
                }
                s.version = version;
                (0, 0, 0)
            }
            (Op::Rename { to, .. }, Some(_)) => return Ok(Outcome::Acks(vec![self.swap(lake, &name, &to, version).await?])),
            (Op::Drop { .. }, Some(_)) => {
                *slot = None;
                (0, 0, 0)
            }
        };
        self.touched.insert(name);
        Ok(Outcome::Acks(vec![Ack { block: first as u64, row: n, ms: step as u64, seg: version, ..Default::default() }]))
    }

    /// The sequences named `a` and `b` exchange their names in commit `version`; where no sequence is named `b`, `a`'s is
    /// renamed. Each keeps its lasting id. The ack: the versions the two had (`block` and `row`; 0 for none), which a node's
    /// blocks of them are told by (`seq::followed`), and the one they have now (`seg`).
    pub async fn swap(&mut self, lake: &Lake, a: &str, b: &str, version: u64) -> Result<Ack> {
        let (x, was_a) = self.taken(lake, a, version).await?;
        let (y, was_b) = self.taken(lake, b, version).await?;
        *self.get(lake, a).await? = y;
        *self.get(lake, b).await? = x;
        self.touched.extend([a.to_string(), b.to_string()]);
        Ok(Ack { block: was_a, row: was_b, seg: version, ..Default::default() })
    }

    /// The sequence `name`, if there is one, taken from its name by commit `version`, and the version it had.
    async fn taken(&mut self, lake: &Lake, name: &str, version: u64) -> Result<(Option<Sequence>, u64)> {
        let Some(mut s) = self.get(lake, name).await?.take() else { return Ok((None, 0)) };
        if s.object_id.is_empty() {
            // (the catalog's write gave it its id: the counter kept here hasn't it, and put under another name it would get a new one)
            s.object_id = lake.cat.get::<Sequence>(&key(name)).await?.map(|s| s.object_id).unwrap_or_default();
        }
        let was = std::mem::replace(&mut s.version, version);
        Ok((Some(s), was))
    }

    /// What this commit writes: the sequences it changed, and those it dropped.
    pub fn writes(&mut self) -> (Vec<(String, Vec<u8>)>, Vec<String>) {
        let (mut puts, mut deletes) = (vec![], vec![]);
        for name in std::mem::take(&mut self.touched) {
            match self.known.get(&name).cloned().flatten() {
                Some(s) => puts.push((key(&name), json(&s))),
                None => deletes.push(key(&name)),
            }
        }
        (puts, deletes)
    }
}

/// `setval`: `value` is the last `s` gave (`called`), or the next it gives.
pub fn set(s: &mut Sequence, name: &str, value: i64, called: bool) -> std::result::Result<(), String> {
    let shape = shape(&s.declared).map_err(|_| format!("sequence {name}'s options don't hold"))?;
    if !(shape.min..=shape.max).contains(&value) {
        return Err(format!("setval: value {value} is out of bounds for sequence \"{name}\" ({}..{})", shape.min, shape.max));
    }
    (s.last, s.called) = (value, called);
    Ok(())
}

/// Up to `count` values of `s`, from the next on: (the first, how many, the step). Past its
/// bounds it starts again at the other end if it cycles; otherwise it is used up.
pub fn take(s: &mut Sequence, name: &str, count: u64) -> std::result::Result<(i64, u64, i64), String> {
    let shape = shape(&s.declared).map_err(|e| format!("{e:#}"))?;
    let (inc, min, max) = (shape.increment, shape.min, shape.max);
    let next = if s.called { s.last.checked_add(inc) } else { Some(s.last) };
    let first = match next.filter(|v| (min..=max).contains(v)) {
        Some(v) => v,
        None if shape.cycle => if inc > 0 { min } else { max },
        None if inc > 0 => return Err(format!("nextval: reached maximum value of sequence \"{name}\" ({max})")),
        None => return Err(format!("nextval: reached minimum value of sequence \"{name}\" ({min})")),
    };
    let room = if inc > 0 { (max as i128 - first as i128) / inc as i128 } else { (first as i128 - min as i128) / -(inc as i128) } + 1;
    let n = (count.max(1) as i128).min(room);
    s.last = (first as i128 + (n - 1) * inc as i128) as i64; // (within the bounds: no overflow)
    s.called = true;
    Ok((first, n as u64, inc))
}
