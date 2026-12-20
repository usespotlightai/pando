//! Hosts that race for one branch. Each opens it, flushes, publishes, detaches, stops or is lost
//! at random while the others' background tasks run, and now and then the branch is advanced to
//! an empty branch or to a copy of itself, or deleted and made again under its name. Every open
//! must hold a prefix of some writer's flushes, every strict flush that returned since the last
//! advance or delete, and no flush an advance or a delete dropped: a delete drops every flush of
//! the life it deleted, those its writers make after it included. A fenced writer's last write, whose flush failed, may follow its flushes: its
//! journal may keep it, and an open that resumes its state then holds it. A write whose
//! `write_at` failed is in no journal: each write has a chunk of its own, so it fails before the
//! journal append if at all. The calls on the branch's ref and log, and each write and flush,
//! are traced for `specs/WriteLogTrace.tla`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pando_engine::ports::{Rng, Store};
use pando_engine::sim::{self, SimRng};
use pando_engine::{Cache, LogMode, Ports, Volume, branch};
use pando_format::{Ref, keys, u64_from, usize_from};

use crate::trace::{self, Event, Kind, Step, TracedStore, Tracer};

const CHUNK: u64 = 64 << 10;
const FLUSHES: u64 = 40;
const BRANCH: &str = "main";
/// The hosts, by name.
pub const HOSTS: [&str; 2] = ["a", "b"];
/// The host that runs `pando advance` and `pando delete`.
pub const ADVANCER: &str = "x";
const WAIT: Duration = Duration::from_secs(60);

/// What one race did, and its trace.
#[derive(Debug, Default)]
pub struct Race {
    /// Opens, including those another host fenced before they took the branch.
    pub opens: usize,
    /// Opens that took the branch.
    pub taken: usize,
    /// Flushes some writer committed.
    pub flushes: usize,
    /// Strict flushes that returned.
    pub strict: usize,
    /// Opens that read the log.
    pub scans: usize,
    /// Seals an open created.
    pub seals: usize,
    /// Appends a seal or another record refused.
    pub refused_appends: usize,
    /// Generation takes another writer beat.
    pub lost_takes: usize,
    /// Advances that moved the branch.
    pub advances: usize,
    /// Seals an advance created.
    pub advance_seals: usize,
    /// Deletes that made the branch again.
    pub deletes: usize,
    /// Records a delete deleted.
    pub deleted_records: usize,
    /// Ref deletes that found the ref moved since the delete read it.
    pub moved_deletes: usize,
    /// The trace as module `TraceData`, unless a call had no step in the spec.
    pub module: Option<String>,
    /// Why there is no module.
    pub unsupported: Option<String>,
}

struct Host {
    name: &'static str,
    store: Arc<TracedStore>,
    ports: Ports,
    lives: usize,
    open: Option<Writer>,
}

struct Writer {
    host: &'static str,
    v: Volume,
    mode: LogMode,
    /// Index into the race's histories of what this writer holds.
    history: usize,
    /// The life of the branch the writer's open read.
    life: usize,
    fenced: bool,
}

struct World {
    rng: SimRng,
    tracer: Arc<Tracer>,
    /// The store without a trace, for the branches an advance reads from.
    ports: Ports,
    sim: Arc<sim::SimStore>,
    size: u64,
    advancer: Arc<TracedStore>,
    advancer_ports: Ports,
    sources: usize,
    /// The lives of the branch after its first, one for each delete.
    deletes: usize,
    /// The flushes an advance or a delete dropped.
    dropped: BTreeSet<u64>,
    /// Each committed flush's number in the trace: the flushes the trace has, counted from 1.
    traced: BTreeMap<u64, u64>,
    /// Each writer's flushes in order, from the open it took the branch with.
    histories: Vec<Vec<u64>>,
    /// The write each history's writer could not flush, being fenced.
    unflushed: BTreeMap<usize, u64>,
    acked: BTreeSet<u64>,
    next: u64,
    race: Race,
}

impl World {
    fn below(&self, n: u64) -> u64 {
        self.rng.next_u64() % n
    }

    /// The flushes `v` holds: each flush writes its id at the start of its own chunk.
    async fn held(v: &Volume) -> Result<BTreeSet<u64>, String> {
        let mut held = BTreeSet::new();
        for id in 1..=FLUSHES {
            let mut b = [0u8; 8];
            v.read_at(&mut b, id * CHUNK)
                .await
                .map_err(|e| format!("read flush {id}: {e}"))?;
            match u64::from_le_bytes(b) {
                0 => {}
                x if x == id => {
                    held.insert(id);
                }
                x => return Err(format!("chunk of flush {id} holds {x}")),
            }
        }
        Ok(held)
    }

    /// The prefix of a writer history that `held` is, in order: some of the writer's flushes,
    /// or all of them and the write it could not flush.
    fn prefix_of(&self, held: &BTreeSet<u64>) -> Option<Vec<u64>> {
        let k = held.len();
        self.histories.iter().enumerate().find_map(|(i, h)| {
            let mut ids = h.clone();
            ids.extend(self.unflushed.get(&i));
            (ids.len() >= k && ids[..k].iter().copied().collect::<BTreeSet<_>>() == *held)
                .then(|| ids[..k].to_vec())
        })
    }

    async fn open(&mut self, host: &mut Host, at: &str) -> Result<(), String> {
        let mode = if self.below(2) == 0 {
            LogMode::Strict
        } else {
            LogMode::Behind
        };
        host.store.set_mode(mode);
        let dir = PathBuf::from(format!("/{}{}", host.name, host.lives));
        let cache = Arc::new(
            Cache::open(&host.ports, &dir.join("cache"))
                .await
                .map_err(|e| format!("{at}: open cache: {e}"))?,
        );
        let acked = self.acked.clone();
        self.race.opens += 1;
        let v = Volume::open_logged(&host.ports, cache, &dir, BRANCH, mode)
            .await
            .map_err(|e| format!("{at}: open: {e}"))?;
        if v.wait_generation().await.is_err() {
            v.close().await;
            return Ok(());
        }
        self.race.taken += 1;
        let held = Self::held(&v).await.map_err(|e| format!("{at}: {e}"))?;
        let Some(prefix) = self.prefix_of(&held) else {
            return Err(format!(
                "{at}: the open holds flushes {held:?}, a prefix of no writer's"
            ));
        };
        if let Some(back) = held.intersection(&self.dropped).next() {
            return Err(format!(
                "{at}: the open holds flush {back}, which an advance or a delete dropped"
            ));
        }
        if let Some(lost) = acked.difference(&held).next() {
            return Err(format!(
                "{at}: strict flush {lost} returned, and the open does not hold it"
            ));
        }
        self.histories.push(prefix);
        host.open = Some(Writer {
            host: host.name,
            v,
            mode,
            history: self.histories.len() - 1,
            life: self.deletes,
            fenced: false,
        });
        Ok(())
    }

    async fn flush(&mut self, w: &mut Writer) {
        if w.fenced || self.next > FLUSHES {
            return;
        }
        let id = self.next;
        self.next += 1;
        let deleted = w.life < self.deletes;
        if deleted {
            self.dropped.insert(id);
        }
        let wrote = self.tracer.len();
        if w.v.write_at(&id.to_le_bytes(), id * CHUNK).await.is_err() {
            w.fenced = true;
            return;
        }
        self.tracer.insert(wrote, w.host, Step::Write);
        self.traced.insert(id, u64_from(self.traced.len()) + 1);
        let before = w.v.root();
        let at = self.tracer.len();
        let r = tokio::time::timeout(WAIT, w.v.flush()).await;
        if w.v.root() == before {
            w.fenced = true;
            self.unflushed.insert(w.history, id);
            return;
        }
        self.tracer.insert(at, w.host, Step::Flush);
        self.histories[w.history].push(id);
        self.race.flushes += 1;
        if w.mode == LogMode::Strict && !deleted && matches!(r, Ok(Ok(()))) {
            self.acked.insert(id);
            self.race.strict += 1;
        }
    }

    /// Ends the host's process: a close lets an upload in flight finish, a kill does not.
    async fn stop(&mut self, host: &mut Host, kill: bool) {
        if let Some(w) = host.open.take() {
            if kill {
                w.v.kill().await;
            } else {
                w.v.close().await;
            }
            self.tracer.push(host.name, Step::Stop);
        }
    }

    /// The flushes branch `name` holds, read through a host of its own.
    async fn read_branch(&self, name: &str) -> Result<BTreeSet<u64>, String> {
        let dir = PathBuf::from(format!("/{name}"));
        let cache = Arc::new(
            Cache::open(&self.ports, &dir.join("cache"))
                .await
                .map_err(|e| e.to_string())?,
        );
        let v = Volume::open_logged(&self.ports, cache, &dir, name, LogMode::Off)
            .await
            .map_err(|e| e.to_string())?;
        let held = Self::held(&v).await;
        v.close().await;
        held
    }

    /// Advances the branch to a new empty branch or to a copy of what it published.
    async fn advance(&mut self, at: &str) -> Result<(), String> {
        let src = format!("src{}", self.sources);
        self.sources += 1;
        let root = if self.below(2) == 0 {
            Volume::create(&self.ports, &src, self.size)
                .await
                .map_err(|e| format!("{at}: create {src}: {e}"))?;
            Vec::new()
        } else {
            branch::copy(&self.ports, BRANCH, &src, None)
                .await
                .map_err(|e| format!("{at}: copy to {src}: {e}"))?;
            let held = self
                .read_branch(&src)
                .await
                .map_err(|e| format!("{at}: read {src}: {e}"))?;
            self.prefix_of(&held)
                .ok_or_else(|| format!("{at}: {src} holds flushes {held:?}, a prefix of no writer's"))?
        };
        self.advancer
            .set_root(root.iter().map(|id| self.traced[id]).collect());
        let r = tokio::time::timeout(WAIT, branch::advance(&self.advancer_ports, BRANCH, &src)).await;
        if matches!(r, Ok(Ok(()))) {
            self.race.advances += 1;
            let kept: BTreeSet<u64> = root.iter().copied().collect();
            self.dropped
                .extend((1..self.next).filter(|id| !kept.contains(id)));
            self.acked.clear();
        }
        Ok(())
    }

    /// Deletes the branch, then makes it again under its name, empty. With `racing`, that writer
    /// flushes and checkpoints between the delete's read of the ref and its delete of the ref.
    async fn delete(&mut self, racing: Option<&mut Writer>, at: &str) -> Result<(), String> {
        self.advancer.set_deleting(true);
        let ports = self.advancer_ports.clone();
        let deleting = tokio::time::timeout(WAIT, async move { branch::delete(&ports, BRANCH).await });
        let deleted = match racing {
            Some(w) => {
                let key = keys::reference(BRANCH);
                self.sim.hold(sim::StoreOp::Delete, &key);
                let (deleted, ()) = futures::join!(deleting, async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    self.flush(w).await;
                    let _ = tokio::time::timeout(WAIT / 2, w.v.checkpoint()).await;
                    self.sim.release(sim::StoreOp::Delete, &key);
                });
                deleted
            }
            None => deleting.await,
        };
        let made = Volume::create(&self.advancer_ports, BRANCH, self.size).await;
        self.advancer.set_deleting(false);
        match deleted {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(format!("{at}: delete: {e}")),
            Err(_) => return Err(format!("{at}: the delete took longer than {WAIT:?}")),
        }
        made.map_err(|e| format!("{at}: create: {e}"))?;
        self.race.deletes += 1;
        self.deletes += 1;
        self.dropped.extend(1..self.next);
        self.acked.clear();
        Ok(())
    }

    async fn step(&mut self, host: &mut Host, at: &str) -> Result<(), String> {
        let Some(mut w) = host.open.take() else {
            return self.open(host, at).await;
        };
        match self.below(100) {
            0..45 => self.flush(&mut w).await,
            45..55 => {
                let _ = tokio::time::timeout(WAIT, w.v.checkpoint()).await;
            }
            55..62 => {
                // A detach's checkpoint closes the log in its last upload; a plain one leaves
                // the close to close_log.
                let published = if self.below(2) == 0 {
                    tokio::time::timeout(WAIT, w.v.checkpoint_closing())
                        .await
                        .map(|r| r.map(drop))
                } else {
                    tokio::time::timeout(WAIT, w.v.checkpoint()).await
                };
                if matches!(published, Ok(Ok(()))) {
                    let _ = w.v.close_log().await;
                }
                host.open = Some(w);
                self.stop(host, false).await;
                return Ok(());
            }
            62..70 => {
                let kill = self.below(2) == 0;
                host.open = Some(w);
                self.stop(host, kill).await;
                return Ok(());
            }
            70..75 => {
                self.flush(&mut w).await;
                host.open = Some(w);
                self.stop(host, true).await;
                return Ok(());
            }
            75..80 => {
                host.open = Some(w);
                self.stop(host, true).await;
                self.tracer.push(host.name, Step::Lose);
                host.lives += 1;
                return Ok(());
            }
            _ => tokio::time::sleep(Duration::from_millis(1 + self.below(150))).await,
        }
        host.open = Some(w);
        Ok(())
    }
}

/// Runs `steps` random steps of the hosts with `seed`.
pub async fn race(seed: u64, steps: usize) -> Result<Race, String> {
    let (ports, store, _) = sim::ports(seed);
    store.set_latency(Duration::from_millis(1 + seed % 7));
    if seed % 2 == 1 {
        store.set_latency_under(keys::SEGMENTS, Duration::from_millis(20 + 40 * (seed % 5)));
    }
    let size = (FLUSHES + 1) * CHUNK;
    Volume::create(&ports, BRANCH, size)
        .await
        .map_err(|e| e.to_string())?;
    let tracer = Tracer::new(BRANCH);
    let first = ports
        .store
        .get(&keys::reference(BRANCH))
        .await
        .map_err(|e| e.to_string())?;
    tracer.begin(Ref::decode(&first.body).map_err(|e| e.to_string())?.id);
    let advancer = TracedStore::new(Arc::clone(&ports.store), ADVANCER, Arc::clone(&tracer));
    let mut advancer_ports = ports.clone();
    advancer_ports.store = Arc::<TracedStore>::clone(&advancer);
    let mut hosts: Vec<Host> = HOSTS
        .iter()
        .map(|&name| {
            let store = TracedStore::new(Arc::clone(&ports.store), name, Arc::clone(&tracer));
            let mut p = ports.clone();
            let traced: Arc<dyn Store> = Arc::<TracedStore>::clone(&store);
            p.store = traced;
            Host {
                name,
                store,
                ports: p,
                lives: 0,
                open: None,
            }
        })
        .collect();
    let mut w = World {
        rng: SimRng::new(seed ^ 0x7ace),
        tracer: Arc::clone(&tracer),
        ports: ports.clone(),
        sim: Arc::clone(&store),
        size,
        advancer,
        advancer_ports,
        sources: 0,
        deletes: 0,
        dropped: BTreeSet::new(),
        traced: BTreeMap::new(),
        histories: vec![Vec::new()],
        unflushed: BTreeMap::new(),
        acked: BTreeSet::new(),
        next: 1,
        race: Race::default(),
    };
    for step in 0..steps {
        match w.below(50) {
            0 | 1 => {
                w.advance(&format!("seed {seed} step {step} advance")).await?;
                continue;
            }
            2 => {
                let i = usize_from(w.below(u64_from(hosts.len())));
                let racing = hosts[i].open.as_mut().filter(|_| w.below(2) == 0);
                w.delete(racing, &format!("seed {seed} step {step} delete"))
                    .await?;
                continue;
            }
            _ => {}
        }
        let i = usize_from(w.below(u64_from(hosts.len())));
        let at = format!("seed {seed} step {step} host {}", hosts[i].name);
        w.step(&mut hosts[i], &at).await?;
    }
    for h in &mut hosts {
        w.stop(h, false).await;
    }
    let mut race = std::mem::take(&mut w.race);
    race.unsupported = tracer.unsupported();
    if race.unsupported.is_none() {
        race.module = Some(trace::module(
            &HOSTS,
            ADVANCER,
            (race.opens, usize_from(w.next - 1), w.sources, w.deletes),
            &tracer.events(),
        ));
    }
    count(&mut race, &tracer.events());
    Ok(race)
}

fn count(race: &mut Race, events: &[Event]) {
    let mut opening: Vec<(&str, bool)> = Vec::new();
    for e in events {
        let host = e.host.as_str();
        if host == ADVANCER {
            race.advance_seals += usize::from(matches!(e.step, Step::CreateLog(_, _, _, Kind::Seal, true)));
            race.deleted_records += usize::from(matches!(e.step, Step::DeleteLog(..)));
            race.moved_deletes += usize::from(matches!(e.step, Step::DeleteRef(true, false)));
            continue;
        }
        match e.step {
            Step::GetRef(_) => opening.push((host, false)),
            Step::GetLog(..) => {
                if let Some(o) = opening.iter_mut().find(|o| o.0 == host) {
                    o.1 = true;
                }
            }
            Step::UpdateRef(_, _, ok, _) => {
                if let Some(i) = opening.iter().position(|o| o.0 == host) {
                    let (_, scanned) = opening.remove(i);
                    race.scans += usize::from(scanned);
                    race.lost_takes += usize::from(!ok);
                }
            }
            Step::CreateLog(_, _, _, Kind::Seal, true) => race.seals += 1,
            Step::CreateLog(_, _, _, Kind::Writes { .. }, false) => race.refused_appends += 1,
            Step::DeleteGet(_)
            | Step::DeleteRef(..)
            | Step::CreateRef
            | Step::CreateLog(..)
            | Step::DeleteLog(..)
            | Step::ListLog
            | Step::Write
            | Step::Flush
            | Step::Stop
            | Step::Lose => {}
        }
    }
}
