//! The packer: objects into frames, frames into segments, segments into the store.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use pando_format::{
    BlockKeys, CHUNK_SIZE, FrameBuilder, Hash, Loc, SegId, SegmentIndex, Writer, u64_from, usize_from,
};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;

use crate::cache::Cache;
use crate::dedup::learned::{LearnedRec, Learner};
use crate::dedup::{Dedup, Prepared, PreparedChunks, prepare};
use crate::gate::Gate;
use crate::ports::{Cpu, CpuClass};
use crate::remote::Remote;
use crate::uplink::Urgency;
use crate::{Error, Result};

/// A segment goes up once its frames are estimated to compress to this many bytes.
pub(crate) const SEG_MAX: usize = 8 << 20;
/// Segments of one packer built and not yet stored at once; the host's [`crate::uplink`]
/// bounds how many of them upload.
const PUTS_IN_FLIGHT: usize = 8;

/// What one upload appended and sent to the store.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PackStats {
    /// Segments shipped.
    pub segments: usize,
    /// The compressed bytes of the segments stored; it counts only once the upload finishes.
    pub bytes: u64,
    /// The uncompressed bytes of the objects appended.
    pub raw_bytes: u64,
    /// Objects appended, recipes included.
    pub objects: usize,
    /// Chunks that went up as recipes.
    pub recipes: usize,
    /// Chunks that equal one in the store and went up only as its location.
    pub reused: usize,
    /// The chunk bytes that recipes and reused chunks kept from going up.
    pub recipe_saved: u64,
    /// Chunks an absorb had prepared.
    pub prepared: usize,
}

/// Makes chunks ready to append; it runs on many tasks at once, apart from the packer.
#[derive(Clone, Debug, Default)]
pub(crate) struct Preparer {
    dedup: Option<Arc<Dedup>>,
    pre: Option<Arc<PreparedChunks>>,
    taken: Arc<AtomicUsize>,
    gate: Option<Arc<Gate>>,
}

impl Preparer {
    /// Chunk `h` as an absorb prepared it.
    pub(crate) fn take(&self, h: &Hash) -> Option<Prepared> {
        let c = self.pre.as_ref()?.take(h, self.dedup.as_ref())?;
        self.taken.fetch_add(1, Ordering::Relaxed);
        Some(c)
    }

    /// Makes chunk `h` ready from its bytes.
    pub(crate) async fn prepare(&self, h: Hash, b: Bytes) -> Prepared {
        let _pass = match &self.gate {
            Some(g) => Some(g.enter().await),
            None => None,
        };
        prepare(self.dedup.as_deref(), h, b).await
    }
}

type Compressed = oneshot::Receiver<Result<Vec<u8>, pando_format::FormatError>>;

/// Appends objects to frames and frames to segments, and uploads full segments in parallel.
/// An object's [`Loc`] is known as soon as it is appended, so parents can embed their
/// children's locations before anything is uploaded. The locations hold only once
/// [`Packer::finish`] returns.
#[derive(Debug)]
pub(crate) struct Packer {
    remote: Remote,
    cpu: Arc<dyn Cpu>,
    writer: Arc<Writer>,
    seg_max: usize,
    stored: Option<(Arc<Cache>, u64)>,
    unpublished: Arc<HashMap<Hash, Loc>>,
    reused: parking_lot::Mutex<HashMap<Hash, Loc>>,
    added: HashMap<Hash, Loc>,
    keys: HashMap<Hash, BlockKeys>,
    deps: BTreeSet<SegId>,
    shipped: BTreeMap<SegId, Vec<SegId>>,
    landed: BTreeSet<SegId>,
    seg_id: SegId,
    seg: Vec<Compressed>,
    seg_raw: usize,
    frame_no: u32,
    frame: FrameBuilder,
    z_in: Arc<AtomicU64>,
    z_out: Arc<AtomicU64>,
    puts: JoinSet<(SegId, Result<u64>)>,
    slots: Arc<Semaphore>,
    turn: Arc<tokio::sync::Mutex<()>>,
    stats: PackStats,
    preparer: Preparer,
    learner: Option<Arc<Learner>>,
    learned: Vec<LearnedRec>,
    used_learned: Vec<u32>,
}

impl Packer {
    /// A packer for `writer`.
    pub(crate) fn new(remote: Remote, cpu: Arc<dyn Cpu>, writer: Arc<Writer>, seg_max: usize) -> Packer {
        let seg_id = writer.next_seg_id();
        Packer {
            remote,
            cpu,
            writer,
            seg_max,
            stored: None,
            unpublished: Arc::default(),
            reused: parking_lot::Mutex::default(),
            added: HashMap::new(),
            keys: HashMap::new(),
            deps: BTreeSet::new(),
            shipped: BTreeMap::new(),
            landed: BTreeSet::new(),
            seg_id,
            seg: Vec::new(),
            seg_raw: 0,
            frame_no: 0,
            frame: FrameBuilder::default(),
            z_in: Arc::default(),
            z_out: Arc::default(),
            puts: JoinSet::new(),
            slots: Arc::new(Semaphore::new(PUTS_IN_FLIGHT)),
            turn: Arc::default(),
            stats: PackStats::default(),
            preparer: Preparer::default(),
            learner: None,
            learned: Vec::new(),
            used_learned: Vec::new(),
        }
    }

    /// Lets chunks go up as recipes of the blocks `dedup` finds, and takes the chunks `pre`
    /// holds instead of preparing them again.
    pub(crate) fn with_dedup(
        mut self,
        dedup: Option<Arc<Dedup>>,
        pre: Option<Arc<PreparedChunks>>,
    ) -> Packer {
        self.preparer = Preparer {
            dedup,
            pre,
            taken: Arc::default(),
            gate: self.preparer.gate.take(),
        };
        self
    }

    /// Lets the objects `cache` says the uploads of `uploads` put already go up again only as
    /// their locations.
    pub(crate) fn with_stored(mut self, cache: Arc<Cache>, uploads: u64) -> Packer {
        self.stored = Some((cache, uploads));
        self
    }

    /// Lets the objects of `unpublished`, which the store holds where it says, go up again only
    /// as their locations.
    pub(crate) fn with_unpublished(mut self, unpublished: Arc<HashMap<Hash, Loc>>) -> Packer {
        self.unpublished = unpublished;
        self
    }

    /// Lets at most as many chunks be prepared at once as `gate` admits.
    pub(crate) fn with_gate(mut self, gate: Arc<Gate>) -> Packer {
        self.preparer.gate = Some(gate);
        self
    }

    /// Keeps the chunks that go up as themselves for later runs on this host.
    pub(crate) fn with_learner(mut self, learner: Option<Arc<Learner>>) -> Packer {
        self.learner = learner;
        self
    }

    pub(crate) fn preparer(&self) -> &Preparer {
        &self.preparer
    }

    /// The records of the chunks this upload learned; they count once it is published.
    pub(crate) fn learned(&self) -> &[LearnedRec] {
        &self.learned
    }

    /// The learned chunks this upload uses, as recipe sources or as chunks it equals.
    pub(crate) fn used_learned(&self) -> &[u32] {
        &self.used_learned
    }

    pub(crate) fn lookup(&self, h: &Hash) -> Option<Loc> {
        if let Some(l) = self.added.get(h) {
            return Some(*l);
        }
        if let Some(l) = self.unpublished.get(h) {
            self.reused.lock().insert(*h, *l);
            return Some(*l);
        }
        self.stored
            .as_ref()
            .and_then(|(c, uploads)| c.stored(h, *uploads))
    }

    /// The objects of earlier uploads that did not publish which this upload refers to: once
    /// it publishes, its root reaches them.
    pub(crate) fn reused(&self) -> HashMap<Hash, Loc> {
        self.reused.lock().clone()
    }

    /// The objects this packer appended, with their locations.
    pub(crate) fn added(&self) -> &HashMap<Hash, Loc> {
        &self.added
    }

    /// The objects in this packer's segments that the store holds, each in a segment that
    /// reads no segment of this packer the store lacks. Once the upload did not publish, they are
    /// the part of it a later one of the same writer need not send again.
    pub(crate) fn landed(&self) -> HashMap<Hash, Loc> {
        let mut sound = BTreeSet::new();
        loop {
            let before = sound.len();
            for (id, deps) in &self.shipped {
                if self.landed.contains(id)
                    && !sound.contains(id)
                    && deps
                        .iter()
                        .all(|d| !self.shipped.contains_key(d) || sound.contains(d))
                {
                    sound.insert(*id);
                }
            }
            if sound.len() == before {
                break;
            }
        }
        self.added
            .iter()
            .filter(|(_, l)| sound.contains(&l.seg))
            .map(|(h, l)| (*h, *l))
            .collect()
    }

    /// The block keys of the full chunks appended, for the change list.
    pub(crate) fn keys(&self) -> &HashMap<Hash, BlockKeys> {
        &self.keys
    }

    pub(crate) fn stats(&self) -> PackStats {
        PackStats {
            prepared: self.preparer.taken.load(Ordering::Relaxed),
            ..self.stats
        }
    }

    /// Appends object `h` unless it is stored or appended already.
    pub(crate) async fn append_object(&mut self, h: Hash, b: &[u8]) -> Result<Loc> {
        if let Some(l) = self.lookup(&h) {
            return Ok(l);
        }
        Ok(self.append(h, b, false).await)
    }

    /// [`Self::append_object`] for a chunk: it may go up as a recipe or as the chunk it
    /// equals, and a full chunk also gets its block keys.
    pub(crate) async fn append_chunk(&mut self, h: Hash, b: Bytes) -> Result<Loc> {
        if let Some(l) = self.lookup(&h) {
            return Ok(l);
        }
        let c = match self.preparer.take(&h) {
            Some(c) => c,
            None => self.preparer.prepare(h, b).await,
        };
        Ok(self.commit(h, c).await)
    }

    /// Appends chunk `h` as [`Preparer::prepare`] made it ready.
    pub(crate) async fn commit(&mut self, h: Hash, c: Prepared) -> Loc {
        if let Some(l) = self.lookup(&h) {
            return l;
        }
        if let Some(learned) = self.preparer.dedup.as_ref().and_then(|d| d.learned.as_ref()) {
            match &c {
                Prepared::Same(e) => learned.slots_of(&mut self.used_learned, std::slice::from_ref(e)),
                Prepared::Recipe { enc, .. } => {
                    learned.slots_of(&mut self.used_learned, &pando_format::Recipe::sources_of(enc));
                }
                Prepared::Plain { .. } => {}
            }
        }
        match c {
            Prepared::Same(e) => {
                self.added.insert(h, e.loc);
                self.stats.reused += 1;
                self.stats.recipe_saved += u64_from(CHUNK_SIZE);
                e.loc
            }
            Prepared::Recipe { enc, deps, keys } => {
                self.deps.extend(deps);
                self.stats.recipes += 1;
                self.stats.recipe_saved += u64_from(CHUNK_SIZE.saturating_sub(enc.len()));
                self.keys.insert(h, keys);
                self.append(h, &enc, true).await
            }
            Prepared::Plain { bytes, keys } => {
                let loc = self.append(h, &bytes, false).await;
                if let Some(keys) = keys {
                    self.keys.insert(h, keys);
                    if let Some(r) = self.learner.as_ref().and_then(|l| l.keep(h, loc, &bytes, &keys)) {
                        self.learned.push(r);
                    }
                }
                loc
            }
        }
    }

    async fn append(&mut self, h: Hash, b: &[u8], recipe: bool) -> Loc {
        if self.frame.is_full_for(b.len()) {
            self.close_frame().await;
        }
        let (inner, len) = self.frame.push(h, b, recipe);
        let loc = Loc {
            seg: self.seg_id,
            frame: self.frame_no,
            inner,
            len,
        };
        self.added.insert(h, loc);
        self.stats.objects += 1;
        self.stats.raw_bytes += u64_from(b.len());
        loc
    }

    /// Starts compressing the open frame. A location names a frame by its number and an object
    /// by its offset in the uncompressed frame, so no location waits for the compression.
    async fn close_frame(&mut self) {
        if self.frame.is_empty() {
            return;
        }
        let fb = std::mem::take(&mut self.frame);
        let raw = fb.payload_len();
        let (tx, rx) = oneshot::channel();
        let (z_in, z_out) = (Arc::clone(&self.z_in), Arc::clone(&self.z_out));
        self.cpu.spawn(
            CpuClass::Background,
            Box::new(move || {
                let z = fb.finish();
                if let Ok(z) = &z {
                    z_in.fetch_add(u64_from(raw), Ordering::Relaxed);
                    z_out.fetch_add(u64_from(z.len()), Ordering::Relaxed);
                }
                let _ = tx.send(z);
            }),
        );
        self.seg.push(rx);
        self.seg_raw += raw;
        self.frame_no += 1;
        if self.seg_estimate() >= self.seg_max {
            self.ship().await;
        }
    }

    /// The compressed size of the open segment, from the ratio of the frames compressed so
    /// far; before the first one it assumes no compression.
    fn seg_estimate(&self) -> usize {
        let (i, o) = (
            self.z_in.load(Ordering::Relaxed),
            self.z_out.load(Ordering::Relaxed),
        );
        u64_from(self.seg_raw)
            .saturating_mul(o)
            .checked_div(i)
            .map_or(self.seg_raw, usize_from)
    }

    async fn ship(&mut self) {
        if self.seg.is_empty() {
            return;
        }
        let id = std::mem::replace(&mut self.seg_id, self.writer.next_seg_id());
        let frames = std::mem::take(&mut self.seg);
        let deps: Vec<SegId> = std::mem::take(&mut self.deps).into_iter().collect();
        self.shipped.insert(id, deps.clone());
        self.seg_raw = 0;
        self.frame_no = 0;
        self.stats.segments += 1;
        let gate = self.preparer.gate.clone();
        let urgent: Urgency = Arc::new(move || gate.as_ref().is_some_and(|g| g.hurried()));
        let held = Arc::clone(&self.slots).acquire_owned().await;
        let remote = self.remote.clone();
        let turn = Arc::clone(&self.turn);
        self.puts.spawn(async move {
            let put = async move {
                let _held = held.map_err(|_| Error::Cancelled)?;
                let mut data = Vec::new();
                let mut index = Vec::with_capacity(frames.len());
                for f in frames {
                    let z = f.await.map_err(|_| Error::Cancelled)??;
                    let too_big = || Error::Corrupt(format!("segment {id} passes 4 GiB"));
                    let off = u32::try_from(data.len()).map_err(|_| too_big())?;
                    let len = u32::try_from(z.len()).map_err(|_| too_big())?;
                    index.push((off, len));
                    data.extend_from_slice(&z);
                }
                let n = data.len();
                let idx = SegmentIndex { frames: index, deps }.encode();
                let slot = {
                    let _turn = turn.lock().await;
                    remote.uplink().enter(urgent).await
                };
                let put = remote.put_segment(id, Bytes::from(data), Bytes::from(idx)).await;
                slot.done(n, matches!(put, Ok(()) | Err(Error::SegmentExists(_))));
                put?;
                Ok(u64_from(n))
            };
            (id, put.await)
        });
    }

    /// Uploads the last segment and waits until every segment is durable in the store. Only
    /// then may the caller trust the locations in [`Self::added`].
    pub(crate) async fn finish(&mut self) -> Result<()> {
        self.close_frame().await;
        self.ship().await;
        let mut err = None;
        while let Some(r) = self.puts.join_next().await {
            match r {
                Ok((id, Ok(n))) => {
                    self.stats.bytes += n;
                    self.landed.insert(id);
                }
                Ok((_, Err(e))) => {
                    err.get_or_insert(e);
                }
                Err(e) => {
                    err.get_or_insert(Error::Corrupt(format!("segment upload task: {e}")));
                }
            }
        }
        err.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
#[cfg(feature = "sim")]
mod tests {
    use std::path::Path;

    use pando_format::{Entry, WriterId};

    use super::*;
    use crate::ports::Store;
    use crate::sim;

    #[tokio::test]
    async fn only_landed_segments_that_read_no_missing_one_are_kept() {
        let (ports, _, _) = sim::ports(1);
        let remote = Remote::new(Arc::clone(&ports.store));
        let id = WriterId::new("main", 1);
        let mut p = Packer::new(
            remote,
            Arc::clone(&ports.cpu),
            Arc::new(Writer::new(id, 0)),
            1 << 20,
        );
        let seg = |n| SegId::new(id, n);
        let elsewhere = SegId::new(WriterId::new("base", 1), 1);
        let at = |s: SegId| Loc {
            seg: s,
            frame: 0,
            inner: 0,
            len: 1,
        };
        let h = |n: u8| Hash::of(&[n]);
        p.shipped.insert(seg(10), vec![]);
        p.shipped.insert(seg(11), vec![seg(10)]);
        p.shipped.insert(seg(12), vec![seg(13)]);
        p.shipped.insert(seg(13), vec![]);
        p.shipped.insert(seg(14), vec![elsewhere]);
        p.shipped.insert(seg(15), vec![seg(12)]);
        for n in [10, 11, 12, 14, 15] {
            p.landed.insert(seg(n));
        }
        for n in 10..16 {
            p.added.insert(h(u8::try_from(n).unwrap()), at(seg(n)));
        }
        p.added.insert(h(99), at(elsewhere));
        let kept = p.landed();
        let mut segs: Vec<u32> = (10..16)
            .filter(|n| kept.contains_key(&h(u8::try_from(*n).unwrap())))
            .collect();
        segs.sort_unstable();
        assert_eq!(
            segs,
            [10, 11, 14],
            "13 failed, so 12 that reads it and 15 that reads 12 are sent again"
        );
        assert!(
            !kept.contains_key(&h(99)),
            "only objects in this upload's own segments"
        );
    }

    #[tokio::test]
    async fn packed_objects_read_back_from_another_host() {
        let (ports, store, _) = sim::ports(1);
        let remote = Remote::new(Arc::clone(&ports.store));
        let writer = Arc::new(Writer::new(WriterId::new("main", 1), 0));
        let mut p = Packer::new(remote.clone(), Arc::clone(&ports.cpu), writer, 1 << 20);
        let mut es = Vec::new();
        for i in 0..40u32 {
            let mut x = u64::from(i).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let b: Vec<u8> = (0..CHUNK_SIZE)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x.to_le_bytes()[0]
                })
                .collect();
            let h = Hash::of(&b);
            let loc = p.append_chunk(h, Bytes::from(b.clone())).await.unwrap();
            es.push((Entry { hash: h, loc }, b));
        }
        p.finish().await.unwrap();
        let st = p.stats();
        assert!(st.segments >= 2, "{st:?}");
        assert_eq!(st.objects, 40);
        assert_eq!(p.keys().len(), 40);
        let listed = store.list("segments").await.unwrap();
        assert_eq!(listed.len(), 2 * st.segments);

        let c = Cache::open_with(
            Arc::clone(&ports.fs),
            Arc::clone(&ports.cpu),
            remote,
            Path::new("/other"),
        )
        .await
        .unwrap();
        for (e, b) in &es {
            assert_eq!(c.get(e).await.unwrap(), Bytes::from(b.clone()));
        }
    }

    #[tokio::test]
    async fn an_object_these_uploads_stored_is_not_appended_again() {
        let (ports, _, _) = sim::ports(2);
        let remote = Remote::new(Arc::clone(&ports.store));
        let cache = Arc::new(
            Cache::open_with(
                Arc::clone(&ports.fs),
                Arc::clone(&ports.cpu),
                remote.clone(),
                Path::new("/c"),
            )
            .await
            .unwrap(),
        );
        let id = WriterId::new("main", 1);
        let (h, other) = (Hash::of(b"x"), Hash::of(b"y"));
        let loc = Loc {
            seg: SegId::new(id, 7),
            frame: 2,
            inner: 3,
            len: 1,
        };
        let theirs = Loc {
            seg: SegId::new(id, 9),
            ..loc
        };
        for o in [h, other] {
            cache.put_local(o, Bytes::from_static(b"x")).await.unwrap();
        }
        cache.set_stored_all(&HashMap::from([(h, loc)]), 1);
        cache.set_stored_all(&HashMap::from([(other, theirs)]), 2);
        let writer = Arc::new(Writer::new(id, 0));
        let mut p = Packer::new(remote, Arc::clone(&ports.cpu), writer, SEG_MAX).with_stored(cache, 1);
        assert_eq!(p.append_object(h, b"x").await.unwrap(), loc);
        assert_eq!(p.stats().segments, 0);
        assert_ne!(
            p.append_object(other, b"y").await.unwrap(),
            theirs,
            "what another open of the branch uploaded goes up again"
        );
        p.finish().await.unwrap();
    }
}
