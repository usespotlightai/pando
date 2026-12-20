//! Serving one branch on this host, from attach to detach.
//!
//! An attach opens the branch and, while it takes the writer generation, starts what the first
//! reads need: the base image of the root it opened at (served by chunk hash while it is built),
//! and the root's recording of earlier mounts' first reads. A writer that died may have left an
//! image: the attach rejoins it when the device still serves it, else adopts what it holds.
//! Once the branch is local, the handoff moves the device to an image. A detach takes back what
//! the kernel wrote to the image, publishes everything, saves the recording and removes the
//! image. A grow raises the branch's size while it serves: the volume first, then each device
//! above it.

use parking_lot::Mutex;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::base::{Bases, BuildOptions, BuildReport, build};
use crate::cache::{BaseKey, Cache};
use crate::dedup::learned::{LearnedIndex, Learner};
use crate::handoff::{self, Handoff, HandoffReport, HostEnv, SnapshotOptions, resize_table};
use crate::ports::DeviceSwitch;
use crate::{CheckpointReport, Error, LogMode, Ports, Result, Volume, ext4, recording};

const BUILD_PARALLEL: usize = 16;

/// How a host serves its branches.
#[derive(Clone, Debug, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent host option the CLI sets from its own switch"
)]
pub struct AttachOptions {
    /// Where handoff images go, with the host's base images in `bases` under it. Without it the
    /// branch is served by the frontend until detach.
    pub images: Option<PathBuf>,
    /// The device-mapper device the file system sits on; a handoff needs it.
    pub device: Option<String>,
    /// Start each image as a clone of a per-host base image of the root the branch opened at.
    pub share_bases: bool,
    /// Upload chunks as recipes of the base image's blocks.
    pub dedup: bool,
    /// Keep uploaded chunks in this directory, and take blocks from them in later runs.
    pub learned: Option<PathBuf>,
    /// How often a handoff snapshots its image in the background; zero takes none until detach.
    pub snapshot_every: Duration,
    /// Snapshot early once this many bytes reached the image since the last one; zero never does.
    pub snapshot_bytes: u64,
    /// Snapshot early once writes came and none came for this long; zero never does.
    pub snapshot_idle: Duration,
    /// Snapshots read the chunks written from the image instead of cloning them when they hold
    /// at most this many bytes; zero always clones.
    pub snapshot_copy_max: u64,
    /// Parallel fetches for the recording of earlier first reads; zero fetches none.
    pub prefetch: usize,
    /// Record this mount's first reads for the next one.
    pub record: bool,
    /// Also fetch the metadata of an ext4 file system on the branch with the `prefetch`
    /// fetches: bitmaps, the used inode tables and directory blocks.
    pub metadata: bool,
    /// After the first reads, fetch every chunk with this many parallel fetches; zero does not.
    pub hydrate: usize,
    /// Take over a device whose writer died while the kernel served it from an image.
    pub rejoin: bool,
    /// How the branch logs its flushes to the store. [`LogMode::Strict`] cannot hand off: the
    /// kernel flushes an image without the branch.
    pub log: LogMode,
    /// How long a read, write or flush of the device waits on the store before it fails;
    /// `None` keeps [`crate::STORE_WAIT`], and zero waits for good.
    pub store_wait: Option<Duration>,
}

/// What [`Attachment::warm`] did.
#[derive(Clone, Copy, Debug, Default)]
pub struct WarmReport {
    /// The base image was on this host: no warming.
    pub base_ready: bool,
    /// Frames fetched for the recording of earlier mounts' first reads.
    pub recorded_frames: usize,
    /// Frames fetched for the ext4 metadata; `None` when the branch holds no ext4 it can read.
    pub metadata_frames: Option<usize>,
    /// The build of the base image this attach started; `None` when it started none.
    pub base: Option<BuildReport>,
    /// Frames fetched to bring every chunk of the branch to this host.
    pub hydrated_frames: usize,
}

/// What [`Attachment::finish`] did.
#[derive(Clone, Debug, Default)]
pub struct FinishReport {
    /// Chunks taken back from the image.
    pub absorbed: usize,
    /// Chunks the saved recording lists.
    pub recorded: usize,
    /// Taking back what the kernel wrote to the image.
    pub absorb: Duration,
    /// What the checkpoint that published the branch did.
    pub checkpoint: CheckpointReport,
    /// Closing the write log, saving what the run learned and its recording, and closing the
    /// volume.
    pub after: Duration,
    /// Why the write log was left open, when closing it failed. The branch is published all
    /// the same; the next open reads the log and seals it.
    pub log_open: Option<String>,
}

/// What the background snapshots of a handoff did.
#[derive(Clone, Debug, Default)]
pub struct SnapshotCounts {
    /// Snapshots that completed.
    pub taken: usize,
    /// Chunks they took back from the image.
    pub chunks: usize,
    /// Snapshots that failed; the next one retries what they missed.
    pub failed: usize,
    /// The error of the latest failed snapshot.
    pub last_error: Option<String>,
    /// Snapshots that read the chunks from the image instead of cloning them.
    pub copied: usize,
    /// Snapshots that gave up because writes kept coming.
    pub postponed: usize,
    /// Time the device spent suspended for snapshots.
    pub paused: Duration,
    /// The longest suspend for a snapshot.
    pub max_paused: Duration,
    /// The longest suspend to begin an era.
    pub max_mark: Duration,
    /// The longest suspend to read a snapshot's last chunks.
    pub max_freeze: Duration,
    /// The longest suspend to clone a snapshot's last chunks.
    pub max_clone: Duration,
}

/// One branch served on this host.
#[derive(Debug)]
pub struct Attachment {
    ports: Ports,
    devices: Option<Arc<dyn DeviceSwitch>>,
    cache: Arc<Cache>,
    volume: Arc<Volume>,
    opts: AttachOptions,
    bases: Option<Bases>,
    build: Mutex<Option<JoinHandle<Result<BuildReport>>>>,
    touched: watch::Sender<bool>,
    warmed: watch::Sender<bool>,
    handoff: Mutex<Option<Arc<Handoff>>>,
    /// Held by a grow and by a handoff, so a handoff never sizes an image or a table from a
    /// size a grow is changing.
    resize: AsyncMutex<()>,
    learner: Mutex<Option<Arc<Learner>>>,
    base_ready: bool,
}

impl Attachment {
    /// Opens branch `name`, with its local state in `dir`. `devices` is the host's device switch,
    /// which a handoff needs. It returns before the writer generation is taken: uploads wait
    /// for it, so a branch another writer holds fails at its first upload.
    pub async fn open(
        ports: &Ports,
        devices: Option<Arc<dyn DeviceSwitch>>,
        cache: Arc<Cache>,
        dir: &Path,
        name: &str,
        opts: AttachOptions,
    ) -> Result<Attachment> {
        if opts.log == LogMode::Strict && opts.images.is_some() {
            return Err(Error::Corrupt(
                "a strict log needs every flush, so the branch cannot hand off to an image".into(),
            ));
        }
        let v = Arc::new(Volume::open_logged(ports, Arc::clone(&cache), dir, name, opts.log).await?);
        if let Some(wait) = opts.store_wait {
            v.set_store_wait(wait);
        }
        let bases = opts
            .images
            .as_ref()
            .filter(|_| opts.share_bases && opts.device.is_some())
            .map(|d| Bases::new(ports, &d.join("bases")));
        let touched = watch::Sender::new(false);
        let opened = v.opened();
        let mut a = Attachment {
            ports: ports.clone(),
            devices,
            cache: Arc::clone(&cache),
            volume: Arc::clone(&v),
            opts,
            bases,
            build: Mutex::default(),
            touched,
            warmed: watch::Sender::new(false),
            handoff: Mutex::default(),
            resize: AsyncMutex::default(),
            learner: Mutex::default(),
            base_ready: false,
        };
        if let Some(bases) = a.bases.clone().filter(|_| !opened.is_empty()) {
            if bases.has(&opened.hash).await {
                a.base_ready = true;
            } else {
                let (cache, tree, after) = (
                    Arc::clone(&cache),
                    Arc::clone(v.opened_tree()),
                    Some(a.touched.subscribe()),
                );
                let size = v.opened_size();
                *a.build.lock() = Some(tokio::spawn(async move {
                    let opts = BuildOptions {
                        parallel: BUILD_PARALLEL,
                        serve: true,
                        after,
                    };
                    build(&bases, &cache, &tree, opened, size, opts).await
                }));
            }
        }
        if let Err(e) = a.open_rest().await {
            a.touched.send_replace(true);
            a.volume.close().await;
            return Err(e);
        }
        Ok(a)
    }

    async fn open_rest(&mut self) -> Result<()> {
        let v = Arc::clone(&self.volume);
        if let (Some(images), Some(from)) = (&self.opts.images, v.copied_from()) {
            let _ = Bases::new(&self.ports, &images.join("bases"))
                .note_follow(from)
                .await;
        }
        if let (Some(images), Some(dm)) = (self.opts.images.clone(), self.opts.device.clone()) {
            let env = self.env(None);
            if self.opts.rejoin
                && let Some(h) =
                    handoff::adopt::rejoin(&env, &v, &dm, &images, self.snapshot_options()).await?
            {
                *self.handoff.lock() = Some(h);
                self.warmed.send_replace(true);
                return Ok(());
            }
            handoff::adopt::remove_stale_era(env.devices.as_ref(), &dm).await?;
            handoff::adopt::adopt_leftovers(&env, &v, &images).await?;
        }
        if self.base_ready
            && let Some(bases) = &self.bases
        {
            bases
                .load_nodes(v.opened_tree(), &bases.path(&v.opened().hash))
                .await?;
            v.use_base(bases).await?;
        }
        Ok(())
    }

    fn snapshot_options(&self) -> SnapshotOptions {
        SnapshotOptions {
            every: self.opts.snapshot_every,
            burst: self.opts.snapshot_bytes,
            idle: self.opts.snapshot_idle,
            copy_max: self.opts.snapshot_copy_max,
        }
    }

    fn env(&self, learned: Option<Arc<LearnedIndex>>) -> HostEnv {
        HostEnv {
            ports: self.ports.clone(),
            devices: self.devices.clone().unwrap_or_else(|| Arc::new(NoDevices)),
            bases: self.bases.clone(),
            dedup: self.opts.dedup,
            learned,
        }
    }

    /// The volume that serves the branch.
    pub fn volume(&self) -> &Arc<Volume> {
        &self.volume
    }

    /// The cache the branch reads its chunks through.
    pub fn cache(&self) -> &Arc<Cache> {
        &self.cache
    }

    /// Whether the kernel already serves the branch from an image a dead writer left, so no
    /// frontend is needed.
    pub fn rejoined(&self) -> bool {
        self.handoff.lock().is_some() && *self.warmed.borrow()
    }

    /// Brings what the first reads need to this host: the recording of earlier mounts' first
    /// reads, then the base image or, without shared bases, every chunk when hydration is on.
    pub async fn warm(&self) -> Result<WarmReport> {
        let mut r = WarmReport {
            base_ready: self.base_ready,
            ..WarmReport::default()
        };
        if *self.warmed.borrow() || self.base_ready {
            self.touched.send_replace(true);
            self.warmed.send_replace(true);
            return Ok(r);
        }
        let v = &self.volume;
        let recorded = async {
            if self.opts.prefetch == 0 || !self.opts.record {
                return 0;
            }
            let rec = recording::load(&self.cache, &v.opened()).await;
            if rec.entries.is_empty() {
                return 0;
            }
            recording::prefetch(&self.cache, &rec, self.opts.prefetch).await
        };
        let metadata = async {
            if self.opts.prefetch == 0 || !self.opts.metadata || v.opened().is_empty() {
                return None;
            }
            ext4::prefetch(&self.cache, v.opened_tree(), &v.opened(), self.opts.prefetch)
                .await
                .ok()
        };
        (r.recorded_frames, r.metadata_frames) = futures::join!(recorded, metadata);
        self.touched.send_replace(true);
        let build = self.build.lock().take();
        let built = match build {
            Some(b) => b.await.ok().and_then(std::result::Result::ok),
            None => None,
        };
        r.base = built;
        if built.is_none() && self.opts.hydrate > 0 {
            let (tree, root) = v.tree_and_root();
            r.hydrated_frames = tree.hydrate(&root, self.opts.hydrate).await?;
        }
        self.warmed.send_replace(true);
        Ok(r)
    }

    /// Once [`Self::warm`] is done, moves the device to a local image of the branch.
    pub async fn hand_off(&self) -> Result<HandoffReport> {
        let (Some(images), Some(dm)) = (self.opts.images.clone(), self.opts.device.clone()) else {
            return Err(Error::Corrupt(
                "a handoff needs an image directory and a device".into(),
            ));
        };
        let _ = self.warmed.subscribe().wait_for(|w| *w).await;
        let _resize = self.resize.lock().await;
        let _hold = self.cache.hold_writeback();
        let learned = self.learn().await;
        let env = self.env(learned);
        let image = handoff::image_path(&self.ports, &images, self.volume.name());
        let (h, report) = handoff::hand_off(&env, &self.volume, &dm, image, self.snapshot_options()).await?;
        *self.handoff.lock() = Some(h);
        Ok(report)
    }

    /// Grows the branch to `size` bytes while it serves, waiting for a handoff in progress.
    /// The volume grows first, so it serves the new bytes before any device asks for them;
    /// then `frontend`, which grows the device the volume serves; then the device-mapper
    /// device and, after a handoff, the image and its loop device under it. A grow to the
    /// current size only brings the devices up to it, so a failed grow can be repeated.
    pub async fn grow(&self, size: u64, frontend: impl Future<Output = std::io::Result<()>>) -> Result<()> {
        let _resize = self.resize.lock().await;
        self.volume.grow(size).await?;
        frontend.await?;
        let Some(dm) = &self.opts.device else {
            return Ok(());
        };
        let switched = self.handoff.lock().clone().filter(|h| h.switched());
        if let Some(h) = switched {
            return h.grow(size).await;
        }
        let Some(devices) = &self.devices else {
            return Ok(());
        };
        let Some(target) = devices.live_target(dm).await? else {
            return Ok(());
        };
        resize_table(devices.as_ref(), dm, &target, size).await
    }

    /// Loads the chunks earlier runs on this host uploaded, and starts keeping what this branch
    /// uploads.
    async fn learn(&self) -> Option<Arc<LearnedIndex>> {
        let dir = self
            .opts
            .learned
            .as_ref()
            .filter(|_| self.opts.dedup && self.bases.is_some())?;
        let p = &self.ports;
        let li = LearnedIndex::load(Arc::clone(&p.fs), Arc::clone(&p.cpu), Arc::clone(&p.clock), dir)
            .await
            .ok()?;
        if let Ok(l) = Learner::new(Arc::clone(&p.fs), Arc::clone(&p.clock), dir, self.volume.name()).await {
            let l = Arc::new(l);
            self.volume.set_learner(Some(Arc::clone(&l)));
            *self.learner.lock() = Some(l);
        }
        Some(Arc::new(li))
    }

    /// What the background snapshots of the handoff did so far.
    pub fn snapshots(&self) -> Option<SnapshotCounts> {
        let h = self.handoff.lock().clone()?;
        let load = |a: &std::sync::atomic::AtomicUsize| a.load(std::sync::atomic::Ordering::Relaxed);
        let max = |i: usize| {
            Duration::from_micros(h.stats.max_pause_us[i].load(std::sync::atomic::Ordering::Relaxed))
        };
        Some(SnapshotCounts {
            taken: load(&h.stats.taken),
            chunks: load(&h.stats.chunks),
            failed: load(&h.stats.failed),
            last_error: h.stats.last_error.lock().clone(),
            copied: load(&h.stats.copied),
            postponed: load(&h.stats.postponed),
            paused: Duration::from_micros(h.stats.paused_us.load(std::sync::atomic::Ordering::Relaxed)),
            max_paused: Duration::from_micros(
                h.stats.max_paused_us.load(std::sync::atomic::Ordering::Relaxed),
            ),
            max_mark: max(0),
            max_freeze: max(1),
            max_clone: max(2),
        })
    }

    /// Publishes what the branch held when the drain began, while the device keeps serving,
    /// for a daemon that exits and leaves the device to the next one. A handed-off branch is
    /// snapshotted first. Writes acknowledged later stay on this host: in the journal, or in the
    /// image after a handoff.
    pub async fn drain(&self) -> Result<()> {
        let h = self.handoff.lock().clone();
        if let Some(h) = h.filter(|h| h.switched()) {
            h.snapshot_once(&self.volume).await?;
        }
        self.volume.checkpoint().await
    }

    /// Publishes what the branch holds and frees it. The device must no longer write to the
    /// image: the caller removed it first.
    pub async fn finish(self) -> Result<FinishReport> {
        let v = &self.volume;
        let mut report = FinishReport::default();
        let h = self.handoff.lock().clone();
        let mut done = Ok(());
        let t0 = Instant::now();
        if let Some(h) = h.as_ref().filter(|h| h.switched()) {
            match h.absorb_final(v).await {
                Ok(n) => report.absorbed = n,
                Err(e) => done = Err(e),
            }
        }
        report.absorb = t0.elapsed();
        if done.is_ok() {
            done = v.checkpoint_closing().await.map(|c| report.checkpoint = c);
        }
        let t1 = Instant::now();
        // What is left after the checkpoint is independent store work, so it goes at once:
        // closing the log (often only trimming it, once the last upload closed it) and the
        // recording of the first reads, a hint keyed by the roots the branch opened and ended
        // at. Neither needs the other, nor the local steps after them; the recording no longer
        // waits for the handoff's removal of the image, which it never read.
        let ok = done.is_ok();
        let close = async {
            let open = if ok { v.close_log().await.err() } else { None };
            open.map(|e| e.to_string())
        };
        let record = async {
            if ok && self.opts.record {
                let n = recording::save(&self.cache, &v.opened(), &v.root()).await;
                n.unwrap_or(0)
            } else {
                0
            }
        };
        (report.log_open, report.recorded) = futures::join!(close, record);
        let learner = self.learner.lock().take();
        if let Some(l) = learner {
            if ok {
                let _ = l.save().await;
            } else {
                l.discard().await;
            }
        }
        if let Some(learned) = v.dedup().and_then(|d| d.learned.clone()) {
            let _ = learned.save_uses().await;
        }
        self.cache.stop_serving_base(BaseKey::Building(v.opened().hash));
        v.drop_base();
        if let Some(h) = &h
            && done.is_ok()
        {
            done = h.remove(v).await;
        }
        v.close().await;
        report.after = t1.elapsed();
        done.map(|()| report)
    }
}

/// The device switch of a host that has none: every call fails.
#[derive(Debug)]
struct NoDevices;

#[async_trait::async_trait]
impl DeviceSwitch for NoDevices {
    async fn create(&self, _: &str, _: &Path, _: u64) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn remove(&self, _: &str) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn live_target(&self, _: &str) -> std::io::Result<Option<PathBuf>> {
        Ok(None)
    }
    async fn load(&self, _: &str, _: &Path, _: u64) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn clear_inactive(&self, _: &str) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn suspend(&self, _: &str) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn resume(&self, _: &str) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn attach_loop(&self, _: &Path) -> std::io::Result<PathBuf> {
        Err(no_devices())
    }
    async fn refresh_loop(&self, _: &Path) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn loop_image(&self, _: &Path) -> std::io::Result<Option<PathBuf>> {
        Ok(None)
    }
    async fn bytes_written(&self, _: &Path) -> std::io::Result<u64> {
        Err(no_devices())
    }
    async fn create_era(&self, _: &str, _: &Path, _: &Path, _: u64, _: u64) -> std::io::Result<PathBuf> {
        Err(no_devices())
    }
    async fn era(&self, _: &str) -> std::io::Result<Option<crate::ports::EraDevice>> {
        Ok(None)
    }
    async fn resize_era(&self, _: &str, _: u64) -> std::io::Result<()> {
        Err(no_devices())
    }
    async fn era_begin(&self, _: &str) -> std::io::Result<u32> {
        Err(no_devices())
    }
    async fn era_listed(&self, _: &str, _: u32) -> std::io::Result<Vec<std::ops::Range<u64>>> {
        Err(no_devices())
    }
}

fn no_devices() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::Unsupported, "this host has no device switch")
}

#[cfg(test)]
#[cfg(feature = "sim")]
mod tests {
    use std::io;

    use async_trait::async_trait;
    use pando_format::{CHUNK_SIZE, u64_from, usize_from};

    use super::*;
    use crate::sim::{self, SimBlock, SimDevices, StoreOp};

    const SIZE: u64 = 2 << 20;
    const FRONT: &str = "/dev/ublkb0";

    struct Front(Arc<Volume>);

    #[async_trait]
    impl SimBlock for Front {
        async fn read(&self, buf: &mut [u8], off: u64) -> io::Result<()> {
            self.0.read_at(buf, off).await.map_err(io::Error::other)
        }
        async fn write(&self, b: &[u8], off: u64) -> io::Result<()> {
            self.0.write_at(b, off).await.map_err(io::Error::other)
        }
        async fn flush(&self) -> io::Result<()> {
            self.0.flush().await.map_err(io::Error::other)
        }
    }

    fn opts() -> AttachOptions {
        AttachOptions {
            images: Some(PathBuf::from("/img")),
            device: Some("dm0".into()),
            share_bases: true,
            dedup: true,
            learned: Some(PathBuf::from("/img/learned")),
            prefetch: 8,
            record: true,
            ..AttachOptions::default()
        }
    }

    async fn run(
        ports: &Ports,
        devices: &SimDevices,
        cache: &Arc<Cache>,
        name: &str,
        at: u64,
        fill: u8,
    ) -> (WarmReport, HandoffReport) {
        let a = Attachment::open(
            ports,
            Some(Arc::new(devices.clone())),
            Arc::clone(cache),
            Path::new("/v"),
            name,
            opts(),
        )
        .await
        .unwrap();
        devices.add_block(Path::new(FRONT), Arc::new(Front(Arc::clone(a.volume()))));
        devices.create("dm0", Path::new(FRONT), SIZE).await.unwrap();
        let mut b = vec![0; 100];
        devices.read("dm0", &mut b, 0).await.unwrap();
        let w = a.warm().await.unwrap();
        let h = a.hand_off().await.unwrap();
        devices
            .write("dm0", &vec![fill; 4096], at * u64_from(CHUNK_SIZE))
            .await
            .unwrap();
        devices.remove("dm0").await.unwrap();
        devices.remove_block(Path::new(FRONT));
        let f = a.finish().await.unwrap();
        assert_eq!(f.absorbed, 1);
        (w, h)
    }

    #[tokio::test(start_paused = true)]
    async fn a_grow_reaches_every_device_before_and_after_the_handoff() {
        let (ports, _, fs) = sim::ports(12);
        Volume::create(&ports, "main", SIZE).await.unwrap();
        let w = Arc::new(Cache::open(&ports, Path::new("/w")).await.unwrap());
        let v = Volume::open(&ports, w, Path::new("/wv"), "main").await.unwrap();
        v.write_at(&vec![5; usize_from(SIZE)], 0).await.unwrap();
        v.checkpoint().await.unwrap();
        v.close().await;
        crate::branch::copy(&ports, "main", "fork", None).await.unwrap();

        let devices = SimDevices::new((*fs).clone());
        let cache = Arc::new(Cache::open(&ports, Path::new("/c")).await.unwrap());
        let a = Attachment::open(
            &ports,
            Some(Arc::new(devices.clone())),
            cache,
            Path::new("/v"),
            "fork",
            opts(),
        )
        .await
        .unwrap();
        devices.add_block(Path::new(FRONT), Arc::new(Front(Arc::clone(a.volume()))));
        devices.create("dm0", Path::new(FRONT), SIZE).await.unwrap();
        let block = |b: u8| vec![b; 4096];

        let mid: u64 = 32 << 20;
        assert!(devices.write("dm0", &block(1), SIZE).await.is_err());
        let grown = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let g = Arc::clone(&grown);
        a.grow(mid, async move {
            g.store(mid, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(grown.load(std::sync::atomic::Ordering::Relaxed), mid);
        assert_eq!((devices.size("dm0"), a.volume().size()), (Some(mid), mid));
        assert_eq!(a.volume().tree().depth(), 2, "the grow added a tree level");
        devices.write("dm0", &block(0x11), mid - 4096).await.unwrap();

        a.warm().await.unwrap();
        let h = a.hand_off().await.unwrap();
        assert!(h.shared, "the image starts from the base of the smaller root");
        devices.write("dm0", &block(0x22), 20 << 20).await.unwrap();

        let big: u64 = 64 << 20;
        assert!(devices.write("dm0", &block(1), mid).await.is_err());
        a.grow(big, async { Ok(()) }).await.unwrap();
        assert_eq!(devices.size("dm0"), Some(big));
        devices.write("dm0", &block(0x33), big - 4096).await.unwrap();
        a.grow(big, async { Ok(()) }).await.unwrap();
        assert!(
            a.grow(mid, async { Ok(()) }).await.is_err(),
            "a branch never shrinks"
        );

        devices.remove("dm0").await.unwrap();
        devices.remove_block(Path::new(FRONT));
        a.finish().await.unwrap();

        let c = Arc::new(Cache::open(&ports, Path::new("/fresh")).await.unwrap());
        let v = Volume::open(&ports, c, Path::new("/fv"), "fork").await.unwrap();
        assert_eq!(v.size(), big);
        let read = |off: u64| {
            let v = &v;
            async move {
                let mut b = vec![0; 4096];
                v.read_at(&mut b, off).await.unwrap();
                b
            }
        };
        assert_eq!(read(0).await, block(5));
        assert_eq!(read(SIZE - 4096).await, block(5));
        assert_eq!(read(SIZE).await, block(0));
        assert_eq!(read(mid - 4096).await, block(0x11));
        assert_eq!(read(20 << 20).await, block(0x22));
        assert_eq!(read(big - 4096).await, block(0x33));
        assert_eq!(read(40 << 20).await, block(0));
        v.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_attach_warms_hands_off_and_publishes_and_the_next_one_starts_on_the_base() {
        let (ports, _, fs) = sim::ports(11);
        Volume::create(&ports, "main", SIZE).await.unwrap();
        let w = Arc::new(Cache::open(&ports, Path::new("/w")).await.unwrap());
        let v = Volume::open(&ports, w, Path::new("/wv"), "main").await.unwrap();
        v.write_at(&vec![5; usize_from(SIZE)], 0).await.unwrap();
        v.checkpoint().await.unwrap();
        v.close().await;
        crate::branch::copy(&ports, "main", "fork", None).await.unwrap();

        let devices = SimDevices::new((*fs).clone());
        let cache = Arc::new(Cache::open(&ports, Path::new("/c")).await.unwrap());
        let (w1, h1) = run(&ports, &devices, &cache, "fork", 3, 0x33).await;
        assert!(!w1.base_ready);
        assert!(w1.base.is_some_and(|b| b.built));
        assert!(h1.shared);
        assert!(
            ports
                .fs
                .open(Path::new("/img/bases/follow/main"), crate::ports::Open::Read)
                .await
                .is_ok()
        );

        crate::branch::copy(&ports, "main", "fork2", None).await.unwrap();
        let (w2, h2) = run(&ports, &devices, &cache, "fork2", 4, 0x44).await;
        assert!(
            w2.base_ready,
            "the first attach left the base image of the same root"
        );
        assert!(h2.shared);

        let c = Arc::new(Cache::open(&ports, Path::new("/fresh")).await.unwrap());
        let v = Volume::open(&ports, c, Path::new("/fv"), "fork").await.unwrap();
        let mut got = vec![0; usize_from(SIZE)];
        v.read_at(&mut got, 0).await.unwrap();
        let mut want = vec![5; usize_from(SIZE)];
        want[3 * CHUNK_SIZE..3 * CHUNK_SIZE + 4096].fill(0x33);
        assert_eq!(got, want);
        v.close().await;
    }

    /// A detach of a small change, as a volume plugin's, which hands off to no image: the
    /// upload puts its segment and change list at once and closes the log in its one ref
    /// update, then the trim of the log and the recording of the first reads go at once.
    #[tokio::test(start_paused = true)]
    async fn a_small_detach_updates_the_ref_once_and_puts_the_recording_at_once() {
        const RTT: Duration = Duration::from_millis(100);
        let (ports, store, _) = sim::ports(16);
        Volume::create(&ports, "main", SIZE).await.unwrap();
        let w = Arc::new(Cache::open(&ports, Path::new("/w")).await.unwrap());
        let v = Volume::open(&ports, w, Path::new("/wv"), "main").await.unwrap();
        v.write_at(&vec![5; usize_from(SIZE)], 0).await.unwrap();
        v.checkpoint().await.unwrap();
        v.close().await;
        crate::branch::copy(&ports, "main", "fork", None).await.unwrap();

        let cache = Arc::new(Cache::open(&ports, Path::new("/c")).await.unwrap());
        let opts = AttachOptions {
            record: true,
            ..AttachOptions::default()
        };
        let a = Attachment::open(&ports, None, cache, Path::new("/v"), "fork", opts)
            .await
            .unwrap();
        let v = Arc::clone(a.volume());
        v.wait_generation().await.unwrap();
        let mut b = vec![0; 100];
        v.read_at(&mut b, 0).await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;

        store.set_latency(RTT);
        store.record_calls(true);
        v.write_at(&[0x33; 4096], 3 * u64_from(CHUNK_SIZE)).await.unwrap();
        drop(v);
        let t0 = Instant::now();
        let f = a.finish().await.unwrap();
        let took = t0.elapsed();
        let calls = store.take_calls();
        let of = |op: StoreOp, prefix: &str| {
            calls
                .iter()
                .filter(|(o, k)| *o == op && k.starts_with(prefix))
                .count()
        };
        assert_eq!(of(StoreOp::Update, "refs/"), 1, "{calls:?}");
        assert_eq!(of(StoreOp::Put, "hints/"), 2, "{calls:?}");
        assert!(f.recorded > 0);
        // The segment, its index and the change list at once; the log's record of the write,
        // which went 50 ms later as the log gathers flushes, lands; the ref update; then the
        // recording's read and its two puts, while the log trims. Closing the log in a ref
        // update of its own and the recording's puts one after another took three more.
        assert_eq!(took, 4 * RTT + RTT / 2, "{calls:?}");
        let r = crate::remote::Remote::new(Arc::clone(&ports.store))
            .get_ref("fork")
            .await
            .unwrap()
            .unwrap()
            .0;
        assert!(
            r.log.is_some_and(|l| l.closed && l.generation == r.generation),
            "{r:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_drain_publishes_what_the_branch_holds_and_leaves_the_device_serving() {
        let (ports, _, fs) = sim::ports(14);
        Volume::create(&ports, "main", SIZE).await.unwrap();
        let devices = SimDevices::new((*fs).clone());
        let cache = Arc::new(Cache::open(&ports, Path::new("/c")).await.unwrap());
        let a = Attachment::open(
            &ports,
            Some(Arc::new(devices.clone())),
            cache,
            Path::new("/v"),
            "main",
            opts(),
        )
        .await
        .unwrap();
        devices.add_block(Path::new(FRONT), Arc::new(Front(Arc::clone(a.volume()))));
        devices.create("dm0", Path::new(FRONT), SIZE).await.unwrap();
        let at = |chunk: usize| (chunk * CHUNK_SIZE) as u64;
        devices.write("dm0", &[0x11; 4096], at(1)).await.unwrap();
        a.drain().await.unwrap();
        a.warm().await.unwrap();
        a.hand_off().await.unwrap();
        devices.write("dm0", &[0x22; 4096], at(3)).await.unwrap();
        a.drain().await.unwrap();
        devices.write("dm0", &[0x33; 4096], at(5)).await.unwrap();

        let elsewhere = Arc::new(Cache::open(&ports, Path::new("/e")).await.unwrap());
        let v = Volume::open(&ports, elsewhere, Path::new("/ev"), "main")
            .await
            .unwrap();
        let mut got = vec![0; 4096];
        for (chunk, want) in [(1, 0x11), (3, 0x22), (5, 0)] {
            v.read_at(&mut got, at(chunk)).await.unwrap();
            assert!(got.iter().all(|&b| b == want), "chunk {chunk}");
        }
        v.close().await;
    }
}
