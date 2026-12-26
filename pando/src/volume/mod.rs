//! `pando volume-plugin`: Docker's volume plugin for branches, and `pando volume`, its client.
//!
//! Docker (root) calls the plugin on `/run/docker/plugins/pando.sock`, so a user who may only
//! use Docker gets volumes backed by branches. Each volume is a branch of a store, and each
//! store has its own `pando serve`, on `<serve>/<store>.sock`: the plugin runs every command on
//! it, as any client of `pando serve` would. A mount attaches the branch there, on a ublk device
//! the plugin picks (or over FUSE where the host has no ublk), makes an ext4 file system on a new
//! empty branch, and mounts it under `<root>/mnt/<volume>`. The last unmount syncs its file
//! system, and `--release-after` (30 s) later, if no mount came meanwhile, unmounts it and
//! detaches it, which publishes the branch. Docker mounts a container's volumes for short
//! calls too, as for each copy into a container, and a mount in that time joins the live
//! attach at once. A remove deletes the branch when the plugin made it, and keeps one the
//! store held before.
//!
//! The attaches live in `pando serve`, so a stop of the plugin leaves the mounted volumes as they
//! are; it releases each volume waiting out its idle time, as Docker stops before it and `pando
//! serve` after it. A restart of `pando serve` drains them and leaves their devices; the plugin
//! checks each mounted volume every few seconds and attaches it again with `--recover=auto`, which
//! takes the device over, or the FUSE mount whose connection systemd kept for the new daemon. An
//! attach that fails again and again waits longer each time, and says so once, not at every try.
//!
//! Each volume has a record, `<root>/volumes/<volume>.json`, written before each step that
//! changes the host, so a plugin that restarts finds what it left: it watches each volume
//! still mounted, and publishes and detaches each volume it attached but that is no longer
//! mounted, as after a reboot, trying again with a growing wait while that fails. A volume
//! still mounted for no one, as a crash leaves one waiting out its idle time, waits it out
//! again.
//!
//! A stop of the plugin waits at most [`STOP_WAIT`] for the calls under way, then publishes and
//! detaches the volumes mounted for no one, and waits for those and the other releases until
//! [`RELEASE_STOP_WAIT`] after the signal, within systemd's 5 min `TimeoutStopSec`. A recovery
//! waiting to try again ends at once. Whatever is left then, the records let the next start
//! finish.
//!
//! Docker gives a call one to two minutes, while a publish can take longer. So no call of
//! Docker's waits for another call's publish: a mount waits only while Docker does and keeps
//! nothing once Docker has stopped waiting, an unmount answers at once, and a remove that
//! finds the volume busy answers "try again". A remove of a volume still attached releases it
//! first, and answers "try again" if that takes longer than [`REMOVE_WAIT`].
//!
//! `pando volume` talks to the control socket, `/run/pando-volume/control.sock`, which root and
//! the group `--control-group` may use, to checkpoint a volume, delete a checkpoint or list
//! them.

mod host;
mod http;
mod protocol;
mod stores;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, oneshot};
use tokio::task::{JoinHandle, JoinSet};

use self::host::{Answers, Host, System};
use self::http::Caller;
use self::protocol::{Driver, Info};
use self::stores::Start;
use crate::device;
use crate::exit::{Failed, Failure};
use crate::serve::Answered;

/// The control socket of `pando volume`.
const CONTROL_SOCKET: &str = "/run/pando-volume/control.sock";
/// How long the release after the last unmount, or at a stop, waits for the branch to be
/// published. Nothing tries it again, and a mount meanwhile must wait for it, so it waits for as
/// long as a publish may take.
const PUBLISH_WAIT: &str = "24h";
/// How long any other release waits for the branch to be published: a recovery tries again
/// with its backoff, the caller of a remove or a checkpoint tries again, and a mount fails, so
/// none holds the volume for long. A detach tried again waits for the same publish.
const RETRIED_PUBLISH_WAIT: &str = "5m";
/// How long a remove waits for the release of a volume still attached before it answers "try
/// again"; Docker gives a call one to two minutes.
const REMOVE_WAIT: Duration = Duration::from_secs(50);
/// How often the plugin checks that each mounted volume is still attached.
const WATCH_EVERY: Duration = Duration::from_secs(2);

/// How long a request waits for the `pando serve` of its store while no daemon serves its
/// socket, as while `install.sh --restart` drains the old daemon and starts the new one.
/// Docker gives a volume create or mount two minutes.
const SERVE_WAIT: Duration = Duration::from_secs(90);

/// How often a waiting request tries the store's daemon again.
const SERVE_RETRY: Duration = Duration::from_secs(1);
/// How many ublk devices a new attach tries when another process adds each one first, as one
/// that shares the host's ublk device numbers does.
const DEVICE_TRIES: usize = 8;
/// How long an attach that finds the device held by a daemon tries again, `WATCH_EVERY` apart.
const ATTACH_WAIT: Duration = Duration::from_secs(60);
/// The longest the watch waits between attaches that fail in a row: it doubles from
/// [`WATCH_EVERY`].
const WATCH_BACKOFF: Duration = Duration::from_secs(60);
/// How long after a failed recovery at the plugin's start it is tried again; the wait doubles
/// after each failure, up to [`RECOVER_BACKOFF`].
const RECOVER_RETRY: Duration = Duration::from_secs(60);
const RECOVER_BACKOFF: Duration = Duration::from_secs(3600);
/// How long a stop of the plugin waits for the calls under way before it leaves them.
const STOP_WAIT: Duration = Duration::from_secs(30);
/// How long after the signal a stop of the plugin waits for the releases under way, those it
/// starts for the volumes mounted for no one among them, before it leaves them: within the 5 min
/// `TimeoutStopSec` of `pando-volume.service`, with room for [`STOP_WAIT`] and the exit.
const RELEASE_STOP_WAIT: Duration = Duration::from_secs(240);

/// How the plugin serves volumes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Frontend {
    /// ublk where the host has it, else FUSE.
    Auto,
    /// A ublk device per volume.
    Ublk,
    /// A file in a FUSE mount, bound to a loop device, per volume. A FUSE mount outlives a
    /// restart of its `pando serve` only when systemd keeps its connection for the next one.
    Fuse,
}

/// How `pando volume-plugin` runs.
#[derive(Args, Debug)]
pub(crate) struct PluginArgs {
    /// The socket Docker finds the plugin on.
    #[arg(long, default_value = "/run/docker/plugins/pando.sock")]
    plugin_socket: PathBuf,
    /// The socket of `pando volume`.
    #[arg(long, default_value = CONTROL_SOCKET)]
    control: PathBuf,
    /// The group that may use the control socket besides root.
    #[arg(long, default_value = "docker")]
    control_group: String,
    /// The directory of the sockets of `pando serve`, one per store: STORE.sock.
    #[arg(long, default_value = "/run/pando/serve")]
    serve: PathBuf,
    /// Where the plugin keeps the volumes' records, branch state and mount points.
    #[arg(long, default_value = "/var/lib/pando-volume")]
    root: PathBuf,
    /// How volumes are served.
    #[arg(long, value_enum, default_value_t = Frontend::Auto)]
    frontend: Frontend,
    /// The first ublk device number of the plugin's volumes; other attaches on the host keep
    /// to lower numbers. Plugins that share a kernel, as `OrbStack` machines or containers on one
    /// host do, each need a range of their own: a plugin takes a device of its range that a
    /// crash left for its own.
    #[arg(long, default_value_t = 4096)]
    first_device: u32,
    /// How long a volume stays attached and mounted after its last unmount, so that a mount
    /// within that time, as Docker makes for each copy into a container, joins it at once (0:
    /// release it at once).
    #[arg(long, value_parser = crate::parse_duration, default_value = "30s")]
    release_after: Duration,
}

impl PluginArgs {
    pub(crate) fn resolve(&mut self, cwd: &Path) {
        for p in [
            &mut self.plugin_socket,
            &mut self.control,
            &mut self.serve,
            &mut self.root,
        ] {
            *p = cwd.join(&*p);
        }
    }
}

/// How `pando volume` reaches the plugin, and what it asks.
#[derive(Args, Debug)]
pub(crate) struct ClientArgs {
    /// The plugin's control socket.
    #[arg(long, default_value = CONTROL_SOCKET)]
    control: PathBuf,
    #[command(subcommand)]
    call: Call,
}

impl ClientArgs {
    pub(crate) fn resolve(&mut self, cwd: &Path) {
        self.control = cwd.join(&self.control);
    }
}

#[derive(Subcommand, Debug)]
enum Call {
    /// Publish VOLUME and create checkpoint NAME in its store. If the volume is mounted,
    /// sync its file system first. The checkpoint is crash-consistent.
    Checkpoint { volume: String, name: String },
    /// Delete checkpoint NAME from the specified store.
    DeleteCheckpoint {
        #[arg(long)]
        store: String,
        name: String,
    },
    /// List checkpoints in the specified store.
    Checkpoints {
        #[arg(long)]
        store: String,
    },
}

/// Asks the plugin on `a.control` for `a.call` and prints its answer: the events with
/// `--json`, else a line each for a person. The exit status is the one docs/cli.md gives
/// the failure.
pub(crate) async fn client(a: ClientArgs, json: bool) -> Result<ExitCode> {
    let (path, body) = match &a.call {
        Call::Checkpoint { volume, name } => {
            ("/Pando.Checkpoint", json!({"Volume": volume, "Checkpoint": name}))
        }
        Call::DeleteCheckpoint { store, name } => (
            "/Pando.DeleteCheckpoint",
            json!({"Store": store, "Checkpoint": name}),
        ),
        Call::Checkpoints { store } => ("/Pando.Checkpoints", json!({"Store": store})),
    };
    let answer = http::call(&a.control, path, body.to_string().as_bytes()).await?;
    let text = String::from_utf8_lossy(&answer.body);
    let mut code = 0u8;
    for line in text.lines().filter(|l| !l.is_empty()) {
        let v: Value = serde_json::from_str(line).with_context(|| format!("the plugin answered {line:?}"))?;
        if json {
            println!("{line}");
        }
        let s = |k: &str| v[k].as_str().unwrap_or_default().to_owned();
        match v["event"].as_str() {
            Some("error") => {
                code = v["code"].as_u64().and_then(|c| u8::try_from(c).ok()).unwrap_or(1);
                eprintln!("Error: {}", s("message"));
            }
            Some("checkpointed") if !json => println!(
                "checkpoint {} of volume {} ({}) at {}",
                s("checkpoint"),
                s("volume"),
                s("branch"),
                s("root")
            ),
            Some("deleted-checkpoint") if !json => println!("deleted checkpoint {}", s("checkpoint")),
            Some("checkpoint") if !json => {
                println!("{} {} {} {}", s("checkpoint"), v["size"], s("branch"), s("root"));
            }
            _ => {}
        }
    }
    if answer.status != 200 && code == 0 {
        code = 1;
    }
    Ok(ExitCode::from(code))
}

/// A volume as its record keeps it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    name: String,
    store: String,
    branch: String,
    /// Make an ext4 file system at the next mount if the branch holds none.
    #[serde(default)]
    format: bool,
    /// Who made the branch, and so whether a remove deletes it.
    #[serde(default)]
    origin: Origin,
    /// The ublk device number the volume was last attached on.
    #[serde(default)]
    device: Option<u32>,
    /// Whether it was last attached over FUSE.
    #[serde(default)]
    fuse: bool,
    /// Whether it may be attached, or the host may hold writes the store has not: set before
    /// an attach, cleared once a detach published the branch.
    #[serde(default)]
    attached: bool,
    /// The mounts Docker holds of it, by the ID it gave each, once per `Mount`: Docker mounts a
    /// running container's volumes again under the container's ID to copy files into it, and
    /// unmounts them after, so an ID may hold more than one mount.
    #[serde(default)]
    mounts: Vec<String>,
}

/// Where a volume's branch came from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Origin {
    /// The store held it before the volume; a remove keeps it.
    #[default]
    Adopted,
    /// The plugin made it for the volume; a remove deletes it.
    Made,
}

/// A volume while the plugin runs.
#[derive(Debug, Default)]
struct Volume {
    /// Held across each step that attaches, publishes or detaches the volume, or checkpoints or
    /// deletes its branch: one such step runs at a time, and the attach stays as it is while
    /// one runs.
    ops: Arc<AsyncMutex<()>>,
    /// Its record and attach, held only for steps that wait on no store.
    slot: AsyncMutex<Slot>,
}

/// A volume's record, gone once removed, and its attach.
#[derive(Debug, Default)]
struct Slot {
    record: Option<Record>,
    live: Option<Live>,
    /// Counts the last unmounts, so that the idle timer of an earlier one does nothing.
    idle: u64,
}

/// A volume attached in `pando serve`, and the task that attaches it again when that daemon
/// restarts.
#[derive(Debug)]
struct Live {
    watch: JoinHandle<()>,
    /// Held while the watch attaches, so that a detach never runs beside an attach.
    busy: Arc<AsyncMutex<()>>,
}

impl Live {
    /// Ends the watch once no attach of it is under way.
    async fn end(self) {
        let _busy = self.busy.lock().await;
        self.watch.abort();
    }
}

/// A volume left attached, its `ops` lock, and its record.
type Recovering = (Arc<Volume>, OwnedMutexGuard<()>, Record);

/// Which volumes a release lets go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Release {
    /// One that is mounted for no one.
    Idle,
    /// Any, and it forgets its mounts.
    Always,
}

/// The plugin: its directories, its host and the volumes.
#[derive(Debug)]
struct Plugin<H> {
    me: Weak<Plugin<H>>,
    args: PluginArgs,
    fuse: bool,
    host: H,
    volumes: std::sync::Mutex<BTreeMap<String, Arc<Volume>>>,
    /// The records as last written, read by `Get` and `List` without waiting for a volume.
    records: std::sync::Mutex<BTreeMap<String, Record>>,
    /// The ublk devices [`Plugin::device_for`] chose for volumes whose records do not name them
    /// yet, by volume: no other volume takes one meanwhile. Locked after `records`.
    reserved: std::sync::Mutex<BTreeMap<String, u32>>,
    /// The recoveries and releases under way, waited for at the end.
    releases: std::sync::Mutex<JoinSet<()>>,
    /// Set once the plugin stops: an idle timer that ends then leaves its volume to the
    /// recovery of the next plugin.
    stopping: AtomicBool,
    /// Turns true once the plugin stops, which ends a recovery that waits to try again.
    halt: tokio::sync::watch::Sender<bool>,
}

/// Runs the plugin until SIGTERM or SIGINT; then it answers the requests under way for at most
/// [`STOP_WAIT`], releases the volumes mounted for no one, waits for the releases until
/// [`RELEASE_STOP_WAIT`] after the signal, and exits. The attaches stay with `pando serve`.
pub(crate) async fn plugin(args: PluginArgs) -> Result<ExitCode> {
    let fuse = match args.frontend {
        Frontend::Fuse => true,
        Frontend::Ublk => false,
        Frontend::Auto => !Path::new("/dev/ublk-control").exists(),
    };
    let p = Plugin::start(args, fuse, System)?;
    let docker = listen(&p.args.plugin_socket, 0o600, None)?;
    let gid = group_id(&p.args.control_group);
    if gid.is_none() {
        eprintln!(
            "no group {}: only root may use {}",
            p.args.control_group,
            p.args.control.display()
        );
    }
    let control = listen(&p.args.control, 0o660, gid)?;
    eprintln!(
        "serving volumes on {} and {} ({}), with the stores of {}",
        p.args.plugin_socket.display(),
        p.args.control.display(),
        if fuse { "FUSE" } else { "ublk" },
        p.args.serve.display()
    );
    device::notify("READY=1");
    let mut term = signal(SignalKind::terminate()).context("listen for SIGTERM")?;
    let mut int = signal(SignalKind::interrupt()).context("listen for SIGINT")?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let until = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|s| *s).await;
    };
    let d = Arc::clone(&p);
    let docker = tokio::spawn(http::serve(
        docker,
        move |r, caller| {
            let d = Arc::clone(&d);
            async move { protocol::docker(&*d, r, &caller).await }
        },
        until(stopped.clone()),
    ));
    let c = Arc::clone(&p);
    let control = tokio::spawn(http::serve(
        control,
        move |r, caller| {
            let c = Arc::clone(&c);
            async move { protocol::control(&*c, r, &caller).await }
        },
        until(stopped),
    ));
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    device::notify("STOPPING=1");
    let signalled = tokio::time::Instant::now();
    // Set before Docker's calls finish, so no idle timer starts a release meanwhile; `stop()`
    // sets it again before it releases the idle volumes.
    p.stopping.store(true, Ordering::SeqCst);
    p.halt.send_replace(true);
    stop.send_replace(true);
    let wound_down = async {
        if tokio::time::timeout(STOP_WAIT, async {
            let _ = docker.await;
            let _ = control.await;
        })
        .await
        .is_err()
        {
            eprintln!("stopping: left the calls still under way after {STOP_WAIT:?}");
        }
        let _ = std::fs::remove_file(&p.args.plugin_socket);
        let _ = std::fs::remove_file(&p.args.control);
        p.wind_down(signalled + RELEASE_STOP_WAIT).await;
    };
    tokio::select! {
        () = wound_down => {}
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    Ok(ExitCode::SUCCESS)
}

/// Binds `socket` with `mode`, owned by group `gid` when given, replacing a stale socket.
fn listen(socket: &Path, mode: u32, gid: Option<u32>) -> Result<UnixListener> {
    let dir = socket.parent().context("a socket needs a directory")?;
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    match std::fs::remove_file(socket) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(e).with_context(|| format!("remove {}", socket.display()));
        }
        _ => {}
    }
    let l = UnixListener::bind(socket).with_context(|| format!("bind {}", socket.display()))?;
    let mode = if gid.is_some() { mode } else { mode & 0o700 };
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(mode))?;
    if let Some(g) = gid {
        std::os::unix::fs::chown(socket, None, Some(g))
            .with_context(|| format!("give {} to group {g}", socket.display()))?;
    }
    Ok(l)
}

/// The id of group `name`, from /etc/group.
fn group_id(name: &str) -> Option<u32> {
    let text = std::fs::read_to_string("/etc/group").ok()?;
    group_in(&text, name)
}

fn group_in(text: &str, name: &str) -> Option<u32> {
    text.lines().find_map(|l| {
        let mut f = l.split(':');
        (f.next()? == name).then_some(())?;
        f.nth(1)?.parse().ok()
    })
}

impl<H: Host> Plugin<H> {
    /// The plugin on `args.root`, with the volumes its records name, and a recovery started
    /// for each one left attached.
    fn start(mut args: PluginArgs, fuse: bool, host: H) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&args.root).with_context(|| format!("create {}", args.root.display()))?;
        std::fs::set_permissions(&args.root, std::fs::Permissions::from_mode(0o700))?;
        args.root = std::fs::canonicalize(&args.root)?;
        for sub in ["volumes", "state", "mnt", "fuse"] {
            std::fs::create_dir_all(args.root.join(sub))?;
        }
        let p = Arc::new_cyclic(|me| Plugin {
            me: Weak::clone(me),
            args,
            fuse,
            host,
            volumes: std::sync::Mutex::default(),
            records: std::sync::Mutex::default(),
            reserved: std::sync::Mutex::default(),
            releases: std::sync::Mutex::default(),
            stopping: AtomicBool::new(false),
            halt: tokio::sync::watch::Sender::new(false),
        });
        let recovering = p.load()?;
        for (v, ops, record) in recovering {
            let me = Arc::clone(&p);
            p.background(async move { me.recover(v, ops, record).await });
        }
        Ok(p)
    }

    fn record_path(&self, name: &str) -> PathBuf {
        self.args.root.join("volumes").join(format!("{name}.json"))
    }

    fn state_dir(&self, name: &str) -> PathBuf {
        self.args.root.join("state").join(name)
    }

    fn mount_dir(&self, name: &str) -> PathBuf {
        self.args.root.join("mnt").join(name)
    }

    fn fuse_dir(&self, name: &str) -> PathBuf {
        self.args.root.join("fuse").join(name)
    }

    /// Reads the records, and locks each volume left attached for [`Plugin::recover`].
    fn load(&self) -> Result<Vec<Recovering>> {
        let dir = self.args.root.join("volumes");
        let mut recovering = Vec::new();
        let entries: Vec<std::fs::DirEntry> = std::fs::read_dir(&dir)
            .and_then(Iterator::collect)
            .with_context(|| format!("read {}", dir.display()))?;
        for e in entries {
            let path = e.path();
            if path.extension().is_none_or(|x| x != "json") {
                continue;
            }
            let text = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
            let r: Record =
                serde_json::from_slice(&text).with_context(|| format!("parse {}", path.display()))?;
            let v = Arc::new(Volume {
                ops: Arc::default(),
                slot: AsyncMutex::new(Slot {
                    record: Some(r.clone()),
                    live: None,
                    idle: 0,
                }),
            });
            if r.attached
                && let Ok(ops) = Arc::clone(&v.ops).try_lock_owned()
            {
                recovering.push((Arc::clone(&v), ops, r.clone()));
            }
            self.volumes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(r.name.clone(), v);
            self.records
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(r.name.clone(), r);
        }
        Ok(recovering)
    }

    /// Picks up a volume that was attached when the last plugin stopped: watches it while its
    /// file system is still mounted, and lets it wait out its idle time if no one mounts it,
    /// or else publishes and detaches it. A release that fails is tried again after
    /// [`RECOVER_RETRY`], then after twice as long each time, up to [`RECOVER_BACKOFF`], with
    /// one line each time; the volume's `ops` lock is free meanwhile, a mount or a release of
    /// the volume in between ends the recovery, and so does a stop of the plugin.
    async fn recover(&self, v: Arc<Volume>, ops: OwnedMutexGuard<()>, r: Record) {
        if self.host.is_mountpoint(&self.mount_dir(&r.name)) {
            let idle = {
                let mut s = v.slot.lock().await;
                s.live = Some(self.watch(&r));
                // As recorded now, not as loaded: an unmount since then found no attach live,
                // and so started no timer.
                s.record.as_ref().is_some_and(|r| r.mounts.is_empty()).then(|| {
                    s.idle += 1;
                    s.idle
                })
            };
            if let Some(n) = idle {
                self.idle(&r.name, v, n, Some(ops));
            }
            return;
        }
        let (mut ops, mut wait) = (Some(ops), RECOVER_RETRY);
        let mut halt = self.halt.subscribe();
        loop {
            let held = match ops.take() {
                Some(g) => g,
                None => Arc::clone(&v.ops).lock_owned().await,
            };
            {
                let s = v.slot.lock().await;
                if s.live.is_some() || !s.record.as_ref().is_some_and(|r| r.attached) {
                    return;
                }
            }
            match self.release(&v, Release::Always, RETRIED_PUBLISH_WAIT).await {
                Ok(()) => return,
                Err(e) => eprintln!(
                    "volume {}: publish what the last plugin left: {e:#}; trying again in {wait:?}",
                    r.name
                ),
            }
            drop(held);
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                _ = halt.wait_for(|h| *h) => return,
            }
            wait = (wait * 2).min(RECOVER_BACKOFF);
        }
    }

    /// Stops the plugin once no call is under way: an idle timer that ends from now on does
    /// nothing, and each volume attached and mounted for no one, as one waiting out its idle
    /// time, is released, all at once. Returns the releases and recoveries to wait for. A
    /// release a timer started is waited for too, since the one started here waits for its
    /// `ops` lock.
    async fn stop(&self) -> JoinSet<()> {
        self.stopping.store(true, Ordering::SeqCst);
        self.halt.send_replace(true);
        let volumes: Vec<(String, Arc<Volume>)> = self
            .volumes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(n, v)| (n.clone(), Arc::clone(v)))
            .collect();
        for (name, v) in volumes {
            let idle = {
                let s = v.slot.lock().await;
                s.live.is_some() && s.record.as_ref().is_some_and(|r| r.mounts.is_empty())
            };
            if idle {
                drop(self.start_release(&name, v, Release::Idle, None));
            }
        }
        std::mem::take(&mut *self.releases.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Stops the plugin as [`Plugin::stop`] does, and waits until `deadline` for the releases
    /// and recoveries under way; it leaves those still running then, whose records let the next
    /// start finish them. Returns how many it left.
    async fn wind_down(&self, deadline: tokio::time::Instant) -> usize {
        let mut set = self.stop().await;
        while set.try_join_next().is_some() {}
        if set.is_empty() {
            return 0;
        }
        eprintln!(
            "stopping: waiting for {} releases and recoveries under way",
            set.len()
        );
        let _ = tokio::time::timeout_at(deadline, async { while set.join_next().await.is_some() {} }).await;
        while set.try_join_next().is_some() {}
        let left = set.len();
        if left > 0 {
            eprintln!("stopping: left {left} releases unfinished; the next start finishes them");
        }
        left
    }

    /// Runs `work` on its own task, which the plugin waits for when it stops.
    fn background(&self, work: impl Future<Output = ()> + Send + 'static) {
        let mut set = self.releases.lock().unwrap_or_else(PoisonError::into_inner);
        while set.try_join_next().is_some() {}
        set.spawn(work);
    }

    /// Releases volume `name` on its own task, once `ops` or the volume's `ops` lock is held.
    /// Hands the lock back once it is done, with whether the release succeeded, if the
    /// receiver still waits; else lets it go.
    fn start_release(
        &self,
        name: &str,
        v: Arc<Volume>,
        which: Release,
        ops: Option<OwnedMutexGuard<()>>,
    ) -> oneshot::Receiver<(OwnedMutexGuard<()>, bool)> {
        let (done, released) = oneshot::channel();
        let Some(me) = self.me.upgrade() else {
            return released;
        };
        let name = name.to_owned();
        self.background(async move {
            let ops = match ops {
                Some(g) => g,
                None => Arc::clone(&v.ops).lock_owned().await,
            };
            let wait = match which {
                Release::Idle => PUBLISH_WAIT,
                Release::Always => RETRIED_PUBLISH_WAIT,
            };
            let ok = match me.release(&v, which, wait).await {
                Ok(()) => true,
                Err(e) => {
                    eprintln!("volume {name}: {e:#}");
                    false
                }
            };
            let _ = done.send((ops, ok));
        });
        released
    }

    /// Lets volume `v`, mounted for no one since its `n`th last unmount, wait out
    /// `--release-after` attached and mounted, and then releases it unless a mount came. Its
    /// file system is synced first, so the writes made before the unmount are durable on this
    /// host as the device acknowledges a flush, and a crash leaves them to the recovery. The
    /// wait holds no lock: a mount joins the volume meanwhile, and a remove or a checkpoint
    /// releases it. With `--release-after 0` it releases it at once, once `ops` or the
    /// volume's `ops` lock is held.
    fn idle(&self, name: &str, v: Arc<Volume>, n: u64, ops: Option<OwnedMutexGuard<()>>) {
        let wait = self.args.release_after;
        if wait.is_zero() {
            drop(self.start_release(name, v, Release::Idle, ops));
            return;
        }
        drop(ops);
        let me = Weak::clone(&self.me);
        let name = name.to_owned();
        tokio::spawn(async move {
            {
                let Some(p) = me.upgrade() else { return };
                let _ops = Arc::clone(&v.ops).lock_owned().await;
                if !p.still_idle(&v, n).await {
                    return;
                }
                let mnt = p.mount_dir(&name);
                if p.host.is_mountpoint(&mnt)
                    && let Err(e) = p.host.tool("sync", &["-f".as_ref(), mnt.as_os_str()]).await
                {
                    eprintln!("volume {name}: sync after its last unmount: {e:#}");
                }
            }
            tokio::time::sleep(wait).await;
            let Some(p) = me.upgrade() else { return };
            if p.stopping.load(Ordering::SeqCst) {
                return;
            }
            let ops = Arc::clone(&v.ops).lock_owned().await;
            if p.still_idle(&v, n).await && !p.stopping.load(Ordering::SeqCst) {
                drop(p.start_release(&name, v, Release::Idle, Some(ops)));
            }
        });
    }

    /// Watches volume `v` again after a release that failed once its watch had ended, while it
    /// is still attached: the watch attaches it again where no daemon serves it, and the next
    /// mount mounts it.
    async fn watch_again(&self, v: &Volume) {
        let mut s = v.slot.lock().await;
        if s.live.is_none()
            && let Some(r) = s.record.clone().filter(|r| r.attached)
        {
            s.live = Some(self.watch(&r));
        }
    }

    /// Whether volume `v` is still attached and mounted for no one since its `n`th last
    /// unmount.
    async fn still_idle(&self, v: &Volume, n: u64) -> bool {
        let s = v.slot.lock().await;
        s.idle == n && s.live.is_some() && s.record.as_ref().is_some_and(|r| r.mounts.is_empty())
    }

    /// Writes `r` to its record file, durably, and to [`Plugin::records`].
    fn save(&self, r: &Record) -> Result<()> {
        let path = self.record_path(&r.name);
        let tmp = path.with_extension("json.new");
        let text = serde_json::to_vec_pretty(r)?;
        std::fs::write(&tmp, &text).with_context(|| format!("write {}", tmp.display()))?;
        std::fs::File::open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, &path).with_context(|| format!("write {}", path.display()))?;
        if let Some(dir) = path.parent() {
            std::fs::File::open(dir)?.sync_all()?;
        }
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(r.name.clone(), r.clone());
        Ok(())
    }

    /// Applies `f` to the record of `v` and saves it, and ends the reservation of the device `f`
    /// chose; fails once the volume is removed.
    async fn change(&self, v: &Volume, f: impl FnOnce(&mut Record)) -> Result<Record> {
        let mut s = v.slot.lock().await;
        let mut r = s.record.clone().context("the volume was removed")?;
        f(&mut r);
        let saved = self.save(&r);
        self.reserved
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&r.name);
        saved?;
        s.record = Some(r.clone());
        Ok(r)
    }

    fn volume(&self, name: &str) -> Result<Arc<Volume>> {
        self.volumes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
            .with_context(|| format!("no volume {name}"))
    }

    /// The `ops` lock of volume `name`, unless `caller` leaves first.
    async fn ops(&self, v: &Volume, name: &str, caller: &Caller) -> Result<OwnedMutexGuard<()>> {
        tokio::select! {
            ops = Arc::clone(&v.ops).lock_owned() => Ok(ops),
            () = caller.left() => bail!("the caller left while volume {name} was busy"),
        }
    }

    /// The socket of the `pando serve` of `store`.
    fn serve_socket(&self, store: &str) -> Result<PathBuf> {
        stores::valid("store", store)?;
        Ok(self.args.serve.join(format!("{store}.sock")))
    }

    /// Runs `pando --json ARGS` on the `pando serve` of `store` and returns its events; what it
    /// says for a person goes to standard error, tagged with `tag`. A failure keeps the kind
    /// its exit status gave.
    async fn run(&self, store: &str, tag: &str, args: &[&OsStr]) -> Result<Vec<Value>> {
        let mut req = self.send(store, args).await?;
        let mut events = Vec::new();
        loop {
            match req.answered().await? {
                Answered::Out(l) => {
                    events.push(serde_json::from_str(&l).with_context(|| format!("pando answered {l:?}"))?);
                }
                Answered::Err(l) => eprintln!("{tag}: {l}"),
                Answered::Exit(0) => return Ok(events),
                Answered::Exit(code) => return Err(failed(code, &events, args)),
            }
        }
    }

    /// Sends `args` to the `pando serve` of `store`. While no daemon serves it, waits up to
    /// [`SERVE_WAIT`] if a volume of this plugin is on `store`: its daemon ran here before.
    async fn send(&self, store: &str, args: &[&OsStr]) -> Result<H::Answers> {
        let known = self
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .any(|r| r.store == store);
        self.send_within(store, args, if known { SERVE_WAIT } else { Duration::ZERO })
            .await
    }

    async fn send_within(&self, store: &str, args: &[&OsStr], wait: Duration) -> Result<H::Answers> {
        let socket = self.serve_socket(store)?;
        let until = tokio::time::Instant::now() + wait;
        let mut waited = false;
        loop {
            match self.host.send(&socket, args).await {
                Err(e) if not_served(&e) && tokio::time::Instant::now() < until => {
                    if !waited {
                        eprintln!(
                            "store {store}: no pando serve answers on {}; waiting up to {}s for it",
                            socket.display(),
                            wait.as_secs()
                        );
                        waited = true;
                    }
                    tokio::time::sleep(SERVE_RETRY).await;
                }
                r => {
                    return r
                        .with_context(|| format!("store {store}: is pando-serve@{store}.service running?"));
                }
            }
        }
    }

    /// Whether `store` holds branch `name`: one read of its ref, whatever the number of
    /// branches in the store. A store that fails is an error, not an absent branch.
    async fn branch_exists(&self, store: &str, name: &str) -> Result<bool> {
        let refs = self.run(store, store, &["refs".as_ref(), name.as_ref()]).await?;
        Ok(refs.iter().any(|e| e["event"] == "ref" && e["branch"] == name))
    }

    /// The ublk device of `r`: the one it was attached on while it may still be there, unless
    /// it is in `avoid`, else the lowest one from `--first-device` that neither the host,
    /// another volume nor `avoid` uses. A device it chooses stays reserved for `r` until
    /// [`Plugin::change`] saves the record, so two volumes attached at once never choose the
    /// same one.
    fn device_for(&self, r: &Record, avoid: &BTreeSet<u32>) -> u32 {
        if let Some(id) = r.device
            && !avoid.contains(&id)
            && (r.attached || !self.host.ublk_exists(id))
        {
            return id;
        }
        let taken = |records: &BTreeMap<String, Record>, reserved: &BTreeMap<String, u32>| {
            records
                .values()
                .filter(|o| o.name != r.name)
                .filter_map(|o| o.device)
                .chain(reserved.iter().filter(|(n, _)| **n != r.name).map(|(_, id)| *id))
                .chain(avoid.iter().copied())
                .collect::<BTreeSet<u32>>()
        };
        let lock = || {
            (
                self.records.lock().unwrap_or_else(PoisonError::into_inner),
                self.reserved.lock().unwrap_or_else(PoisonError::into_inner),
            )
        };
        let mut skip = {
            let (records, reserved) = lock();
            taken(&records, &reserved)
        };
        loop {
            // The host is looked at without the locks; the choice is checked again under them.
            let Some(id) = (self.args.first_device..u32::MAX)
                .find(|id| !skip.contains(id) && !self.host.ublk_exists(*id))
            else {
                return self.args.first_device;
            };
            let (records, mut reserved) = lock();
            let now = taken(&records, &reserved);
            if !now.contains(&id) {
                reserved.insert(r.name.clone(), id);
                return id;
            }
            skip.extend(now);
        }
    }

    /// The device or FUSE mount that serves `r`, as `attach`, `detach` and `status` name it.
    fn served(&self, r: &Record) -> Result<[OsString; 2]> {
        Ok(if r.fuse {
            ["--fuse".into(), self.fuse_dir(&r.name).into()]
        } else {
            let id = r.device.context("a ublk volume needs its device")?;
            ["--device".into(), format!("/dev/ublkb{id}").into()]
        })
    }

    /// Attaches the branch of `r` in its `pando serve`; returns once its device serves. With
    /// `recover` it takes over a ublk device that a daemon left, or a FUSE mount whose
    /// connection systemd kept, and fails with [`Failure::InUse`] while a live daemon serves the
    /// ublk device already; without, it fails so whenever the ublk device is there. The FUSE
    /// directory is never looked into, since a mount no daemon serves yet would hold the look
    /// until one does. What `pando serve` says goes to standard error, except when the attach
    /// fails as `said`, the last failure of the caller's attaches, did; `said` becomes this
    /// attach's failure, or empty.
    async fn attach(&self, r: &Record, recover: device::Recover, said: &mut String) -> Result<()> {
        if r.fuse {
            let dir = self.fuse_dir(&r.name);
            match std::fs::create_dir(&dir) {
                Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
                    return Err(e).with_context(|| format!("make {}", dir.display()));
                }
                _ => {}
            }
        }
        let state = self.state_dir(&r.name);
        let [how, at] = self.served(r)?;
        let args: Vec<&OsStr> = vec![
            "attach".as_ref(),
            r.branch.as_ref(),
            "--state".as_ref(),
            state.as_os_str(),
            how.as_os_str(),
            at.as_os_str(),
            match recover {
                device::Recover::Never => "--recover=never",
                device::Recover::Always => "--recover=always",
                device::Recover::Auto => "--recover=auto",
            }
            .as_ref(),
        ];
        let tag = format!("volume {}", r.name);
        let mut req = self.send(&r.store, &args).await?;
        let (mut events, mut lines) = (Vec::new(), Vec::new());
        let tell = |lines: &mut Vec<String>| {
            for l in lines.drain(..) {
                eprintln!("{tag}: {l}");
            }
        };
        loop {
            match req.answered().await? {
                Answered::Out(l) => {
                    let v: Value =
                        serde_json::from_str(&l).with_context(|| format!("pando answered {l:?}"))?;
                    if v["event"] == "attached" {
                        tell(&mut lines);
                        said.clear();
                        return Ok(());
                    }
                    events.push(v);
                }
                Answered::Err(l) => lines.push(l),
                Answered::Exit(code) => {
                    let e = failed(code, &events, &args).context(format!("attach {}", r.branch));
                    let now = format!("{e:#}");
                    if now != *said {
                        tell(&mut lines);
                        *said = now;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Attaches `r` unless a live daemon serves it already, as `pando status` finds it. An
    /// attach that finds the device held by a daemon, as for a while after it was killed, or
    /// while one publishes after a stop, tries again for [`ATTACH_WAIT`].
    async fn ensure_attached(&self, r: &Record) -> Result<()> {
        let until = tokio::time::Instant::now() + ATTACH_WAIT;
        let mut said = String::new();
        loop {
            if self.serving(r).await {
                return Ok(());
            }
            match self.attach(r, device::Recover::Auto, &mut said).await {
                Err(e) if Failure::of(&e) == Failure::InUse && tokio::time::Instant::now() < until => {
                    tokio::time::sleep(WATCH_EVERY).await;
                }
                other => return other,
            }
        }
    }

    /// Attaches `r`, which no live attach serves, with `attached` set; `was` is whether it was
    /// set before. A ublk device of the volume that is still there, as a crash or a restart of
    /// `pando serve` leaves it, is taken over; any other attach is a new one
    /// ([`Plugin::attach_new`]). Returns `r` with the device it attached on.
    async fn attach_unserved(&self, v: &Volume, r: Record, was: bool) -> Result<Record> {
        let takes_over = r.fuse || was && r.device.is_some_and(|id| self.host.ublk_exists(id));
        if !takes_over {
            return self.attach_new(v, r, was).await;
        }
        self.ensure_attached(&r).await?;
        Ok(r)
    }

    /// Attaches `r` on a new ublk device, as no device of its volume is on the host; the writes
    /// it may hold are in its branch state. A device that is there already, though it was free
    /// when [`Plugin::device_for`] chose it, is another process's: the attach moves on to the
    /// next free one, up to [`DEVICE_TRIES`] devices. An attach that `pando serve` failed, which
    /// leaves no device, sets `attached` back to `was`. Returns `r` with the device it attached
    /// on.
    async fn attach_new(&self, v: &Volume, mut r: Record, was: bool) -> Result<Record> {
        let (mut avoid, mut said) = (BTreeSet::new(), String::new());
        loop {
            let e = match self.attach(&r, device::Recover::Never, &mut said).await {
                Ok(()) => return Ok(r),
                Err(e) => e,
            };
            let answered = e.downcast_ref::<Failed>().is_some();
            if answered && (Failure::of(&e) != Failure::InUse || avoid.len() + 1 >= DEVICE_TRIES) {
                self.change(v, |r| r.attached = was).await?;
            }
            if Failure::of(&e) != Failure::InUse {
                return Err(e);
            }
            let id = r.device.context("a ublk volume needs its device")?;
            avoid.insert(id);
            if avoid.len() >= DEVICE_TRIES {
                return Err(e.context(format!("each of {DEVICE_TRIES} ublk devices was in use")));
            }
            r = self
                .change(v, |r| r.device = Some(self.device_for(r, &avoid)))
                .await?;
            eprintln!(
                "volume {}: /dev/ublkb{id} is in use; trying /dev/ublkb{}",
                r.name,
                r.device.unwrap_or(id)
            );
        }
    }

    /// Attaches `r`, the live attach of `v`, again unless a daemon serves it, as after its
    /// `pando serve` restarted and before the watch noticed: it waits for that daemon as
    /// [`Plugin::ensure_attached`] does, and the watch attaches nothing meanwhile.
    async fn serve_live(&self, v: &Volume, r: &Record) -> Result<()> {
        let busy = v.slot.lock().await.live.as_ref().map(|l| Arc::clone(&l.busy));
        let Some(busy) = busy else {
            return Ok(());
        };
        let _busy = busy.lock().await;
        self.ensure_attached(r).await
    }

    /// Whether a live daemon serves `r`, as `pando status` finds it.
    async fn serving(&self, r: &Record) -> bool {
        let Ok([how, at]) = self.served(r) else {
            return false;
        };
        let Ok(mut req) = self
            .send_within(
                &r.store,
                &["status".as_ref(), how.as_os_str(), at.as_os_str()],
                Duration::ZERO,
            )
            .await
        else {
            return false;
        };
        let mut status = false;
        loop {
            match req.answered().await {
                Ok(Answered::Out(l)) => {
                    status |= serde_json::from_str::<Value>(&l).is_ok_and(|e| e["event"] == "status");
                }
                Ok(Answered::Err(_)) => {}
                Ok(Answered::Exit(code)) => return code == 0 && status,
                Err(_) => return false,
            }
        }
    }

    /// The watch of `r`, which attaches it again whenever its `pando serve` no longer serves
    /// it, as after that daemon restarted. Attaches that fail in a row wait twice as long each
    /// time, up to [`WATCH_BACKOFF`]; the watch tells the first failure, a failure unlike the
    /// last, and the count each time it doubles.
    fn watch(&self, r: &Record) -> Live {
        let busy = Arc::new(AsyncMutex::new(()));
        let watch = {
            let me = Weak::clone(&self.me);
            let r = r.clone();
            let busy = Arc::clone(&busy);
            tokio::spawn(async move {
                let (mut said, mut wait, mut failed) = (String::new(), WATCH_EVERY, 0u32);
                loop {
                    tokio::time::sleep(wait).await;
                    let Some(me) = me.upgrade() else { return };
                    let _busy = busy.lock().await;
                    if me.serving(&r).await {
                        (said, wait, failed) = (String::new(), WATCH_EVERY, 0);
                        continue;
                    }
                    let before = said.clone();
                    match me.attach(&r, device::Recover::Auto, &mut said).await {
                        Ok(()) => {
                            eprintln!("volume {}: attached again", r.name);
                            (wait, failed) = (WATCH_EVERY, 0);
                        }
                        Err(e) => {
                            failed += 1;
                            wait = (wait * 2).min(WATCH_BACKOFF);
                            if said != before || failed.is_power_of_two() {
                                eprintln!(
                                    "volume {}: attach again failed {failed} times in a row, next in {wait:?}: {e:#}",
                                    r.name
                                );
                            }
                        }
                    }
                }
            })
        };
        Live { watch, busy }
    }

    /// The block device the file system of `r` is on while it is attached.
    fn block_device(&self, r: &Record) -> Result<PathBuf> {
        if r.fuse {
            let lo = self
                .host
                .loop_device_of(&self.fuse_dir(&r.name).join("disk.img"))?;
            return lo.with_context(|| format!("no loop device serves volume {}", r.name));
        }
        Ok(PathBuf::from(format!(
            "/dev/ublkb{}",
            r.device.context("a ublk volume needs its device")?
        )))
    }

    /// Records mount `id` of volume `v` while its file system is mounted and no release has
    /// begun; whether it did.
    async fn join(&self, v: &Volume, id: &str) -> Result<bool> {
        let mut s = v.slot.lock().await;
        let Some(mut r) = s.record.clone() else {
            return Ok(false);
        };
        if s.live.is_none() || !self.host.is_mountpoint(&self.mount_dir(&r.name)) {
            return Ok(false);
        }
        r.mounts.push(id.to_owned());
        self.save(&r)?;
        s.record = Some(r);
        Ok(true)
    }

    /// Attaches volume `v` unless it is, and mounts its file system, making one first if the
    /// volume is new. The caller holds `v.ops`.
    async fn bring_up(&self, v: &Volume) -> Result<()> {
        let (mut r, live) = {
            let s = v.slot.lock().await;
            (
                s.record.clone().context("the volume was removed")?,
                s.live.is_some(),
            )
        };
        if !live {
            let was = r.attached;
            r = self
                .change(v, |r| {
                    r.fuse = self.fuse;
                    if !r.fuse {
                        r.device = Some(self.device_for(r, &BTreeSet::new()));
                    }
                    r.attached = true;
                })
                .await?;
            r = self.attach_unserved(v, r, was).await?;
            v.slot.lock().await.live = Some(self.watch(&r));
        }
        let mnt = self.mount_dir(&r.name);
        if self.host.is_mountpoint(&mnt) {
            return Ok(());
        }
        let mounted = async {
            let dev = self.block_device(&r)?;
            if !self.host.holds_ext4(&dev).await? {
                if !r.format {
                    bail!(
                        "branch {} holds no ext4 file system; create the volume with -o size=… for an empty one",
                        r.branch
                    );
                }
                self.host
                    .tool("mkfs.ext4", &["-q".as_ref(), "-F".as_ref(), dev.as_os_str()])
                    .await?;
            }
            if r.format {
                self.change(v, |r| r.format = false).await?;
            }
            std::fs::create_dir_all(&mnt)?;
            self.host
                .tool(
                    "mount",
                    &["-t".as_ref(), "ext4".as_ref(), dev.as_os_str(), mnt.as_os_str()],
                )
                .await
        }
        .await;
        if let Err(e) = mounted {
            if let Err(re) = self.release(v, Release::Always, RETRIED_PUBLISH_WAIT).await {
                eprintln!("volume {}: {re:#}", r.name);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Unmounts volume `v` and detaches it, which publishes its branch, attaching it first when
    /// no daemon serves it, as after a reboot, so the writes the host holds reach the store.
    /// Clears `attached` and the mounts once the store has every write. The detach waits `wait`
    /// for the publish. The caller holds `v.ops`.
    async fn release(&self, v: &Volume, which: Release, wait: &str) -> Result<()> {
        let (r, live) = {
            let mut s = v.slot.lock().await;
            let r = match s.record.clone() {
                Some(r) => r,
                None if which == Release::Idle => return Ok(()),
                None => bail!("the volume was removed"),
            };
            if which == Release::Idle && (!r.mounts.is_empty() || s.live.is_none()) {
                return Ok(());
            }
            (r, s.live.take())
        };
        let mnt = self.mount_dir(&r.name);
        if self.host.is_mountpoint(&mnt)
            && let Err(e) = self.host.tool("umount", &[mnt.as_os_str()]).await
        {
            v.slot.lock().await.live = live;
            return Err(e);
        }
        let live_before = live.is_some();
        if let Some(live) = live {
            live.end().await;
        }
        let r = if !r.fuse && r.device.is_none() {
            self.change(v, |r| r.device = Some(self.device_for(r, &BTreeSet::new())))
                .await?
        } else {
            r
        };
        let r = if live_before {
            self.ensure_attached(&r).await?;
            r
        } else {
            let was = r.attached;
            self.attach_unserved(v, r, was).await?
        };
        let [how, at] = self.served(&r)?;
        let tag = format!("volume {}", r.name);
        self.run(
            &r.store,
            &tag,
            &[
                "detach".as_ref(),
                how.as_os_str(),
                at.as_os_str(),
                "--publish-wait".as_ref(),
                wait.as_ref(),
            ],
        )
        .await
        .with_context(|| format!("detach volume {}", r.name))?;
        self.change(v, |r| {
            r.attached = false;
            r.mounts.clear();
        })
        .await?;
        Ok(())
    }
}

/// Docker calls `Remove` only for a volume no container refers to, so a remove forgets the
/// mounts a volume still records, as of a `Mount` whose answer Docker no longer waited for.
/// Mount, unmount and remove never wait for a publish, a detach or a checkpoint of another
/// call: a mount waits only while its caller does, an unmount leaves the last release to a
/// task of its own, and a remove that finds the volume busy answers "try again". A remove of a
/// volume still attached, as one waiting out its idle time, releases it itself, and answers
/// "try again" only if that takes longer than [`REMOVE_WAIT`].
impl<H: Host> Driver for Plugin<H> {
    async fn create(&self, name: &str, opts: &BTreeMap<String, String>, caller: &Caller) -> Result<()> {
        stores::valid("volume", name)?;
        let o = stores::create_options(name, opts)?;
        let v = {
            let mut volumes = self.volumes.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(volumes.entry(name.to_owned()).or_default())
        };
        let _ops = self.ops(&v, name, caller).await?;
        let existing = v.slot.lock().await.record.clone();
        if let Some(r) = existing {
            if r.store == o.store && r.branch == o.branch {
                return Ok(());
            }
            bail!(
                "Volume {name} already exists as branch {} in store {}.",
                r.branch,
                r.store
            );
        }
        let mut format = false;
        let origin = if self.branch_exists(&o.store, &o.branch).await? {
            Origin::Adopted
        } else {
            Origin::Made
        };
        if origin == Origin::Made {
            let size;
            let args: Vec<&OsStr> = match &o.start {
                Start::Existing => bail!(
                    "Store {} has no branch {}. To create it, use -o from=<branch>, \
                     -o checkpoint=<checkpoint> or -o size=<bytes>",
                    o.store,
                    o.branch
                ),
                Start::Branch(src) => vec!["branch".as_ref(), src.as_ref(), o.branch.as_ref()],
                Start::Checkpoint(c) => vec![
                    "branch".as_ref(),
                    "--checkpoint".as_ref(),
                    c.as_ref(),
                    o.branch.as_ref(),
                ],
                Start::Size(n) => {
                    format = true;
                    size = n.to_string();
                    vec!["init".as_ref(), o.branch.as_ref(), size.as_ref()]
                }
            };
            self.run(&o.store, name, &args).await?;
        }
        let r = Record {
            name: name.to_owned(),
            store: o.store,
            branch: o.branch,
            format,
            origin,
            device: None,
            fuse: self.fuse,
            attached: false,
            mounts: Vec::new(),
        };
        let mut s = v.slot.lock().await;
        self.save(&r)?;
        s.record = Some(r);
        Ok(())
    }

    async fn remove(&self, name: &str) -> Result<()> {
        let Ok(v) = self.volume(name) else {
            return Ok(());
        };
        let Ok(mut ops) = Arc::clone(&v.ops).try_lock_owned() else {
            return Err(crate::exit::InUse(format!(
                "Volume {name} is busy attaching, publishing or creating a checkpoint. Try again."
            ))
            .into());
        };
        let (r, live) = {
            let s = v.slot.lock().await;
            (s.record.clone(), s.live.is_some())
        };
        let Some(mut r) = r else {
            return Ok(());
        };
        if live || r.attached || !r.mounts.is_empty() {
            if !r.mounts.is_empty() {
                eprintln!(
                    "volume {name}: Docker removes it, so it is mounted for no one: forgetting {} mounts",
                    r.mounts.len()
                );
            }
            let released = self.start_release(name, Arc::clone(&v), Release::Always, Some(ops));
            let still = || {
                crate::exit::InUse(format!(
                    "volume {name}: its branch is still being published; try again"
                ))
            };
            match tokio::time::timeout(REMOVE_WAIT, released).await {
                Ok(Ok((g, true))) => ops = g,
                _ => return Err(still().into()),
            }
            let Some(now) = v.slot.lock().await.record.clone() else {
                return Ok(());
            };
            if now.attached || !now.mounts.is_empty() {
                return Err(still().into());
            }
            r = now;
        }
        if r.origin == Origin::Made && self.branch_exists(&r.store, &r.branch).await? {
            self.run(&r.store, name, &["delete".as_ref(), r.branch.as_ref()])
                .await?;
        }
        for d in [self.state_dir(name), self.mount_dir(name), self.fuse_dir(name)] {
            match std::fs::remove_dir_all(&d) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(e).with_context(|| format!("remove {}", d.display()));
                }
                _ => {}
            }
        }
        let path = self.record_path(name);
        std::fs::remove_file(&path).with_context(|| format!("remove {}", path.display()))?;
        v.slot.lock().await.record = None;
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        let mut volumes = self.volumes.lock().unwrap_or_else(PoisonError::into_inner);
        if volumes.get(name).is_some_and(|o| Arc::ptr_eq(o, &v)) {
            volumes.remove(name);
        }
        drop(ops);
        Ok(())
    }

    async fn mount(&self, name: &str, id: &str, caller: &Caller) -> Result<PathBuf> {
        let v = self.volume(name)?;
        if self.join(&v, id).await? {
            return Ok(self.mount_dir(name));
        }
        let ops = self.ops(&v, name, caller).await?;
        self.bring_up(&v).await?;
        if caller.gone() {
            drop(self.start_release(name, v, Release::Idle, Some(ops)));
            bail!("The client disconnected before volume {name} finished mounting. The mount won’t be kept.");
        }
        if !self.join(&v, id).await? {
            bail!("Volume {name} is still unmounted after the mount command finished.");
        }
        Ok(self.mount_dir(name))
    }

    async fn unmount(&self, name: &str, id: &str) -> Result<()> {
        let v = self.volume(name)?;
        let last = {
            let mut s = v.slot.lock().await;
            let mut r = s.record.clone().with_context(|| format!("no volume {name}"))?;
            if let Some(i) = r.mounts.iter().position(|m| m == id) {
                r.mounts.swap_remove(i);
            }
            self.save(&r)?;
            let last = (r.mounts.is_empty() && s.live.is_some()).then(|| {
                s.idle += 1;
                s.idle
            });
            s.record = Some(r);
            last
        };
        if let Some(n) = last {
            self.idle(name, v, n, None);
        }
        Ok(())
    }

    fn get(&self, name: &str) -> Result<Info> {
        let records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        let r = records.get(name).with_context(|| format!("no volume {name}"))?;
        Ok(self.info(r))
    }

    fn list(&self) -> Result<Vec<Info>> {
        let records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(records.values().map(|r| self.info(r)).collect())
    }

    async fn checkpoint(&self, volume: &str, checkpoint: &str, caller: &Caller) -> Result<Value> {
        stores::valid("checkpoint", checkpoint)?;
        let v = self.volume(volume)?;
        let _ops = self.ops(&v, volume, caller).await?;
        let state = async || {
            let s = v.slot.lock().await;
            Ok::<_, anyhow::Error>((
                s.record.clone().with_context(|| format!("no volume {volume}"))?,
                s.live.is_some(),
            ))
        };
        let (mut r, mut live) = state().await?;
        if live && r.mounts.is_empty() {
            // Mounted for no one, as it waits out its idle time: released, unless a mount
            // joins it first, so that the checkpoint is the same as of a released volume.
            if let Err(e) = self.release(&v, Release::Idle, RETRIED_PUBLISH_WAIT).await {
                eprintln!("volume {volume}: release it for a checkpoint: {e:#}; publishing it attached");
                self.watch_again(&v).await;
            }
            (r, live) = state().await?;
        }
        let tag = format!("volume {volume}");
        if live {
            let mnt = self.mount_dir(volume);
            if self.host.is_mountpoint(&mnt) {
                self.host.tool("sync", &["-f".as_ref(), mnt.as_os_str()]).await?;
            }
            self.serve_live(&v, &r).await?;
            let [how, at] = self.served(&r)?;
            self.run(
                &r.store,
                &tag,
                &["publish".as_ref(), how.as_os_str(), at.as_os_str()],
            )
            .await?;
        } else if r.attached {
            self.release(&v, Release::Always, RETRIED_PUBLISH_WAIT).await?;
        }
        let events = self
            .run(
                &r.store,
                &tag,
                &["checkpoint".as_ref(), r.branch.as_ref(), checkpoint.as_ref()],
            )
            .await?;
        let mut e = one_event(events, "checkpointed")?;
        e["volume"] = json!(volume);
        e["store"] = json!(r.store);
        Ok(e)
    }

    async fn delete_checkpoint(&self, store: &str, checkpoint: &str) -> Result<Value> {
        stores::valid("checkpoint", checkpoint)?;
        let events = self
            .run(store, store, &["delete-checkpoint".as_ref(), checkpoint.as_ref()])
            .await?;
        let mut e = one_event(events, "deleted-checkpoint")?;
        e["store"] = json!(store);
        Ok(e)
    }

    async fn checkpoints(&self, store: &str) -> Result<Vec<Value>> {
        let mut all = self.run(store, store, &["checkpoints".as_ref()]).await?;
        for e in &mut all {
            e["store"] = json!(store);
        }
        Ok(all)
    }
}

impl<H: Host> Plugin<H> {
    fn info(&self, r: &Record) -> Info {
        let mounted = !r.mounts.is_empty();
        let device = if r.fuse {
            Some(self.fuse_dir(&r.name).display().to_string())
        } else {
            r.device.map(|id| format!("/dev/ublkb{id}"))
        };
        Info {
            name: r.name.clone(),
            mountpoint: mounted.then(|| self.mount_dir(&r.name)),
            status: json!({
                "store": r.store,
                "branch": r.branch,
                "remove_deletes_branch": r.origin == Origin::Made,
                "device": device.filter(|_| r.attached),
                "attached": r.attached,
                "mounts": r.mounts.len(),
            }),
        }
    }
}

/// Whether `e` says that no daemon serves the socket: it is not there, or nothing listens on it.
fn not_served(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<std::io::Error>())
        .any(|e| {
            matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            )
        })
}

/// The error of a command that exited with `code`: the message of its `error` event, and the
/// kind its exit status gives.
fn failed(code: u8, events: &[Value], args: &[&OsStr]) -> anyhow::Error {
    let event = events.iter().rev().find(|e| e["event"] == "error");
    let message = event.and_then(|e| e["message"].as_str()).map_or_else(
        || {
            let cmd: Vec<_> = args.iter().map(|a| a.to_string_lossy()).collect();
            format!("pando {} exited with {code}", cmd.join(" "))
        },
        str::to_owned,
    );
    Failed {
        failure: Failure::from_code(code),
        reason: event.and_then(|e| serde_json::from_value(e["reason"].clone()).ok()),
        message,
    }
    .into()
}

/// The one event named `name` of `events`.
fn one_event(events: Vec<Value>, name: &str) -> Result<Value> {
    events
        .into_iter()
        .find(|e| e["event"] == name)
        .with_context(|| format!("no {name} event"))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    #[test]
    fn checkpoint_reasons_survive_the_daemon_and_plugin() {
        for (error, reason) in [
            (
                pando_engine::Error::CheckpointMissing("base".into()),
                "checkpoint-not-found",
            ),
            (
                pando_engine::Error::CheckpointExists("snap".into()),
                "checkpoint-exists",
            ),
        ] {
            let event = Failure::event(&anyhow::Error::new(error).context("store"));
            let forwarded = Failure::event(&failed(1, &[event], &[]).context("plugin"));
            assert_eq!(forwarded["reason"], reason);
            assert_eq!(forwarded["kind"], "failed");
            assert_eq!(forwarded["code"], 1);
        }
    }

    /// A host whose stores, devices and mounts are sets, and whose `publish`, `checkpoint`,
    /// `attach` and `detach` wait while a test holds their gate.
    #[derive(Debug, Default)]
    struct Fake {
        state: std::sync::Mutex<FakeState>,
        publish: tokio::sync::RwLock<()>,
        checkpoint: tokio::sync::RwLock<()>,
        attach: tokio::sync::RwLock<()>,
        detach: tokio::sync::RwLock<()>,
        /// Makes each `ublk_exists` wait, up to [`MEET_WAIT`], until another one runs too, as
        /// two attaches that choose a device at once on two threads do.
        meet: Option<(std::sync::Mutex<u32>, std::sync::Condvar)>,
    }

    const MEET_WAIT: Duration = Duration::from_millis(300);

    #[derive(Clone, Debug, Default)]
    struct FakeState {
        branches: BTreeSet<String>,
        served: BTreeSet<String>,
        mounted: BTreeSet<PathBuf>,
        formatted: BTreeSet<PathBuf>,
        ran: Vec<String>,
        /// The next sends that find no daemon, and how each fails.
        unserved: u32,
        unserved_as: Option<std::io::ErrorKind>,
        /// `refs` fails as an unreachable store does.
        store_down: bool,
        /// The commands that fail, by name.
        fails: BTreeSet<String>,
        /// The next attaches that find the device held, as by a daemon that publishes after a
        /// stop or one that is starting it.
        held: u32,
        /// The ublk devices another process adds just after the plugin chose them: the plugin
        /// does not find them, and a new attach of one finds it there.
        foreign: BTreeSet<u32>,
        /// The ublk devices the plugin finds on the host.
        exists: BTreeSet<u32>,
    }

    impl Answers for VecDeque<Answered> {
        fn answered(&mut self) -> impl Future<Output = Result<Answered>> + Send {
            std::future::ready(self.pop_front().context("the answer ended"))
        }
    }

    impl Fake {
        fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
            self.state.lock().unwrap()
        }

        fn ran(&self, command: &str) -> bool {
            self.times(command) > 0
        }

        fn times(&self, command: &str) -> usize {
            self.state().ran.iter().filter(|c| c.starts_with(command)).count()
        }

        /// Where command `command` first ran among the commands and tools.
        fn at(&self, command: &str) -> usize {
            self.state()
                .ran
                .iter()
                .position(|c| c.starts_with(command))
                .unwrap_or_else(|| panic!("{command} never ran"))
        }
    }

    impl Host for Fake {
        type Answers = VecDeque<Answered>;

        async fn send(&self, _: &Path, args: &[&OsStr]) -> Result<VecDeque<Answered>> {
            {
                let mut st = self.state();
                if st.unserved > 0 {
                    st.unserved -= 1;
                    let kind = st.unserved_as.unwrap_or(std::io::ErrorKind::NotFound);
                    return Err(
                        anyhow::Error::new(std::io::Error::from(kind)).context("connect to the daemon")
                    );
                }
            }
            let a: Vec<String> = args.iter().map(|a| a.to_string_lossy().into_owned()).collect();
            self.state().ran.push(a.join(" "));
            if self.state().fails.contains(&a[0]) {
                let e = json!({"event": "error", "message": format!("{} failed", a[0])});
                return Ok(VecDeque::from([Answered::Out(e.to_string()), Answered::Exit(1)]));
            }
            match a[0].as_str() {
                "publish" => drop(self.publish.read().await),
                "checkpoint" => drop(self.checkpoint.read().await),
                "attach" => drop(self.attach.read().await),
                "detach" => drop(self.detach.read().await),
                _ => {}
            }
            let mut st = self.state();
            let mut out = VecDeque::new();
            let mut event = |v: Value| out.push_back(Answered::Out(v.to_string()));
            match a[0].as_str() {
                "refs" if st.store_down => {
                    out.push_back(Answered::Err("the store did not answer".into()));
                    out.push_back(Answered::Exit(Failure::StoreUnreachable.code()));
                    return Ok(out);
                }
                "refs" => {
                    for b in st.branches.iter().filter(|b| a.get(1).is_none_or(|n| n == *b)) {
                        event(json!({"event": "ref", "branch": b}));
                    }
                }
                "init" => {
                    st.branches.insert(a[1].clone());
                }
                "branch" => {
                    st.branches.insert(a[a.len() - 1].clone());
                }
                "delete" => {
                    st.branches.remove(&a[1]);
                }
                "publish" if !st.served.contains(&a[2]) => {
                    let why = format!("connect to the daemon of {}; is it attached?", a[2]);
                    let e = json!({"event": "error", "message": why}).to_string();
                    return Ok(VecDeque::from([Answered::Out(e), Answered::Exit(1)]));
                }
                "attach" if st.held > 0 => {
                    st.held -= 1;
                    let why = format!("{} is stopped but not free yet", a[5]);
                    let e = json!({"event": "error", "message": why}).to_string();
                    return Ok(VecDeque::from([
                        Answered::Err(format!("Error: {why}")),
                        Answered::Out(e),
                        Answered::Exit(Failure::InUse.code()),
                    ]));
                }
                "attach"
                    if a[6] == "--recover=never"
                        && (st.served.contains(&a[5])
                            || a[5]
                                .strip_prefix("/dev/ublkb")
                                .and_then(|n| n.parse().ok())
                                .is_some_and(|n| st.foreign.contains(&n))) =>
                {
                    let why = format!("{} is there already: another process added it", a[5]);
                    let e = json!({"event": "error", "message": why}).to_string();
                    return Ok(VecDeque::from([
                        Answered::Out(e),
                        Answered::Exit(Failure::InUse.code()),
                    ]));
                }
                "attach" => {
                    st.served.insert(a[5].clone());
                    event(json!({"event": "attached"}));
                }
                "status" if st.served.contains(&a[2]) => event(json!({"event": "status"})),
                "detach" => {
                    st.served.remove(&a[2]);
                }
                "checkpoint" => event(json!({"event": "checkpointed", "branch": a[1], "checkpoint": a[2]})),
                _ => {}
            }
            out.push_back(Answered::Exit(0));
            Ok(out)
        }

        fn tool(&self, program: &str, args: &[&OsStr]) -> impl Future<Output = Result<()>> + Send {
            let last = PathBuf::from(args[args.len() - 1]);
            let mut st = self.state();
            st.ran.push(program.to_owned());
            match program {
                "mount" => {
                    st.mounted.insert(last);
                }
                "umount" => {
                    st.mounted.remove(&last);
                }
                "mkfs.ext4" => {
                    st.formatted.insert(last);
                }
                _ => {}
            }
            std::future::ready(Ok(()))
        }

        fn is_mountpoint(&self, p: &Path) -> bool {
            self.state().mounted.contains(p)
        }

        fn ublk_exists(&self, id: u32) -> bool {
            if let Some((met, cv)) = &self.meet {
                let mut n = met.lock().unwrap();
                *n += 1;
                cv.notify_all();
                drop(cv.wait_timeout_while(n, MEET_WAIT, |n| *n < 2).unwrap());
            }
            self.state().exists.contains(&id)
        }

        fn loop_device_of(&self, _: &Path) -> Result<Option<PathBuf>> {
            Ok(None)
        }

        fn holds_ext4(&self, dev: &Path) -> impl Future<Output = Result<bool>> + Send {
            std::future::ready(Ok(self.state().formatted.contains(dev)))
        }
    }

    const ANSWERS_WITHIN: Duration = Duration::from_secs(5);

    /// How long the plugins of the tests that keep a volume after its last unmount keep it.
    const RELEASE_AFTER: Duration = Duration::from_secs(30);

    /// A plugin that releases a volume at its last unmount.
    fn start(root: &Path, host: Fake) -> Arc<Plugin<Fake>> {
        start_keeping(root, host, Duration::ZERO)
    }

    fn start_keeping(root: &Path, host: Fake, release_after: Duration) -> Arc<Plugin<Fake>> {
        let args = PluginArgs {
            plugin_socket: root.join("plugin.sock"),
            control: root.join("control.sock"),
            control_group: "docker".into(),
            serve: root.join("serve"),
            root: root.join("volumes"),
            frontend: Frontend::Ublk,
            first_device: 4096,
            release_after,
        };
        Plugin::start(args, false, host).unwrap()
    }

    fn stays() -> Caller {
        Caller::new().1
    }

    async fn new_volume(p: &Plugin<Fake>, name: &str) {
        let opts = BTreeMap::from([("store".into(), "t".into()), ("size".into(), "64M".into())]);
        p.create(name, &opts, &stays()).await.unwrap();
    }

    /// Waits for the recoveries and releases under way.
    async fn settle(p: &Plugin<Fake>) {
        loop {
            let mut set = std::mem::take(&mut *p.releases.lock().unwrap());
            if set.is_empty() {
                return;
            }
            while set.join_next().await.is_some() {}
        }
    }

    fn record(p: &Plugin<Fake>, name: &str) -> Option<Record> {
        p.records.lock().unwrap().get(name).cloned()
    }

    async fn until(what: impl Fn() -> bool + Send + Sync) {
        tokio::time::timeout(ANSWERS_WITHIN, async {
            while !what() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    /// A plugin with a volume on store `t`, whose next `sends` find no daemon, failing as `kind`.
    async fn unserved(root: &Path, sends: u32, kind: std::io::ErrorKind) -> Arc<Plugin<Fake>> {
        let p = start(root, Fake::default());
        new_volume(&p, "before").await;
        p.host.state().unserved = sends;
        p.host.state().unserved_as = Some(kind);
        p
    }

    fn opts(store: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("store".into(), store.into()), ("size".into(), "64M".into())])
    }

    #[tokio::test(start_paused = true)]
    async fn create_and_remove_read_only_the_ref_of_their_branch() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        p.host
            .state()
            .branches
            .extend(["base".to_owned(), "other".to_owned()]);
        let from = |b: &str| BTreeMap::from([("store".into(), "t".into()), ("from".into(), b.into())]);

        p.create("base", &from("base"), &stays()).await.unwrap();
        p.create("made", &from("base"), &stays()).await.unwrap();
        p.remove("made").await.unwrap();

        let refs: Vec<String> = p
            .host
            .state()
            .ran
            .iter()
            .filter(|c| c.starts_with("refs"))
            .cloned()
            .collect();
        assert_eq!(refs, ["refs base", "refs made", "refs made"]);
        assert!(!p.host.ran("branch base base"), "an existing branch is adopted");
        assert!(p.host.ran("branch base made") && p.host.ran("delete made"));
        assert!(p.host.state().branches.contains("base"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_fails_is_not_taken_for_an_absent_branch() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "made").await;
        p.host.state().store_down = true;

        let e = p.create("v", &opts("t"), &stays()).await.unwrap_err();
        assert_eq!(Failure::of(&e), Failure::StoreUnreachable, "{e:#}");
        let e = p.remove("made").await.unwrap_err();
        assert_eq!(Failure::of(&e), Failure::StoreUnreachable, "{e:#}");

        assert!(
            !p.host.ran("init v") && !p.host.ran("delete"),
            "{:?}",
            p.host.state().ran
        );
        assert!(p.host.state().branches.contains("made"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_waits_while_the_store_daemon_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let p = unserved(dir.path(), 30, std::io::ErrorKind::ConnectionRefused).await;
        let began = tokio::time::Instant::now();

        p.create("v", &opts("t"), &stays()).await.unwrap();

        assert!(began.elapsed() >= SERVE_RETRY * 30, "{:?}", began.elapsed());
        assert_eq!(
            p.host
                .state()
                .ran
                .iter()
                .filter(|c| c.starts_with("init"))
                .count(),
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_fails_once_the_store_daemon_stays_away() {
        let dir = tempfile::tempdir().unwrap();
        let p = unserved(dir.path(), u32::MAX, std::io::ErrorKind::NotFound).await;
        let began = tokio::time::Instant::now();

        let e = p.create("v", &opts("t"), &stays()).await.unwrap_err();

        assert!(
            format!("{e:#}").contains("is pando-serve@t.service running?"),
            "{e:#}"
        );
        assert!(began.elapsed() >= SERVE_WAIT, "{:?}", began.elapsed());
        assert!(
            began.elapsed() < SERVE_WAIT + SERVE_RETRY * 2,
            "{:?}",
            began.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_on_a_store_no_volume_uses_does_not_wait() {
        let dir = tempfile::tempdir().unwrap();
        let p = unserved(dir.path(), u32::MAX, std::io::ErrorKind::NotFound).await;
        let began = tokio::time::Instant::now();

        p.create("v", &opts("other"), &stays()).await.unwrap_err();

        assert_eq!(began.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_does_not_wait_out_a_daemon_it_may_not_reach() {
        let dir = tempfile::tempdir().unwrap();
        let p = unserved(dir.path(), 1, std::io::ErrorKind::PermissionDenied).await;
        let began = tokio::time::Instant::now();

        p.create("v", &opts("t"), &stays()).await.unwrap_err();

        assert_eq!(began.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_status_check_does_not_wait_for_the_store_daemon() {
        let dir = tempfile::tempdir().unwrap();
        let p = unserved(dir.path(), u32::MAX, std::io::ErrorKind::NotFound).await;
        let r = record(&p, "before").unwrap();
        let began = tokio::time::Instant::now();

        assert!(!p.serving(&r).await);

        assert_eq!(began.elapsed(), Duration::ZERO);
    }

    #[tokio::test]
    async fn a_copy_into_a_running_container_keeps_its_volume_mounted() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        let mnt = p.mount("v", "container", &stays()).await.unwrap();

        assert_eq!(p.mount("v", "container", &stays()).await.unwrap(), mnt);
        p.unmount("v", "container").await.unwrap();
        settle(&p).await;

        assert!(p.host.state().mounted.contains(&mnt) && !p.host.ran("detach"));
        p.checkpoint("v", "c1", &stays()).await.unwrap();
        assert!(p.host.ran("publish") && !p.host.ran("detach"));
        p.unmount("v", "container").await.unwrap();
        settle(&p).await;
        assert!(p.host.state().mounted.is_empty() && p.host.ran("detach"));
    }

    #[tokio::test]
    async fn a_mount_that_docker_gave_up_on_behind_a_checkpoint_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        let held = p.host.checkpoint.write().await;
        let checkpoint = tokio::spawn({
            let p = Arc::clone(&p);
            async move { p.checkpoint("v", "c1", &stays()).await }
        });
        until(|| p.host.ran("checkpoint")).await;
        let (deadline, caller) = Caller::new();
        let mount = tokio::spawn({
            let p = Arc::clone(&p);
            async move { p.mount("v", "m1", &caller).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!mount.is_finished(), "the mount waits for the checkpoint");
        deadline.send_replace(true);
        let e = tokio::time::timeout(ANSWERS_WITHIN, mount)
            .await
            .unwrap()
            .unwrap();
        assert!(e.is_err(), "{e:?}");
        drop(held);
        checkpoint.await.unwrap().unwrap();
        settle(&p).await;
        let r = record(&p, "v").unwrap();
        assert!(r.mounts.is_empty() && !r.attached, "{r:?}");
        assert!(p.host.state().mounted.is_empty());
        p.remove("v").await.unwrap();
        assert!(record(&p, "v").is_none());
    }

    #[tokio::test]
    async fn a_mount_that_finishes_after_docker_gave_up_is_undone() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        let held = p.host.attach.write().await;
        let (deadline, caller) = Caller::new();
        let mount = tokio::spawn({
            let p = Arc::clone(&p);
            async move { p.mount("v", "m1", &caller).await }
        });
        until(|| p.host.ran("attach")).await;
        deadline.send_replace(true);
        drop(held);
        assert!(mount.await.unwrap().is_err());
        settle(&p).await;
        let r = record(&p, "v").unwrap();
        assert!(r.mounts.is_empty() && !r.attached, "{r:?}");
        let st = p.host.state();
        assert!(st.mounted.is_empty() && st.served.is_empty(), "{st:?}");
    }

    #[tokio::test]
    async fn mount_unmount_and_remove_answer_while_a_checkpoint_publishes() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        let mnt = p.mount("v", "a", &stays()).await.unwrap();
        let held = p.host.publish.write().await;
        let checkpoint = tokio::spawn({
            let p = Arc::clone(&p);
            async move { p.checkpoint("v", "c1", &stays()).await }
        });
        until(|| p.host.ran("publish")).await;
        let answers = async {
            assert_eq!(p.mount("v", "b", &stays()).await.unwrap(), mnt);
            p.unmount("v", "a").await.unwrap();
            p.unmount("v", "b").await.unwrap();
            p.remove("v").await
        };
        let removed = tokio::time::timeout(ANSWERS_WITHIN, answers).await.unwrap();
        assert_eq!(Failure::of(&removed.unwrap_err()), Failure::InUse);
        assert!(
            p.host.state().mounted.contains(&mnt) && !p.host.ran("detach"),
            "the volume stays as it is while the checkpoint publishes it"
        );
        drop(held);
        let e = checkpoint.await.unwrap().unwrap();
        assert_eq!(e["checkpoint"], "c1");
        settle(&p).await;
        assert!(p.host.state().mounted.is_empty() && p.host.ran("detach"));
        p.remove("v").await.unwrap();
        assert!(p.host.state().branches.is_empty());
    }

    #[tokio::test]
    async fn a_remove_forgets_mounts_docker_no_longer_holds_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let first = start(dir.path(), Fake::default());
        new_volume(&first, "v").await;
        first.mount("v", "lost", &stays()).await.unwrap();
        let host = Fake::default();
        *host.state() = first.host.state().clone();
        drop(first);
        let p = start(dir.path(), host);
        settle(&p).await;
        assert_eq!(record(&p, "v").unwrap().mounts, vec!["lost".to_owned()]);
        tokio::time::timeout(ANSWERS_WITHIN, p.remove("v"))
            .await
            .unwrap()
            .unwrap();
        let st = p.host.state().clone();
        assert!(
            st.branches.is_empty() && st.mounted.is_empty() && st.served.is_empty(),
            "{st:?}"
        );
        assert!(record(&p, "v").is_none());
        assert!(p.remove("v").await.is_ok(), "a volume removed already is gone");
    }

    /// A plugin that keeps volumes for [`RELEASE_AFTER`], with volume `v` mounted for `a` and
    /// unmounted again a second ago.
    async fn idle(root: &Path) -> (Arc<Plugin<Fake>>, PathBuf) {
        let p = start_keeping(root, Fake::default(), RELEASE_AFTER);
        new_volume(&p, "v").await;
        let mnt = p.mount("v", "a", &stays()).await.unwrap();
        p.unmount("v", "a").await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        (p, mnt)
    }

    #[tokio::test(start_paused = true)]
    async fn a_mount_within_the_idle_time_joins_the_live_attach() {
        let dir = tempfile::tempdir().unwrap();
        let (p, mnt) = idle(dir.path()).await;
        settle(&p).await;
        assert!(p.host.ran("sync"), "the last unmount syncs the file system");
        assert!(p.host.state().mounted.contains(&mnt) && !p.host.ran("detach"));

        let began = tokio::time::Instant::now();
        assert_eq!(p.mount("v", "b", &stays()).await.unwrap(), mnt);
        assert_eq!(began.elapsed(), Duration::ZERO);
        p.unmount("v", "b").await.unwrap();
        tokio::time::sleep(Duration::from_secs(29)).await;
        settle(&p).await;

        assert_eq!(p.host.times("attach"), 1);
        assert_eq!(p.host.times("mount"), 1);
        assert!(
            !p.host.ran("detach") && !p.host.ran("umount"),
            "the earlier unmount's timer does not release the volume"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        settle(&p).await;
        assert_eq!(p.host.times("detach"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_volume_is_released_once_its_idle_time_ends() {
        let dir = tempfile::tempdir().unwrap();
        let (p, mnt) = idle(dir.path()).await;
        tokio::time::sleep(Duration::from_secs(28)).await;
        settle(&p).await;
        assert!(p.host.state().mounted.contains(&mnt) && !p.host.ran("detach"));

        tokio::time::sleep(Duration::from_secs(2)).await;
        settle(&p).await;

        assert!(p.host.ran("detach --device /dev/ublkb4096 --publish-wait 24h"));
        assert!(p.host.at("sync") < p.host.at("umount"));
        let st = p.host.state().clone();
        assert!(st.mounted.is_empty() && st.served.is_empty(), "{st:?}");
        let r = record(&p, "v").unwrap();
        assert!(!r.attached && r.mounts.is_empty(), "{r:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_remove_in_the_idle_time_releases_the_volume_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;

        p.remove("v").await.unwrap();

        assert!(record(&p, "v").is_none());
        assert_eq!(p.host.times("detach"), 1);
        assert!(p.host.at("detach") < p.host.at("delete"));
        tokio::time::sleep(RELEASE_AFTER * 2).await;
        settle(&p).await;
        let st = p.host.state().clone();
        assert!(
            st.branches.is_empty() && st.mounted.is_empty() && st.served.is_empty(),
            "{st:?}"
        );
        assert_eq!(p.host.times("detach"), 1, "the timer does not release it again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_remove_answers_try_again_while_the_release_outlasts_docker() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;
        let held = p.host.detach.write().await;

        let e = p.remove("v").await.unwrap_err();

        assert_eq!(Failure::of(&e), Failure::InUse);
        drop(held);
        settle(&p).await;
        assert!(!record(&p, "v").unwrap().attached);
        p.remove("v").await.unwrap();
        assert_eq!(p.host.times("detach"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_in_the_idle_time_holds_the_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;

        let e = p.checkpoint("v", "c1", &stays()).await.unwrap();

        assert_eq!(e["checkpoint"], "c1");
        assert!(
            p.host.at("umount") < p.host.at("detach") && p.host.at("detach") < p.host.at("checkpoint"),
            "the checkpoint is of the branch as a release published it: {:?}",
            p.host.state().ran
        );
        tokio::time::sleep(RELEASE_AFTER * 2).await;
        settle(&p).await;
        assert_eq!(p.host.times("detach"), 1);
        assert_eq!(p.mount("v", "b", &stays()).await.unwrap(), p.mount_dir("v"));
        assert_eq!(p.host.times("attach"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_while_the_store_daemon_restarts_attaches_again_and_then_publishes() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        p.mount("v", "a", &stays()).await.unwrap();
        {
            // `pando serve` restarted: its attaches drained, and it answers again within a
            // second, before the watch looks.
            let mut st = p.host.state();
            st.served.clear();
            st.unserved = 1;
            st.ran.clear();
        }

        let e = p.checkpoint("v", "c1", &stays()).await.unwrap();

        assert_eq!(e["checkpoint"], "c1");
        let ran = p.host.state().ran.clone();
        let at = |c: &str| ran.iter().position(|r| r.starts_with(c));
        assert!(
            ran.iter()
                .any(|c| c.starts_with("attach") && c.ends_with("/dev/ublkb4096 --recover=auto")),
            "{ran:?}"
        );
        assert!(
            at("attach") < at("publish") && at("publish") < at("checkpoint"),
            "{ran:?}"
        );
        assert!(!p.host.ran("detach"), "the volume stays mounted: {ran:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn release_after_0_releases_at_the_last_unmount() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        p.mount("v", "a", &stays()).await.unwrap();

        p.unmount("v", "a").await.unwrap();
        settle(&p).await;

        assert!(p.host.ran("detach") && !p.host.ran("sync"));
        assert!(p.host.state().mounted.is_empty());
        assert!(!record(&p, "v").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_mount_that_comes_as_the_idle_time_ends_waits_for_the_release_and_attaches_again() {
        let dir = tempfile::tempdir().unwrap();
        let (p, mnt) = idle(dir.path()).await;
        let held = p.host.detach.write().await;
        tokio::time::sleep(RELEASE_AFTER).await;
        until(|| p.host.ran("detach")).await;
        let mount = tokio::spawn({
            let p = Arc::clone(&p);
            async move { p.mount("v", "b", &stays()).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!mount.is_finished(), "the mount waits for the release");

        drop(held);
        assert_eq!(mount.await.unwrap().unwrap(), mnt);

        settle(&p).await;
        assert_eq!(p.host.times("attach"), 2);
        let r = record(&p, "v").unwrap();
        assert!(r.attached && r.mounts == ["b"], "{r:?}");
        assert!(p.host.state().mounted.contains(&mnt));
    }

    #[tokio::test(start_paused = true)]
    async fn each_volume_waits_out_its_own_idle_time() {
        let dir = tempfile::tempdir().unwrap();
        let p = start_keeping(dir.path(), Fake::default(), RELEASE_AFTER);
        new_volume(&p, "v1").await;
        new_volume(&p, "v2").await;
        p.mount("v1", "c1", &stays()).await.unwrap();
        p.mount("v2", "c1", &stays()).await.unwrap();
        p.unmount("v1", "c1").await.unwrap();
        p.unmount("v2", "c1").await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;

        p.mount("v1", "c2", &stays()).await.unwrap();
        tokio::time::sleep(RELEASE_AFTER).await;
        settle(&p).await;

        let st = p.host.state().clone();
        assert!(
            st.mounted.contains(&p.mount_dir("v1")) && !st.mounted.contains(&p.mount_dir("v2")),
            "{st:?}"
        );
        assert_eq!(p.host.times("detach"), 1);
        assert_eq!(p.host.times("attach"), 2);
        assert!(record(&p, "v1").unwrap().attached && !record(&p, "v2").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_restarted_plugin_waits_out_the_idle_time_the_last_one_left() {
        let dir = tempfile::tempdir().unwrap();
        let (first, mnt) = idle(dir.path()).await;
        let host = Fake::default();
        *host.state() = first.host.state().clone();
        drop(first);
        let text = std::fs::read(dir.path().join("volumes/volumes/v.json")).unwrap();
        let r: Record = serde_json::from_slice(&text).unwrap();
        assert!(r.attached && r.mounts.is_empty(), "{r:?}");

        let p = start_keeping(dir.path(), host, RELEASE_AFTER);
        settle(&p).await;
        assert!(p.host.state().mounted.contains(&mnt) && !p.host.ran("detach"));
        tokio::time::sleep(RELEASE_AFTER + Duration::from_secs(1)).await;
        settle(&p).await;

        assert!(p.host.ran("detach") && p.host.state().mounted.is_empty());
        assert!(!record(&p, "v").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unmount_before_the_recovery_runs_still_starts_the_idle_time() {
        let dir = tempfile::tempdir().unwrap();
        let first = start_keeping(dir.path(), Fake::default(), RELEASE_AFTER);
        new_volume(&first, "v").await;
        first.mount("v", "a", &stays()).await.unwrap();
        let host = Fake::default();
        *host.state() = first.host.state().clone();
        drop(first);

        let p = start_keeping(dir.path(), host, RELEASE_AFTER);
        p.unmount("v", "a").await.unwrap();
        settle(&p).await;
        assert!(!p.host.ran("detach"));
        tokio::time::sleep(RELEASE_AFTER + Duration::from_secs(1)).await;
        settle(&p).await;

        assert!(p.host.ran("detach") && p.host.state().mounted.is_empty());
        assert!(!record(&p, "v").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_releases_the_idle_volumes_and_leaves_the_mounted_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (p, mnt) = idle(dir.path()).await;
        new_volume(&p, "w").await;
        let kept = p.mount("w", "c", &stays()).await.unwrap();
        new_volume(&p, "x").await;
        p.mount("x", "c", &stays()).await.unwrap();
        p.unmount("x", "c").await.unwrap();

        let mut releases = p.stop().await;
        while releases.join_next().await.is_some() {}

        let st = p.host.state().clone();
        assert!(!st.mounted.contains(&mnt) && st.mounted.contains(&kept), "{st:?}");
        assert_eq!(p.host.times("detach"), 2);
        assert!(!record(&p, "v").unwrap().attached && !record(&p, "x").unwrap().attached);
        assert!(record(&p, "w").unwrap().attached);
        tokio::time::sleep(RELEASE_AFTER * 2).await;
        settle(&p).await;
        assert_eq!(p.host.times("detach"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_whose_release_fails_publishes_the_volume_attached() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;
        p.host.state().fails.insert("detach".into());

        let e = p.checkpoint("v", "c1", &stays()).await.unwrap();

        assert_eq!(e["checkpoint"], "c1");
        assert!(p.host.at("detach") < p.host.at("publish"));
        assert!(p.host.at("publish") < p.host.at("checkpoint"));
        assert!(record(&p, "v").unwrap().attached);
        assert!(
            p.volume("v").unwrap().slot.lock().await.live.is_some(),
            "it is watched again"
        );
        p.host.state().fails.clear();
        tokio::time::sleep(RELEASE_AFTER).await;
        settle(&p).await;
        assert!(!record(&p, "v").unwrap().attached);
        assert!(p.host.state().served.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_crash_in_the_idle_time_leaves_the_writes_to_the_next_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let (first, _) = idle(dir.path()).await;
        assert!(
            first.host.ran("sync"),
            "the writes are flushed to the device before the crash"
        );
        let host = Fake::default();
        {
            let mut st = host.state();
            *st = first.host.state().clone();
            st.mounted.clear();
            st.served.clear();
            st.ran.clear();
        }
        drop(first);

        let p = start_keeping(dir.path(), host, RELEASE_AFTER);
        settle(&p).await;

        assert!(
            p.host.at("attach") < p.host.at("detach"),
            "{:?}",
            p.host.state().ran
        );
        let r = record(&p, "v").unwrap();
        assert!(!r.attached && r.mounts.is_empty(), "{r:?}");
    }

    /// A plugin started on `dir` with volume `v` left attached and unmounted by the last one, as
    /// a stop of `pando serve` while it attached `v` leaves it, with its device still there,
    /// whose next `held` attaches find that device held.
    async fn left_attached(dir: &Path, held: u32) -> Arc<Plugin<Fake>> {
        let first = start(dir, Fake::default());
        new_volume(&first, "v").await;
        first
            .change(&first.volume("v").unwrap(), |r| {
                r.device = Some(4099);
                r.attached = true;
            })
            .await
            .unwrap();
        let host = Fake::default();
        *host.state() = first.host.state().clone();
        host.state().held = held;
        host.state().exists.insert(4099);
        drop(first);
        start(dir, host)
    }

    #[tokio::test(start_paused = true)]
    async fn a_recovery_that_keeps_failing_backs_off_and_frees_the_volume_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let p = left_attached(dir.path(), u32::MAX).await;

        tokio::time::sleep(ATTACH_WAIT + WATCH_EVERY).await;
        let first = p.host.times("attach");
        assert!(
            (25..=32).contains(&first),
            "it tries every {WATCH_EVERY:?} for {ATTACH_WAIT:?}: {first}"
        );
        tokio::time::sleep(RECOVER_RETRY.saturating_sub(WATCH_EVERY * 2)).await;
        assert_eq!(p.host.times("attach"), first, "then it waits {RECOVER_RETRY:?}");
        let v = p.volume("v").unwrap();
        drop(
            tokio::time::timeout(Duration::from_millis(10), Arc::clone(&v.ops).lock_owned())
                .await
                .expect("the volume is free while the recovery waits"),
        );
        p.host.state().held = 0;
        tokio::time::sleep(WATCH_EVERY * 2).await;
        settle(&p).await;
        assert!(!record(&p, "v").unwrap().attached, "a later try publishes it");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_a_recovery_that_waits_to_try_again_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let p = left_attached(dir.path(), u32::MAX).await;
        tokio::time::sleep(ATTACH_WAIT + WATCH_EVERY * 2).await;
        let began = tokio::time::Instant::now();

        assert_eq!(p.wind_down(began + RELEASE_STOP_WAIT).await, 0);

        assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
        assert!(
            record(&p, "v").unwrap().attached,
            "the record lets the next start finish it"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_gives_a_release_that_does_not_finish_its_own_bound() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;
        let held = p.host.detach.write().await;
        let began = tokio::time::Instant::now();

        let left = p.wind_down(began + RELEASE_STOP_WAIT).await;

        assert_eq!(left, 1);
        assert!(p.host.ran("detach"), "the stop released the idle volume");
        assert!(began.elapsed() >= RELEASE_STOP_WAIT, "{:?}", began.elapsed());
        assert!(
            began.elapsed() < RELEASE_STOP_WAIT + Duration::from_secs(1),
            "{:?}",
            began.elapsed()
        );
        assert!(
            record(&p, "v").unwrap().attached,
            "the record lets the next start finish it"
        );
        drop(held);
        let began = tokio::time::Instant::now();
        assert_eq!(p.wind_down(began + RELEASE_STOP_WAIT).await, 0);
        assert_eq!(began.elapsed(), Duration::ZERO, "nothing under way: no wait");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn new_volumes_mounted_at_once_get_devices_of_their_own() {
        let dir = tempfile::tempdir().unwrap();
        let host = Fake {
            meet: Some(Default::default()),
            ..Fake::default()
        };
        let p = start(dir.path(), host);
        new_volume(&p, "a").await;
        new_volume(&p, "b").await;

        let mounts: Vec<_> = ["a", "b"]
            .map(|name| {
                let p = Arc::clone(&p);
                tokio::spawn(async move { p.mount(name, "c", &stays()).await })
            })
            .into_iter()
            .collect();
        for m in mounts {
            m.await.unwrap().unwrap();
        }

        let (a, b) = (record(&p, "a").unwrap(), record(&p, "b").unwrap());
        assert_ne!(a.device, b.device, "{a:?} {b:?}");
        assert_eq!(p.host.times("attach"), 2, "{:?}", p.host.state().ran);
        assert!(p.reserved.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_attach_moves_past_devices_another_process_added_first() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        p.host.state().foreign = BTreeSet::from([4096, 4097]);
        new_volume(&p, "v").await;

        p.mount("v", "c", &stays()).await.unwrap();

        let r = record(&p, "v").unwrap();
        assert_eq!(r.device, Some(4098), "{r:?}");
        assert!(r.attached);
        let ran = p.host.state().ran.clone();
        let attaches: Vec<_> = ran.iter().filter(|c| c.starts_with("attach")).collect();
        assert_eq!(attaches.len(), 3, "{ran:?}");
        assert!(
            attaches.iter().all(|c| c.ends_with("--recover=never")),
            "a new attach takes over nothing: {attaches:?}"
        );
        assert!(
            !p.host.ran("status"),
            "it never asks whether another daemon serves the device"
        );
        assert!(p.host.state().served.contains("/dev/ublkb4098"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_attach_that_finds_each_device_taken_leaves_the_volume_unattached() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        p.host.state().foreign = (4096..5000).collect();
        new_volume(&p, "v").await;

        let e = p.mount("v", "c", &stays()).await.unwrap_err();

        assert!(
            format!("{e:#}").contains(&format!("each of {DEVICE_TRIES} ublk devices was in use")),
            "{e:#}"
        );
        assert_eq!(p.host.times("attach"), DEVICE_TRIES);
        let r = record(&p, "v").unwrap();
        assert!(
            !r.attached,
            "no recovery takes over another process's device: {r:?}"
        );
        p.host.state().foreign.clear();
        p.mount("v", "c", &stays()).await.unwrap();
        assert!(record(&p, "v").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_recovery_still_takes_over_the_device_the_volume_was_attached_on() {
        let dir = tempfile::tempdir().unwrap();
        let p = left_attached(dir.path(), 0).await;
        settle(&p).await;

        let ran = p.host.state().ran.clone();
        assert!(
            ran.iter()
                .any(|c| c.starts_with("attach") && c.contains("/dev/ublkb4099 --recover=auto")),
            "{ran:?}"
        );
        assert!(!record(&p, "v").unwrap().attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_left_attached_volume_whose_device_is_gone_attaches_anew_and_moves_past_one_in_use() {
        let dir = tempfile::tempdir().unwrap();
        let first = start(dir.path(), Fake::default());
        new_volume(&first, "v").await;
        first
            .change(&first.volume("v").unwrap(), |r| {
                r.device = Some(4099);
                r.attached = true;
            })
            .await
            .unwrap();
        // As after a reboot: the device is gone, and another process adds it again first.
        let host = Fake::default();
        *host.state() = first.host.state().clone();
        host.state().foreign.insert(4099);
        drop(first);
        let p = start(dir.path(), host);
        settle(&p).await;

        let ran = p.host.state().ran.clone();
        let attaches: Vec<_> = ran.iter().filter(|c| c.starts_with("attach")).collect();
        assert_eq!(attaches.len(), 2, "{ran:?}");
        assert!(attaches[0].ends_with("/dev/ublkb4099 --recover=never"), "{ran:?}");
        assert!(attaches[1].ends_with("/dev/ublkb4096 --recover=never"), "{ran:?}");
        assert!(p.host.ran("detach --device /dev/ublkb4096"), "{ran:?}");
        let r = record(&p, "v").unwrap();
        assert!(!r.attached && r.device == Some(4096), "{r:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_attach_that_pando_serve_fails_leaves_the_volume_unattached() {
        let dir = tempfile::tempdir().unwrap();
        let p = start(dir.path(), Fake::default());
        new_volume(&p, "v").await;
        p.host.state().fails.insert("attach".into());

        p.mount("v", "c", &stays()).await.unwrap_err();

        let r = record(&p, "v").unwrap();
        assert!(!r.attached, "a failed attach leaves no device: {r:?}");
        p.host.state().fails.clear();
        p.host.state().unserved = 1;
        p.host.state().unserved_as = Some(std::io::ErrorKind::PermissionDenied);
        p.mount("v", "c", &stays()).await.unwrap_err();
        assert!(
            record(&p, "v").unwrap().attached,
            "an attach whose answer was lost may have left a device"
        );
    }

    /// The `--publish-wait` of each detach the plugin sent.
    fn publish_waits(p: &Plugin<Fake>) -> Vec<String> {
        p.host
            .state()
            .ran
            .iter()
            .filter(|c| c.starts_with("detach"))
            .filter_map(|c| c.split_once("--publish-wait ").map(|(_, w)| w.to_owned()))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_recovery_waits_minutes_for_the_publish_and_an_idle_release_waits_it_out() {
        let dir = tempfile::tempdir().unwrap();
        let p = left_attached(dir.path(), 0).await;
        settle(&p).await;
        assert!(!record(&p, "v").unwrap().attached);
        assert_eq!(
            publish_waits(&p),
            [RETRIED_PUBLISH_WAIT],
            "the recovery tries again"
        );

        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;
        tokio::time::sleep(RELEASE_AFTER).await;
        settle(&p).await;
        assert!(!record(&p, "v").unwrap().attached);
        assert_eq!(publish_waits(&p), [PUBLISH_WAIT], "nothing tries it again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_remove_of_an_attached_volume_waits_minutes_for_the_publish() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;

        p.remove("v").await.unwrap();

        assert_eq!(publish_waits(&p), [RETRIED_PUBLISH_WAIT]);
        assert!(record(&p, "v").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_of_an_idle_volume_waits_minutes_for_its_release() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;

        p.checkpoint("v", "c1", &stays()).await.unwrap();

        assert_eq!(
            publish_waits(&p),
            [RETRIED_PUBLISH_WAIT],
            "its caller tries again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_starts_releases_only_for_the_idle_volumes() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _) = idle(dir.path()).await;
        new_volume(&p, "mounted").await;
        p.mount("mounted", "c", &stays()).await.unwrap();
        new_volume(&p, "detached").await;
        let held = p.host.detach.write().await;

        let releases = p.stop().await;

        assert_eq!(releases.len(), 1, "only v is attached and mounted for no one");
        drop(held);
    }

    #[test]
    fn the_control_group_comes_from_etc_group() {
        let text = "root:x:0:\ndocker:x:998:vm100\nusers:x:100:\n";
        assert_eq!(group_in(text, "docker"), Some(998));
        assert_eq!(group_in(text, "dock"), None);
        assert_eq!(group_in("broken", "broken"), None);
    }

    #[test]
    fn a_record_without_later_fields_still_reads() {
        let r: Record = serde_json::from_str(r#"{"name":"v","store":"s","branch":"b"}"#).unwrap();
        assert!(!r.attached && r.mounts.is_empty() && r.device.is_none());
        let back: Record = serde_json::from_slice(&serde_json::to_vec(&r).unwrap()).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn the_plugin_and_its_client_parse() {
        let cli = Cli::try_parse_from(["pando", "volume-plugin", "--frontend", "fuse"]).unwrap();
        let Command::VolumePlugin(p) = cli.command else {
            panic!("not volume-plugin")
        };
        assert_eq!(p.frontend, Frontend::Fuse);
        assert_eq!(p.plugin_socket, Path::new("/run/docker/plugins/pando.sock"));
        assert_eq!(p.release_after, Duration::from_secs(30));
        let cli = Cli::try_parse_from(["pando", "volume-plugin", "--release-after", "0"]).unwrap();
        let Command::VolumePlugin(p) = cli.command else {
            panic!("not volume-plugin")
        };
        assert_eq!(p.release_after, Duration::ZERO);
        let cli = Cli::try_parse_from(["pando", "--json", "volume", "checkpoint", "v1", "c1"]).unwrap();
        assert!(cli.json);
        let Command::Volume(c) = cli.command else {
            panic!("not volume")
        };
        assert!(
            matches!(c.call, Call::Checkpoint { ref volume, ref name } if volume == "v1" && name == "c1")
        );
        assert!(Cli::try_parse_from(["pando", "volume", "delete-checkpoint", "c1"]).is_err());
    }
}
