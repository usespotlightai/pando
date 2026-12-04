//! `pando volume-plugin`: Docker's volume plugin for branches, and `pando volume`, its client.
//!
//! Docker (root) calls the plugin on `/run/docker/plugins/pando.sock`, so a user who may only
//! use Docker gets volumes backed by branches. Each volume is a branch of a store, and each
//! store has its own `pando serve`, on `<serve>/<store>.sock`: the plugin runs every command on
//! it, as any client of `pando serve` would. A mount attaches the branch there, on a ublk device
//! the plugin picks (or over FUSE where the host has no ublk), makes an ext4 file system on a new
//! empty branch, and mounts it under `<root>/mnt/<volume>`. The last unmount unmounts it, and
//! detaches it, which publishes the branch. A remove deletes the branch when the plugin made
//! it, and keeps one the store held before.
//!
//! The attaches live in `pando serve`, so a restart of the plugin leaves them as they are. A
//! restart of `pando serve` drains them and leaves their devices; the plugin checks each
//! mounted volume every few seconds and attaches it again with `--recover=auto`, which takes
//! the device over, or the FUSE mount whose connection systemd kept for the new daemon.
//!
//! Each volume has a record, `<root>/volumes/<volume>.json`, written before each step that
//! changes the host, so a plugin that restarts finds what it left: it watches each volume
//! still mounted, and publishes and detaches each volume it attached but that is no longer
//! mounted, as after a reboot.
//!
//! `pando volume` talks to the control socket, `/run/pando-volume/control.sock`, which root and
//! the group `--control-group` may use, to checkpoint a volume, delete a checkpoint or list
//! them.

mod http;
mod protocol;
mod stores;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::task::{JoinHandle, JoinSet};

use self::protocol::{Driver, Info};
use self::stores::Start;
use crate::device;
use crate::exit::{Failed, Failure};
use crate::serve::{Answered, Request};

/// The control socket of `pando volume`.
const CONTROL_SOCKET: &str = "/run/pando-volume/control.sock";
/// How long the last unmount waits for the branch to be published.
const PUBLISH_WAIT: &str = "24h";
/// How long a new device's node may take to appear.
const NODE_WAIT: Duration = Duration::from_secs(10);
/// How often the plugin checks that each mounted volume is still attached.
const WATCH_EVERY: Duration = Duration::from_secs(2);
/// How often an attach that finds the device's daemon alive tries again, `WATCH_EVERY` apart.
const ATTACH_TRIES: u32 = 30;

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
    /// to lower numbers.
    #[arg(long, default_value_t = 4096)]
    first_device: u32,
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
    /// Publishes volume VOLUME, mounted or not, and freezes it as checkpoint NAME of its
    /// store. A mounted volume's file system is synced first; the checkpoint holds what it
    /// held then, as a crash would leave it.
    Checkpoint { volume: String, name: String },
    /// Deletes checkpoint NAME of a store.
    DeleteCheckpoint {
        #[arg(long)]
        store: String,
        name: String,
    },
    /// Lists the checkpoints of a store.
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
    /// The callers it is mounted for.
    #[serde(default)]
    mounts: BTreeSet<String>,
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

/// A volume while the plugin runs: its record, gone once removed, and its attach.
#[derive(Debug, Default)]
struct Slot {
    record: Option<Record>,
    live: Option<Live>,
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

/// The plugin: its directories and the volumes.
#[derive(Debug)]
struct Plugin {
    me: Weak<Plugin>,
    args: PluginArgs,
    fuse: bool,
    slots: std::sync::Mutex<BTreeMap<String, Arc<AsyncMutex<Slot>>>>,
    /// The records as last written, read by `Get` and `List` without waiting for a volume.
    records: std::sync::Mutex<BTreeMap<String, Record>>,
    /// The detaches that the last unmounts started, waited for at the end.
    releases: std::sync::Mutex<JoinSet<()>>,
}

/// Runs the plugin until SIGTERM or SIGINT; then it answers the requests under way, waits for
/// the detaches it started, and exits. The attaches stay with `pando serve`.
pub(crate) async fn plugin(mut args: PluginArgs) -> Result<ExitCode> {
    std::fs::create_dir_all(&args.root).with_context(|| format!("create {}", args.root.display()))?;
    std::fs::set_permissions(&args.root, std::fs::Permissions::from_mode(0o700))?;
    args.root = std::fs::canonicalize(&args.root)?;
    for sub in ["volumes", "state", "mnt", "fuse"] {
        std::fs::create_dir_all(args.root.join(sub))?;
    }
    let fuse = match args.frontend {
        Frontend::Fuse => true,
        Frontend::Ublk => false,
        Frontend::Auto => !Path::new("/dev/ublk-control").exists(),
    };
    let p = Arc::new_cyclic(|me| Plugin {
        me: Weak::clone(me),
        args,
        fuse,
        slots: std::sync::Mutex::default(),
        records: std::sync::Mutex::default(),
        releases: std::sync::Mutex::default(),
    });
    let recovering = p.load()?;
    for (guard, record) in recovering {
        let p = Arc::clone(&p);
        tokio::spawn(async move { p.recover(guard, record).await });
    }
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
        move |r| {
            let d = Arc::clone(&d);
            async move { protocol::docker(&*d, r).await }
        },
        until(stopped.clone()),
    ));
    let c = Arc::clone(&p);
    let control = tokio::spawn(http::serve(
        control,
        move |r| {
            let c = Arc::clone(&c);
            async move { protocol::control(&*c, r).await }
        },
        until(stopped),
    ));
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    device::notify("STOPPING=1");
    stop.send_replace(true);
    let _ = docker.await;
    let _ = control.await;
    let _ = std::fs::remove_file(&p.args.plugin_socket);
    let _ = std::fs::remove_file(&p.args.control);
    let mut releases = std::mem::take(&mut *p.releases.lock().unwrap_or_else(PoisonError::into_inner));
    if !releases.is_empty() {
        eprintln!("stopping: waiting for {} detaches", releases.len());
        tokio::select! {
            () = async { while releases.join_next().await.is_some() {} } => {}
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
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

impl Plugin {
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
    fn load(&self) -> Result<Vec<(OwnedMutexGuard<Slot>, Record)>> {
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
            let slot = Arc::new(AsyncMutex::new(Slot {
                record: Some(r.clone()),
                live: None,
            }));
            if r.attached
                && let Ok(guard) = Arc::clone(&slot).try_lock_owned()
            {
                recovering.push((guard, r.clone()));
            }
            self.slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(r.name.clone(), slot);
            self.records
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(r.name.clone(), r);
        }
        Ok(recovering)
    }

    /// Picks up a volume that was attached when the last plugin stopped: watches it while its
    /// file system is still mounted, or else publishes and detaches it.
    async fn recover(&self, mut s: OwnedMutexGuard<Slot>, r: Record) {
        if is_mountpoint(&self.mount_dir(&r.name)) {
            s.live = Some(self.watch(&r));
            return;
        }
        if let Err(e) = self.release(&mut s).await {
            eprintln!("volume {}: publish what the last plugin left: {e:#}", r.name);
        }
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

    fn slot(&self, name: &str) -> Result<Arc<AsyncMutex<Slot>>> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
            .with_context(|| format!("no volume {name}"))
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
            match req.next().await? {
                Answered::Out(l) => {
                    events.push(serde_json::from_str(&l).with_context(|| format!("pando answered {l:?}"))?);
                }
                Answered::Err(l) => eprintln!("{tag}: {l}"),
                Answered::Exit(0) => return Ok(events),
                Answered::Exit(code) => return Err(failed(code, &events, args)),
            }
        }
    }

    async fn send(&self, store: &str, args: &[&OsStr]) -> Result<Request> {
        let socket = self.serve_socket(store)?;
        let argv: Vec<OsString> = ["pando", "--json"]
            .into_iter()
            .map(OsStr::new)
            .chain(args.iter().copied())
            .map(OsStr::to_os_string)
            .collect();
        Request::send(&socket, Path::new("/"), &argv)
            .await
            .with_context(|| format!("store {store}: is pando-serve@{store}.service running?"))
    }

    /// Whether `store` holds branch `name`.
    async fn branch_exists(&self, store: &str, name: &str) -> Result<bool> {
        let refs = self.run(store, store, &["refs".as_ref()]).await?;
        Ok(refs.iter().any(|e| e["event"] == "ref" && e["branch"] == name))
    }

    /// The ublk device of `r`: the one it was attached on while it may still be there, else
    /// the lowest one from `--first-device` that neither the host nor another volume uses.
    fn device_for(&self, r: &Record) -> u32 {
        if let Some(id) = r.device
            && (r.attached || !ublk_exists(id))
        {
            return id;
        }
        let taken: BTreeSet<u32> = self
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|o| o.name != r.name)
            .filter_map(|o| o.device)
            .collect();
        (self.args.first_device..u32::MAX)
            .find(|id| !taken.contains(id) && !ublk_exists(*id))
            .unwrap_or(self.args.first_device)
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

    /// Attaches the branch of `r` in its `pando serve`; returns once its device serves. It takes
    /// over a ublk device that a daemon left, or a FUSE mount whose connection systemd kept, and
    /// fails with [`Failure::InUse`] while a live daemon serves the ublk device already. The FUSE
    /// directory is never looked into, since a mount no daemon serves yet would hold the look
    /// until one does.
    async fn attach(&self, r: &Record) -> Result<()> {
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
            "--recover=auto".as_ref(),
        ];
        let tag = format!("volume {}", r.name);
        let mut req = self.send(&r.store, &args).await?;
        let mut events = Vec::new();
        loop {
            match req.next().await? {
                Answered::Out(l) => {
                    let v: Value =
                        serde_json::from_str(&l).with_context(|| format!("pando answered {l:?}"))?;
                    if v["event"] == "attached" {
                        return Ok(());
                    }
                    events.push(v);
                }
                Answered::Err(l) => eprintln!("{tag}: {l}"),
                Answered::Exit(code) => {
                    return Err(failed(code, &events, &args)).with_context(|| format!("attach {}", r.branch));
                }
            }
        }
    }

    /// Attaches `r` unless a live daemon serves it already, as `pando status` finds it. An
    /// attach that finds the device's daemon still alive, as for a while after it was killed,
    /// tries again.
    async fn ensure_attached(&self, r: &Record) -> Result<()> {
        let mut tries = 0;
        loop {
            if self.serving(r).await {
                return Ok(());
            }
            match self.attach(r).await {
                Err(e) if Failure::of(&e) == Failure::InUse && tries < ATTACH_TRIES => {
                    tries += 1;
                    tokio::time::sleep(WATCH_EVERY).await;
                }
                other => return other,
            }
        }
    }

    /// Whether a live daemon serves `r`, as `pando status` finds it.
    async fn serving(&self, r: &Record) -> bool {
        let Ok([how, at]) = self.served(r) else {
            return false;
        };
        let Ok(mut req) = self
            .send(&r.store, &["status".as_ref(), how.as_os_str(), at.as_os_str()])
            .await
        else {
            return false;
        };
        let mut status = false;
        loop {
            match req.next().await {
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
    /// it, as after that daemon restarted.
    fn watch(&self, r: &Record) -> Live {
        let busy = Arc::new(AsyncMutex::new(()));
        let watch = {
            let me = self.me.upgrade();
            let r = r.clone();
            let busy = Arc::clone(&busy);
            tokio::spawn(async move {
                let Some(me) = me else { return };
                let mut said = String::new();
                loop {
                    tokio::time::sleep(WATCH_EVERY).await;
                    let _busy = busy.lock().await;
                    if me.serving(&r).await {
                        said.clear();
                        continue;
                    }
                    match me.attach(&r).await {
                        Ok(()) => {
                            eprintln!("volume {}: attached again", r.name);
                            said.clear();
                        }
                        Err(e) => {
                            let now = format!("volume {}: attach again: {e:#}", r.name);
                            if now != said {
                                eprintln!("{now}");
                                said = now;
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
            let lo = loop_device_of(&self.fuse_dir(&r.name).join("disk.img"))?;
            return lo.with_context(|| format!("no loop device serves volume {}", r.name));
        }
        Ok(PathBuf::from(format!(
            "/dev/ublkb{}",
            r.device.context("a ublk volume needs its device")?
        )))
    }

    /// Attaches the volume of `s` and mounts its file system, making one first if the volume
    /// is new.
    async fn bring_up(&self, s: &mut Slot) -> Result<()> {
        let mut r = s.record.clone().context("the volume was removed")?;
        if s.live.is_none() {
            r.fuse = self.fuse;
            if !r.fuse {
                r.device = Some(self.device_for(&r));
            }
            r.attached = true;
            self.save(&r)?;
            s.record = Some(r.clone());
            self.ensure_attached(&r).await?;
            s.live = Some(self.watch(&r));
        }
        let mnt = self.mount_dir(&r.name);
        if is_mountpoint(&mnt) {
            return Ok(());
        }
        let mounted = async {
            let dev = self.block_device(&r)?;
            appeared(&dev, NODE_WAIT).await?;
            if !has_ext4(&dev).await? {
                if !r.format {
                    bail!(
                        "branch {} holds no ext4 file system; create the volume with -o size=… for an empty one",
                        r.branch
                    );
                }
                tool("mkfs.ext4", &["-q".as_ref(), "-F".as_ref(), dev.as_os_str()]).await?;
            }
            if r.format {
                r.format = false;
                self.save(&r)?;
                s.record = Some(r.clone());
            }
            std::fs::create_dir_all(&mnt)?;
            tool(
                "mount",
                &["-t".as_ref(), "ext4".as_ref(), dev.as_os_str(), mnt.as_os_str()],
            )
            .await
        }
        .await;
        if let Err(e) = mounted {
            if let Err(re) = self.release(s).await {
                eprintln!("volume {}: {re:#}", r.name);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Unmounts the volume of `s` and detaches it, which publishes its branch, attaching it
    /// first when no daemon serves it, as after a reboot, so the writes the host holds reach
    /// the store. Clears `attached` once the store has every write.
    async fn release(&self, s: &mut Slot) -> Result<()> {
        let mut r = s.record.clone().context("the volume was removed")?;
        let mnt = self.mount_dir(&r.name);
        if is_mountpoint(&mnt) {
            tool("umount", &[mnt.as_os_str()]).await?;
        }
        if let Some(live) = s.live.take() {
            live.end().await;
        }
        if !r.fuse && r.device.is_none() {
            r.device = Some(self.device_for(&r));
            self.save(&r)?;
        }
        self.ensure_attached(&r).await?;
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
                PUBLISH_WAIT.as_ref(),
            ],
        )
        .await
        .with_context(|| format!("detach volume {}", r.name))?;
        r.attached = false;
        r.mounts.clear();
        self.save(&r)?;
        s.record = Some(r);
        Ok(())
    }
}

impl Driver for Plugin {
    async fn create(&self, name: &str, opts: &BTreeMap<String, String>) -> Result<()> {
        stores::valid("volume", name)?;
        let o = stores::create_options(name, opts)?;
        let slot = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(slots.entry(name.to_owned()).or_default())
        };
        let mut s = slot.lock().await;
        if let Some(r) = &s.record {
            if r.store == o.store && r.branch == o.branch {
                return Ok(());
            }
            bail!(
                "volume {name} is there already, as branch {} of store {}",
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
                    "store {} has no branch {}: say where it starts with -o from=<branch>, \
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
            mounts: BTreeSet::new(),
        };
        self.save(&r)?;
        s.record = Some(r);
        Ok(())
    }

    async fn remove(&self, name: &str) -> Result<()> {
        let slot = self.slot(name)?;
        let mut s = slot.lock().await;
        let r = s.record.clone().with_context(|| format!("no volume {name}"))?;
        if r.mounts.is_empty() && s.live.is_none() && r.attached {
            self.release(&mut s).await?;
        }
        let r = s.record.clone().with_context(|| format!("no volume {name}"))?;
        if !r.mounts.is_empty() || s.live.is_some() || r.attached {
            return Err(crate::exit::InUse(format!(
                "volume {name} is mounted, or its branch is still being published; try again"
            ))
            .into());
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
        s.record = None;
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        Ok(())
    }

    async fn mount(&self, name: &str, id: &str) -> Result<PathBuf> {
        let slot = self.slot(name)?;
        let mut s = slot.lock().await;
        self.bring_up(&mut s).await?;
        let mut r = s.record.clone().context("the volume was removed")?;
        r.mounts.insert(id.to_owned());
        self.save(&r)?;
        s.record = Some(r);
        Ok(self.mount_dir(name))
    }

    async fn unmount(&self, name: &str, id: &str) -> Result<()> {
        let slot = self.slot(name)?;
        let mut s = slot.lock_owned().await;
        let mut r = s.record.clone().with_context(|| format!("no volume {name}"))?;
        r.mounts.remove(id);
        self.save(&r)?;
        let last = r.mounts.is_empty() && s.live.is_some();
        s.record = Some(r);
        if last {
            let me = self.me.upgrade().context("the plugin is stopping")?;
            let name = name.to_owned();
            self.releases
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .spawn(async move {
                    if let Err(e) = me.release(&mut s).await {
                        eprintln!("volume {name}: {e:#}");
                    }
                });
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

    async fn checkpoint(&self, volume: &str, checkpoint: &str) -> Result<Value> {
        stores::valid("checkpoint", checkpoint)?;
        let slot = self.slot(volume)?;
        let mut s = slot.lock().await;
        let r = s.record.clone().with_context(|| format!("no volume {volume}"))?;
        let tag = format!("volume {volume}");
        if s.live.is_some() {
            let mnt = self.mount_dir(volume);
            if is_mountpoint(&mnt) {
                tool("sync", &["-f".as_ref(), mnt.as_os_str()]).await?;
            }
            let [how, at] = self.served(&r)?;
            self.run(
                &r.store,
                &tag,
                &["publish".as_ref(), how.as_os_str(), at.as_os_str()],
            )
            .await?;
        } else if r.attached {
            self.release(&mut s).await?;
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

impl Plugin {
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

/// The error of a command that exited with `code`: the message of its `error` event, and the
/// kind its exit status gives.
fn failed(code: u8, events: &[Value], args: &[&OsStr]) -> anyhow::Error {
    let message = events
        .iter()
        .rev()
        .find(|e| e["event"] == "error")
        .and_then(|e| e["message"].as_str())
        .map_or_else(
            || {
                let cmd: Vec<_> = args.iter().map(|a| a.to_string_lossy()).collect();
                format!("pando {} exited with {code}", cmd.join(" "))
            },
            str::to_owned,
        );
    Failed {
        failure: Failure::from_code(code),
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

/// Whether ublk device `id` is on this host, as sysfs says from the moment it is added.
fn ublk_exists(id: u32) -> bool {
    Path::new(&format!("/sys/class/ublk-char/ublkc{id}")).exists()
        || Path::new(&format!("/dev/ublkc{id}")).exists()
        || Path::new(&format!("/dev/ublkb{id}")).exists()
}

/// Runs `program` with `args`; fails with what it printed when it fails.
async fn tool(program: &str, args: &[&OsStr]) -> Result<()> {
    let out = tokio::process::Command::new(program)
        .args(args)
        .output()
        .await
        .with_context(|| format!("run {program}"))?;
    if !out.status.success() {
        bail!(
            "{program} {}: {}",
            args.iter()
                .map(|a| a.to_string_lossy())
                .collect::<Vec<_>>()
                .join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

/// Waits at most `wait` for the node of block device `dev`, which the host's device manager
/// may make only after the device serves.
async fn appeared(dev: &Path, wait: Duration) -> Result<()> {
    let until = tokio::time::Instant::now() + wait;
    loop {
        match tokio::fs::metadata(dev).await {
            Ok(m) if m.file_type().is_block_device() => return Ok(()),
            Ok(_) => bail!("{} is not a block device", dev.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => {
                return Err(e).with_context(|| format!("{} did not appear within {wait:?}", dev.display()));
            }
        }
    }
}

/// Whether block device `dev` holds an ext4 (or ext2/3) superblock.
async fn has_ext4(dev: &Path) -> Result<bool> {
    let mut f = tokio::fs::File::open(dev)
        .await
        .with_context(|| format!("open {}", dev.display()))?;
    f.seek(std::io::SeekFrom::Start(1024 + 56)).await?;
    let mut magic = [0u8; 2];
    f.read_exact(&mut magic).await?;
    Ok(magic == [0x53, 0xef])
}

/// Whether a file system is mounted at `p`, as this process's mount table says.
fn is_mountpoint(p: &Path) -> bool {
    std::fs::read_to_string("/proc/self/mountinfo").is_ok_and(|t| mounted_in(&t, p))
}

fn mounted_in(mountinfo: &str, p: &Path) -> bool {
    let want = p.as_os_str().to_string_lossy();
    mountinfo
        .lines()
        .any(|l| l.split(' ').nth(4).is_some_and(|m| unescape(m) == want))
}

/// A mount table field with its octal escapes (`\040` for a space) undone.
fn unescape(field: &str) -> String {
    let b = field.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let code = b
            .get(i + 1..i + 4)
            .filter(|_| b[i] == b'\\')
            .and_then(|o| std::str::from_utf8(o).ok())
            .and_then(|o| u8::from_str_radix(o, 8).ok());
        if let Some(c) = code {
            out.push(c);
            i += 4;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The loop device bound to `file`, from sysfs.
fn loop_device_of(file: &Path) -> Result<Option<PathBuf>> {
    let want = file.as_os_str().to_string_lossy().into_owned();
    for e in std::fs::read_dir("/sys/block")? {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        if !name.starts_with("loop") {
            continue;
        }
        if let Ok(b) = std::fs::read_to_string(e.path().join("loop/backing_file"))
            && b.trim_end() == want
        {
            return Ok(Some(PathBuf::from(format!("/dev/{name}"))));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    #[test]
    fn the_mount_table_names_mount_points_with_escapes() {
        let table = "36 35 98:0 / /mnt/a\\040b rw,noatime - ext4 /dev/ublkb4096 rw\n\
                     37 35 98:1 / /var/lib/pando-volume/mnt/v1 rw - ext4 /dev/ublkb4097 rw\n";
        assert!(mounted_in(table, Path::new("/mnt/a b")));
        assert!(mounted_in(table, Path::new("/var/lib/pando-volume/mnt/v1")));
        assert!(!mounted_in(table, Path::new("/var/lib/pando-volume/mnt")));
        assert_eq!(unescape("a\\134b\\0"), "a\\b\\0");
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
