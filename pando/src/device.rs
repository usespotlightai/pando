//! The `attach`, `resize` and `detach` commands: a branch served as a block device, either a
//! ublk device or, with `--fuse`, a loop device over a file in a FUSE mount. An attach listens
//! on a control socket, `/run/pando/ublkbN.sock` or `/run/pando/fuse-<hash of the mount>.sock`,
//! that `resize` asks to grow it and `status` asks how it stands. A request is one line:
//! `grow <bytes>`, answered with `ok <bytes>` or `error <why>`, or `status`, answered with
//! `ok <device>\t<branch>\t<upload lag in ms>\t<state>\t<generation>\t<bytes not uploaded>\t<cache
//! bytes>\t<why uploads stopped>`; a daemon of an earlier release answers with the first four
//! fields only. `publish` publishes what the branch holds while the device keeps serving, and
//! is answered with `ok` once the store has every write the daemon acknowledged before it, or
//! with `error <why>`; other requests are answered meanwhile. The daemon of a FUSE mount also
//! takes `detach` and `detach force`, and answers `ok` once the branch is published.
//!
//! On SIGTERM or SIGINT an attach drains: it publishes what the branch holds, for at most
//! `--drain-wait`, and exits with [`TRY_AGAIN`] without stopping the device. The kernel holds a
//! ublk device's I/O until `attach --recover` takes it over. A daemon that systemd started with
//! a notify socket keeps each FUSE mount's connection in systemd's file descriptor store, as
//! `fuse-<hash of the mount>`, so the mount outlives the daemon until `attach --fuse --recover`
//! serves it again, and the kernel sends that daemon the requests the last one left unanswered.
//! Without the store a FUSE mount ends with its daemon, and the next `attach` of the branch on
//! this host publishes the writes it left.
//!
//! A ublk device that no daemon serves and that holds no I/O, added but never started or
//! stopped but never deleted, as a daemon stopped mid-start or a detach cut off after its stop
//! leaves it, has nothing to take over. `attach --recover=auto` deletes it, once it is at least 30 s
//! old and no process holds its character device, and adds a new one: such a
//! device never served a request, or its daemon took every request before the stop, so the
//! writes are in the branch's state, never in the device. A device whose daemon died with I/O
//! held (quiesced) is only ever taken over.

use std::path::PathBuf;
use std::time::Duration;

use clap::{ArgAction, Args, ValueEnum};

/// The exit status of a command that left its work to finish later: an attach that drained
/// and left its device to the next daemon, or a `detach` whose `--publish-wait` ran out while
/// the daemon still held the device, which a later `detach` waits for again.
pub(crate) const TRY_AGAIN: u8 = 75;

/// The error of a `detach` whose `--publish-wait` ran out; it exits with [`TRY_AGAIN`].
#[derive(Debug)]
pub(crate) struct StillPublishing(pub(crate) String);

impl std::fmt::Display for StillPublishing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StillPublishing {}

/// How long a new block device's node may take to appear: the host's device manager makes it
/// only after the device serves, and on a `/dev` that a container fills it may lag the device
/// by a while.
pub(crate) const NODE_WAIT: Duration = Duration::from_secs(10);

/// Waits at most `wait` for the node of block device `dev`.
pub(crate) async fn appeared(dev: &std::path::Path, wait: Duration) -> anyhow::Result<()> {
    use std::os::unix::fs::FileTypeExt;

    use anyhow::Context;
    let until = tokio::time::Instant::now() + wait;
    loop {
        match tokio::fs::metadata(dev).await {
            Ok(m) if m.file_type().is_block_device() => return Ok(()),
            Ok(_) => anyhow::bail!("{} is not a block device", dev.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if tokio::time::Instant::now() >= until {
                    anyhow::bail!("no node for {} after {wait:?}", dev.display());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => return Err(e).with_context(|| format!("look for {}", dev.display())),
        }
    }
}

/// How an attach ended.
#[derive(Debug)]
pub(crate) enum Ended {
    /// `detach` stopped the device and the branch is published.
    Detached,
    /// A signal drained the daemon; the device waits for the next one.
    Drained(Held),
    /// A signal drained the daemon but it could not commit the writes locally; they are in the
    /// journal, and the device waits for the next daemon to replay it.
    DrainFailed(anyhow::Error, Held),
}

/// The device of a drained daemon, held open until the process exits: closing it while its
/// queues still run would hand their file descriptor to whatever opens next.
#[derive(Debug)]
pub(crate) struct Held {
    #[cfg(target_os = "linux")]
    _frontend: Served,
}

/// The frontend a daemon serves its branch through.
#[cfg(target_os = "linux")]
#[derive(Debug)]
#[expect(
    dead_code,
    reason = "a drained daemon only holds its frontend open until the process exits"
)]
enum Served {
    Ublk(pando_linux::Frontend),
    Fuse(std::sync::Arc<pando_linux::FuseFrontend>),
}

/// When `attach` takes over a device whose daemon died, or a FUSE mount whose connection
/// systemd kept for this daemon.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Recover {
    /// Add a new device or mount.
    Never,
    /// Take over the device or mount; fail if there is none, the device serves no I/O, or its
    /// daemon lives.
    Always,
    /// Take over the device or mount if it is there, as after a crash or a drain; add a new one
    /// if it is not, as after a reboot, or in place of a device that serves no I/O and that no
    /// daemon holds, as one stopped mid-start leaves. Fail if the device's daemon lives.
    Auto,
}

/// How `attach` serves a branch.
#[derive(Args, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is an independent command-line flag"
)]
pub(crate) struct AttachArgs {
    pub(crate) name: String,
    /// The ublk device to serve the branch as, /dev/ublkbN.
    #[arg(long, required_unless_present = "fuse", conflicts_with = "fuse")]
    pub(crate) device: Option<PathBuf>,
    /// Serve the branch as the file disk.img in a FUSE mount at this directory, bound to a
    /// free loop device, for a kernel without ublk. The attach prints the loop device; make
    /// and mount the file system on it. Works without --dm and --images; unmount it, then
    /// `detach --fuse` publishes the branch. A signal syncs the file system and publishes;
    /// the mount ends with the daemon unless systemd keeps its connection for the next one,
    /// which `--recover` takes over, so unmount first elsewhere.
    #[arg(long)]
    pub(crate) fuse: Option<PathBuf>,
    /// Mount through this device-mapper device, /dev/mapper/<NAME>, over the ublk device.
    #[expect(
        rustdoc::invalid_html_tags,
        reason = "the comment is the help text, where <...> marks a placeholder"
    )]
    #[arg(long)]
    pub(crate) dm: Option<String>,
    /// Once the branch is local, copy it to an image in this directory and switch the
    /// device-mapper device to it. Needs --dm.
    #[arg(long)]
    pub(crate) images: Option<PathBuf>,
    /// The directory of the branches' local state: journals and upload state.
    #[arg(long, default_value = "/data/state")]
    pub(crate) state: PathBuf,
    /// Start the image as a clone of this host's base image of the root the branch opened at.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub(crate) share_bases: bool,
    /// Upload chunks whose 4 KiB blocks are in the base image as recipes of those blocks.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub(crate) dedup: bool,
    /// Keep uploaded chunks on this host, and take blocks from them in later runs.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub(crate) learn: bool,
    /// Snapshot the image this often and upload its changes during the run (0s: never).
    #[arg(long, value_parser = crate::parse_duration, default_value = "15s")]
    pub(crate) snapshot: Duration,
    /// Also snapshot once this many bytes were written since the last snapshot (0: never).
    #[arg(long, default_value_t = 64 << 20)]
    pub(crate) snapshot_bytes: u64,
    /// Also snapshot once writes came and none came for this long (0s: never).
    #[arg(long, value_parser = crate::parse_duration, default_value = "0s")]
    pub(crate) snapshot_idle: Duration,
    /// Snapshots read the written chunks from the image instead of cloning them when they hold
    /// at most this many bytes; they need an era device (0: always clone).
    #[arg(long, default_value_t = 0)]
    pub(crate) snapshot_copy_max: u64,
    /// Parallel fetches for the recording of earlier first reads (0: none).
    #[arg(long, default_value_t = 32)]
    pub(crate) prefetch: usize,
    /// Also fetch the metadata of an ext4 file system on the branch with the --prefetch fetches.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub(crate) metadata: bool,
    /// Record this mount's first reads for the next mount.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub(crate) record: bool,
    /// After the first reads, fetch every chunk with this many parallel fetches (0: none).
    #[arg(long, default_value_t = 0)]
    pub(crate) hydrate: usize,
    /// Take over a device whose daemon died, or a FUSE mount whose connection systemd kept, with
    /// the requests it had in flight. `--recover` alone is `always`.
    #[arg(long, value_enum, default_value_t = Recover::Never, num_args = 0..=1, default_missing_value = "always", require_equals = true)]
    pub(crate) recover: Recover,
    /// On SIGTERM or SIGINT, how long to wait for the store to hold every write acknowledged
    /// so far before the daemon exits; the writes stay on this host either way.
    #[arg(long, value_parser = crate::parse_duration, default_value = "60s")]
    pub(crate) drain_wait: Duration,
    /// Hardware queues of a new ublk device, or threads that read FUSE requests, one thread
    /// each.
    #[arg(long, default_value_t = 2)]
    pub(crate) queues: u16,
    /// Cap the page cache's dirty data on the device the file system sits on at this many
    /// bytes, so writes reach the branch while it runs and a detach has little left to take;
    /// writers wait at the cap (0: the kernel's limits).
    #[arg(long, default_value_t = 0)]
    pub(crate) dirty_limit: u64,
    /// How flushes reach the store's write log: `behind` acknowledges a flush once it is
    /// durable on this host and logs it moments later; `strict` acknowledges it only once the
    /// log in the store has it (not with --images); `off` leaves it to the next upload.
    #[arg(long, value_enum, default_value_t = Log::Behind)]
    pub(crate) log: Log,
    /// How long a read, write or strict flush of the device waits on the store before it
    /// fails with EIO, so no process hangs while the store is unreachable (0: for good).
    #[arg(long, value_parser = crate::parse_duration, default_value = "30s")]
    pub(crate) store_wait: Duration,
}

/// How `attach` logs flushes; see [`pando_engine::LogMode`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Log {
    Off,
    Behind,
    Strict,
}

impl From<Log> for pando_engine::LogMode {
    fn from(l: Log) -> Self {
        match l {
            Log::Off => pando_engine::LogMode::Off,
            Log::Behind => pando_engine::LogMode::Behind,
            Log::Strict => pando_engine::LogMode::Strict,
        }
    }
}

/// Which device `detach` stops.
#[derive(Args, Debug)]
pub(crate) struct DetachArgs {
    /// The ublk device the branch is served as, /dev/ublkbN.
    #[arg(long, required_unless_present = "fuse", conflicts_with = "fuse")]
    pub(crate) device: Option<PathBuf>,
    /// The FUSE mount directory the branch is served in (`attach --fuse`). The daemon lets go
    /// of its loop device, unmounts and publishes.
    #[arg(long, conflicts_with = "dm")]
    pub(crate) fuse: Option<PathBuf>,
    /// The device-mapper device over it, removed first.
    #[arg(long)]
    pub(crate) dm: Option<String>,
    /// Stop the device even while a file system on it is mounted or a program holds it open.
    /// The file system loses the writes it has not flushed.
    #[arg(long)]
    pub(crate) force: bool,
    /// How long to wait for the daemon to publish the branch and let go of the device.
    #[arg(long, value_parser = crate::parse_duration, default_value = "30m")]
    pub(crate) publish_wait: Duration,
}

/// Which attached branches `status` reports on: one, or every one on this host.
#[derive(Args, Debug)]
pub(crate) struct StatusArgs {
    /// The ublk device the branch is served as, /dev/ublkbN.
    #[arg(long, conflicts_with = "fuse")]
    pub(crate) device: Option<PathBuf>,
    /// The FUSE mount directory the branch is served in (`attach --fuse`).
    #[arg(long)]
    pub(crate) fuse: Option<PathBuf>,
}

/// Which attached branch `publish` publishes.
#[derive(Args, Debug)]
pub(crate) struct PublishArgs {
    /// The ublk device the branch is served as, /dev/ublkbN.
    #[arg(long, required_unless_present = "fuse", conflicts_with = "fuse")]
    pub(crate) device: Option<PathBuf>,
    /// The FUSE mount directory the branch is served in (`attach --fuse`).
    #[arg(long)]
    pub(crate) fuse: Option<PathBuf>,
}

/// Which attached branch `resize` grows, and to what size.
#[derive(Args, Debug)]
pub(crate) struct ResizeArgs {
    /// The ublk device the branch is served as, /dev/ublkbN.
    #[arg(long, required_unless_present = "fuse", conflicts_with = "fuse")]
    pub(crate) device: Option<PathBuf>,
    /// The FUSE mount directory the branch is served in (`attach --fuse`).
    #[arg(long)]
    pub(crate) fuse: Option<PathBuf>,
    /// The new size: bytes, or a number with K, M, G or T (powers of 1024). Branches only grow.
    #[arg(value_parser = crate::parse_size)]
    pub(crate) size: u64,
}

#[cfg(target_os = "linux")]
pub(crate) use linux::{
    attach, check_host, detach, forget_lost_fuse, notify, publish, resize, status, supported,
};

#[cfg(not(target_os = "linux"))]
pub(crate) async fn attach(
    _: &pando_engine::Ports,
    _: std::sync::Arc<pando_engine::Cache>,
    _: AttachArgs,
    _: String,
    _: &crate::Out,
) -> anyhow::Result<Ended> {
    anyhow::bail!("attach needs Linux")
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn detach(_: DetachArgs, _: &crate::Out) -> anyhow::Result<()> {
    anyhow::bail!("detach needs Linux")
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn supported(_: &AttachArgs) -> anyhow::Result<()> {
    Err(crate::exit::Unsupported("attach needs Linux".into()).into())
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn check_host(out: &crate::Out) -> anyhow::Result<()> {
    out.result(
        "attach needs Linux",
        serde_json::json!({"event": "check", "check": "linux", "ok": false, "fix": "run pando on Linux"}),
    );
    Err(crate::exit::Unsupported("attach needs Linux".into()).into())
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn resize(_: ResizeArgs, _: &crate::Out) -> anyhow::Result<()> {
    anyhow::bail!("resize needs Linux")
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn status(_: StatusArgs, _: &crate::Out) -> anyhow::Result<()> {
    anyhow::bail!("status needs Linux")
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn publish(_: PublishArgs, _: &crate::Out) -> anyhow::Result<()> {
    anyhow::bail!("publish needs Linux")
}

/// Tells a service manager how the daemon stands; systemd's notify protocol exists only on
/// Linux.
#[cfg(not(target_os = "linux"))]
pub(crate) fn notify(_: &str) {}

/// Closes the FUSE connections systemd passed to this daemon whose mounts are gone; there are
/// none off Linux.
#[cfg(not(target_os = "linux"))]
pub(crate) fn forget_lost_fuse() -> anyhow::Result<Vec<String>> {
    Ok(Vec::new())
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs::Permissions;
    use std::io::ErrorKind;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use anyhow::{Context, Result, bail};
    use pando_engine::ports::DeviceSwitch;
    use pando_engine::{AttachOptions, Attachment, Cache, Ports, Volume};
    use pando_format::Hash;
    use pando_linux::{Daemon, DmSwitch, Frontend, FrontendOptions, FuseFrontend, FuseOptions};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::unix::OwnedWriteHalf;
    use tokio::net::{UnixListener, UnixStream};
    use tokio::runtime::Handle;
    use tokio::signal::unix::{Signal, SignalKind, signal};
    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use serde_json::json;

    use super::{
        AttachArgs, DetachArgs, Ended, PublishArgs, Recover, ResizeArgs, Served, StatusArgs, StillPublishing,
    };
    use crate::exit::{InUse, Unsupported};
    use crate::{Out, millis};

    const CONTROL_DIR: &str = "/run/pando";
    /// How long a daemon waits for the request of a client that connected.
    const REQUEST_WAIT: Duration = Duration::from_secs(5);
    /// How far uploads may fall behind the flushes before the daemon reports it degraded.
    const LAGGING: Duration = Duration::from_secs(60);
    /// How far behind uploads may be once the daemon reports them caught up: flushes that come
    /// every few seconds keep the lag above zero even while uploads keep up.
    const CAUGHT_UP: Duration = Duration::from_secs(10);
    const LAG_CHECK: Duration = Duration::from_secs(5);

    /// Serves branch `a.name` until `detach` stops its device, then publishes it, or until a
    /// signal drains it. `store` names the store, so chunks learned from one store never serve
    /// another. Output goes to `out`; only an attach that runs as its own process tells
    /// systemd how it stands.
    pub(crate) async fn attach(
        ports: &Ports,
        cache: Arc<Cache>,
        a: AttachArgs,
        store: String,
        out: &Out,
    ) -> Result<Ended> {
        if let Some(dir) = a.fuse.clone() {
            return attach_fuse(ports, cache, a, dir, store, out).await;
        }
        let device = a.device.clone().context("attach needs --device or --fuse")?;
        let id = pando_linux::device_id(&device)?;
        if a.images.is_some() && a.dm.is_none() {
            bail!("--images needs --dm");
        }
        let recover = takes_over(&a, id, &device, out).await?;
        let t0 = Instant::now();
        let switch: Arc<dyn DeviceSwitch> = Arc::new(DmSwitch::new());
        let opts = options(&a, &store, recover);
        let att = Arc::new(
            Attachment::open(ports, Some(Arc::clone(&switch)), cache, &a.state, &a.name, opts).await?,
        );
        let fopts = FrontendOptions {
            queues: a.queues,
            recover,
        };
        let mut fe = match Frontend::start(Handle::current(), Arc::clone(att.volume()), id, fopts).await {
            Ok(fe) => fe,
            Err(e) => {
                if let Err(fe) = finish(att, &a.name, out).await {
                    out.err(format!("{fe:#}"));
                }
                if !recover && e.kind() == ErrorKind::AlreadyExists {
                    return Err(taken(&device).into());
                }
                return Err(e).with_context(|| format!("start {}", device.display()));
            }
        };
        clear_publish_error(id, out);
        if let Err(e) = node_for(&Kernel, &device, recover).await {
            if let Err(ae) = fe.abort().await {
                out.err(format!("stop {}: {ae}", device.display()));
            }
            if let Err(fe) = finish(att, &a.name, out).await {
                out.err(format!("{fe:#}"));
            }
            return Err(e);
        }
        if let Some(dm) = a.dm.as_deref().filter(|_| !recover)
            && let Err(e) = switch.create(dm, &device, att.volume().size()).await
        {
            if let Err(ae) = fe.abort().await {
                out.err(format!("stop {}: {ae}", device.display()));
            }
            if let Err(fe) = finish(att, &a.name, out).await {
                out.err(format!("{fe:#}"));
            }
            return Err(e).with_context(|| format!("device-mapper {dm} over {}", device.display()));
        }
        let mounted =
            a.dm.as_deref()
                .map_or_else(|| device.clone(), pando_linux::mapper_path);
        limit_dirty(&mounted, a.dirty_limit, out).await;
        attached(out, &a, &att, &device, &mounted, recover, t0.elapsed());
        let mut signals = Signals::new()?;
        if out.is_stdio() {
            notify("READY=1");
        }
        let (stop, stopping) = watch::channel(false);
        let control = control(&att, &Front::Ublk(id), &a.name, stopping, None, out);
        let background = (!att.rejoined()).then(|| {
            tokio::spawn(warm(
                Arc::clone(&att),
                a.name.clone(),
                a.images.is_some(),
                out.clone(),
            ))
        });
        let uploads = watch_uploads(&att, &a.name, out);
        let drained = tokio::select! {
            r = fe.stopped() => {
                if let Err(e) = r {
                    out.err(format!("{}: {e}", device.display()));
                }
                false
            }
            () = signals.next() => true,
        };
        wind_down(uploads, &stop, background, control, &Front::Ublk(id)).await;
        if drained {
            if out.is_stdio() {
                notify("STOPPING=1");
            }
            let drained = drain(&att, &a.name, a.drain_wait, &mut signals, "attach --recover", out).await;
            let held = super::Held {
                _frontend: Served::Ublk(fe),
            };
            return Ok(match drained {
                Ok(()) => Ended::Drained(held),
                Err(e) => Ended::DrainFailed(e, held),
            });
        }
        finish_for_detach(att, &a.name, id, out).await?;
        drop(fe);
        Ok(Ended::Detached)
    }

    /// Reports that ublk device `device` serves branch `a.name`, mounted through `mounted`.
    fn attached(
        out: &Out,
        a: &AttachArgs,
        att: &Attachment,
        device: &Path,
        mounted: &Path,
        recovered: bool,
        took: Duration,
    ) {
        out.result(
            format!(
                "attached {} as {} in {took:.1?}{}",
                a.name,
                device.display(),
                if att.rejoined() {
                    ", rejoined its image"
                } else {
                    ""
                }
            ),
            json!({
                "event": "attached",
                "branch": a.name,
                "device": device,
                "dm": a.dm.as_ref().map(|_| mounted),
                "block_device": mounted,
                "generation": att.volume().generation(),
                "rejoined": att.rejoined(),
                "recovered": recovered,
                "took_ms": millis(took),
            }),
        );
    }

    /// Reports that the loop device of the FUSE mount at `dir` serves branch `name`.
    fn attached_fuse(
        out: &Out,
        name: &str,
        att: &Attachment,
        dir: &Path,
        fe: &FuseFrontend,
        recovered: bool,
        took: Duration,
    ) {
        out.result(
            format!(
                "attached {name} as {} in {took:.1?}: {}, {}",
                fe.device().display(),
                fe.file().display(),
                if fe.direct_io() {
                    "direct I/O"
                } else {
                    "buffered: the loop device refused direct I/O"
                }
            ),
            json!({
                "event": "attached",
                "branch": name,
                "device": fe.device(),
                "fuse": dir,
                "file": fe.file(),
                "block_device": fe.device(),
                "direct_io": fe.direct_io(),
                "generation": att.volume().generation(),
                "rejoined": att.rejoined(),
                "recovered": recovered,
                "took_ms": millis(took),
            }),
        );
    }

    /// Serves branch `a.name` as a file in the FUSE mount at `dir`, bound to a loop device,
    /// until `detach --fuse` or an unmount ends the mount, then publishes it; or until a signal
    /// drains it.
    async fn attach_fuse(
        ports: &Ports,
        cache: Arc<Cache>,
        a: AttachArgs,
        dir: PathBuf,
        store: String,
        out: &Out,
    ) -> Result<Ended> {
        if a.dm.is_some() || a.images.is_some() {
            bail!("--fuse serves the branch without device-mapper; leave out --dm and --images");
        }
        let key = fuse_key(&dir);
        let kept = (a.recover != Recover::Never)
            .then(|| pando_linux::fd_store::take(&key))
            .flatten();
        if a.recover == Recover::Always && kept.is_none() {
            bail!(
                "no FUSE connection of {} was kept for this daemon; a mount is kept only by a \
                 daemon systemd started with a notify socket and a file descriptor store",
                dir.display()
            );
        }
        let t0 = Instant::now();
        let switch: Arc<dyn DeviceSwitch> = Arc::new(DmSwitch::new());
        let opts = options(&a, &store, false);
        let att = Arc::new(Attachment::open(ports, Some(switch), cache, &a.state, &a.name, opts).await?);
        let (fe, recovered) = match fuse_frontend(&a, &att, &dir, &key, kept, out).await {
            Ok((fe, recovered)) => (Arc::new(fe), recovered),
            Err(e) => {
                if let Err(fe) = finish(att, &a.name, out).await {
                    out.err(format!("{fe:#}"));
                }
                return Err(e).with_context(|| format!("serve {} over FUSE", dir.display()));
            }
        };
        limit_dirty(fe.device(), a.dirty_limit, out).await;
        attached_fuse(out, &a.name, &att, &dir, &fe, recovered, t0.elapsed());
        let mut signals = Signals::new()?;
        if out.is_stdio() {
            notify("READY=1");
        }
        let front = Front::Fuse(dir.clone(), Arc::clone(&fe));
        let (stop, stopping) = watch::channel(false);
        let waiting = Waiting::default();
        let control = control(&att, &front, &a.name, stopping, Some(Arc::clone(&waiting)), out);
        let background = (!att.rejoined())
            .then(|| tokio::spawn(warm(Arc::clone(&att), a.name.clone(), false, out.clone())));
        let uploads = watch_uploads(&att, &a.name, out);
        let drained = tokio::select! {
            r = fe.stopped() => {
                if let Err(e) = r {
                    out.err(format!("{}: {e}", dir.display()));
                }
                false
            }
            () = signals.next() => true,
        };
        if drained {
            sync_users(&fe, a.drain_wait, out).await;
        }
        wind_down(uploads, &stop, background, control, &front).await;
        drop(front);
        if drained {
            if out.is_stdio() {
                notify("STOPPING=1");
            }
            let drained = drain(&att, &a.name, a.drain_wait, &mut signals, "attach", out).await;
            let held = super::Held {
                _frontend: Served::Fuse(fe),
            };
            return Ok(match drained {
                Ok(()) => Ended::Drained(held),
                Err(e) => Ended::DrainFailed(e, held),
            });
        }
        drop(fe);
        if let Err(e) = pando_linux::fd_store::forget(&key) {
            out.err(format!(
                "close the kept FUSE connection of {}: {e}",
                dir.display()
            ));
        }
        let finished = finish(att, &a.name, out).await;
        let waiter = waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut w) = waiter {
            let reply = match &finished {
                Ok(()) => "ok\n".to_owned(),
                Err(e) => format!("error {}\n", one_line(&format!("{e:#}"))),
            };
            if let Err(e) = w.write_all(reply.as_bytes()).await {
                out.err(format!("answer the detach of {}: {e}", a.name));
            }
        }
        finished?;
        Ok(Ended::Detached)
    }

    /// The frontend of the FUSE mount at `dir`, and whether it serves a mount an earlier daemon
    /// left: over connection `kept` when given and the mount is still there, else a new mount,
    /// whose connection systemd keeps as `key` when this daemon has a notify socket.
    async fn fuse_frontend(
        a: &AttachArgs,
        att: &Attachment,
        dir: &Path,
        key: &str,
        kept: Option<std::os::fd::OwnedFd>,
        out: &Out,
    ) -> std::io::Result<(FuseFrontend, bool)> {
        let fopts = FuseOptions { threads: a.queues };
        let vol = Arc::clone(att.volume());
        if let Some(fd) = kept {
            match FuseFrontend::adopt(Handle::current(), Arc::clone(&vol), dir, fd, fopts).await {
                Ok(adopted) => {
                    if let Err(e) = &adopted.resend {
                        out.err(format!(
                            "{}: the kernel refused to send the requests the last daemon left \
                             unanswered again, so they never end ({e}); this needs Linux 6.9 or later",
                            dir.display()
                        ));
                    }
                    return Ok((adopted.frontend, true));
                }
                Err(e) if e.kind() == ErrorKind::NotFound && a.recover == Recover::Auto => {
                    out.line(format!("{e}: mounting it again"));
                    if let Err(e) = pando_linux::fd_store::forget(key) {
                        out.err(format!(
                            "close the kept FUSE connection of {}: {e}",
                            dir.display()
                        ));
                    }
                }
                Err(e) => return Err(e),
            }
        }
        let fe = FuseFrontend::start(Handle::current(), vol, dir, fopts).await?;
        if let Err(e) = pando_linux::fd_store::keep(key, fe.connection()) {
            out.err(format!(
                "{}: systemd does not keep the FUSE connection, so the mount ends with this daemon: {e}",
                dir.display()
            ));
        }
        Ok((fe, false))
    }

    /// Stops the tasks an attach ran beside its frontend once the frontend stopped or a signal
    /// came: the upload watch, the warming and the control socket of `front`.
    async fn wind_down(
        uploads: JoinHandle<()>,
        stop: &watch::Sender<bool>,
        background: Option<JoinHandle<()>>,
        control: Option<JoinHandle<()>>,
        front: &Front,
    ) {
        uploads.abort();
        stop.send_replace(true);
        if let Some(b) = background {
            b.abort();
            let _ = b.await;
        }
        if let Some(c) = control {
            let _ = c.await;
            let _ = std::fs::remove_file(front.control_path());
        }
    }

    /// Reports why the uploads of branch `name` stopped, once they stop for good.
    fn watch_uploads(att: &Attachment, name: &str, out: &Out) -> JoinHandle<()> {
        let (v, name, out) = (Arc::clone(att.volume()), name.to_owned(), out.clone());
        tokio::spawn(async move { watch_lag(&v, &name, &out).await })
    }

    /// Reports when the uploads of branch `name` fall more than [`LAGGING`] behind its flushes,
    /// as they do while the store is unreachable, and when they catch up; when upload passes
    /// fail, at the first failure and each time the failures in a row double, and when a pass
    /// succeeds again; and when the cache's disk fills and has room again. Returns once the
    /// uploads stop for good.
    async fn watch_lag(v: &Volume, name: &str, out: &Out) {
        let (mut lagging, mut full) = (false, false);
        let (mut run, mut told) = (0, 0);
        loop {
            tokio::select! {
                e = v.upload_stopped() => {
                    out.err(format!("uploads of {name} stopped: {e}"));
                    out.event(json!({
                        "event": "state",
                        "branch": name,
                        "state": "uploads-stopped",
                        "upload_lag_ms": millis(v.upload_lag()),
                        "error": e.to_string(),
                    }));
                    return;
                }
                () = tokio::time::sleep(LAG_CHECK) => {}
            }
            let failures = v.upload_failures();
            let ended = told > 0 && failures.as_ref().is_none_or(|f| f.run != run);
            if ended {
                out.line(format!(
                    "an upload pass of {name} succeeded after {told} or more failed"
                ));
                told = 0;
            }
            if let Some(f) = failures
                && (f.run != run || f.passes >= told * 2)
            {
                let (n, why) = (f.passes, &f.last);
                out.err(if n == 1 {
                    format!("an upload pass of {name} failed, and is retried: {why}")
                } else {
                    format!("{n} upload passes of {name} failed in a row, and are retried; the last failed with: {why}")
                });
                (run, told) = (f.run, n);
            }
            let lag = v.upload_lag();
            let was = (lagging, full);
            if !lagging && lag >= LAGGING {
                lagging = true;
                out.err(format!(
                    "uploads of {name} are {lag:.0?} behind the flushes: the writes since are on this host only"
                ));
            } else if lagging && lag < CAUGHT_UP {
                lagging = false;
                out.line(format!("uploads of {name} caught up"));
            }
            if v.disk_full().await != full {
                full = !full;
                if full {
                    out.err(format!(
                        "the cache's disk is full: writes to {name} fail with ENOSPC until it has room; flushes go on"
                    ));
                } else {
                    out.line(format!("the cache's disk has room again: writes to {name} go on"));
                }
            }
            if was != (lagging, full) {
                let state = match (lagging, full) {
                    (_, true) => "disk-full",
                    (true, false) => "lagging",
                    (false, false) => "serving",
                };
                out.event(json!({
                    "event": "state",
                    "branch": name,
                    "state": state,
                    "upload_lag_ms": millis(lag),
                }));
            }
            if out.is_stdio() && was != (lagging, full) {
                notify(&match (lagging, full) {
                    (_, true) => "STATUS=degraded: the cache's disk is full".to_owned(),
                    (true, false) => format!("STATUS=degraded: uploads {lag:.0?} behind"),
                    (false, false) => "STATUS=serving".to_owned(),
                });
            }
        }
    }

    /// Publishes the branch as [`finish`] does, and leaves an error for the `detach` that
    /// waits for the daemon of device `id`.
    async fn finish_for_detach(att: Arc<Attachment>, name: &str, id: u32, out: &Out) -> Result<()> {
        let r = finish(att, name, out).await;
        if let Err(e) = &r {
            leave_publish_error(id, e, out);
        }
        r
    }

    /// Where, in `dir`, the daemon of ublk device `id` leaves why it could not publish its
    /// branch, for the `detach` that waits for it.
    fn publish_error(dir: &Path, id: u32) -> PathBuf {
        dir.join(format!("ublk{id}.publish-error"))
    }

    /// Removes the publish error an earlier daemon of device `id` left, once this daemon
    /// started the device, so that a device another process added keeps its daemon's.
    fn clear_publish_error(id: u32, out: &Out) {
        let p = publish_error(Path::new(CONTROL_DIR), id);
        match std::fs::remove_file(&p) {
            Err(e) if e.kind() != ErrorKind::NotFound => out.err(format!("remove {}: {e}", p.display())),
            _ => {}
        }
    }

    /// Leaves `e` for the `detach` that waits for the daemon of device `id`.
    fn leave_publish_error(id: u32, e: &anyhow::Error, out: &Out) {
        let p = publish_error(Path::new(CONTROL_DIR), id);
        if let Err(we) =
            std::fs::create_dir_all(CONTROL_DIR).and_then(|()| std::fs::write(&p, format!("{e:#}")))
        {
            out.err(format!("{}: {we}", p.display()));
        }
    }

    /// Fails with the error the daemon of ublk device `id` left in `dir`, once it let go of
    /// the device.
    fn published(dir: &Path, id: u32, device: &Path) -> Result<()> {
        let p = publish_error(dir, id);
        match std::fs::read_to_string(&p) {
            Ok(e) => {
                let _ = std::fs::remove_file(&p);
                bail!(
                    "the daemon of {} did not publish its branch: {e}",
                    device.display()
                )
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e).with_context(|| format!("read {}", p.display())),
        }
    }

    /// The frontend a daemon serves, as its control socket knows it.
    #[derive(Clone, Debug)]
    enum Front {
        Ublk(u32),
        Fuse(PathBuf, Arc<FuseFrontend>),
    }

    impl Front {
        /// What the daemon serves: its ublk device, or its FUSE mount directory.
        fn served(&self) -> PathBuf {
            match self {
                Front::Ublk(id) => PathBuf::from(format!("/dev/ublkb{id}")),
                Front::Fuse(dir, _) => dir.clone(),
            }
        }

        /// The control socket of the daemon.
        fn control_path(&self) -> PathBuf {
            match self {
                Front::Ublk(id) => control_path(*id),
                Front::Fuse(dir, _) => fuse_control_path(dir),
            }
        }

        /// Makes the device see the volume's new size `size`.
        async fn resize(&self, size: u64) -> std::io::Result<()> {
            match self {
                Front::Ublk(id) => pando_linux::resize(*id, size).await,
                Front::Fuse(_, fe) => fe.resize().await,
            }
        }
    }

    /// Where a `detach` of a FUSE mount waits for the daemon's answer.
    type Waiting = Arc<std::sync::Mutex<Option<OwnedWriteHalf>>>;

    /// Serves the control socket of `front` until `stopping`, or until a `detach` of a FUSE
    /// mount leaves its connection in `waiting`; `None` when it cannot listen.
    fn control(
        att: &Arc<Attachment>,
        front: &Front,
        name: &str,
        stopping: watch::Receiver<bool>,
        waiting: Option<Waiting>,
        out: &Out,
    ) -> Option<JoinHandle<()>> {
        let path = front.control_path();
        match listen(&path) {
            Ok(l) => Some(tokio::spawn(serve(
                l,
                Arc::clone(att),
                front.clone(),
                name.to_owned(),
                stopping,
                waiting,
                out.clone(),
            ))),
            Err(e) => {
                let off = if waiting.is_some() {
                    "resize and `detach --fuse` are off; let go of the loop device and unmount the directory to detach"
                } else {
                    "resize is off"
                };
                out.err(format!("{}: {off}: {e}", path.display()));
                None
            }
        }
    }

    /// The kernel's ublk devices, as an attach finds them and frees a stale one and a detach
    /// finds whether to stop one; a fake in tests.
    trait Devices: Sync {
        /// What serves device `id`.
        fn daemon(&self, id: u32) -> impl Future<Output = std::io::Result<Daemon>> + Send;
        /// Deletes stopped device `id` once no daemon holds it; see [`pando_linux::remove_stale`].
        fn remove_stale(&self, id: u32) -> impl Future<Output = std::io::Result<()>> + Send;
        /// Where daemons leave why they could not publish, for the detach that waits for them.
        fn control_dir(&self) -> &Path;
        /// Waits at most `wait` for the node of block device `dev`.
        fn appeared(&self, dev: &Path, wait: Duration) -> impl Future<Output = Result<()>> + Send;
    }

    /// The devices of this host's kernel.
    struct Kernel;

    impl Devices for Kernel {
        fn daemon(&self, id: u32) -> impl Future<Output = std::io::Result<Daemon>> + Send {
            pando_linux::daemon(id)
        }

        fn remove_stale(&self, id: u32) -> impl Future<Output = std::io::Result<()>> + Send {
            pando_linux::remove_stale(id)
        }

        fn control_dir(&self) -> &Path {
            Path::new(CONTROL_DIR)
        }

        fn appeared(&self, dev: &Path, wait: Duration) -> impl Future<Output = Result<()>> + Send {
            super::appeared(dev, wait)
        }
    }

    /// Waits up to [`super::NODE_WAIT`] for the node of `device`, which this attach started,
    /// unless it took the device over (`recover`): a device that was there already gets no new
    /// event, so its node may never come, and a file system may still be mounted on it, which a
    /// stop of the device would cut off.
    async fn node_for(devs: &impl Devices, device: &Path, recover: bool) -> Result<()> {
        if recover {
            return Ok(());
        }
        devs.appeared(device, super::NODE_WAIT).await
    }

    /// Whether this attach takes over ublk device `device`, number `id`, of a daemon that
    /// died; it fails while a daemon still serves the device.
    async fn takes_over(a: &AttachArgs, id: u32, device: &Path, out: &Out) -> Result<bool> {
        takes_over_on(&Kernel, a.recover, id, device, out).await
    }

    /// Whether an attach with `recover` takes over device `device`, number `id`, of `devs`. A
    /// stopped device, which no daemon serves and which holds no I/O, has nothing to take over:
    /// `auto` deletes it once no daemon holds it and attaches afresh, as when its daemon was
    /// stopped while it started the device; a daemon that holds it fails with [`InUse`]. A new
    /// attach (`never`) of a device that is there fails with [`InUse`] before it opens the
    /// branch: another process added it.
    async fn takes_over_on(
        devs: &impl Devices,
        recover: Recover,
        id: u32,
        device: &Path,
        out: &Out,
    ) -> Result<bool> {
        let state = devs
            .daemon(id)
            .await
            .with_context(|| format!("state of {}", device.display()))?;
        match (state, recover) {
            (Daemon::NoDevice, Recover::Never | Recover::Auto) => return Ok(false),
            (_, Recover::Never) => return Err(taken(device).into()),
            (Daemon::Stopped, Recover::Auto) => {
                free_stale(devs, id, device, out).await?;
                return Ok(false);
            }
            (Daemon::Stopped, _) => bail!(
                "{} serves no I/O, so there is nothing to take over: it was added but not started, \
                 or stopped but not deleted; `attach --recover=auto` deletes it and attaches afresh",
                device.display()
            ),
            _ => {}
        }
        dead_daemon(devs, id, device).await?;
        Ok(true)
    }

    /// The failure of an attach that adds `device` while it is there already: another process
    /// added it, so it is no device of this attach's to take over or delete.
    fn taken(device: &Path) -> InUse {
        InUse(format!(
            "{} is there already: another process added it; attach on a free device",
            device.display()
        ))
    }

    /// Deletes stopped device `device`, number `id`, of `devs`, for a new attach; [`InUse`]
    /// while a daemon may still hold it. It tells why the daemon that a cut-off detach stopped
    /// could not publish, if it left that: this attach publishes what it left.
    async fn free_stale(devs: &impl Devices, id: u32, device: &Path, out: &Out) -> Result<()> {
        match devs.remove_stale(id).await {
            Ok(()) => {
                if let Ok(e) = std::fs::read_to_string(publish_error(devs.control_dir(), id)) {
                    out.err(format!(
                        "{}: the daemon that served it last could not publish its branch: {}; this \
                         attach publishes what it left",
                        device.display(),
                        e.trim_end()
                    ));
                }
                out.err(format!(
                    "{}: deleted the stopped device no daemon held; this attach publishes what the branch state holds",
                    device.display()
                ));
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::ResourceBusy => Err(InUse(format!(
                "{} is stopped but not free yet: {e}; attach again once it lets go",
                device.display()
            ))
            .into()),
            Err(e) => Err(e).with_context(|| format!("delete stopped {}", device.display())),
        }
    }

    /// How `a` asks for the branch to be served. `store` names the store, so chunks learned
    /// from one store never serve another.
    fn options(a: &AttachArgs, store: &str, rejoin: bool) -> AttachOptions {
        let learned = a
            .images
            .as_ref()
            .filter(|_| a.learn)
            .map(|d| d.join("learned").join(Hash::of(store.as_bytes()).short()));
        AttachOptions {
            images: a.images.clone(),
            device: a.dm.clone(),
            share_bases: a.share_bases,
            dedup: a.dedup,
            learned,
            snapshot_every: a.snapshot,
            snapshot_bytes: a.snapshot_bytes,
            snapshot_idle: a.snapshot_idle,
            snapshot_copy_max: a.snapshot_copy_max,
            prefetch: a.prefetch,
            record: a.record,
            metadata: a.metadata,
            hydrate: a.hydrate,
            rejoin,
            log: a.log.into(),
            store_wait: Some(a.store_wait),
        }
    }

    /// SIGTERM and SIGINT.
    struct Signals {
        term: Signal,
        int: Signal,
    }

    impl Signals {
        fn new() -> Result<Signals> {
            Ok(Signals {
                term: signal(SignalKind::terminate()).context("listen for SIGTERM")?,
                int: signal(SignalKind::interrupt()).context("listen for SIGINT")?,
            })
        }

        async fn next(&mut self) {
            tokio::select! {
                _ = self.term.recv() => {}
                _ = self.int.recv() => {}
            }
        }
    }

    /// Publishes what the branch holds while the device serves, for at most `wait` or until a
    /// second signal, then makes every write acknowledged so far durable on this host.
    async fn drain(
        att: &Attachment,
        name: &str,
        wait: Duration,
        signals: &mut Signals,
        publisher: &str,
        out: &Out,
    ) -> Result<()> {
        let t0 = Instant::now();
        out.line(format!("draining {name}: publishing for at most {wait:.0?}"));
        let published = tokio::select! {
            r = tokio::time::timeout(wait, att.drain()) => match r {
                Ok(Ok(())) => true,
                Ok(Err(e)) => {
                    out.err(format!("drain {name}: {e:#}"));
                    false
                }
                Err(_) => false,
            },
            () = signals.next() => false,
        };
        att.volume()
            .flush()
            .await
            .with_context(|| format!("drain {name}: commit the writes locally"))?;
        out.event(json!({
            "event": "drained",
            "branch": name,
            "published": published,
            "took_ms": millis(t0.elapsed()),
        }));
        if published {
            out.line(format!(
                "drained {name} in {:.1?}: the store holds every write acknowledged before the signal",
                t0.elapsed()
            ));
        } else {
            out.line(format!(
                "drained {name} in {:.1?}: the writes are on this host; `{publisher}` publishes them",
                t0.elapsed()
            ));
        }
        Ok(())
    }

    /// Tells systemd, when it started this daemon with `Type=notify`, how the daemon stands.
    pub(crate) fn notify(state: &str) {
        if let Some(to) = std::env::var_os("NOTIFY_SOCKET")
            && let Err(e) = notify_to(&to, state)
        {
            eprintln!("tell systemd {state}: {e}");
        }
    }

    /// Sends `state` to the systemd notify socket `to`: a path, or an abstract name after `@`.
    fn notify_to(to: &std::ffi::OsStr, state: &str) -> std::io::Result<()> {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::net::{SocketAddr, UnixDatagram};
        let addr = match to.as_bytes().strip_prefix(b"@") {
            Some(name) => SocketAddr::from_abstract_name(name)?,
            None => SocketAddr::from_pathname(to)?,
        };
        UnixDatagram::unbound()?.send_to_addr(state.as_bytes(), &addr)?;
        Ok(())
    }

    /// Caps the dirty page cache of device `mounted` at `bytes`, unless it is 0. A failure
    /// leaves the kernel's limits in force.
    async fn limit_dirty(mounted: &Path, bytes: u64, out: &Out) {
        if bytes == 0 {
            return;
        }
        if let Err(e) = pando_linux::limit_dirty(mounted, bytes).await {
            out.err(format!("{}: the dirty limit is off: {e}", mounted.display()));
        }
    }

    /// Warms `att`, then, with `hand_off`, moves its device to a local image.
    async fn warm(att: Arc<Attachment>, name: String, hand_off: bool, out: Out) {
        match att.warm().await {
            Ok(w) => out.line(format!("warmed {name}: {w:?}")),
            Err(e) => return out.err(format!("warm {name}: {e}")),
        }
        if hand_off {
            match att.hand_off().await {
                Ok(h) => out.line(format!("handed {name} off: {h:?}")),
                Err(e) => out.err(format!("handoff {name}: {e}")),
            }
        }
    }

    /// The control socket of the daemon that serves ublk device `id`.
    fn control_path(id: u32) -> PathBuf {
        Path::new(CONTROL_DIR).join(format!("ublkb{id}.sock"))
    }

    /// Writes out the file systems on a FUSE attach's loop device before a signal ends the
    /// daemon, which ends the FUSE mount under them.
    async fn sync_users(fe: &FuseFrontend, wait: Duration, out: &Out) {
        match tokio::time::timeout(wait, fe.sync_users()).await {
            Ok(Ok(n)) => out.line(format!("synced {n} file systems on {}", fe.device().display())),
            Ok(Err(e)) => out.err(format!("sync the file systems on {}: {e}", fe.device().display())),
            Err(_) => out.err(format!(
                "sync the file systems on {}: not done in {wait:?}",
                fe.device().display()
            )),
        }
    }

    /// The control socket of the daemon that serves a branch in the FUSE mount at `dir`, the
    /// same for every spelling of the path.
    fn fuse_control_path(dir: &Path) -> PathBuf {
        Path::new(CONTROL_DIR).join(format!("{}.sock", fuse_key(dir)))
    }

    /// Closes each FUSE connection systemd passed to this daemon whose mount is gone, as after
    /// an unmount while no daemon ran, and asks systemd to close its copy, so systemd keeps no
    /// connection that no attach can take over; their names.
    pub(crate) fn forget_lost_fuse() -> Result<Vec<String>> {
        let passed = pando_linux::fd_store::names();
        if passed.is_empty() {
            return Ok(Vec::new());
        }
        let mounted = pando_linux::fuse_mounts().context("list the FUSE mounts")?;
        let lost = lost_fuse(&passed, &mounted);
        for name in &lost {
            while pando_linux::fd_store::take(name).is_some() {}
            pando_linux::fd_store::forget(name)
                .with_context(|| format!("ask systemd to close the FUSE connection {name}"))?;
        }
        Ok(lost)
    }

    /// The names among `passed` of FUSE connections whose mount is not among `mounted`.
    fn lost_fuse(passed: &[String], mounted: &[PathBuf]) -> Vec<String> {
        let live: std::collections::BTreeSet<String> = mounted.iter().map(|m| fuse_key(m)).collect();
        passed
            .iter()
            .filter(|n| n.starts_with("fuse-") && !live.contains(*n))
            .cloned()
            .collect()
    }

    /// The name of the FUSE mount at `dir`, `fuse-<hash>`, the same for every spelling of the
    /// path.
    fn fuse_key(dir: &Path) -> String {
        let dir: PathBuf = dir.components().collect();
        format!("fuse-{}", Hash::of(dir.as_os_str().as_encoded_bytes()).short())
    }

    /// Listens on control socket `p`, in a directory only root may enter.
    fn listen(p: &Path) -> std::io::Result<UnixListener> {
        std::fs::create_dir_all(CONTROL_DIR)?;
        std::fs::set_permissions(CONTROL_DIR, Permissions::from_mode(0o700))?;
        match std::fs::remove_file(p) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let l = UnixListener::bind(p)?;
        std::fs::set_permissions(p, Permissions::from_mode(0o600))?;
        Ok(l)
    }

    /// Answers requests on `l` one at a time until `stop`, or until a `detach` leaves its
    /// connection in `waiting`. A request in progress finishes first, so a grow never stops
    /// between suspending the device and resuming it. A `publish` goes on beside the next
    /// requests, and every one has finished when this returns, so the attachment is free again.
    async fn serve(
        l: UnixListener,
        att: Arc<Attachment>,
        front: Front,
        name: String,
        mut stop: watch::Receiver<bool>,
        waiting: Option<Waiting>,
        out: Out,
    ) {
        let mut publishes = tokio::task::JoinSet::new();
        loop {
            let conn = tokio::select! {
                _ = stop.wait_for(|s| *s) => break,
                c = l.accept() => c,
            };
            match conn {
                Ok((c, _)) => match answer(c, &att, &front, &name, waiting.as_ref(), &out).await {
                    Ok(Answered::Detaching) => break,
                    Ok(Answered::Done) => {}
                    Ok(Answered::Publish(w)) => {
                        publishes.spawn(answer_publish(Arc::clone(&att), name.clone(), w, out.clone()));
                    }
                    Err(e) => out.err(format!("control {name}: {e:#}")),
                },
                Err(e) => {
                    let p = front.control_path();
                    out.err(format!("{}: {e}; resize is off", p.display()));
                    break;
                }
            }
            while publishes.try_join_next().is_some() {}
        }
        while publishes.join_next().await.is_some() {}
    }

    /// What became of a request on the control socket.
    enum Answered {
        /// It was answered.
        Done,
        /// A `detach` of a FUSE mount now waits in `waiting` for the branch to be published.
        Detaching,
        /// A `publish` waits for its answer on this connection.
        Publish(OwnedWriteHalf),
    }

    /// Publishes what the branch `name` holds and answers the `publish` request on `w`.
    async fn answer_publish(att: Arc<Attachment>, name: String, mut w: OwnedWriteHalf, out: Out) {
        let t0 = Instant::now();
        let reply = match att.drain().await {
            Ok(()) => {
                out.line(format!("published {name} on request in {:.1?}", t0.elapsed()));
                "ok\n".to_owned()
            }
            Err(e) => format!("error {}\n", one_line(&format!("{e:#}"))),
        };
        drop(att);
        if let Err(e) = w.write_all(reply.as_bytes()).await {
            out.err(format!("answer the publish of {name}: {e}"));
        }
    }

    /// Answers one request, or leaves it to the caller as [`Answered`] says.
    async fn answer(
        conn: UnixStream,
        att: &Attachment,
        front: &Front,
        name: &str,
        waiting: Option<&Waiting>,
        out: &Out,
    ) -> Result<Answered> {
        let (r, mut w) = conn.into_split();
        let mut line = String::new();
        tokio::time::timeout(REQUEST_WAIT, BufReader::new(r).read_line(&mut line))
            .await
            .context("no request")??;
        let reply = match (parse_request(&line), front, waiting) {
            (Ok(Request::Grow(size)), ..) => match att.grow(size, front.resize(size)).await {
                Ok(()) => {
                    out.line(format!("grew {name} to {size} bytes"));
                    format!("ok {size}\n")
                }
                Err(e) => format!("error {}\n", one_line(&e.to_string())),
            },
            (Ok(Request::Detach { force }), Front::Fuse(_, fe), Some(waiting)) => {
                match stop_fuse(fe, force).await {
                    Ok(()) => {
                        out.line(format!("detaching {name}: publishing it"));
                        *waiting.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(w);
                        return Ok(Answered::Detaching);
                    }
                    Err(e) => format!("error {}\n", one_line(&format!("{e:#}"))),
                }
            }
            (Ok(Request::Detach { .. }), ..) => {
                "error detach a ublk device with `detach --device`\n".to_owned()
            }
            (Ok(Request::Status), ..) => status_reply(att, front, name).await,
            (Ok(Request::Publish), ..) => return Ok(Answered::Publish(w)),
            (Err(e), ..) => format!("error {}\n", one_line(&format!("{e:#}"))),
        };
        w.write_all(reply.as_bytes()).await?;
        Ok(Answered::Done)
    }

    /// The answer to a `status` request: what `front` serves, branch `name`, its upload lag in
    /// milliseconds, its state, its writer generation, the bytes it has not uploaded, the bytes
    /// of the cache's object log, and why its uploads stopped, if they did.
    async fn status_reply(att: &Attachment, front: &Front, name: &str) -> String {
        let v = att.volume();
        let lag = v.upload_lag();
        let stopped = v.upload_error().map_or_default(|e| one_line(&e.to_string()));
        let unuploaded = v
            .unuploaded_bytes()
            .await
            .map_or_else(|_| "-".to_owned(), |n| n.to_string());
        let state = if v.upload_error().is_some() {
            "uploads-stopped"
        } else if v.disk_full().await {
            "disk-full"
        } else if lag >= LAGGING {
            "lagging"
        } else {
            "serving"
        };
        format!(
            "ok {}\t{name}\t{}\t{state}\t{}\t{unuploaded}\t{}\t{}\n",
            front.served().display(),
            lag.as_millis(),
            v.generation(),
            att.cache().log_bytes(),
            stopped.replace('\t', " "),
        )
    }

    /// How an attached branch stands, as its daemon answered `status`. A daemon of an earlier
    /// release leaves out what follows the state.
    #[derive(Debug, PartialEq, Eq)]
    struct Standing {
        served: String,
        branch: String,
        lag_ms: u64,
        state: String,
        generation: Option<u64>,
        unuploaded: Option<u64>,
        cache: Option<u64>,
        stopped: Option<String>,
    }

    impl Standing {
        fn parse(reply: &str) -> Result<Standing> {
            let fields = reply
                .strip_prefix("ok ")
                .map(|r| r.split('\t').collect::<Vec<_>>());
            let number =
                |what: &str, f: &str| -> Result<u64> { f.parse().with_context(|| format!("{what} {f:?}")) };
            match fields.as_deref() {
                Some([served, branch, lag, state, rest @ ..]) if rest.is_empty() || rest.len() == 4 => {
                    let mut st = Standing {
                        served: (*served).to_owned(),
                        branch: (*branch).to_owned(),
                        lag_ms: number("upload lag", lag)?,
                        state: (*state).to_owned(),
                        generation: None,
                        unuploaded: None,
                        cache: None,
                        stopped: None,
                    };
                    if let [generation, unuploaded, cache, stopped] = rest {
                        st.generation = Some(number("generation", generation)?);
                        st.unuploaded = match *unuploaded {
                            "-" => None,
                            n => Some(number("bytes not uploaded", n)?),
                        };
                        st.cache = Some(number("cache bytes", cache)?);
                        st.stopped = (!stopped.is_empty()).then(|| (*stopped).to_owned());
                    }
                    Ok(st)
                }
                _ => match reply.split_once(' ') {
                    Some(("error", why)) => bail!("{why}"),
                    _ => bail!("the daemon answered {reply:?}"),
                },
            }
        }

        fn human(&self) -> String {
            let lag = Duration::from_millis(self.lag_ms).as_secs_f64();
            let unuploaded = self
                .unuploaded
                .map_or_default(|n| format!("\t{} MiB not uploaded", n >> 20));
            let stopped = self.stopped.as_ref().map_or_default(|why| format!("\t{why}"));
            format!(
                "{}\t{}\t{lag:.1}s\t{}{unuploaded}{stopped}",
                self.served, self.branch, self.state
            )
        }

        fn json(&self) -> serde_json::Value {
            json!({
                "event": "status",
                "device": self.served,
                "branch": self.branch,
                "state": self.state,
                "degraded": self.state != "serving",
                "upload_lag_ms": self.lag_ms,
                "generation": self.generation,
                "unuploaded_bytes": self.unuploaded,
                "cache_bytes": self.cache,
                "error": self.stopped,
            })
        }
    }

    /// A request on the control socket.
    #[derive(Debug, PartialEq, Eq)]
    enum Request {
        Grow(u64),
        Detach { force: bool },
        Status,
        Publish,
    }

    fn parse_request(line: &str) -> Result<Request> {
        match line.trim_end().split_once(' ') {
            Some(("grow", n)) => Ok(Request::Grow(n.parse().with_context(|| format!("size {n:?}"))?)),
            Some(("detach", "force")) => Ok(Request::Detach { force: true }),
            None if line.trim_end() == "detach" => Ok(Request::Detach { force: false }),
            None if line.trim_end() == "status" => Ok(Request::Status),
            None if line.trim_end() == "publish" => Ok(Request::Publish),
            _ => bail!("unknown request {:?}", line.trim_end()),
        }
    }

    /// Lets go of the loop device of a FUSE mount and unmounts it, unless, without `force`,
    /// something still uses the loop device.
    async fn stop_fuse(fe: &FuseFrontend, force: bool) -> Result<()> {
        if !force {
            let users = pando_linux::users(fe.device(), None)
                .await
                .with_context(|| format!("users of {}", fe.device().display()))?;
            in_use(&fe.device().display().to_string(), &users)?;
        }
        fe.unmount(force)
            .await
            .with_context(|| format!("unmount {}", fe.file().display()))
    }

    fn one_line(s: &str) -> String {
        s.replace('\n', " ")
    }

    /// The control socket of the daemon that serves `device` or the FUSE mount `fuse`, and
    /// the name of what it serves.
    fn socket_of(device: Option<&Path>, fuse: Option<&Path>) -> Result<(PathBuf, PathBuf)> {
        match (device, fuse) {
            (_, Some(dir)) => Ok((fuse_control_path(dir), dir.to_owned())),
            (Some(dev), None) => Ok((control_path(pando_linux::device_id(dev)?), dev.to_owned())),
            (None, None) => bail!("name the branch's device with --device or --fuse"),
        }
    }

    /// Asks the daemon that serves `r.device` to grow its branch and the devices over it.
    pub(crate) async fn resize(r: ResizeArgs, out: &Out) -> Result<()> {
        let (p, served) = socket_of(r.device.as_deref(), r.fuse.as_deref())?;
        let conn = UnixStream::connect(&p).await.with_context(|| {
            format!(
                "connect to the daemon of {} at {}; is it attached?",
                served.display(),
                p.display()
            )
        })?;
        let (rd, mut w) = conn.into_split();
        w.write_all(format!("grow {}\n", r.size).as_bytes()).await?;
        w.shutdown().await?;
        let mut line = String::new();
        BufReader::new(rd).read_line(&mut line).await?;
        match line.trim_end().split_once(' ') {
            Some(("ok", _)) => {
                out.result(
                    format!(
                        "{} is {} bytes; grow the file system on it to use them (resize2fs for ext4)",
                        served.display(),
                        r.size
                    ),
                    json!({"event": "resized", "device": served, "size": r.size}),
                );
                Ok(())
            }
            Some(("error", why)) => bail!("resize {}: {why}", served.display()),
            _ => bail!(
                "resize {}: the daemon answered {:?}",
                served.display(),
                line.trim_end()
            ),
        }
    }

    /// Asks the daemon that serves `a.device`, or the FUSE mount `a.fuse`, to publish what its
    /// branch holds; returns once the store has every write the daemon acknowledged before the
    /// request.
    pub(crate) async fn publish(a: PublishArgs, out: &Out) -> Result<()> {
        let t0 = Instant::now();
        let (p, served) = socket_of(a.device.as_deref(), a.fuse.as_deref())?;
        let conn = UnixStream::connect(&p).await.with_context(|| {
            format!(
                "connect to the daemon of {} at {}; is it attached?",
                served.display(),
                p.display()
            )
        })?;
        let (rd, mut w) = conn.into_split();
        w.write_all(b"publish\n").await?;
        w.shutdown().await?;
        let mut line = String::new();
        let n = BufReader::new(rd).read_line(&mut line).await?;
        match line.trim_end().split_once(' ') {
            _ if n == 0 => bail!("the daemon of {} ended without answering", served.display()),
            None if line.trim_end() == "ok" => {
                let mut e = json!({"event": "published", "took_ms": millis(t0.elapsed())});
                if let Some(d) = &a.device {
                    e["device"] = json!(d);
                }
                if let Some(f) = &a.fuse {
                    e["fuse"] = json!(f);
                }
                out.result(format!("published {}", served.display()), e);
                Ok(())
            }
            Some(("error", why)) => bail!("publish {}: {why}", served.display()),
            _ => bail!(
                "publish {}: the daemon answered {:?}",
                served.display(),
                line.trim_end()
            ),
        }
    }

    /// Waits until the kernel holds the I/O of device `id` of `devs` for a new daemon. A live
    /// daemon still writes the branch, so recovery must not take it over.
    async fn dead_daemon(devs: &impl Devices, id: u32, device: &Path) -> Result<()> {
        let mut last = Daemon::Alive;
        for _ in 0..100 {
            last = devs
                .daemon(id)
                .await
                .with_context(|| format!("state of {}", device.display()))?;
            match last {
                Daemon::Dead => return Ok(()),
                Daemon::NoDevice | Daemon::Stopped => break,
                Daemon::Alive => {}
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let d = device.display();
        Err(InUse(match last {
            Daemon::NoDevice => format!("there is no {d} to take over"),
            Daemon::Stopped => format!(
                "{d} serves no I/O, so there is nothing to take over; `attach --recover=auto` deletes it \
                 and attaches afresh"
            ),
            Daemon::Alive | Daemon::Dead => format!(
                "the daemon of {d} is alive; recover only a device whose daemon died. `pando status \
                 --device {d}` asks it how it stands, and `pando detach --device {d}` stops it"
            ),
        })
        .into())
    }

    /// Publishes the branch and frees it; the device no longer writes to its image.
    async fn finish(att: Arc<Attachment>, name: &str, out: &Out) -> Result<()> {
        let t0 = Instant::now();
        let att = Arc::into_inner(att).with_context(|| format!("{name}: the attachment is still in use"))?;
        if let Some(s) = att.snapshots() {
            out.line(format!("snapshots of {name}: {s:?}"));
        }
        let cache = Arc::clone(att.cache());
        let r = att.finish().await.with_context(|| format!("publish {name}"))?;
        if let Some(e) = &r.log_open {
            out.err(format!(
                "{name}: the write log stays open, so the next open reads it: {e}"
            ));
        }
        let total = t0.elapsed();
        out.result(
            format!("published {name} in {total:.1?}: {r:?}"),
            json!({"event": "published", "branch": name, "took_ms": millis(total)}),
        );
        let c = &r.checkpoint;
        let last = c.last.unwrap_or_default();
        let s = cache.stats();
        let load = |a: &std::sync::atomic::AtomicU64| a.load(std::sync::atomic::Ordering::Relaxed);
        out.line(format!(
            "publish times {name}: total={:.4} absorb={:.4} flush={:.4} wait={:.4} pack={:.4} ref={:.4} \
             after={:.4} passes_before={} bytes_before={} passes={} bytes={} stalls={} stall={:.4} \
             fetched_bytes={}",
            total.as_secs_f64(),
            r.absorb.as_secs_f64(),
            c.flush.as_secs_f64(),
            c.wait.as_secs_f64(),
            last.pack.as_secs_f64(),
            last.publish.as_secs_f64(),
            r.after.as_secs_f64(),
            c.passes_before,
            c.bytes_before,
            c.passes,
            c.bytes,
            load(&s.stalls),
            Duration::from_nanos(load(&s.stall_nanos)).as_secs_f64(),
            load(&s.bytes_fetched),
        ));
        Ok(())
    }

    /// Stops the device of `d`. A live daemon publishes the branch before the device is
    /// deleted, so this returns once the branch is in the store, or fails with why the daemon
    /// could not publish it. A device an earlier detach stopped is only waited for again.
    pub(crate) async fn detach(d: DetachArgs, out: &Out) -> Result<()> {
        let t0 = Instant::now();
        if let Some(dir) = &d.fuse {
            detach_fuse(dir, d.force, d.publish_wait).await?;
            out.event(json!({"event": "detached", "fuse": dir, "took_ms": millis(t0.elapsed())}));
            return Ok(());
        }
        let device = d.device.clone().context("detach needs --device or --fuse")?;
        detach_ublk(&d, &device).await?;
        out.event(json!({"event": "detached", "device": device, "took_ms": millis(t0.elapsed())}));
        Ok(())
    }

    /// Asks the daemon of the FUSE mount at `dir` to let go of its loop device, unmount and
    /// publish; returns once it answers, or after `wait`.
    async fn detach_fuse(dir: &Path, force: bool, wait: Duration) -> Result<()> {
        let p = fuse_control_path(dir);
        let conn = UnixStream::connect(&p).await.with_context(|| {
            format!(
                "connect to the daemon of {} at {}; is it attached?",
                dir.display(),
                p.display()
            )
        })?;
        let (rd, mut w) = conn.into_split();
        let req = if force { "detach force\n" } else { "detach\n" };
        w.write_all(req.as_bytes()).await?;
        w.shutdown().await?;
        let mut line = String::new();
        let n = tokio::time::timeout(wait, BufReader::new(rd).read_line(&mut line))
            .await
            .map_err(|_| {
                StillPublishing(format!(
                    "the daemon of {} did not answer within {wait:?}; it may still be publishing \
                     its branch, or something still holds its loop device",
                    dir.display()
                ))
            })??;
        match line.trim_end().split_once(' ') {
            _ if n == 0 => bail!(
                "the daemon of {} ended without answering; the writes it took are on this host, \
                 and the next attach of the branch publishes them",
                dir.display()
            ),
            None if line.trim_end() == "ok" => Ok(()),
            Some(("error", why)) => bail!("detach {}: {why}", dir.display()),
            _ => bail!(
                "detach {}: the daemon answered {:?}",
                dir.display(),
                line.trim_end()
            ),
        }
    }

    /// Stops ublk device `device`, as [`detach`] does.
    async fn detach_ublk(d: &DetachArgs, device: &Path) -> Result<()> {
        let id = pando_linux::device_id(device)?;
        if stopped_already(&Kernel, id, device, d.force).await? {
            delete(id, d.publish_wait).await?;
            return published(Path::new(CONTROL_DIR), id, device);
        }
        let switch = DmSwitch::new();
        if !d.force {
            if let Some(dm) = &d.dm {
                let users = switch
                    .users(dm)
                    .await
                    .with_context(|| format!("users of /dev/mapper/{dm}"))?;
                in_use(&format!("/dev/mapper/{dm}"), &users)?;
            }
            let users = pando_linux::users(device, d.dm.as_deref())
                .await
                .with_context(|| format!("users of {}", device.display()))?;
            in_use(&device.display().to_string(), &users)?;
        }
        if let Some(dm) = &d.dm {
            if pando_linux::daemon_dead(id).await? {
                pando_linux::stop(id).await?;
                if switch.live_target(dm).await?.is_some() {
                    switch.clear_inactive(dm).await?;
                    switch.resume(dm).await?;
                }
                switch.remove(dm).await.with_context(|| format!("remove {dm}"))?;
                delete(id, d.publish_wait).await?;
                return published(Path::new(CONTROL_DIR), id, device);
            }
            switch.remove(dm).await.with_context(|| format!("remove {dm}"))?;
        }
        let lock = if d.force || pando_linux::daemon_dead(id).await? {
            None
        } else {
            pando_linux::lock(device, Duration::from_secs(10))
                .await
                .with_context(|| format!("lock {}", device.display()))?
        };
        pando_linux::stop(id).await?;
        drop(lock);
        delete(id, d.publish_wait).await?;
        published(Path::new(CONTROL_DIR), id, device)
    }

    /// Whether ublk device `device`, number `id`, of `devs` is stopped already, as a detach cut
    /// off after its stop leaves it, so a detach only waits for its daemon to publish. The kernel
    /// tells, not the block node, which may appear only a while after the device serves. A
    /// device a daemon serves, or whose daemon died, is stopped by the detach, which checks its
    /// users and locks it through its node: unless `force`, it waits up to [`super::NODE_WAIT`]
    /// for the node.
    async fn stopped_already(devs: &impl Devices, id: u32, device: &Path, force: bool) -> Result<bool> {
        let state = devs
            .daemon(id)
            .await
            .with_context(|| format!("state of {}", device.display()))?;
        match state {
            Daemon::Stopped => Ok(true),
            Daemon::Alive | Daemon::Dead if !force => {
                devs.appeared(device, super::NODE_WAIT)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:#}; `detach --force` stops it"))?;
                Ok(false)
            }
            Daemon::Alive | Daemon::Dead | Daemon::NoDevice => Ok(false),
        }
    }

    /// Deletes stopped ublk device `id` as [`pando_linux::delete`] does; [`StillPublishing`]
    /// when its daemon still holds it after `publish_wait`.
    async fn delete(id: u32, publish_wait: Duration) -> Result<()> {
        pando_linux::delete(id, publish_wait).await.map_err(|e| {
            if e.kind() == ErrorKind::TimedOut {
                StillPublishing(e.to_string()).into()
            } else {
                anyhow::Error::new(e)
            }
        })
    }

    /// Reports how the branches attached on this host stand: `s.device` or `s.fuse`, or every
    /// daemon with a control socket, asked all at once. Each line is the device or mount, the
    /// branch, how far its uploads are behind its flushes, and its state: `serving`, `lagging`
    /// once uploads are a minute behind, `disk-full`, or `uploads-stopped`. A socket found in
    /// the scan with no daemon behind it, which a killed daemon leaves, is skipped; a daemon
    /// that is there but does not answer fails the command, as does one named that is not there.
    pub(crate) async fn status(s: StatusArgs, out: &Out) -> Result<()> {
        let scanned = s.device.is_none() && s.fuse.is_none();
        let sockets = if scanned {
            control_sockets()?
        } else {
            vec![socket_of(s.device.as_deref(), s.fuse.as_deref())?]
        };
        let mut asks = tokio::task::JoinSet::new();
        for (i, (p, served)) in sockets.into_iter().enumerate() {
            asks.spawn(async move {
                let r = tokio::time::timeout(2 * REQUEST_WAIT, ask_status(&p)).await;
                (i, served, r)
            });
        }
        let mut answers = Vec::new();
        while let Some(a) = asks.join_next().await {
            answers.push(a?);
        }
        answers.sort_by_key(|(i, ..)| *i);
        let mut silent = 0;
        for (_, served, r) in answers {
            match r {
                Ok(Ok(st)) => out.result(st.human(), st.json()),
                Ok(Err(e)) if scanned && no_daemon(&e) => {}
                Ok(Err(e)) => {
                    silent += 1;
                    out.err(format!("{}: {e:#}", served.display()));
                }
                Err(_) => {
                    silent += 1;
                    out.err(format!(
                        "{}: the daemon did not answer within {:?}",
                        served.display(),
                        2 * REQUEST_WAIT
                    ));
                }
            }
        }
        if silent > 0 {
            bail!("{silent} attached daemons did not report how they stand");
        }
        Ok(())
    }

    /// The control sockets in [`CONTROL_DIR`], with what each serves as far as its name tells:
    /// the ublk device, or the socket itself for a FUSE mount.
    fn control_sockets() -> Result<Vec<(PathBuf, PathBuf)>> {
        let mut v = Vec::new();
        let dir = match std::fs::read_dir(CONTROL_DIR) {
            Ok(dir) => dir,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(v),
            Err(e) => return Err(e).with_context(|| format!("read {CONTROL_DIR}")),
        };
        for e in dir {
            let p = e?.path();
            if p.extension().is_some_and(|x| x == "sock") {
                let served = p
                    .file_stem()
                    .and_then(|n| n.to_str())
                    .filter(|n| n.starts_with("ublkb"))
                    .map_or_else(|| p.clone(), |n| Path::new("/dev").join(n));
                v.push((p, served));
            }
        }
        v.sort();
        Ok(v)
    }

    /// Whether `e` says no daemon listens on the socket: it was refused, or the socket is gone.
    fn no_daemon(e: &anyhow::Error) -> bool {
        e.downcast_ref::<std::io::Error>()
            .is_some_and(|e| matches!(e.kind(), ErrorKind::ConnectionRefused | ErrorKind::NotFound))
    }

    /// Asks the daemon on control socket `p` how its branch stands.
    async fn ask_status(p: &Path) -> Result<Standing> {
        let conn = UnixStream::connect(p)
            .await
            .with_context(|| format!("connect to {}; is the daemon running?", p.display()))?;
        let (rd, mut w) = conn.into_split();
        w.write_all(b"status\n").await?;
        w.shutdown().await?;
        let mut line = String::new();
        BufReader::new(rd).read_line(&mut line).await?;
        Standing::parse(line.trim_end_matches('\n'))
    }

    /// Fails with [`Unsupported`] when this host lacks a device node `a` needs, or ublk lacks
    /// user recovery, before the attach touches the store.
    pub(crate) async fn supported(a: &AttachArgs) -> Result<()> {
        let needs: &[&str] = if a.fuse.is_some() {
            &["fuse", "loop"]
        } else if a.dm.is_some() {
            &["ublk", "device-mapper"]
        } else {
            &["ublk"]
        };
        for c in CHECKS.iter().filter(|c| needs.contains(&c.name)) {
            if !Path::new(c.node).exists() {
                return Err(Unsupported(format!("{} is missing: {}", c.node, c.fix)).into());
            }
        }
        if a.fuse.is_none() && matches!(pando_linux::user_recovery().await, Ok(false)) {
            return Err(Unsupported(format!("ublk lacks user recovery with reissue: {RECOVERY_FIX}")).into());
        }
        Ok(())
    }

    /// What to do when ublk lacks user recovery, which every `attach --device` asks for.
    const RECOVERY_FIX: &str =
        "use Linux 6.0 or later, so a crash or an upgrade takes the device over without failing its I/O";

    /// A device node an attach needs, and what to do when it is missing.
    struct Check {
        name: &'static str,
        node: &'static str,
        fix: &'static str,
    }

    const CHECKS: [Check; 4] = [
        Check {
            name: "ublk",
            node: "/dev/ublk-control",
            fix: "load ublk_drv (modprobe ublk_drv; on Ubuntu it is in linux-modules-extra-$(uname -r)), \
                  or attach with --fuse",
        },
        Check {
            name: "device-mapper",
            node: "/dev/mapper/control",
            fix: "load dm_mod (modprobe dm_mod), or attach without --dm and --images",
        },
        Check {
            name: "loop",
            node: "/dev/loop-control",
            fix: "load loop (modprobe loop); attach --fuse needs it",
        },
        Check {
            name: "fuse",
            node: "/dev/fuse",
            fix: "load fuse (modprobe fuse); attach --fuse needs it",
        },
    ];

    /// Reports whether this host can attach branches, one line per check; fails with
    /// [`Unsupported`] when neither `attach --device` nor `attach --fuse` can work.
    pub(crate) async fn check_host(out: &Out) -> Result<()> {
        let mut ok = std::collections::HashMap::new();
        for c in &CHECKS {
            let here = Path::new(c.node).exists();
            ok.insert(c.name, here);
            report(out, c.name, here, &format!("{} is there", c.node), c.fix);
        }
        let recovery = if ok["ublk"] {
            match pando_linux::user_recovery().await {
                Ok(true) => (true, "ublk takes a device over from a dead daemon".to_owned()),
                Ok(false) => (false, "ublk lacks user recovery with reissue".to_owned()),
                Err(e) => (false, format!("ask ublk for its features: {e}")),
            }
        } else {
            (false, "no ublk".to_owned())
        };
        report(out, "user-recovery", recovery.0, &recovery.1, RECOVERY_FIX);
        let root = rustix::process::geteuid().is_root();
        report(out, "root", root, "runs as root", "run attach and detach as root");
        let ublk = ok["ublk"] && recovery.0 && root;
        let fuse = ok["fuse"] && ok["loop"] && root;
        out.result(
            format!(
                "attach --device: {}; attach --fuse: {}",
                if ublk { "works" } else { "does not work" },
                if fuse { "works" } else { "does not work" }
            ),
            json!({"event": "host", "ublk": ublk, "fuse": fuse}),
        );
        if ublk || fuse {
            Ok(())
        } else {
            Err(Unsupported("this host can attach no branch: see the checks above".into()).into())
        }
    }

    fn report(out: &Out, name: &str, ok: bool, detail: &str, fix: &str) {
        out.result(
            if ok {
                format!("{name}: ok, {detail}")
            } else {
                format!("{name}: missing: {fix}")
            },
            json!({
                "event": "check",
                "check": name,
                "ok": ok,
                "detail": detail,
                "fix": (!ok).then_some(fix),
            }),
        );
    }

    /// Fails while `users` hold device `dev`, so a stop cannot cut a mounted file system off.
    fn in_use(dev: &str, users: &[String]) -> Result<()> {
        if users.is_empty() {
            return Ok(());
        }
        Err(InUse(format!(
            "{dev} is in use: {}. Unmount it and stop what holds it, then detach again; the \
             device still serves the branch (--force stops it anyway and loses unflushed writes)",
            users.join(", ")
        ))
        .into())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test(start_paused = true)]
        async fn failed_upload_passes_are_reported_and_so_is_the_pass_after_them() {
            use pando_engine::sim::{self, Fault, StoreOp};
            let (ports, store, _) = sim::ports(1);
            Volume::create(&ports, "main", 64 << 20).await.unwrap();
            let cache = Arc::new(Cache::open(&ports, Path::new("/a")).await.unwrap());
            let v = Arc::new(
                Volume::open(&ports, cache, Path::new("/a"), "main")
                    .await
                    .unwrap(),
            );
            let (out, mut lines) = Out::captured();
            let watching = tokio::spawn({
                let v = Arc::clone(&v);
                async move { watch_lag(&v, "main", &out).await }
            });
            v.write_at(&vec![7; 300_000], 0).await.unwrap();
            for _ in 0..12 {
                store.inject(Fault {
                    op: StoreOp::Create,
                    applied: false,
                    permanent: false,
                });
            }
            v.checkpoint().await.unwrap();
            tokio::time::sleep(LAG_CHECK * 2).await;
            watching.abort();
            let mut told = Vec::new();
            while let Ok(line) = lines.try_recv() {
                told.push(line);
            }
            let first = told
                .iter()
                .position(|(err, l)| *err && l.contains("of main failed") && l.contains("retried"));
            let after = told
                .iter()
                .position(|(err, l)| !*err && l.starts_with("an upload pass of main succeeded after "));
            assert!(matches!((first, after), (Some(f), Some(a)) if f < a), "{told:?}");
        }

        #[test]
        fn status_reads_the_reply_of_this_release_and_of_earlier_ones() {
            let old = Standing::parse("ok /dev/ublkb1\tmain\t1500\tserving").unwrap();
            assert_eq!(old.human(), "/dev/ublkb1\tmain\t1.5s\tserving");
            assert_eq!(old.json()["generation"], serde_json::Value::Null);
            assert_eq!(old.json()["degraded"], false);
            let new = Standing::parse(
                "ok /dev/ublkb1\tmain\t61000\tuploads-stopped\t7\t2097152\t4096\tref main changed by another writer",
            )
            .unwrap();
            assert_eq!(
                new.json(),
                json!({
                    "event": "status",
                    "device": "/dev/ublkb1",
                    "branch": "main",
                    "state": "uploads-stopped",
                    "degraded": true,
                    "upload_lag_ms": 61000,
                    "generation": 7,
                    "unuploaded_bytes": 2_097_152,
                    "cache_bytes": 4096,
                    "error": "ref main changed by another writer",
                })
            );
            let none = Standing::parse("ok /dev/ublkb1\tmain\t0\tserving\t2\t0\t0\t").unwrap();
            assert_eq!(none.stopped, None);
            assert!(Standing::parse("ok /dev/ublkb1\tmain\t0\tserving\t2").is_err());
            assert_eq!(
                Standing::parse("error no such branch").unwrap_err().to_string(),
                "no such branch"
            );
        }

        #[test]
        fn only_connections_whose_mount_is_gone_are_lost() {
            let mounted = [PathBuf::from("/mnt/a")];
            let passed = [
                fuse_key(Path::new("/mnt/a")),
                fuse_key(Path::new("/mnt/b")),
                "other".to_owned(),
            ];
            assert_eq!(lost_fuse(&passed, &mounted), [fuse_key(Path::new("/mnt/b"))]);
        }

        #[test]
        fn every_spelling_of_a_fuse_directory_names_one_socket() {
            let want = fuse_control_path(Path::new("/mnt/x"));
            assert_eq!(fuse_control_path(Path::new("/mnt/x/")), want);
            assert_eq!(fuse_control_path(Path::new("/mnt/./x")), want);
            assert_ne!(fuse_control_path(Path::new("/mnt/y")), want);
        }

        #[tokio::test]
        async fn a_socket_a_killed_daemon_left_reads_as_no_daemon() {
            let dir = std::env::temp_dir().join(format!("pando-status-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let p = dir.join("ublkb9.sock");
            let _ = std::fs::remove_file(&p);
            drop(UnixListener::bind(&p).unwrap());
            assert!(no_daemon(&ask_status(&p).await.unwrap_err()), "refused");
            std::fs::remove_file(&p).unwrap();
            assert!(no_daemon(&ask_status(&p).await.unwrap_err()), "gone");
            let l = UnixListener::bind(&p).unwrap();
            let daemon = tokio::spawn(async move {
                let (c, _) = l.accept().await.unwrap();
                let (r, mut w) = c.into_split();
                let mut line = String::new();
                BufReader::new(r).read_line(&mut line).await.unwrap();
                assert_eq!(line, "status\n");
                w.write_all(b"ok /dev/ublkb9\tmain\t1500\tserving\n")
                    .await
                    .unwrap();
            });
            assert_eq!(
                ask_status(&p).await.unwrap().human(),
                "/dev/ublkb9\tmain\t1.5s\tserving"
            );
            daemon.await.unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
        }

        #[test]
        fn a_grow_request_names_its_size() {
            assert_eq!(
                parse_request("grow 8589934592\n").unwrap(),
                Request::Grow(8 << 30)
            );
            assert_eq!(
                parse_request("detach\n").unwrap(),
                Request::Detach { force: false }
            );
            assert_eq!(
                parse_request("detach force\n").unwrap(),
                Request::Detach { force: true }
            );
            assert_eq!(parse_request("status\n").unwrap(), Request::Status);
            assert_eq!(parse_request("publish\n").unwrap(), Request::Publish);
            assert!(parse_request("publish now\n").is_err());
            assert!(parse_request("status all\n").is_err());
            assert!(parse_request("detach now\n").is_err());
            assert!(parse_request("grow\n").is_err());
            assert!(parse_request("shrink 4096\n").is_err());
            assert!(parse_request("grow -1\n").is_err());
        }

        #[test]
        fn systemd_hears_on_a_path_socket_and_an_abstract_one() {
            use std::os::linux::net::SocketAddrExt;
            use std::os::unix::net::{SocketAddr, UnixDatagram};
            let tag = format!("pando-notify-{}", std::process::id());
            let path = std::env::temp_dir().join(&tag);
            let _ = std::fs::remove_file(&path);
            let at_path = UnixDatagram::bind(&path).unwrap();
            let abstract_addr = SocketAddr::from_abstract_name(tag.as_bytes()).unwrap();
            let at_name = UnixDatagram::bind_addr(&abstract_addr).unwrap();
            let mut buf = [0; 64];
            notify_to(path.as_os_str(), "READY=1").unwrap();
            let n = at_path.recv(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"READY=1");
            notify_to(format!("@{tag}").as_ref(), "STOPPING=1").unwrap();
            let n = at_name.recv(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"STOPPING=1");
            std::fs::remove_file(&path).unwrap();
        }

        #[test]
        fn an_unused_device_may_be_stopped() {
            in_use("/dev/ublkb1", &[]).unwrap();
        }

        #[test]
        fn a_used_device_is_refused_with_its_users() {
            let users = [
                "mounted at /mnt/b1".to_owned(),
                "under /dev/mapper/pando-b1".to_owned(),
            ];
            let e = in_use("/dev/ublkb1", &users).unwrap_err().to_string();
            assert!(e.starts_with("/dev/ublkb1 is in use: mounted at /mnt/b1, under /dev/mapper/pando-b1."));
            assert!(e.contains("still serves the branch"));
        }

        #[test]
        fn detach_fails_with_the_error_the_daemon_left_once() {
            let dir = tempfile::tempdir().unwrap();
            let dev = Path::new("/dev/ublkb7");
            published(dir.path(), 7, dev).unwrap();
            std::fs::write(publish_error(dir.path(), 7), "publish main: refused").unwrap();
            let e = published(dir.path(), 7, dev).unwrap_err().to_string();
            assert_eq!(
                e,
                "the daemon of /dev/ublkb7 did not publish its branch: publish main: refused"
            );
            published(dir.path(), 7, dev).unwrap();
        }

        /// Devices whose one device is in state `state`, and whose stale device delete fails as
        /// `busy` says.
        struct FakeDevices {
            state: std::sync::Mutex<Daemon>,
            busy: bool,
            removed: std::sync::atomic::AtomicBool,
            control: tempfile::TempDir,
            /// How long after the call the device's node appears; never when `None`.
            node_after: Option<Duration>,
        }

        impl FakeDevices {
            fn new(state: Daemon, busy: bool) -> FakeDevices {
                FakeDevices {
                    state: std::sync::Mutex::new(state),
                    busy,
                    removed: std::sync::atomic::AtomicBool::new(false),
                    control: tempfile::tempdir().unwrap(),
                    node_after: Some(Duration::ZERO),
                }
            }

            /// A device whose node appears `after` a detach asks for it, or never.
            fn with_node_after(state: Daemon, after: Option<Duration>) -> FakeDevices {
                FakeDevices {
                    node_after: after,
                    ..FakeDevices::new(state, false)
                }
            }

            fn removed(&self) -> bool {
                self.removed.load(std::sync::atomic::Ordering::SeqCst)
            }
        }

        impl Devices for FakeDevices {
            fn daemon(&self, _: u32) -> impl Future<Output = std::io::Result<Daemon>> + Send {
                std::future::ready(Ok(*self.state.lock().unwrap()))
            }

            fn remove_stale(&self, _: u32) -> impl Future<Output = std::io::Result<()>> + Send {
                if self.busy {
                    return std::future::ready(Err(std::io::Error::new(
                        ErrorKind::ResourceBusy,
                        "a process holds /dev/ublkc7",
                    )));
                }
                self.removed.store(true, std::sync::atomic::Ordering::SeqCst);
                *self.state.lock().unwrap() = Daemon::NoDevice;
                std::future::ready(Ok(()))
            }

            fn control_dir(&self) -> &Path {
                self.control.path()
            }

            async fn appeared(&self, dev: &Path, wait: Duration) -> Result<()> {
                match self.node_after {
                    Some(after) if after <= wait => {
                        tokio::time::sleep(after).await;
                        Ok(())
                    }
                    _ => {
                        tokio::time::sleep(wait).await;
                        bail!("no node for {} after {wait:?}", dev.display())
                    }
                }
            }
        }

        const DEV: &str = "/dev/ublkb7";

        async fn takes(devs: &FakeDevices, recover: Recover) -> (Result<bool>, Vec<String>) {
            let (out, mut lines) = Out::captured();
            let r = takes_over_on(devs, recover, 7, Path::new(DEV), &out).await;
            drop(out);
            let mut said = Vec::new();
            while let Some((_, l)) = lines.recv().await {
                said.push(l);
            }
            (r, said)
        }

        #[tokio::test(start_paused = true)]
        async fn a_stopped_device_no_daemon_holds_is_deleted_and_attached_afresh() {
            let devs = FakeDevices::new(Daemon::Stopped, false);
            let began = tokio::time::Instant::now();

            let (r, said) = takes(&devs, Recover::Auto).await;

            assert!(!r.unwrap(), "a fresh attach, not a recovery");
            assert!(devs.removed());
            assert_eq!(began.elapsed(), Duration::ZERO, "it does not wait for a daemon");
            assert_eq!(said.len(), 1, "{said:?}");
            assert!(
                said[0].starts_with("/dev/ublkb7: deleted the stopped device no daemon held;"),
                "{said:?}"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_stopped_device_tells_why_its_last_daemon_could_not_publish() {
            let devs = FakeDevices::new(Daemon::Stopped, false);
            std::fs::write(publish_error(devs.control_dir(), 7), "publish c: refused\n").unwrap();

            let (r, said) = takes(&devs, Recover::Auto).await;

            assert!(!r.unwrap());
            assert!(
                said.iter()
                    .any(|l| l.contains("could not publish its branch: publish c: refused;")),
                "{said:?}"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_takeover_of_a_device_that_is_not_there_fails_at_once() {
            let began = tokio::time::Instant::now();

            let e = takes(&FakeDevices::new(Daemon::NoDevice, false), Recover::Always)
                .await
                .0
                .unwrap_err();

            assert!(format!("{e:#}").contains("there is no /dev/ublkb7"), "{e:#}");
            assert_eq!(began.elapsed(), Duration::ZERO);
        }

        #[tokio::test(start_paused = true)]
        async fn a_stopped_device_a_daemon_holds_is_left_and_tried_again() {
            let devs = FakeDevices::new(Daemon::Stopped, true);

            let (r, _) = takes(&devs, Recover::Auto).await;

            let e = r.unwrap_err();
            assert!(e.downcast_ref::<InUse>().is_some(), "{e:#}");
            assert!(format!("{e:#}").contains("a process holds /dev/ublkc7"), "{e:#}");
            assert!(!devs.removed());
        }

        #[tokio::test(start_paused = true)]
        async fn a_device_a_live_daemon_serves_is_never_deleted() {
            let devs = FakeDevices::new(Daemon::Alive, false);

            let (r, _) = takes(&devs, Recover::Auto).await;

            let e = r.unwrap_err();
            assert!(e.downcast_ref::<InUse>().is_some(), "{e:#}");
            assert!(
                format!("{e:#}").contains("pando detach --device /dev/ublkb7"),
                "{e:#}"
            );
            assert!(!devs.removed());
        }

        #[tokio::test(start_paused = true)]
        async fn the_device_of_a_dead_daemon_is_taken_over_not_deleted() {
            let devs = FakeDevices::new(Daemon::Dead, false);

            assert!(takes(&devs, Recover::Auto).await.0.unwrap());
            assert!(takes(&devs, Recover::Always).await.0.unwrap());
            assert!(!devs.removed());
        }

        #[tokio::test(start_paused = true)]
        async fn only_auto_deletes_a_stopped_device() {
            let devs = FakeDevices::new(Daemon::Stopped, false);

            let e = takes(&devs, Recover::Always).await.0.unwrap_err();
            assert!(format!("{e:#}").contains("nothing to take over"), "{e:#}");
            assert!(!devs.removed());
            assert!(
                !takes(&FakeDevices::new(Daemon::NoDevice, false), Recover::Auto)
                    .await
                    .0
                    .unwrap()
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_new_attach_of_a_device_that_is_there_is_in_use_and_leaves_it() {
            for state in [Daemon::Alive, Daemon::Dead, Daemon::Stopped] {
                let devs = FakeDevices::new(state, false);

                let e = takes(&devs, Recover::Never).await.0.unwrap_err();

                assert!(e.downcast_ref::<InUse>().is_some(), "{state:?}: {e:#}");
                assert!(
                    format!("{e:#}").contains("/dev/ublkb7 is there already: another process added it"),
                    "{e:#}"
                );
                assert!(!devs.removed(), "{state:?}");
            }
            let devs = FakeDevices::new(Daemon::NoDevice, false);
            assert!(!takes(&devs, Recover::Never).await.0.unwrap());
        }

        #[tokio::test]
        async fn an_attach_waits_for_a_block_node_and_no_longer() {
            let dir = tempfile::tempdir().unwrap();
            let missing = dir.path().join("ublkb7");
            let began = Instant::now();
            let e = super::super::appeared(&missing, Duration::from_millis(100))
                .await
                .unwrap_err();
            assert!(format!("{e:#}").starts_with("no node for "), "{e:#}");
            assert!(format!("{e:#}").ends_with("ublkb7 after 100ms"), "{e:#}");
            assert!(began.elapsed() >= Duration::from_millis(100));

            std::fs::write(&missing, b"").unwrap();
            let e = super::super::appeared(&missing, Duration::from_secs(5))
                .await
                .unwrap_err();
            assert!(format!("{e:#}").contains("is not a block device"), "{e:#}");
        }

        #[tokio::test(start_paused = true)]
        async fn an_attach_that_takes_a_device_over_never_waits_for_its_node() {
            let devs = FakeDevices::with_node_after(Daemon::Dead, None);
            let began = tokio::time::Instant::now();

            node_for(&devs, Path::new(DEV), true).await.unwrap();

            assert_eq!(
                began.elapsed(),
                Duration::ZERO,
                "nor fails, so nothing stops the device"
            );
            let e = node_for(&devs, Path::new(DEV), false).await.unwrap_err();
            assert_eq!(format!("{e:#}"), "no node for /dev/ublkb7 after 10s");
            assert_eq!(began.elapsed(), super::super::NODE_WAIT, "a device it started");
        }

        #[tokio::test(start_paused = true)]
        async fn a_detach_stops_a_live_device_whose_node_comes_late() {
            let devs = FakeDevices::with_node_after(Daemon::Alive, Some(Duration::from_millis(3)));
            let began = tokio::time::Instant::now();

            let stopped = stopped_already(&devs, 7, Path::new(DEV), false).await.unwrap();

            assert!(!stopped, "a device a daemon serves is stopped, not waited for");
            assert_eq!(began.elapsed(), Duration::from_millis(3), "it waits for the node");
        }

        #[tokio::test(start_paused = true)]
        async fn a_detach_of_a_live_device_with_no_node_fails_within_the_node_wait() {
            for state in [Daemon::Alive, Daemon::Dead] {
                let devs = FakeDevices::with_node_after(state, None);
                let began = tokio::time::Instant::now();

                let e = stopped_already(&devs, 7, Path::new(DEV), false)
                    .await
                    .unwrap_err();

                assert_eq!(
                    format!("{e:#}"),
                    "no node for /dev/ublkb7 after 10s; `detach --force` stops it"
                );
                assert_eq!(began.elapsed(), super::super::NODE_WAIT, "{state:?}");
            }
        }

        #[tokio::test(start_paused = true)]
        async fn a_forced_detach_stops_a_live_device_without_its_node() {
            let devs = FakeDevices::with_node_after(Daemon::Alive, None);
            let began = tokio::time::Instant::now();

            assert!(!stopped_already(&devs, 7, Path::new(DEV), true).await.unwrap());
            assert_eq!(began.elapsed(), Duration::ZERO);
        }

        #[tokio::test(start_paused = true)]
        async fn only_the_kernel_says_a_device_is_stopped_already() {
            let gone = FakeDevices::with_node_after(Daemon::Stopped, None);
            assert!(stopped_already(&gone, 7, Path::new(DEV), false).await.unwrap());
            let there = FakeDevices::new(Daemon::Stopped, false);
            assert!(stopped_already(&there, 7, Path::new(DEV), false).await.unwrap());
            let none = FakeDevices::with_node_after(Daemon::NoDevice, None);
            assert!(!stopped_already(&none, 7, Path::new(DEV), false).await.unwrap());
        }
    }
}
