//! What the volume plugin does to the host it runs on and to the stores' `pando serve`
//! daemons, behind [`Host`].

use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::serve::{Answered, Request};

/// How long a new device's node may take to appear.
const NODE_WAIT: Duration = Duration::from_secs(10);

/// The answer of a `pando serve` to one command, a line at a time.
pub(super) trait Answers: Send {
    /// The next line of the answer.
    fn answered(&mut self) -> impl Future<Output = Result<Answered>> + Send;
}

impl Answers for Request {
    fn answered(&mut self) -> impl Future<Output = Result<Answered>> + Send {
        Request::next(self)
    }
}

/// The stores' daemons, mounts and block devices the plugin works with.
pub(super) trait Host: Send + Sync + 'static {
    type Answers: Answers;
    /// Sends `pando --json ARGS` to the `pando serve` on `socket`.
    fn send(&self, socket: &Path, args: &[&OsStr]) -> impl Future<Output = Result<Self::Answers>> + Send;
    /// Runs `program` with `args`; fails with what it printed when it fails.
    fn tool(&self, program: &str, args: &[&OsStr]) -> impl Future<Output = Result<()>> + Send;
    /// Whether a file system is mounted at `p`.
    fn is_mountpoint(&self, p: &Path) -> bool;
    /// Whether ublk device `id` is on the host.
    fn ublk_exists(&self, id: u32) -> bool;
    /// The loop device bound to `file`.
    fn loop_device_of(&self, file: &Path) -> Result<Option<PathBuf>>;
    /// Whether block device `dev` holds an ext4 (or ext2/3) file system, once its node appears.
    fn holds_ext4(&self, dev: &Path) -> impl Future<Output = Result<bool>> + Send;
}

/// The host this process runs on.
#[derive(Debug)]
pub(super) struct System;

impl Host for System {
    type Answers = Request;

    async fn send(&self, socket: &Path, args: &[&OsStr]) -> Result<Request> {
        let argv: Vec<OsString> = ["pando", "--json"]
            .into_iter()
            .map(OsStr::new)
            .chain(args.iter().copied())
            .map(OsStr::to_os_string)
            .collect();
        Request::send(socket, Path::new("/"), &argv).await
    }

    async fn tool(&self, program: &str, args: &[&OsStr]) -> Result<()> {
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

    fn is_mountpoint(&self, p: &Path) -> bool {
        std::fs::read_to_string("/proc/self/mountinfo").is_ok_and(|t| mounted_in(&t, p))
    }

    fn ublk_exists(&self, id: u32) -> bool {
        Path::new(&format!("/sys/class/ublk-char/ublkc{id}")).exists()
            || Path::new(&format!("/dev/ublkc{id}")).exists()
            || Path::new(&format!("/dev/ublkb{id}")).exists()
    }

    fn loop_device_of(&self, file: &Path) -> Result<Option<PathBuf>> {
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

    async fn holds_ext4(&self, dev: &Path) -> Result<bool> {
        appeared(dev, NODE_WAIT).await?;
        let mut f = tokio::fs::File::open(dev)
            .await
            .with_context(|| format!("open {}", dev.display()))?;
        f.seek(std::io::SeekFrom::Start(1024 + 56)).await?;
        let mut magic = [0u8; 2];
        f.read_exact(&mut magic).await?;
        Ok(magic == [0x53, 0xef])
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mount_table_names_mount_points_with_escapes() {
        let table = "36 35 98:0 / /mnt/a\\040b rw,noatime - ext4 /dev/ublkb4096 rw\n\
                     37 35 98:1 / /var/lib/pando-volume/mnt/v1 rw - ext4 /dev/ublkb4097 rw\n";
        assert!(mounted_in(table, Path::new("/mnt/a b")));
        assert!(mounted_in(table, Path::new("/var/lib/pando-volume/mnt/v1")));
        assert!(!mounted_in(table, Path::new("/var/lib/pando-volume/mnt")));
        assert_eq!(unescape("a\\134b\\0"), "a\\b\\0");
    }
}
