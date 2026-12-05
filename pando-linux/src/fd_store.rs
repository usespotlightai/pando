//! systemd's file descriptor store: descriptors a service hands to systemd, which gives them
//! back to the next process of the service as `LISTEN_FDS`, named by `LISTEN_FDNAMES`. A FUSE
//! connection kept there outlives its daemon, so a new daemon can serve the same mount.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::sync::OnceLock;

use parking_lot::Mutex;

use crate::sys;

const FIRST_FD: RawFd = 3;

static PASSED: OnceLock<Mutex<HashMap<String, Vec<OwnedFd>>>> = OnceLock::new();

/// Takes a descriptor named `name` that systemd passed to this process, if it passed one. The
/// descriptors are read from the environment the first time any is taken.
pub fn take(name: &str) -> Option<OwnedFd> {
    PASSED
        .get_or_init(|| Mutex::new(passed()))
        .lock()
        .get_mut(name)
        .and_then(Vec::pop)
}

/// The names of the descriptors systemd passed to this process that are not taken yet.
pub fn names() -> Vec<String> {
    PASSED
        .get_or_init(|| Mutex::new(passed()))
        .lock()
        .iter()
        .filter(|(_, fds)| !fds.is_empty())
        .map(|(name, _)| name.clone())
        .collect()
}

/// Asks systemd to keep `fd` as `name`; false when this process has no notify socket.
pub fn keep(name: &str, fd: BorrowedFd<'_>) -> io::Result<bool> {
    send(&format!("FDSTORE=1\nFDNAME={name}"), Some(fd.as_raw_fd()))
}

/// Asks systemd to close every descriptor it keeps as `name`; false when this process has no
/// notify socket.
pub fn forget(name: &str) -> io::Result<bool> {
    send(&format!("FDSTOREREMOVE=1\nFDNAME={name}"), None)
}

fn send(state: &str, fd: Option<RawFd>) -> io::Result<bool> {
    let Some(to) = std::env::var_os("NOTIFY_SOCKET") else {
        return Ok(false);
    };
    let addr = match to.as_bytes().strip_prefix(b"@") {
        Some(name) => SocketAddr::from_abstract_name(name)?,
        None => SocketAddr::from_pathname(&to)?,
    };
    let sock = UnixDatagram::unbound()?;
    sock.connect_addr(&addr)?;
    sys::send_with_fd(sock.as_raw_fd(), state.as_bytes(), fd)?;
    Ok(true)
}

/// The descriptors systemd passed to this process, by name; none when `LISTEN_PID` names
/// another process.
fn passed() -> HashMap<String, Vec<OwnedFd>> {
    let var = |k: &str| std::env::var(k).ok();
    let mut out: HashMap<String, Vec<OwnedFd>> = HashMap::new();
    let ours = var("LISTEN_PID").and_then(|p| p.parse::<u32>().ok()) == Some(std::process::id());
    let count = var("LISTEN_FDS")
        .and_then(|n| n.parse::<RawFd>().ok())
        .unwrap_or(0);
    if !ours {
        return out;
    }
    let names = var("LISTEN_FDNAMES").unwrap_or_default();
    for (i, name) in names_of(&names, count).into_iter().enumerate() {
        let Ok(i) = RawFd::try_from(i) else { break };
        // SAFETY: systemd passed descriptors FIRST_FD.. FIRST_FD + count to this process, and
        // this runs once, so nothing else owns them.
        match unsafe { sys::adopt_inherited(FIRST_FD + i) } {
            Ok(fd) => out.entry(name).or_default().push(fd),
            Err(e) => log(format_args!("descriptor {} systemd passed: {e}", FIRST_FD + i)),
        }
    }
    out
}

/// The name of each of `count` passed descriptors: those `LISTEN_FDNAMES` gives, separated by
/// `:`, then `unknown`, as systemd names a descriptor it has no name for.
fn names_of(names: &str, count: RawFd) -> Vec<String> {
    let mut given = names.split(':').filter(|n| !n.is_empty()).map(str::to_owned);
    (0..count.max(0))
        .map(|_| given.next().unwrap_or_else(|| "unknown".to_owned()))
        .collect()
}

#[expect(
    clippy::print_stderr,
    reason = "the descriptors are read on first use, which has no caller to return a diagnostic to"
)]
fn log(args: std::fmt::Arguments<'_>) {
    eprintln!("{args}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passed_descriptors_are_named_in_order_and_unnamed_ones_are_unknown() {
        assert_eq!(names_of("fuse-a:fuse-b", 2), ["fuse-a", "fuse-b"]);
        assert_eq!(names_of("fuse-a", 2), ["fuse-a", "unknown"]);
        assert_eq!(names_of("", 1), ["unknown"]);
        assert_eq!(names_of("fuse-a", 0), Vec::<String>::new());
    }

    #[test]
    fn a_descriptor_reaches_the_notify_socket_with_its_message() {
        use std::os::fd::FromRawFd;
        use std::os::unix::fs::MetadataExt;
        let (a, b) = UnixDatagram::pair().unwrap();
        let file = tempfile::tempfile().unwrap();
        sys::send_with_fd(a.as_raw_fd(), b"FDSTORE=1\nFDNAME=x", Some(file.as_raw_fd())).unwrap();
        let mut buf = [0u8; 64];
        let mut control = [0u8; 64];
        let mut iov = libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        };
        // SAFETY: msghdr is plain data, valid when zeroed.
        let mut hdr: libc::msghdr = unsafe { std::mem::zeroed() };
        hdr.msg_iov = &raw mut iov;
        hdr.msg_iovlen = 1;
        hdr.msg_control = control.as_mut_ptr().cast();
        hdr.msg_controllen = control.len();
        // SAFETY: `hdr` points at buffers that outlive the call.
        let n = unsafe { libc::recvmsg(b.as_raw_fd(), &raw mut hdr, 0) };
        assert_eq!(
            buf.get(..usize::try_from(n).unwrap()),
            Some(&b"FDSTORE=1\nFDNAME=x"[..])
        );
        // SAFETY: `hdr` points at `control`, which holds the message's one header.
        let head = unsafe { libc::CMSG_FIRSTHDR(&raw const hdr) };
        // SAFETY: the header carries one descriptor.
        let data = unsafe { libc::CMSG_DATA(head) };
        // SAFETY: `data` holds the bytes of one descriptor and may be unaligned.
        let raw = unsafe { std::ptr::read_unaligned(data.cast::<libc::c_int>()) };
        // SAFETY: the descriptor arrived with the message, so this test owns it.
        let got = unsafe { OwnedFd::from_raw_fd(raw) };
        let (s1, s2) = (
            std::fs::File::from(got).metadata().unwrap(),
            file.metadata().unwrap(),
        );
        assert_eq!((s1.dev(), s1.ino()), (s2.dev(), s2.ino()));
    }
}
