//! The host daemon, `pando serve`, and its client, `pando --socket PATH <command>`.
//!
//! The daemon holds what every command would set up again: the store's client and its
//! connections, the cache, and the checkpoints it has read. A client sends its arguments over
//! the socket, the daemon runs the command and streams its output back, and the client exits
//! with the command's exit code. S3 settings and credentials stay with the daemon.
//!
//! A request is the argument count on a line, then each argument as its length in bytes on a
//! line followed by its bytes. The first argument is the client's working directory, against
//! which the daemon makes relative path arguments absolute. The answer is lines: `o<text>` for standard output, `e<text>` for
//! standard error, and last `x<code>`. A client that goes away cancels its command, except an
//! `attach`, whose device keeps serving until `detach`. On SIGTERM or SIGINT the daemon takes
//! no more requests, waits while its attaches drain, and exits with the status an attach that
//! drained exits with, holding their devices for `attach --recover`.

use std::ffi::OsString;
use std::fs::Permissions;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{mpsc, watch};

use crate::exit::Failure;
use crate::{Cli, Command, Drained, Host};

/// How long a daemon told twice to stop still waits for its attaches to commit their writes.
const LAST_WAIT: Duration = Duration::from_secs(10);
/// How long a stopping daemon whose attaches ended waits for the other requests under way, as a
/// `detach` that waited for one of them to publish and now deletes its device.
const REQUESTS_WAIT: Duration = Duration::from_secs(5);
/// How often the daemon tells how many segment uploads it runs at once, when that changed.
const UPLOADS_EVERY: Duration = Duration::from_secs(60);
/// How long the daemon waits after an accept failed, as one does when it has no file
/// descriptor left, before it accepts again.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);
/// Arguments a request may carry, and bytes per argument.
const MAX_ARGS: usize = 256;
const MAX_ARG: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stream {
    Out,
    Err,
}

/// Where a command writes its output: this process's standard output and error, or the
/// client of the daemon that runs it. With `--json`, standard output carries only the JSON
/// lines of [`Out::result`] and [`Out::event`], and every other line goes to standard error.
#[derive(Clone, Debug)]
pub(crate) struct Out {
    to: Option<mpsc::UnboundedSender<(Stream, String)>>,
    json: bool,
}

impl Out {
    pub(crate) fn stdio(json: bool) -> Out {
        Out { to: None, json }
    }

    /// An output whose lines a test reads from the returned receiver, each with whether it went
    /// to standard error.
    #[cfg(test)]
    pub(crate) fn captured() -> (Out, mpsc::UnboundedReceiver<(bool, String)>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (lines, read) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some((to, s)) = rx.recv().await {
                let _ = lines.send((to == Stream::Err, s));
            }
        });
        (
            Out {
                to: Some(tx),
                json: false,
            },
            read,
        )
    }

    /// Whether the command runs as its own process, writing to its standard output and error.
    pub(crate) fn is_stdio(&self) -> bool {
        self.to.is_none()
    }

    /// Writes one line for a person: to standard output, or to standard error with `--json`.
    pub(crate) fn line(&self, s: impl Into<String>) {
        let to = if self.json { Stream::Err } else { Stream::Out };
        self.send(to, s.into());
    }

    /// Writes one line for a person to standard output; with `--json`, nothing, as no event
    /// stands for it.
    pub(crate) fn note(&self, s: impl Into<String>) {
        if !self.json {
            self.send(Stream::Out, s.into());
        }
    }

    /// Writes one line to standard error.
    pub(crate) fn err(&self, s: impl Into<String>) {
        self.send(Stream::Err, s.into());
    }

    /// Writes a result: `human` to standard output, or with `--json` only `json`.
    pub(crate) fn result(&self, human: impl Into<String>, json: impl Into<serde_json::Value>) {
        if self.json {
            self.send(Stream::Out, json.into().to_string());
        } else {
            self.send(Stream::Out, human.into());
        }
    }

    /// Writes `json` to standard output with `--json`; a person gets nothing.
    pub(crate) fn event(&self, json: impl Into<serde_json::Value>) {
        if self.json {
            self.send(Stream::Out, json.into().to_string());
        }
    }

    fn send(&self, to: Stream, s: String) {
        match (&self.to, to) {
            (None, Stream::Out) => println!("{s}"),
            (None, Stream::Err) => eprintln!("{s}"),
            (Some(tx), _) => {
                let _ = tx.send((to, s));
            }
        }
    }
}

/// Serves requests on `socket` until SIGTERM or SIGINT. Then it takes no more requests and
/// returns once every attach has drained, or a while after a second signal; the caller exits
/// while the host holds the drained devices.
pub(crate) async fn serve(host: Arc<Host>, socket: &Path) -> Result<()> {
    match crate::device::forget_lost_fuse() {
        Ok(lost) => {
            for name in lost {
                eprintln!("closed the kept FUSE connection {name}: its mount is gone");
            }
        }
        Err(e) => eprintln!("close the kept FUSE connections whose mounts are gone: {e:#}"),
    }
    let l = listen(socket).await?;
    let mut signals = Signals::new()?;
    eprintln!("serving on {}", socket.display());
    crate::device::notify("READY=1");
    let mut told = None;
    let mut every = tokio::time::interval(UPLOADS_EVERY);
    let requests = Arc::new(watch::Sender::new(0usize));
    let (stop, stopping) = watch::channel(false);
    loop {
        let (c, _) = tokio::select! {
            r = l.accept() => match r {
                Ok(c) => c,
                Err(e) if passes(&e) => {
                    eprintln!("accept on {}: {e}; accepting again in {ACCEPT_RETRY:?}", socket.display());
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
                Err(e) => return Err(e).with_context(|| format!("accept on {}", socket.display())),
            },
            _ = every.tick() => {
                if let Some(n) = host.opened_cache().map(|c| c.uploads_at_once())
                    && told != Some(n)
                {
                    told = Some(n);
                    eprintln!("segment uploads at once: {n}");
                }
                continue;
            }
            () = signals.next() => break,
        };
        let host = Arc::clone(&host);
        let request = Counted::new(&requests);
        let stopping = stopping.clone();
        tokio::spawn(async move {
            let _request = request;
            if let Err(e) = answer(host, c, stopping).await {
                eprintln!("request: {e:#}");
            }
        });
    }
    crate::device::notify("STOPPING=1");
    stop.send_replace(true);
    drop(l);
    let _ = std::fs::remove_file(socket);
    eprintln!("stopping: no more requests; waiting for the attaches to drain");
    tokio::select! {
        () = host.no_attaches() => {}
        () = signals.next() => {
            let _ = tokio::time::timeout(LAST_WAIT, host.no_attaches()).await;
        }
    }
    let attaches = host.attaches_running();
    if attaches > 0 {
        eprintln!("stopping: cut off {attaches} attaches; the next attach of each branch finishes them");
        return Ok(());
    }
    let mut left = requests.subscribe();
    if tokio::time::timeout(REQUESTS_WAIT, left.wait_for(|n| *n == 0))
        .await
        .is_err()
    {
        eprintln!("stopping: cut off {} requests still under way", *left.borrow());
    }
    Ok(())
}

/// Counts a request in a counter while it lives.
struct Counted(Arc<watch::Sender<usize>>);

impl Counted {
    fn new(counter: &Arc<watch::Sender<usize>>) -> Counted {
        counter.send_modify(|n| *n += 1);
        Counted(Arc::clone(counter))
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

/// Whether an accept that failed with `e` may pass once the daemon closes files or frees
/// memory, or the client that went away is gone.
fn passes(e: &std::io::Error) -> bool {
    use rustix::io::Errno;
    Errno::from_io_error(e).is_some_and(|n| {
        [
            Errno::MFILE,
            Errno::NFILE,
            Errno::NOBUFS,
            Errno::NOMEM,
            Errno::CONNABORTED,
        ]
        .contains(&n)
    })
}

/// Binds `socket`, usable only by this user from the start, unless a live daemon serves it
/// already. A stale socket there is replaced; anything else there is an error.
async fn listen(socket: &Path) -> Result<UnixListener> {
    if UnixStream::connect(socket).await.is_ok() {
        bail!("a daemon serves {} already", socket.display());
    }
    let dir = socket
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    match std::fs::symlink_metadata(socket) {
        Ok(m) if m.file_type().is_socket() => {
            std::fs::remove_file(socket).with_context(|| format!("remove {}", socket.display()))?;
        }
        Ok(_) => bail!("{} is there and is not a socket", socket.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("inspect {}", socket.display())),
    }
    let private = dir.join(format!(".pando-serve-{}", std::process::id()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&private)
        .with_context(|| format!("create {}", private.display()))?;
    let bound = bind_in(&private, socket);
    let _ = std::fs::remove_dir_all(&private);
    bound
}

/// Binds a socket in the private directory `private`, then moves it to `socket`.
fn bind_in(private: &Path, socket: &Path) -> Result<UnixListener> {
    let inner = private.join("s");
    let l = UnixListener::bind(&inner).with_context(|| format!("bind {}", inner.display()))?;
    std::fs::set_permissions(&inner, Permissions::from_mode(0o600))?;
    std::fs::rename(&inner, socket).with_context(|| format!("move the socket to {}", socket.display()))?;
    Ok(l)
}

/// Runs the request on `c` and writes its output to the client. An attach goes on once its
/// client has gone, and its lines then go to this daemon's own standard output and error. An
/// attach counts in [`Host::attaches`] until its answer is written, so a stopping daemon does
/// not exit between its publish and the line that tells it.
async fn answer(host: Arc<Host>, c: UnixStream, stopping: watch::Receiver<bool>) -> Result<()> {
    let counted = Arc::clone(&host);
    let (r, mut w) = c.into_split();
    let mut r = BufReader::new(r);
    if r.fill_buf().await?.is_empty() {
        return Ok(());
    }
    let mut args = read_args(&mut r).await?;
    let cwd = (!args.is_empty()).then(|| PathBuf::from(args.remove(0)));
    let mut busy = None;
    let (tx, rx) = mpsc::unbounded_channel();
    let (job, keep) = {
        let out = Out {
            to: Some(tx),
            json: false,
        };
        match request(&host, cwd, args) {
            Ok(cli) => {
                let keep = matches!(cli.command, Command::Attach(_));
                busy = keep.then(|| counted.attaching());
                let out = Out {
                    json: cli.json,
                    ..out
                };
                let job = tokio::spawn(async move {
                    match crate::run(&host, cli.command, &out).await {
                        Ok(()) => 0,
                        Err(e) => {
                            if !e.is::<Drained>() {
                                out.err(format!("Error: {e:?}"));
                                out.event(Failure::event(&e));
                            }
                            i32::from(Failure::of(&e).code())
                        }
                    }
                });
                (job, keep)
            }
            Err(Refused::Clap(e)) => {
                out.send(
                    if e.use_stderr() { Stream::Err } else { Stream::Out },
                    e.render().to_string().trim_end().to_owned(),
                );
                let code = e.exit_code();
                (tokio::spawn(async move { code }), false)
            }
            Err(Refused::Other(e)) => {
                out.err(format!("Error: {e:#}"));
                (tokio::spawn(async { 2 }), false)
            }
        }
    };
    relay(job, keep, rx, &mut r, &mut w, stopping).await?;
    drop(busy);
    Ok(())
}

/// Writes the lines of `job` from `rx` to the client on `r` and `w` until it ends, then its exit
/// code. A client that goes away cancels the job unless `keep`; its lines then go to this
/// daemon's own standard output and error. Once `stopping`, a write that takes [`LAST_WAIT`]
/// gives the client up the same way, so a client that stops reading never holds the daemon.
async fn relay(
    job: tokio::task::JoinHandle<i32>,
    keep: bool,
    mut rx: mpsc::UnboundedReceiver<(Stream, String)>,
    r: &mut (impl AsyncRead + Unpin),
    w: &mut (impl AsyncWrite + Unpin),
    mut stopping: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let mut gone = false;
    let mut probe = [0u8; 1];
    loop {
        tokio::select! {
            line = rx.recv() => {
                let Some((to, s)) = line else { break };
                if !gone && bounded(write_lines(w, to, &s), &mut stopping).await.is_err() {
                    gone = true;
                    if !keep {
                        job.abort();
                    }
                }
                if gone {
                    match to {
                        Stream::Out => println!("{s}"),
                        Stream::Err => eprintln!("{s}"),
                    }
                }
            }
            n = r.read(&mut probe), if !gone => {
                if !matches!(n, Ok(n) if n > 0) {
                    gone = true;
                    if !keep {
                        job.abort();
                    }
                }
            }
        }
    }
    let code = job.await.unwrap_or(130);
    if !gone {
        bounded(w.write_all(format!("x{code}\n").as_bytes()), &mut stopping).await?;
    }
    Ok(())
}

/// Runs the write `f`, which fails once `stopping` has been set for [`LAST_WAIT`].
async fn bounded(
    f: impl Future<Output = std::io::Result<()>>,
    stopping: &mut watch::Receiver<bool>,
) -> std::io::Result<()> {
    let give_up = async {
        if stopping.wait_for(|s| *s).await.is_err() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(LAST_WAIT).await;
    };
    tokio::select! {
        r = f => r,
        () = give_up => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "the client did not read its answer",
        )),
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

enum Refused {
    Clap(clap::Error),
    Other(anyhow::Error),
}

/// The command a request asks for, when this daemon may run it.
fn request(host: &Host, cwd: Option<PathBuf>, args: Vec<OsString>) -> Result<Cli, Refused> {
    let other = |why: String| Err(Refused::Other(anyhow::anyhow!(why)));
    let Some(cwd) = cwd.filter(|c| c.is_absolute()) else {
        return other("the request names no absolute working directory".into());
    };
    let mut cli = Cli::try_parse_from(args).map_err(Refused::Clap)?;
    cli.resolve(&cwd);
    if matches!(cli.command, Command::Serve) {
        return other("the daemon is serving already".into());
    }
    if matches!(cli.command, Command::VolumePlugin(_) | Command::Volume(_)) {
        return other("volume-plugin and volume run only as their own process".into());
    }
    if cli.store.identity_or(&host.remote) != host.identity {
        return other("this daemon serves another store; ask it without store options".into());
    }
    if cli.cache.as_ref().is_some_and(|c| *c != host.cache_dir) {
        return other(format!(
            "this daemon's cache is {}; ask it without --cache",
            host.cache_dir.display()
        ));
    }
    Ok(cli)
}

async fn read_args(r: &mut (impl AsyncBufRead + Unpin)) -> Result<Vec<OsString>> {
    let n: usize = read_number(r).await?;
    if n > MAX_ARGS {
        bail!("{n} arguments");
    }
    let mut args = Vec::with_capacity(n);
    for _ in 0..n {
        let len = read_number(r).await?;
        if len > MAX_ARG {
            bail!("an argument of {len} bytes");
        }
        let mut b = vec![0; len];
        r.read_exact(&mut b).await?;
        args.push(OsString::from_vec(b));
    }
    Ok(args)
}

async fn read_number(r: &mut (impl AsyncBufRead + Unpin)) -> Result<usize> {
    let mut line = String::new();
    r.take(32).read_line(&mut line).await?;
    line.trim_end_matches('\n')
        .parse()
        .with_context(|| format!("bad request line {line:?}"))
}

async fn write_lines(w: &mut (impl AsyncWriteExt + Unpin), to: Stream, s: &str) -> std::io::Result<()> {
    let tag = match to {
        Stream::Out => 'o',
        Stream::Err => 'e',
    };
    let mut b = String::with_capacity(s.len() + 2);
    for line in s.split('\n') {
        b.push(tag);
        b.push_str(line);
        b.push('\n');
    }
    w.write_all(b.as_bytes()).await
}

fn encode_args(args: &[OsString]) -> Vec<u8> {
    let mut b = format!("{}\n", args.len()).into_bytes();
    for a in args {
        b.extend_from_slice(format!("{}\n", a.len()).as_bytes());
        b.extend_from_slice(a.as_bytes());
    }
    b
}

/// A line of the daemon's answer to a request.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answered {
    Out(String),
    Err(String),
    /// The command's exit code, the last line.
    Exit(u8),
}

/// A request sent to the daemon, whose answer reads a line at a time. Dropping it before the
/// exit code cancels the command, except an `attach`.
pub(crate) struct Request {
    lines: tokio::io::Lines<BufReader<OwnedReadHalf>>,
    _w: OwnedWriteHalf,
}

impl Request {
    /// Sends `args`, the arguments of a `pando` command line, with working directory `cwd`,
    /// to the daemon on `socket`.
    pub(crate) async fn send(socket: &Path, cwd: &Path, args: &[OsString]) -> Result<Request> {
        let all: Vec<OsString> = std::iter::once(cwd.as_os_str().to_owned())
            .chain(args.iter().cloned())
            .collect();
        let c = UnixStream::connect(socket).await.with_context(|| {
            format!(
                "connect to the daemon on {}; is `pando serve` running?",
                socket.display()
            )
        })?;
        let (r, mut w) = c.into_split();
        w.write_all(&encode_args(&all)).await?;
        Ok(Request {
            lines: BufReader::new(r).lines(),
            _w: w,
        })
    }

    /// The next line of the answer; an error once the daemon closes the connection without
    /// an exit code.
    pub(crate) async fn next(&mut self) -> Result<Answered> {
        let Some(line) = self.lines.next_line().await? else {
            bail!("the daemon closed the connection before the command finished");
        };
        let (tag, text) = line.split_at(line.chars().next().map_or(0, char::len_utf8));
        Ok(match tag {
            "o" => Answered::Out(text.to_owned()),
            "e" => Answered::Err(text.to_owned()),
            "x" => Answered::Exit(text.parse().unwrap_or(1)),
            _ => bail!("the daemon answered {line:?}"),
        })
    }
}

/// Sends this process's working directory and `args`, its arguments, to the daemon on
/// `socket` and prints what it answers. The exit code is the command's.
pub(crate) async fn client(socket: &Path, args: Vec<OsString>) -> Result<ExitCode> {
    let cwd = std::env::current_dir().context("the working directory")?;
    let mut r = Request::send(socket, &cwd, &args).await?;
    loop {
        match r.next().await? {
            Answered::Out(t) => println!("{t}"),
            Answered::Err(t) => eprintln!("{t}"),
            Answered::Exit(code) => return Ok(ExitCode::from(code)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn arguments_survive_the_socket_encoding() {
        let args: Vec<OsString> = ["pando", "branch", "a b", "", "line\nbreak"]
            .into_iter()
            .map(OsString::from)
            .collect();
        let b = encode_args(&args);
        let got = read_args(&mut BufReader::new(&b[..])).await.unwrap();
        assert_eq!(got, args);
    }

    #[tokio::test]
    async fn a_request_with_too_many_arguments_is_refused() {
        let b = format!("{}\n", MAX_ARGS + 1);
        assert!(read_args(&mut BufReader::new(b.as_bytes())).await.is_err());
        assert!(
            read_args(&mut BufReader::new(&b"1\n99999999\n"[..]))
                .await
                .is_err()
        );
        assert!(read_args(&mut BufReader::new(&b"x\n"[..])).await.is_err());
    }

    #[tokio::test]
    async fn a_file_at_the_socket_path_is_left_alone() {
        let dir = std::env::temp_dir().join(format!("pando-serve-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("not-a-socket");
        std::fs::File::create(&file).unwrap();
        assert!(listen(&file).await.is_err());
        assert!(file.is_file());

        let socket = dir.join("sock");
        drop(listen(&socket).await.unwrap());
        let m = std::fs::symlink_metadata(&socket).unwrap();
        assert!(m.file_type().is_socket());
        assert_eq!(m.permissions().mode() & 0o777, 0o600);
        drop(listen(&socket).await.unwrap());
        assert_eq!(
            std::fs::read_dir(&dir).unwrap().count(),
            2,
            "no private directory is left"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn output_lines_carry_their_stream() {
        let mut b = Vec::new();
        write_lines(&mut b, Stream::Out, "one\ntwo").await.unwrap();
        write_lines(&mut b, Stream::Err, "bad").await.unwrap();
        assert_eq!(b, b"oone\notwo\nebad\n");
    }

    /// A job that says `line` and exits 0, its output, and a client whose end holds `room`
    /// bytes.
    fn job_and_client(
        line: &str,
        room: usize,
    ) -> (
        tokio::task::JoinHandle<i32>,
        mpsc::UnboundedReceiver<(Stream, String)>,
        tokio::io::DuplexStream,
        tokio::io::DuplexStream,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send((Stream::Out, line.to_owned())).unwrap();
        let job = tokio::spawn(async move {
            drop(tx);
            0
        });
        let (daemon, client) = tokio::io::duplex(room);
        (job, rx, daemon, client)
    }

    #[tokio::test]
    async fn an_answer_ends_only_once_the_client_has_its_last_line() {
        let (job, rx, mut daemon, mut client) = job_and_client("published", 4);
        let (_stop, stopping) = watch::channel(false);
        let (mut r, mut w) = tokio::io::split(&mut daemon);
        let relayed = relay(job, true, rx, &mut r, &mut w, stopping);
        tokio::pin!(relayed);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut relayed)
                .await
                .is_err(),
            "the answer, and so the attach's count, lasts while the client has not read it"
        );
        let mut got = vec![0u8; 13];
        let (read, done) = tokio::join!(client.read_exact(&mut got), relayed);
        read.unwrap();
        done.unwrap();
        assert_eq!(got, b"opublished\nx0");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopping_daemon_gives_up_a_client_that_does_not_read() {
        let (job, rx, mut daemon, _client) = job_and_client("published", 4);
        let (stop, stopping) = watch::channel(false);
        let (mut r, mut w) = tokio::io::split(&mut daemon);
        stop.send_replace(true);
        let began = tokio::time::Instant::now();

        relay(job, true, rx, &mut r, &mut w, stopping).await.unwrap();

        assert_eq!(began.elapsed(), LAST_WAIT);
    }
}
