//! The little HTTP/1.1 that Docker's plugin API needs, over a unix socket: one POST with a
//! JSON body per connection, answered with a JSON body, and the connection closed.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// The largest request head and body taken.
const MAX_HEAD: usize = 16 << 10;
const MAX_BODY: usize = 1 << 20;
/// How long a client may take to send its request.
const REQUEST_WAIT: Duration = Duration::from_secs(10);
/// The content type of Docker's plugin API.
pub(crate) const PLUGIN_JSON: &str = "application/vnd.docker.plugins.v1+json";

/// A request: its path and body.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) path: String,
    pub(crate) body: Vec<u8>,
}

/// An answer: its status and JSON body.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

/// Whether the client of a request still waits for its answer.
#[derive(Clone, Debug)]
pub(crate) struct Caller(watch::Receiver<bool>);

impl Caller {
    /// A caller, and what tells it its client has left.
    pub(crate) fn new() -> (watch::Sender<bool>, Caller) {
        let (tx, rx) = watch::channel(false);
        (tx, Caller(rx))
    }

    /// Whether the client has closed its connection.
    pub(crate) fn gone(&self) -> bool {
        *self.0.borrow()
    }

    /// Resolves once the client has closed its connection; never when nothing will say so.
    pub(crate) async fn left(&self) {
        let mut rx = self.0.clone();
        if rx.wait_for(|gone| *gone).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Reads one request from `r`.
pub(crate) async fn read_request(r: &mut (impl AsyncRead + Unpin)) -> Result<Request> {
    let mut buf = Vec::with_capacity(1024);
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HEAD {
            bail!("a request head over {MAX_HEAD} bytes");
        }
        let mut chunk = [0u8; 4096];
        let n = r.read(&mut chunk).await?;
        if n == 0 {
            bail!("the connection closed inside the request head");
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut req = httparse::Request::new(&mut headers);
    let parsed = req.parse(&buf[..head_end]).context("parse the request head")?;
    if parsed.is_partial() {
        bail!("a partial request head");
    }
    let path = req.path.context("a request without a path")?.to_owned();
    let mut len = 0usize;
    for h in req.headers.iter() {
        if h.name.eq_ignore_ascii_case("transfer-encoding") {
            bail!("a request body must come with Content-Length");
        }
        if h.name.eq_ignore_ascii_case("content-length") {
            len = std::str::from_utf8(h.value)
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .context("a bad Content-Length")?;
        }
    }
    if len > MAX_BODY {
        bail!("a request body of {len} bytes");
    }
    let mut body = buf.split_off(head_end);
    if body.len() > len {
        body.truncate(len);
    }
    let have = body.len();
    body.resize(len, 0);
    r.read_exact(&mut body[have..]).await?;
    Ok(Request { path, body })
}

/// Writes `a` to `w` as an HTTP answer that closes the connection.
pub(crate) async fn write_answer(w: &mut (impl AsyncWrite + Unpin), a: &Answer) -> std::io::Result<()> {
    let reason = if a.status == 200 { "OK" } else { "Error" };
    let head = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: {PLUGIN_JSON}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        a.status,
        a.body.len()
    );
    w.write_all(head.as_bytes()).await?;
    w.write_all(&a.body).await?;
    w.flush().await
}

/// Answers every request on `l` with `handle`, each on its own task, until `stop` resolves; then
/// waits for the requests in progress. The [`Caller`] given with a request says once its client
/// has closed the connection; the answer to such a request is not written.
pub(crate) async fn serve<H, F>(l: UnixListener, handle: H, stop: impl Future<Output = ()>)
where
    H: Fn(Request, Caller) -> F + Send + Sync + 'static,
    F: Future<Output = Answer> + Send + 'static,
{
    let handle = Arc::new(handle);
    let mut tasks = JoinSet::new();
    tokio::pin!(stop);
    loop {
        let c = tokio::select! {
            () = &mut stop => break,
            c = l.accept() => c,
        };
        while tasks.try_join_next().is_some() {}
        let (mut c, _) = match c {
            Ok(c) => c,
            Err(e) => {
                eprintln!("accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let handle = Arc::clone(&handle);
        tasks.spawn(async move {
            let req = match tokio::time::timeout(REQUEST_WAIT, read_request(&mut c)).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    let body = serde_json::json!({"Err": format!("{e:#}")}).to_string();
                    let _ = write_answer(
                        &mut c,
                        &Answer {
                            status: 400,
                            body: body.into_bytes(),
                        },
                    )
                    .await;
                    return;
                }
                Err(_) => return,
            };
            let (left, caller) = Caller::new();
            let (mut rd, mut wr) = c.split();
            let work = handle(req, caller);
            tokio::pin!(work);
            let mut here = true;
            let mut extra = [0u8; 64];
            let a = loop {
                tokio::select! {
                    a = &mut work => break a,
                    n = rd.read(&mut extra), if here => {
                        if !matches!(n, Ok(n) if n > 0) {
                            here = false;
                            left.send_replace(true);
                        }
                    }
                }
            };
            if here && let Err(e) = write_answer(&mut wr, &a).await {
                eprintln!("answer: {e}");
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// Sends `body` to `path` on the server at `socket` and returns the answer.
pub(crate) async fn call(socket: &Path, path: &str, body: &[u8]) -> Result<Answer> {
    let mut c = UnixStream::connect(socket).await.with_context(|| {
        format!(
            "connect to the volume plugin at {}; is pando-volume.service running, and are you root \
             or in its group?",
            socket.display()
        )
    })?;
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: pando\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    c.write_all(head.as_bytes()).await?;
    c.write_all(body).await?;
    let mut buf = Vec::new();
    c.read_to_end(&mut buf).await?;
    parse_answer(&buf)
}

/// Parses an HTTP answer that ends with its connection.
fn parse_answer(buf: &[u8]) -> Result<Answer> {
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut res = httparse::Response::new(&mut headers);
    let head = match res.parse(buf).context("parse the answer")? {
        httparse::Status::Complete(n) => n,
        httparse::Status::Partial => bail!("the plugin closed the connection inside its answer"),
    };
    Ok(Answer {
        status: res.code.context("an answer without a status")?,
        body: buf[head..].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_request_with_its_body_reads_whole() {
        let raw =
            b"POST /VolumeDriver.Mount HTTP/1.1\r\nHost: x\r\nContent-Length: 14\r\n\r\n{\"Name\":\"v1\"}\n";
        let r = read_request(&mut &raw[..]).await.unwrap();
        assert_eq!(r.path, "/VolumeDriver.Mount");
        assert_eq!(r.body, b"{\"Name\":\"v1\"}\n");
        let empty = b"POST /Plugin.Activate HTTP/1.1\r\nHost: x\r\n\r\n";
        let r = read_request(&mut &empty[..]).await.unwrap();
        assert_eq!(r.body, b"");
    }

    #[tokio::test]
    async fn bad_requests_are_refused() {
        let chunked = b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        assert!(read_request(&mut &chunked[..]).await.is_err());
        let short = b"POST /a HTTP/1.1\r\nContent-Length: 10\r\n\r\n{}";
        assert!(read_request(&mut &short[..]).await.is_err());
        let huge = format!("POST /a HTTP/1.1\r\nContent-Length: {}\r\n\r\n", MAX_BODY + 1);
        assert!(read_request(&mut huge.as_bytes()).await.is_err());
        let endless = vec![b'a'; MAX_HEAD + 8192];
        assert!(read_request(&mut &endless[..]).await.is_err());
    }

    #[tokio::test]
    async fn an_answer_round_trips() {
        let mut b = Vec::new();
        let a = Answer {
            status: 500,
            body: b"{\"Err\":\"no\"}".to_vec(),
        };
        write_answer(&mut b, &a).await.unwrap();
        let text = String::from_utf8(b.clone()).unwrap();
        assert!(
            text.contains("Content-Type: application/vnd.docker.plugins.v1+json\r\n"),
            "{text}"
        );
        assert_eq!(parse_answer(&b).unwrap(), a);
    }

    #[tokio::test]
    async fn a_server_answers_over_its_socket() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("p.sock");
        let l = UnixListener::bind(&socket).unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve(
            l,
            |r: Request, _: Caller| async move {
                Answer {
                    status: 200,
                    body: [r.path.as_bytes(), b" ", &r.body].concat(),
                }
            },
            async {
                let _ = stopped.await;
            },
        ));
        let a = call(&socket, "/Plugin.Activate", b"{}").await.unwrap();
        assert_eq!(a.status, 200);
        assert_eq!(a.body, b"/Plugin.Activate {}");
        stop.send(()).unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_handler_learns_that_its_client_left() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("p.sock");
        let l = UnixListener::bind(&socket).unwrap();
        let (saw, mut seen) = tokio::sync::mpsc::unbounded_channel::<bool>();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve(
            l,
            move |_: Request, c: Caller| {
                let saw = saw.clone();
                async move {
                    c.left().await;
                    let _ = saw.send(c.gone());
                    Answer {
                        status: 200,
                        body: b"{}".to_vec(),
                    }
                }
            },
            async {
                let _ = stopped.await;
            },
        ));
        let mut c = UnixStream::connect(&socket).await.unwrap();
        c.write_all(b"POST /VolumeDriver.Mount HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}")
            .await
            .unwrap();
        drop(c);
        let got = tokio::time::timeout(Duration::from_secs(5), seen.recv())
            .await
            .unwrap();
        assert_eq!(got, Some(true));
        stop.send(()).unwrap();
        server.await.unwrap();
    }
}
