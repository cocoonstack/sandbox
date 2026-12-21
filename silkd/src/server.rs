//! Connection handling: dispatch request frames back to back, forwarding each RPC's client input over a channel, until the peer closes.

use std::borrow::Cow;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::proc::{Chunk, Table, write_chunk};
use crate::proto::{self, ErrorKind, ExecReq, Request, Response};
use crate::sysutil;
use crate::{exec, forward, fs, tun};
#[cfg(unix)]
use crate::{find, git, lsp, pty, session, tree, watch};

type Parsed = serde_json::Result<Request>;
type Feeder<R> = JoinHandle<(R, Option<Parsed>)>;

/// Shared daemon state handed to every connection.
pub struct State {
    pub table: Table,
    #[cfg(unix)]
    pub sessions: session::Table,
    #[cfg(unix)]
    pub lsp: lsp::Broker,
    pub started: Instant,
}

impl State {
    pub fn new() -> Self {
        Self {
            table: Table::default(),
            #[cfg(unix)]
            sessions: session::Table::default(),
            #[cfg(unix)]
            lsp: lsp::Broker::default(),
            started: Instant::now(),
        }
    }

    pub async fn serve<R, W>(&self, mut reader: R, mut writer: W) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        let mut line = Vec::new();
        let mut next: Option<Parsed> = None;
        let mut served = false;
        loop {
            let parsed = match next.take() {
                Some(parsed) => parsed,
                None => {
                    if !proto::read_frame_into(&mut reader, &mut line).await? {
                        return Ok(());
                    }
                    serde_json::from_slice(&line)
                }
            };
            let req = match parsed {
                Ok(req) => req,
                Err(e) => {
                    return proto::error_frame(
                        &mut writer,
                        ErrorKind::BadRequest,
                        format!("parse: {e}"),
                    )
                    .await;
                }
            };
            // a finished RPC's input frames can still be in flight
            if served && req.is_continuation() {
                continue;
            }
            served = true;
            (reader, next) = self.dispatch(req, reader, &mut writer).await?;
        }
    }

    /// Runs one RPC and hands the reader back with the request the feeder read past it, if any.
    async fn dispatch<R, W>(
        &self,
        req: Request,
        mut reader: R,
        writer: &mut W,
    ) -> std::io::Result<(R, Option<Parsed>)>
    where
        R: AsyncBufRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        let res = match req {
            Request::Info => self.info(writer).await,
            Request::Ps => self.ps(writer).await,
            Request::Kill { pid, signal } => self.kill(writer, pid, signal).await,
            Request::Logs { pid } => self.logs(writer, pid).await,
            Request::Attach { pid } => self.attach(&mut reader, writer, pid).await,
            Request::Exec(e) => return self.exec(e, reader, writer).await,
            #[cfg(unix)]
            Request::SessionCreate { id, cwd, env } => {
                match self.sessions.create(id, cwd.as_deref(), &env).await {
                    Ok(id) => proto::write_frame(writer, &Response::SessionCreated { id }).await,
                    Err(e) => {
                        let kind = exec::spawn_kind(&e);
                        proto::error_frame(writer, kind, format!("session create: {e}")).await
                    }
                }
            }
            #[cfg(unix)]
            Request::SessionList => {
                proto::write_frame(
                    writer,
                    &Response::Sessions {
                        sessions: self.sessions.list(),
                    },
                )
                .await
            }
            #[cfg(unix)]
            Request::SessionRm { id } => {
                if self.sessions.remove(&id) {
                    proto::write_frame(writer, &Response::Done).await
                } else {
                    proto::error_frame(writer, ErrorKind::NotFound, "no such session").await
                }
            }
            Request::FsWrite { path, mode } => fs::write(&mut reader, writer, &path, mode).await,
            Request::FsRead { path } => fs::read(writer, path).await,
            Request::FsList { path } => fs::list(writer, path).await,
            Request::FsStat { path } => fs::stat(writer, &path).await,
            Request::FsMkdir { path, parents } => fs::mkdir(writer, &path, parents).await,
            Request::FsRm { path, recursive } => fs::rm(writer, &path, recursive).await,
            Request::FsRename { from, to } => fs::rename(writer, &from, &to).await,
            #[cfg(unix)]
            Request::FsPush { dest } => tree::push(&mut reader, writer, &dest).await,
            #[cfg(unix)]
            Request::FsPull { path } => tree::pull(writer, &path).await,
            #[cfg(unix)]
            Request::FsFind {
                path,
                pattern,
                glob,
            } => find::find(&mut reader, writer, path, pattern, glob.as_deref()).await,
            #[cfg(unix)]
            Request::FsReplace {
                files,
                pattern,
                replacement,
            } => find::replace(writer, files, pattern, replacement).await,
            #[cfg(unix)]
            Request::FsWatch { path, recursive } => {
                watch::watch(&mut reader, writer, path, recursive).await
            }
            #[cfg(unix)]
            Request::PtyOpen(req) => {
                let (rx, _, feeder) = spawn_feeder(reader);
                let res = pty::open(&self.table, now_secs(), req, rx, writer).await;
                return finish_feeder(feeder, res).await;
            }
            #[cfg(unix)]
            Request::PtyResize { pid, cols, rows } => {
                pty::resize(&self.table, writer, pid, cols, rows).await
            }
            #[cfg(unix)]
            Request::LspStart { language, root } => {
                self.lsp.start(writer, &language, root.as_deref()).await
            }
            #[cfg(unix)]
            Request::LspRequest { server_id } => {
                let (rx, _, feeder) = spawn_feeder(reader);
                let res = self.lsp.request(rx, writer, &server_id).await;
                return finish_feeder(feeder, res).await;
            }
            #[cfg(unix)]
            Request::LspStop { server_id } => self.lsp.stop(writer, &server_id).await,
            Request::TunUp => tun_switch(writer, "tun up", tun::up).await,
            Request::TunDown => {
                tun_switch(writer, "tun down", || {
                    tun::down();
                    Ok(())
                })
                .await
            }
            Request::Resume { unix_ms } => resume(writer, unix_ms).await,
            Request::PortForward { port } => {
                let (rx, gone, feeder) = spawn_feeder(reader);
                let res = forward::run(port, rx, gone, writer).await;
                return finish_feeder(feeder, res).await;
            }
            #[cfg(unix)]
            Request::GitClone {
                url,
                path,
                branch,
                depth,
                auth,
            } => {
                git::clone(
                    &mut reader,
                    writer,
                    &url,
                    &path,
                    branch.as_deref(),
                    depth,
                    auth.as_deref(),
                )
                .await
            }
            #[cfg(unix)]
            Request::GitStatus { path } => git::status(writer, &path).await,
            #[cfg(unix)]
            Request::GitAdd { path, files } => git::add(writer, &path, &files).await,
            #[cfg(unix)]
            Request::GitCommit {
                path,
                message,
                author,
            } => git::commit(writer, &path, &message, &author).await,
            #[cfg(unix)]
            Request::GitPush { path, auth } => {
                git::net_verb(&mut reader, writer, &path, auth.as_deref(), "push").await
            }
            #[cfg(unix)]
            Request::GitPull { path, auth } => {
                git::net_verb(&mut reader, writer, &path, auth.as_deref(), "pull").await
            }
            #[cfg(unix)]
            Request::GitBranch { path, action, name } => {
                git::branch(writer, &path, action, name.as_deref()).await
            }
            #[cfg(windows)]
            Request::SessionCreate { .. }
            | Request::SessionList
            | Request::SessionRm { .. }
            | Request::FsPush { .. }
            | Request::FsPull { .. }
            | Request::FsFind { .. }
            | Request::FsReplace { .. }
            | Request::FsWatch { .. }
            | Request::PtyOpen(_)
            | Request::PtyResize { .. }
            | Request::LspStart { .. }
            | Request::LspRequest { .. }
            | Request::LspStop { .. }
            | Request::GitClone { .. }
            | Request::GitStatus { .. }
            | Request::GitAdd { .. }
            | Request::GitCommit { .. }
            | Request::GitPush { .. }
            | Request::GitPull { .. }
            | Request::GitBranch { .. } => {
                proto::error_frame(writer, ErrorKind::Unimplemented, "not supported on windows")
                    .await
            }
            Request::Stdin { .. }
            | Request::StdinClose
            | Request::Data { .. }
            | Request::DataEnd => {
                proto::error_frame(writer, ErrorKind::BadRequest, "stray data/stdin frame").await
            }
        };
        res.map(|()| (reader, None))
    }

    async fn exec<R, W>(
        &self,
        e: ExecReq,
        reader: R,
        writer: &mut W,
    ) -> std::io::Result<(R, Option<Parsed>)>
    where
        R: AsyncBufRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        if e.argv.is_empty() {
            proto::error_frame(writer, ErrorKind::BadRequest, "argv must not be empty").await?;
            return Ok((reader, None));
        }
        if e.detach && e.session.is_some() {
            proto::error_frame(
                writer,
                ErrorKind::BadRequest,
                "detach is not supported with session",
            )
            .await?;
            return Ok((reader, None));
        }
        #[cfg(windows)]
        if e.session.is_some() {
            proto::error_frame(
                writer,
                ErrorKind::Unimplemented,
                "sessions are not supported on windows",
            )
            .await?;
            return Ok((reader, None));
        }
        #[cfg(unix)]
        if let Some(sid) = e.session.as_deref() {
            match self.sessions.get(sid) {
                Some(sess) => {
                    if !sess.run(&e.argv, writer).await {
                        self.sessions.remove_if(sid, &sess);
                    }
                }
                None => proto::error_frame(writer, ErrorKind::NotFound, "no such session").await?,
            }
            return Ok((reader, None));
        }
        let (rx, _, feeder) = spawn_feeder(reader);
        let res = exec::run(&self.table, now_secs(), e, rx, writer).await;
        finish_feeder(feeder, res).await
    }

    async fn info<W: AsyncWrite + Unpin>(&self, w: &mut W) -> std::io::Result<()> {
        proto::write_frame(
            w,
            &Response::Info {
                version: Cow::Borrowed(env!("CARGO_PKG_VERSION")),
                uptime_secs: self.started.elapsed().as_secs(),
                procs: self.table.len(),
                #[cfg(unix)]
                sessions: self.sessions.len(),
                #[cfg(windows)]
                sessions: 0,
                os: Some(Cow::Borrowed(std::env::consts::OS)),
            },
        )
        .await
    }

    async fn ps<W: AsyncWrite + Unpin>(&self, w: &mut W) -> std::io::Result<()> {
        let mut procs = self.table.list();
        procs.sort_by_key(|p| p.pid);
        proto::write_frame(w, &Response::Procs { procs }).await
    }

    async fn kill<W: AsyncWrite + Unpin>(
        &self,
        w: &mut W,
        pid: u32,
        signal: Option<i32>,
    ) -> std::io::Result<()> {
        #[cfg(windows)]
        if signal.is_some_and(|s| s != sysutil::SIGKILL) {
            return proto::error_frame(
                w,
                ErrorKind::Unimplemented,
                "signals other than kill are not supported on windows",
            )
            .await;
        }
        let Some(proc) = self.table.get_or_not_found(w, pid).await? else {
            return Ok(());
        };
        proc.signal_group(signal.unwrap_or(sysutil::SIGKILL));
        proto::write_frame(w, &Response::Done).await
    }

    async fn logs<W: AsyncWrite + Unpin>(&self, w: &mut W, pid: u32) -> std::io::Result<()> {
        let Some(proc) = self.table.get_or_not_found(w, pid).await? else {
            return Ok(());
        };
        let (replay, exit) = proc.replay();
        let mut frame = Vec::new();
        for chunk in replay {
            write_chunk(w, &mut frame, chunk).await?;
        }
        if let Some(code) = exit {
            proto::write_frame(w, &Response::Exit { code }).await?;
        }
        proto::write_frame(w, &Response::Done).await
    }

    async fn attach<R, W>(&self, reader: &mut R, w: &mut W, pid: u32) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let Some(proc) = self.table.get_or_not_found(w, pid).await? else {
            return Ok(());
        };
        let (replay, mut rx, exit) = proc.attach_stream();
        let mut frame = Vec::new();
        for chunk in replay {
            write_chunk(w, &mut frame, chunk).await?;
        }
        if let Some(code) = exit {
            return proto::write_frame(w, &Response::Exit { code }).await;
        }
        let mut pipelined = false;
        loop {
            tokio::select! {
                biased;
                recv = rx.recv() => match recv {
                    Ok(Chunk::Exit(code)) => {
                        return proto::write_frame(w, &Response::Exit { code }).await;
                    }
                    Ok(chunk) => write_chunk(w, &mut frame, chunk).await?,
                    Err(_) => continue,
                },
                r = reader.fill_buf(), if !pipelined => {
                    if !matches!(r, Ok(buf) if !buf.is_empty()) {
                        return Ok(());
                    }
                    pipelined = true;
                }
            }
        }
    }
}

impl Default for State {
    fn default() -> Self {
        Self::new()
    }
}

fn spawn_feeder<R>(reader: R) -> (mpsc::Receiver<Request>, oneshot::Receiver<()>, Feeder<R>)
where
    R: AsyncBufRead + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    let (gone_tx, gone) = oneshot::channel();
    (rx, gone, tokio::spawn(feed_client(reader, tx, gone_tx)))
}

/// Joins the feeder once its RPC is done; a failed RPC aborts it instead, the connection being gone.
async fn finish_feeder<R>(
    feeder: Feeder<R>,
    res: std::io::Result<()>,
) -> std::io::Result<(R, Option<Parsed>)> {
    if let Err(e) = res {
        feeder.abort();
        return Err(e);
    }
    feeder.await.map_err(std::io::Error::other)
}

/// Reads the client's frames during a streaming RPC: input frames go to the handler, the next request ends the feed.
async fn feed_client<R>(
    mut reader: R,
    tx: mpsc::Sender<Request>,
    gone: oneshot::Sender<()>,
) -> (R, Option<Parsed>)
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    while let Ok(true) = proto::read_frame_into(&mut reader, &mut line).await {
        let req = match proto::parse_request(&line, &mut Vec::new()) {
            Ok(req) if req.is_continuation() => req,
            parsed => return (reader, Some(parsed)),
        };
        // a closed channel is a finished handler, whose late input is dropped
        let _ = tx.send(req).await;
    }
    let _ = gone.send(());
    (reader, None)
}

/// Runs a blocking tun switch off the async workers and answers `done` or the error.
async fn tun_switch<W: AsyncWrite + Unpin>(
    w: &mut W,
    what: &str,
    switch: fn() -> std::io::Result<()>,
) -> std::io::Result<()> {
    match tokio::task::spawn_blocking(switch)
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
    {
        Ok(()) => proto::write_frame(w, &Response::Done).await,
        Err(e) => proto::error_frame(w, ErrorKind::Internal, format!("{what}: {e}")).await,
    }
}

#[cfg(windows)]
async fn resume<W: AsyncWrite + Unpin>(w: &mut W, unix_ms: u64) -> std::io::Result<()> {
    let clock = sysutil::set_system_time(unix_ms);
    let sockets = crate::vsock_win::interrupt_earlier();
    let failed = match (clock, sockets) {
        (Ok(()), Ok(())) => return proto::write_frame(w, &Response::Done).await,
        (Err(e), Ok(())) => format!("resume: set time: {e}"),
        (Ok(()), Err(e)) => format!("resume: interrupt sockets: {e}"),
        (Err(c), Err(s)) => format!("resume: set time: {c}; interrupt sockets: {s}"),
    };
    proto::error_frame(w, ErrorKind::Internal, failed).await
}

#[cfg(not(windows))]
async fn resume<W: AsyncWrite + Unpin>(w: &mut W, _unix_ms: u64) -> std::io::Result<()> {
    proto::error_frame(
        w,
        ErrorKind::Unimplemented,
        "resume is not supported on this platform",
    )
    .await
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
