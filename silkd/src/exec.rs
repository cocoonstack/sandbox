//! exec handler: a detached exec returns after `started` and stays in the table for attach/logs.

#[cfg(unix)]
use std::borrow::Cow;
#[cfg(unix)]
use std::collections::HashMap;
#[cfg(unix)]
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

#[cfg(unix)]
use nix::unistd::{AccessFlags, access};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;
#[cfg(windows)]
use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CREATE_SUSPENDED};

use crate::proc::{Chunk, Proc, Table, write_chunk};
use crate::proto::{self, ErrorKind, ExecReq, Request, Response};
use crate::sysutil;

/// Post-exit drain window; it bounds a daemonizing grandchild, and a stalled client loses the undrained tail.
const POST_EXIT_DRAIN: Duration = Duration::from_secs(2);
/// How long an exited detached process stays in the table for a late `logs`/`attach`.
const REAP_DELAY: Duration = Duration::from_secs(300);
/// Foreground output depth; while the child runs it backpressures here instead of dropping output.
const FG_CAP: usize = 256;

/// Runs an exec request, writing response frames to `out`; the dispatcher guarantees argv is non-empty.
pub async fn run<W>(
    table: &Table,
    now_secs: u64,
    req: ExecReq,
    client: mpsc::Receiver<Request>,
    out: &mut W,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    #[cfg(unix)]
    let claim_text = sysutil::claim_env();
    #[cfg(unix)]
    let claim = sysutil::parse_env_file(&claim_text);
    #[cfg(unix)]
    let program = if req.user.is_none() {
        resolve_program(&req.argv[0], effective_path(&req.env, &claim))
    } else {
        None
    };
    #[cfg(unix)]
    let mut cmd = Command::new(program.as_deref().unwrap_or(Path::new(&req.argv[0])));
    #[cfg(windows)]
    let mut cmd = Command::new(&req.argv[0]);
    #[cfg(unix)]
    cmd.arg0(&req.argv[0]);
    cmd.args(&req.argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(!req.detach);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(unix)]
    {
        cmd.env_clear();
        cmd.envs(sysutil::base_env().iter().copied());
        cmd.envs(claim.iter().map(|(k, v)| (*k, &**v)));
    }
    #[cfg(windows)]
    {
        cmd.creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
        sysutil::align_proxy_env(&mut cmd);
        sysutil::apply_claim_env(&mut cmd);
    }
    cmd.envs(&req.env);
    if let Err(e) = sysutil::apply_cwd_user(&mut cmd, req.cwd.as_deref(), req.user.as_deref()) {
        return proto::error_frame(out, ErrorKind::BadRequest, e).await;
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return proto::error_frame(out, spawn_kind(&e), format!("spawn: {e}")).await;
        }
    };

    let pid = child.id().unwrap_or(0);
    #[cfg(windows)]
    let job = match sysutil::job_start(&child) {
        Ok(job) => job,
        Err(e) => {
            let _ = child.kill().await;
            return proto::error_frame(out, ErrorKind::Internal, format!("spawn: {e}")).await;
        }
    };
    #[cfg(unix)]
    let proc = table.register(pid, req.argv, req.detach, now_secs);
    #[cfg(windows)]
    let proc = table.register(pid, req.argv, req.detach, now_secs, job);
    if let Err(e) = proto::write_frame(out, &Response::Started { pid }).await {
        // the client never learned this pid, so nothing else will ever reap the child.
        table.remove_if(pid, &proc);
        let _ = child.start_kill();
        return Err(e);
    }

    let stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    // a backpressured mpsc paces the child to the foreground client; attachers ride the lossy broadcast.
    let (fg_tx, mut fg_rx) = mpsc::channel::<Chunk>(FG_CAP);
    let (pump_fg, sup_fg) = (!req.detach).then(|| (fg_tx.clone(), fg_tx)).unzip();

    let mut pump = tokio::spawn(pump_out(Arc::clone(&proc), stdout, stderr, pump_fg));
    // stdin rides its own task so a slow write cannot stall output or reaping.
    let stdin_task = tokio::spawn(pump_stdin(stdin.filter(|_| !req.detach), client));

    let sup_proc = Arc::clone(&proc);
    let supervise = tokio::spawn(async move {
        let code = child.wait().await.map_or(-1, sysutil::exit_code);
        if timeout(POST_EXIT_DRAIN, &mut pump).await.is_err() {
            pump.abort();
        }
        sup_proc.finish(code);
        if let Some(fg) = sup_fg {
            let _ = fg.send(Chunk::Exit(code)).await;
        }
        code
    });

    if req.detach {
        let table = table.clone();
        let proc = Arc::clone(&proc);
        tokio::spawn(async move {
            let _ = supervise.await;
            tokio::time::sleep(REAP_DELAY).await;
            table.remove_if(pid, &proc);
        });
        return Ok(());
    }

    if let Err(e) = stream_to_client(&mut fg_rx, out).await {
        proc.signal_group(sysutil::SIGKILL);
        drop(fg_rx);
        stdin_task.abort();
        let _ = supervise.await;
        table.remove_if(pid, &proc);
        return Err(e);
    }
    let code = supervise.await.unwrap_or(-1);
    stdin_task.abort();
    table.remove_if(pid, &proc);
    proto::write_frame(out, &Response::Exit { code })
        .await
        .inspect_err(|_| proc.signal_group(sysutil::SIGKILL))
}

/// A missing or unrunnable argv or cwd is the caller's mistake; anything else is the guest's.
pub(crate) fn spawn_kind(e: &std::io::Error) -> ErrorKind {
    match e.kind() {
        std::io::ErrorKind::NotFound
        | std::io::ErrorKind::NotADirectory
        | std::io::ErrorKind::PermissionDenied
        | std::io::ErrorKind::InvalidInput => ErrorKind::BadRequest,
        _ => ErrorKind::Internal,
    }
}

async fn stream_to_client<W>(rx: &mut mpsc::Receiver<Chunk>, out: &mut W) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut frame = Vec::new();
    while let Some(chunk) = rx.recv().await {
        if matches!(chunk, Chunk::Exit(_)) {
            return Ok(());
        }
        write_chunk(out, &mut frame, chunk).await?;
    }
    Ok(())
}

/// Reads both streams in this one task, so a nested spawn cannot outlive the pump abort.
async fn pump_out(
    proc: Arc<Proc>,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    fg: Option<mpsc::Sender<Chunk>>,
) {
    let fg = fg.as_ref();
    let out = async {
        if let Some(s) = stdout {
            copy_stream(s, &proc, false, fg).await;
        }
    };
    let err = async {
        if let Some(s) = stderr {
            copy_stream(s, &proc, true, fg).await;
        }
    };
    tokio::join!(out, err);
}

async fn copy_stream<R>(mut r: R, proc: &Proc, stderr: bool, fg: Option<&mpsc::Sender<Chunk>>)
where
    R: AsyncRead + Unpin,
{
    let make: fn(Arc<[u8]>) -> Chunk = if stderr { Chunk::Stderr } else { Chunk::Stdout };
    let mut buf = [0u8; proto::READ_CHUNK];
    loop {
        let n = match r.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let Some(fg) = fg else {
            proc.emit_bytes(stderr, &buf[..n]);
            continue;
        };
        let chunk = make(buf[..n].into());
        proc.emit(&chunk);
        if fg.send(chunk).await.is_err() {
            break;
        }
    }
}

async fn pump_stdin(stdin: Option<ChildStdin>, mut client: mpsc::Receiver<Request>) {
    let Some(mut sink) = stdin else { return };
    while let Some(frame) = client.recv().await {
        match frame {
            Request::Stdin { data } => {
                if sink.write_all(&data).await.is_err() {
                    return;
                }
            }
            Request::StdinClose => break,
            _ => {}
        }
    }
    let _ = sink.shutdown().await;
}

/// The PATH the child sees: the request's, else the claim's, else the base environment's.
#[cfg(unix)]
fn effective_path<'a>(
    req: &'a HashMap<String, String>,
    claim: &'a [(&str, Cow<'_, str>)],
) -> Option<&'a str> {
    req.get("PATH")
        .map(String::as_str)
        .or_else(|| {
            claim
                .iter()
                .rev()
                .find(|(k, _)| *k == "PATH")
                .map(|(_, v)| &**v)
        })
        .or_else(|| {
            sysutil::base_env()
                .iter()
                .find(|(k, _)| *k == "PATH")
                .map(|(_, v)| *v)
        })
}

/// Resolves a bare program on an all-absolute `path`, so std can posix_spawn it.
#[cfg(unix)]
fn resolve_program(name: &str, path: Option<&str>) -> Option<PathBuf> {
    if name.is_empty() || name.contains('/') {
        return None;
    }
    for dir in path?.split(':') {
        if !dir.starts_with('/') {
            return None;
        }
        let candidate = Path::new(dir).join(name);
        if candidate.is_file() && access(&candidate, AccessFlags::X_OK).is_ok() {
            return Some(candidate);
        }
    }
    None
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn program(dir: &Path, name: &str, mode: u32) {
        let path = dir.join(name);
        std::fs::write(&path, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn resolve_program_takes_the_first_executable_on_path() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        program(a.path(), "tool", 0o644);
        program(b.path(), "tool", 0o755);
        let path = format!("{}:{}", a.path().display(), b.path().display());
        assert_eq!(
            resolve_program("tool", Some(&path)),
            Some(b.path().join("tool"))
        );
        assert_eq!(resolve_program("missing", Some(&path)), None);
    }

    #[test]
    fn resolve_program_leaves_paths_and_relative_entries_to_execvp() {
        let dir = tempfile::tempdir().unwrap();
        program(dir.path(), "tool", 0o755);
        let after_relative = format!("bin:{}", dir.path().display());
        assert_eq!(resolve_program("tool", Some(&after_relative)), None);
        assert_eq!(
            resolve_program("./tool", Some(&dir.path().display().to_string())),
            None
        );
        assert_eq!(resolve_program("tool", None), None);
    }

    #[test]
    fn effective_path_prefers_the_request_then_the_claim() {
        let req = HashMap::from([("PATH".to_string(), "/req".to_string())]);
        let claim = vec![("PATH", Cow::from("/claim"))];
        assert_eq!(effective_path(&req, &claim), Some("/req"));
        assert_eq!(effective_path(&HashMap::new(), &claim), Some("/claim"));
        assert!(effective_path(&HashMap::new(), &[]).is_some_and(|p| p.contains("/usr/bin")));
    }
}
