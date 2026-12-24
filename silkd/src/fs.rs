//! Filesystem verbs: the vsock boundary is the trust boundary, so paths are taken as-is.

use std::io::{self, Read};
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
#[cfg(windows)]
use std::os::windows::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use tokio::fs;
use tokio::io::{AsyncBufRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::proto::{
    self, BULK_CHUNK, DirEntry, ErrorKind, FileInfo, FileKind, Response, err_frame,
};
use crate::sysutil;

/// Entries per `entries` frame; a worst-case 1.6KiB entry keeps a full batch under MAX_FRAME.
pub const LIST_BATCH: usize = 4096;

/// Streams client `data` frames into `path` via a temp file renamed only on clean completion.
pub async fn write<R, W>(reader: &mut R, w: &mut W, path: &str, mode: Option<u32>) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let path = Path::new(path);
    let (tmp, mut file) = match create_tmp(path, mode).await {
        Ok(created) => created,
        Err(e) => return err_frame(w, &e, "create").await,
    };

    let outcome = proto::feed_data_frames(reader, &mut file).await.and(
        file.flush()
            .await
            .map_err(|e| proto::FeedError::Io(e, "flush")),
    );
    drop(file);
    if let Err(fail) = outcome {
        let _ = fs::remove_file(&tmp).await;
        return proto::write_feed_error(w, fail).await;
    }
    if let Err(e) = commit_tmp(&tmp, path).await {
        return err_frame(w, &e, "commit").await;
    }
    proto::write_frame(w, &Response::Done).await
}

/// Streams the regular file at `path` back as `data` frames, then `done`.
pub async fn read<W: AsyncWrite + Unpin>(w: &mut W, path: String) -> io::Result<()> {
    // O_NONBLOCK keeps a writerless FIFO from parking the open
    // the kind check runs on the opened fd, so a path swap cannot turn the read into a device stream
    let opened = tokio::task::spawn_blocking(move || {
        #[cfg(unix)]
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)?;
        #[cfg(windows)]
        let file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(_) if std::fs::metadata(&path).is_ok_and(|m| m.is_dir()) => return Ok(None),
            Err(e) => return Err(e),
        };
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Ok(None);
        }
        let read = read_chunk(&file, meta.len().min(BULK_CHUNK as u64) as usize);
        Ok::<_, io::Error>(Some((file, read)))
    })
    .await
    .map_err(io::Error::other)?;
    let (file, head) = match opened {
        Ok(Some((file, Ok(head)))) => (file, head),
        Ok(Some((_, Err(e)))) => return err_frame(w, &e, "read").await,
        Ok(None) => {
            return proto::error_frame(w, ErrorKind::BadRequest, "not a regular file").await;
        }
        Err(e) => return err_frame(w, &e, "open").await,
    };
    let mut frame = Vec::new();
    if !head.is_empty() {
        proto::write_chunk_frame(w, &mut frame, "data", &head).await?;
    }
    if head.len() == BULK_CHUNK {
        let (tx, mut rx) = mpsc::channel(2);
        let rest = tokio::task::spawn_blocking(move || {
            loop {
                let chunk = read_chunk(&file, BULK_CHUNK);
                let more = chunk.as_ref().is_ok_and(|c| c.len() == BULK_CHUNK);
                if tx.blocking_send(chunk).is_err() || !more {
                    return;
                }
            }
        });
        while let Some(chunk) = rx.recv().await {
            match chunk {
                Ok(chunk) if chunk.is_empty() => {}
                Ok(chunk) => proto::write_chunk_frame(w, &mut frame, "data", &chunk).await?,
                Err(e) => return err_frame(w, &e, "read").await,
            }
        }
        rest.await.map_err(io::Error::other)?;
    }
    proto::write_frame(w, &Response::Done).await
}

/// Lists a directory as `entries` frames terminated by `done`, batched under the frame cap.
pub async fn list<W: AsyncWrite + Unpin>(w: &mut W, path: String) -> io::Result<()> {
    // one blocking-pool dispatch for the whole directory, not one per entry.
    let (tx, mut rx) = mpsc::channel::<Vec<DirEntry>>(2);
    let scan = tokio::task::spawn_blocking(move || scan_dir(&path, &tx));
    let mut failed = None;
    while let Some(entries) = rx.recv().await {
        if let Err(e) = proto::write_frame(w, &Response::Entries { entries }).await {
            failed = Some(e);
            break;
        }
    }
    drop(rx);
    let scanned = scan.await.map_err(io::Error::other)?;
    match failed {
        Some(e) => Err(e),
        None => match scanned {
            Ok(()) => proto::write_frame(w, &Response::Done).await,
            Err(e) => err_frame(w, &e, "read_dir").await,
        },
    }
}

/// Writes `bytes` to `path` via a sibling temp file renamed into place, so a reader never sees a partial file.
pub async fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let (tmp, mut file) = create_tmp(path, None).await?;
    let written = match file.write_all(bytes).await {
        Ok(()) => file.flush().await,
        Err(e) => Err(e),
    };
    drop(file);
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp).await;
        return Err(e);
    }
    commit_tmp(&tmp, path).await
}

/// Reports metadata for `path` (following symlinks).
pub async fn stat<W: AsyncWrite + Unpin>(w: &mut W, path: &str) -> io::Result<()> {
    let meta = match fs::metadata(path).await {
        Ok(m) => m,
        Err(e) => return err_frame(w, &e, "stat").await,
    };
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let info = FileInfo {
        kind: file_kind(&meta),
        size: meta.len(),
        #[cfg(unix)]
        mode: meta.permissions().mode() & 0o7777, // strip S_IFMT; kind carries the type
        #[cfg(windows)]
        mode: if meta.permissions().readonly() {
            0o444
        } else {
            0o666
        },
        mtime_epoch_secs: mtime,
    };
    proto::write_frame(w, &Response::Stat { info }).await
}

/// Creates a directory, with parents when `parents` is set.
pub async fn mkdir<W: AsyncWrite + Unpin>(w: &mut W, path: &str, parents: bool) -> io::Result<()> {
    let res = if parents {
        fs::create_dir_all(path).await
    } else {
        fs::create_dir(path).await
    };
    match res {
        Ok(()) => proto::write_frame(w, &Response::Done).await,
        Err(e) => err_frame(w, &e, "mkdir").await,
    }
}

/// Removes a file, or a directory (recursively when `recursive` is set).
pub async fn rm<W: AsyncWrite + Unpin>(w: &mut W, path: &str, recursive: bool) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path).await {
        Ok(m) => m,
        Err(e) => return err_frame(w, &e, "rm").await,
    };
    #[cfg(unix)]
    let dir_link = false;
    #[cfg(windows)]
    let dir_link = meta.file_type().is_symlink_dir();
    let res = if meta.is_dir() && recursive {
        fs::remove_dir_all(path).await
    } else if meta.is_dir() || dir_link {
        fs::remove_dir(path).await
    } else {
        fs::remove_file(path).await
    };
    match res {
        Ok(()) => proto::write_frame(w, &Response::Done).await,
        Err(e) => err_frame(w, &e, "rm").await,
    }
}

/// Renames `from` to `to` within the guest filesystem.
pub async fn rename<W: AsyncWrite + Unpin>(w: &mut W, from: &str, to: &str) -> io::Result<()> {
    match fs::rename(from, to).await {
        Ok(()) => proto::write_frame(w, &Response::Done).await,
        Err(e) => err_frame(w, &e, "rename").await,
    }
}

/// Reads `path` into `LIST_BATCH`-sized batches, stopping when the writer is gone.
fn scan_dir(path: &str, tx: &mpsc::Sender<Vec<DirEntry>>) -> io::Result<()> {
    let mut entries = Vec::new();
    for ent in std::fs::read_dir(path)? {
        let ent = ent?;
        let (kind, size) = match ent.metadata() {
            Ok(m) => (file_kind(&m), m.len()),
            Err(_) => (FileKind::Other, 0),
        };
        entries.push(DirEntry {
            name: ent
                .file_name()
                .into_string()
                .unwrap_or_else(|os| os.to_string_lossy().into_owned()),
            kind,
            size,
        });
        if entries.len() == LIST_BATCH && tx.blocking_send(std::mem::take(&mut entries)).is_err() {
            return Ok(());
        }
    }
    if !entries.is_empty() {
        let _ = tx.blocking_send(entries);
    }
    Ok(())
}

fn read_chunk(file: &std::fs::File, capacity: usize) -> io::Result<Vec<u8>> {
    let mut chunk = Vec::with_capacity(capacity);
    file.take(BULK_CHUNK as u64)
        .read_to_end(&mut chunk)
        .map(|_| chunk)
}

fn tmp_name(path: &Path) -> PathBuf {
    path.with_file_name(format!(".silkd-{}.tmp", sysutil::tmp_suffix()))
}

/// Creates the temp file exclusively under its final mode; without an explicit mode an overwrite inherits the destination's bits, and under root always its owner.
#[cfg(unix)]
async fn create_tmp(path: &Path, mode: Option<u32>) -> io::Result<(PathBuf, fs::File)> {
    let path = path.to_path_buf();
    let (tmp, file) = tokio::task::spawn_blocking(move || {
        let dest = std::fs::metadata(&path).ok();
        let effective =
            mode.or_else(|| dest.as_ref().map(|meta| meta.permissions().mode() & 0o7777));
        let tmp = tmp_name(&path);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(effective.unwrap_or(0o666))
            .open(&tmp)?;
        if let Err(e) = apply_dest_attrs(&file, dest.as_ref(), effective) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        Ok((tmp, file))
    })
    .await
    .map_err(io::Error::other)??;
    Ok((tmp, fs::File::from_std(file)))
}

#[cfg(unix)]
fn apply_dest_attrs(
    file: &std::fs::File,
    dest: Option<&std::fs::Metadata>,
    mode: Option<u32>,
) -> io::Result<()> {
    if let Some(dest) = dest
        && nix::unistd::geteuid().is_root()
    {
        let tmp = file.metadata()?;
        if (tmp.uid(), tmp.gid()) != (dest.uid(), dest.gid()) {
            std::os::unix::fs::fchown(file, Some(dest.uid()), Some(dest.gid()))?;
        }
    }
    if let Some(m) = mode {
        file.set_permissions(std::fs::Permissions::from_mode(m))?;
    }
    Ok(())
}

#[cfg(windows)]
async fn create_tmp(path: &Path, _mode: Option<u32>) -> io::Result<(PathBuf, fs::File)> {
    let tmp = tmp_name(path);
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .await?;
    Ok((tmp, file))
}

async fn commit_tmp(tmp: &Path, path: &Path) -> io::Result<()> {
    let outcome = fs::rename(tmp, path).await;
    if outcome.is_err() {
        let _ = fs::remove_file(tmp).await;
    }
    outcome
}

fn file_kind(meta: &std::fs::Metadata) -> FileKind {
    let t = meta.file_type();
    if t.is_dir() {
        FileKind::Dir
    } else if t.is_symlink() {
        FileKind::Symlink
    } else if t.is_file() {
        FileKind::File
    } else {
        FileKind::Other
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn write_atomic_refuses_a_planted_temp_name() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, "original").unwrap();
        let target = dir.path().join("x");
        let next: u64 = crate::sysutil::tmp_suffix()
            .rsplit('-')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        for seq in next + 1..next + 1000 {
            let name = format!(".silkd-{}-{seq}.tmp", std::process::id());
            std::os::unix::fs::symlink(&victim, dir.path().join(name)).unwrap();
        }
        let err = write_atomic(&target, b"planted").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "original");
    }

    #[tokio::test]
    async fn write_atomic_takes_a_name_at_the_filesystem_limit() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("n".repeat(255));
        write_atomic(&target, b"long").await.unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"long");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_temp_file_is_born_with_its_mode() {
        let dir = tempfile::tempdir().unwrap();
        let (tmp, _file) = create_tmp(&dir.path().join("secret"), Some(0o600))
            .await
            .unwrap();
        let mode = std::fs::metadata(&tmp).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn rm_of_a_junction_removes_the_link_and_keeps_its_target() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("kept"), "kept").unwrap();
        let link = dir.path().join("link");
        for recursive in [false, true] {
            let made = std::process::Command::new("cmd")
                .args(["/c", "mklink", "/J"])
                .args([&link, &target])
                .output()
                .unwrap();
            assert!(made.status.success(), "{made:?}");
            let mut frames = Vec::new();
            rm(&mut frames, link.to_str().unwrap(), recursive)
                .await
                .unwrap();
            assert!(
                std::fs::symlink_metadata(&link).is_err(),
                "recursive {recursive}: {}",
                String::from_utf8_lossy(&frames)
            );
            assert_eq!(
                std::fs::read_to_string(target.join("kept")).unwrap(),
                "kept"
            );
        }
    }
}
