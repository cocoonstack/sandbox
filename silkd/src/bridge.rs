use std::io;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::runtime::Handle;
use tokio::sync::Notify;

pub(crate) const CHUNK: usize = 64 * 1024;

pub(crate) trait Peer: Send + Sync + 'static {
    fn recv(&self, buf: &mut [u8]) -> io::Result<usize>;
    fn send_all(&self, buf: &[u8]) -> io::Result<()>;
    fn shutdown_send(&self);
    fn shutdown_both(&self);
    fn interrupt(&self);
}

/// Bridges the socket to the async handlers through one blocking reader thread and one blocking writer thread, both detached until the connection ends; with `half_close` the peer may still send after this side has finished.
pub(crate) fn blocking_stream<P: Peer>(sock: P, half_close: bool) -> DuplexStream {
    let (conn, bridge) = tokio::io::duplex(CHUNK);
    let (mut from_peer, mut to_peer) = tokio::io::split(bridge);
    let handle = Handle::current();
    let sock = Arc::new(sock);
    let (reader, writer) = (Arc::clone(&sock), sock);
    let send_failed = Arc::new(Notify::new());
    let (failed, rt) = (Arc::clone(&send_failed), handle.clone());
    std::thread::spawn(move || {
        let mut buf = vec![0u8; CHUNK];
        while let Ok(n @ 1..) = reader.recv(&mut buf) {
            let wrote = rt.block_on(async {
                tokio::select! {
                    r = to_peer.write_all(&buf[..n]) => r.is_ok(),
                    () = failed.notified() => false,
                }
            });
            if !wrote {
                return;
            }
        }
        let _ = rt.block_on(to_peer.shutdown());
    });
    std::thread::spawn(move || {
        let mut buf = vec![0u8; CHUNK];
        while let Ok(n @ 1..) = handle.block_on(from_peer.read(&mut buf)) {
            if let Err(e) = writer.send_all(&buf[..n]) {
                eprintln!("silkd: vsock send: {e}");
                send_failed.notify_one();
                writer.interrupt();
                break;
            }
        }
        writer.shutdown_send();
        if !half_close {
            writer.shutdown_both();
        }
    });
    conn
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::time::{sleep, timeout};

    use super::*;

    struct DeadHost {
        recvs: Arc<AtomicUsize>,
        interrupted: AtomicBool,
    }

    impl Peer for DeadHost {
        fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
            if self.interrupted.load(Ordering::SeqCst) {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            self.recvs.fetch_add(1, Ordering::SeqCst);
            Ok(buf.len())
        }

        fn send_all(&self, _buf: &[u8]) -> io::Result<()> {
            Err(io::ErrorKind::ConnectionReset.into())
        }

        fn shutdown_send(&self) {}

        fn shutdown_both(&self) {}

        fn interrupt(&self) {
            self.interrupted.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_send_failure_ends_a_bridge_whose_reader_is_blocked() {
        let recvs = Arc::new(AtomicUsize::new(0));
        let mut conn = blocking_stream(
            DeadHost {
                recvs: Arc::clone(&recvs),
                interrupted: AtomicBool::new(false),
            },
            false,
        );
        while recvs.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(5)).await;
        }
        let write = timeout(
            Duration::from_secs(5),
            conn.write_all(&vec![0u8; 4 * CHUNK]),
        )
        .await;
        assert!(
            matches!(write, Ok(Err(_))),
            "the handler's write got {write:?}"
        );
    }
}
