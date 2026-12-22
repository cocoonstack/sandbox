//! Windows vsock listener over the virtio-win viosock Winsock provider; socket I/O runs on blocking threads, since tokio's selector refuses a viosock socket.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use windows_sys::Win32::Foundation::{
    HANDLE, HANDLE_FLAG_INHERIT, STATUS_BUFFER_TOO_SMALL, SetHandleInformation,
};
use windows_sys::Win32::Networking::WinSock::{
    INVALID_SOCKET, SD_BOTH, SD_SEND, SO_RCVTIMEO, SOCK_STREAM, SOCKADDR, SOCKET, SOCKET_ERROR,
    SOL_SOCKET, WSADATA, WSAGetLastError, WSAStartup, accept, bind, closesocket, connect, listen,
    recv, send, setsockopt, shutdown, socket,
};
use windows_sys::Win32::System::IO::CancelIoEx;

use crate::server::State;

// viosock registers the same number as Linux AF_VSOCK, so one wire protocol serves both guests.
const AF_VSOCK: i32 = 40;
const VMADDR_CID_ANY: u32 = u32::MAX;
pub(crate) const VMADDR_CID_HOST: u32 = 2;
const WINSOCK_2_2: u16 = 0x0202;
const BACKLOG: i32 = 32;
const CHUNK: usize = 64 * 1024;
const CREDIT_POLL: Duration = Duration::from_millis(5);

static WINSOCK: OnceLock<i32> = OnceLock::new();
/// Every accepted or dialed socket that is still open, so `resume` can cut the ones a restore left half-open.
static LIVE: Mutex<Live> = Mutex::new(Live {
    next: 1,
    socks: BTreeMap::new(),
});

tokio::task_local! {
    static CONN: u64;
}

/// Raw handles by creation order; it never owns a socket, and `Sock::drop` removes its entry before it closes the handle.
struct Live {
    next: u64,
    socks: BTreeMap<u64, SOCKET>,
}

impl Live {
    fn track(&mut self, raw: SOCKET) -> u64 {
        let seq = self.next;
        self.next += 1;
        self.socks.insert(seq, raw);
        seq
    }

    fn untrack(&mut self, seq: u64) {
        self.socks.remove(&seq);
    }

    fn older_than(&self, seq: u64) -> impl Iterator<Item = SOCKET> {
        self.socks.range(..seq).map(|(_, &raw)| raw)
    }
}

/// `struct sockaddr_vm`: the driver reads these 16 bytes at these offsets.
#[repr(C)]
struct SockaddrVm {
    family: u16,
    reserved: u16,
    port: u32,
    cid: u32,
    flags: u8,
    zero: [u8; 3],
}

impl SockaddrVm {
    fn new(cid: u32, port: u32) -> Self {
        Self {
            family: AF_VSOCK as u16,
            reserved: 0,
            port,
            cid,
            flags: 0,
            zero: [0; 3],
        }
    }
}

/// A blocking viosock socket; the second field is its `LIVE` sequence number, 0 for a listener.
pub(crate) struct Sock(SOCKET, u64);

impl Sock {
    fn open() -> io::Result<Self> {
        let started = *WINSOCK.get_or_init(|| {
            // SAFETY: WSADATA is plain data and all-zero is a valid value.
            let mut data: WSADATA = unsafe { std::mem::zeroed() };
            // SAFETY: data is a live WSADATA the call fills.
            unsafe { WSAStartup(WINSOCK_2_2, &mut data) }
        });
        if started != 0 {
            return Err(io::Error::from_raw_os_error(started));
        }
        // SAFETY: socket takes no pointers.
        let raw = unsafe { socket(AF_VSOCK, SOCK_STREAM, 0) };
        if raw == INVALID_SOCKET {
            return Err(last_error());
        }
        let sock = Self(raw, 0);
        sock.no_inherit();
        Ok(sock)
    }

    fn listen(port: u32) -> io::Result<Self> {
        let sock = Self::open()?;
        let addr = SockaddrVm::new(VMADDR_CID_ANY, port);
        // SAFETY: addr is an initialized sockaddr_vm and the length passed is its size.
        let rc = unsafe {
            bind(
                sock.0,
                (&raw const addr).cast::<SOCKADDR>(),
                size_of::<SockaddrVm>() as i32,
            )
        };
        check(rc)?;
        // SAFETY: listen takes no pointers.
        check(unsafe { listen(sock.0, BACKLOG) })?;
        Ok(sock)
    }

    /// Connects to `port` on `cid`, blocking the calling thread.
    pub(crate) fn connect(cid: u32, port: u32) -> io::Result<Self> {
        let sock = Self::open()?.tracked();
        let addr = SockaddrVm::new(cid, port);
        // SAFETY: addr is an initialized sockaddr_vm and the length passed is its size.
        let rc = unsafe {
            connect(
                sock.0,
                (&raw const addr).cast::<SOCKADDR>(),
                size_of::<SockaddrVm>() as i32,
            )
        };
        check(rc)?;
        Ok(sock)
    }

    fn accept(&self) -> io::Result<(Self, u32)> {
        // SAFETY: SockaddrVm is plain data and all-zero is a valid value.
        let mut addr: SockaddrVm = unsafe { std::mem::zeroed() };
        let mut len = size_of::<SockaddrVm>() as i32;
        // SAFETY: addr and len are live locals sized for a sockaddr_vm.
        let raw = unsafe { accept(self.0, (&raw mut addr).cast::<SOCKADDR>(), &raw mut len) };
        if raw == INVALID_SOCKET {
            return Err(last_error());
        }
        let conn = Self(raw, 0).tracked();
        conn.no_inherit();
        Ok((conn, addr.cid))
    }

    /// Reads up to `buf.len()` bytes; 0 means the peer finished.
    pub(crate) fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        let len = buf.len().min(i32::MAX as usize) as i32;
        // SAFETY: buf is a live slice of at least len bytes.
        let n = unsafe { recv(self.0, buf.as_mut_ptr(), len, 0) };
        if n == SOCKET_ERROR {
            return Err(last_error());
        }
        Ok(n as usize)
    }

    /// Writes all of `buf`.
    pub(crate) fn send_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let len = buf.len().min(i32::MAX as usize) as i32;
            // SAFETY: buf is a live slice of at least len bytes.
            let n = unsafe { send(self.0, buf.as_ptr(), len, 0) };
            if n == SOCKET_ERROR {
                let e = last_error();
                if e.raw_os_error() != Some(STATUS_BUFFER_TOO_SMALL) {
                    return Err(e);
                }
                std::thread::sleep(CREDIT_POLL);
                continue;
            }
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            buf = &buf[n as usize..];
        }
        Ok(())
    }

    fn shutdown(&self, how: i32) {
        // SAFETY: shutdown takes no pointers.
        unsafe { shutdown(self.0, how) };
    }

    /// Bounds each `recv`; `None` waits forever.
    pub(crate) fn set_recv_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        let ms = timeout.map_or(0, |d| d.as_millis().clamp(1, u32::MAX.into()) as u32);
        // SAFETY: ms is a live DWORD and the length passed is its size.
        let rc = unsafe {
            setsockopt(
                self.0,
                SOL_SOCKET,
                SO_RCVTIMEO,
                (&raw const ms).cast::<u8>(),
                size_of::<u32>() as i32,
            )
        };
        check(rc)
    }

    /// Wakes a call blocked on this socket in another thread: shuts both directions, then cancels pending I/O.
    pub(crate) fn interrupt(&self) {
        interrupt_raw(self.0);
    }

    fn tracked(mut self) -> Self {
        self.1 = live().track(self.0);
        self
    }

    /// A child spawned for an exec must not keep the connection open.
    fn no_inherit(&self) {
        // SAFETY: the socket is an open handle owned by self.
        unsafe { SetHandleInformation(self.0 as HANDLE, HANDLE_FLAG_INHERIT, 0) };
    }
}

impl Drop for Sock {
    fn drop(&mut self) {
        if self.1 != 0 {
            live().untrack(self.1);
        }
        // SAFETY: closesocket takes no pointers and self owns the socket.
        unsafe { closesocket(self.0) };
    }
}

pub async fn serve(port: u32, state: Arc<State>) -> io::Result<()> {
    let listener = Sock::listen(port)?;
    let (tx, mut rx) = mpsc::channel(BACKLOG as usize);
    std::thread::Builder::new()
        .name("vsock-accept".into())
        .spawn(move || accept_loop(&listener, &tx))?;
    while let Some(sock) = rx.recv().await {
        let state = Arc::clone(&state);
        let seq = sock.1;
        tokio::spawn(CONN.scope(seq, async move {
            handle(&state, blocking_stream(sock, false)).await
        }));
    }
    Err(io::Error::other("vsock accept thread ended"))
}

/// Dials the host on `port` and bridges the connection like an accepted one.
pub(crate) async fn dial_host(port: u32) -> io::Result<DuplexStream> {
    let sock = tokio::task::spawn_blocking(move || Sock::connect(VMADDR_CID_HOST, port))
        .await
        .map_err(io::Error::other)??;
    Ok(blocking_stream(sock, true))
}

/// Interrupts every vsock socket created before the connection carrying the current request; that connection and later ones stay.
pub(crate) fn interrupt_earlier() -> io::Result<()> {
    let current = CONN
        .try_with(|seq| *seq)
        .map_err(|_| io::Error::other("no vsock connection in scope"))?;
    let live = live();
    for raw in live.older_than(current) {
        interrupt_raw(raw);
    }
    Ok(())
}

fn accept_loop(listener: &Sock, tx: &mpsc::Sender<Sock>) {
    loop {
        match listener.accept() {
            Ok((conn, VMADDR_CID_HOST)) => {
                if tx.blocking_send(conn).is_err() {
                    return;
                }
            }
            // only the host may drive silkd
            Ok((_, cid)) => eprintln!("silkd: refused peer cid {cid}"),
            Err(e) => {
                eprintln!("silkd: accept: {e}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn live() -> MutexGuard<'static, Live> {
    LIVE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn interrupt_raw(raw: SOCKET) {
    // SAFETY: shutdown takes no pointers.
    unsafe { shutdown(raw, SD_BOTH) };
    // SAFETY: raw is an open socket handle and a null overlapped cancels every pending call.
    unsafe { CancelIoEx(raw as HANDLE, std::ptr::null()) };
}

async fn handle(state: &State, conn: DuplexStream) {
    let (read, write) = tokio::io::split(conn);
    let reader = tokio::io::BufReader::with_capacity(CHUNK, read);
    if let Err(e) = state.serve(reader, write).await {
        eprintln!("silkd: connection: {e}");
    }
}

/// Bridges the socket to the async handlers through one blocking reader and one blocking writer thread; both are detached and end with the connection. With `half_close` the peer may still send after this side has finished.
fn blocking_stream(sock: Sock, half_close: bool) -> DuplexStream {
    let (conn, bridge) = tokio::io::duplex(CHUNK);
    let (mut from_peer, mut to_peer) = tokio::io::split(bridge);
    let handle = Handle::current();
    let sock = Arc::new(sock);
    let (reader, writer) = (Arc::clone(&sock), sock);
    let rt = handle.clone();
    std::thread::spawn(move || {
        let mut buf = vec![0u8; CHUNK];
        while let Ok(n @ 1..) = reader.recv(&mut buf) {
            if rt.block_on(to_peer.write_all(&buf[..n])).is_err() {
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
                break;
            }
        }
        writer.shutdown(SD_SEND);
        if !half_close {
            writer.shutdown(SD_BOTH);
        }
    });
    conn
}

fn check(rc: i32) -> io::Result<()> {
    if rc == SOCKET_ERROR {
        return Err(last_error());
    }
    Ok(())
}

fn last_error() -> io::Error {
    // SAFETY: WSAGetLastError takes no pointers.
    io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn older_than_lists_only_earlier_entries_and_drop_removes_them() {
        let mut live = Live {
            next: 1,
            socks: BTreeMap::new(),
        };
        let (a, b, c) = (live.track(10), live.track(20), live.track(30));
        assert_eq!(live.older_than(c).collect::<Vec<_>>(), [10, 20]);
        assert_eq!(live.older_than(a).count(), 0);
        live.untrack(b);
        assert_eq!(live.older_than(c).collect::<Vec<_>>(), [10]);
        assert_eq!(live.socks.len(), 2);
    }

    #[test]
    fn a_listener_is_not_tracked() {
        let before = live().socks.len();
        let listener = Sock::open().expect("open");
        assert_eq!(listener.1, 0);
        assert_eq!(live().socks.len(), before);
    }

    #[test]
    fn interrupt_earlier_needs_a_connection_in_scope() {
        assert!(interrupt_earlier().is_err());
    }
}
