//! Packet mode on Windows: tun0 is a Wintun adapter and its IPv4 packets cross one vsock stream to the host with every offload off.

use std::ffi::{CStr, c_void};
use std::io;
use std::net::Ipv4Addr;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{ERROR_NO_MORE_ITEMS, HANDLE, HMODULE, WAIT_OBJECT_0};
use windows_sys::Win32::NetworkManagement::IpHelper::{
    CreateIpForwardEntry2, CreateUnicastIpAddressEntry, GetIpInterfaceEntry,
    InitializeIpForwardEntry, InitializeIpInterfaceEntry, InitializeUnicastIpAddressEntry,
    MIB_IPFORWARD_ROW2, MIB_IPINTERFACE_ROW, MIB_UNICASTIPADDRESS_ROW, SetIpInterfaceEntry,
};
use windows_sys::Win32::NetworkManagement::Ndis::NET_LUID_LH;
use windows_sys::Win32::Networking::WinSock::{
    AF_INET, IN_ADDR, IN_ADDR_0, IpDadStatePreferred, SOCKADDR_IN,
};
use windows_sys::Win32::System::LibraryLoader::{
    GetProcAddress, LOAD_LIBRARY_SEARCH_APPLICATION_DIR, LOAD_LIBRARY_SEARCH_SYSTEM32,
    LoadLibraryExW,
};
use windows_sys::Win32::System::Threading::{
    CreateEventW, INFINITE, ResetEvent, SetEvent, WaitForMultipleObjects, WaitForSingleObject,
};
use windows_sys::core::GUID;

use crate::sysutil;
use crate::tun::{
    FLAG_ON, GUEST_ADDR, HELLO_LEN, HOST_VSOCK_PORT, Hello, MAX_FRAME, PEER_ADDR, PREFIX, VERSION,
    VNET_HDR_LEN, compact, next_frame,
};
use crate::vsock_win::{Sock, VMADDR_CID_HOST};

const IFNAME: &str = "tun0";
const TUNNEL_TYPE: &str = "silkd";
// a fixed GUID keeps one Windows network profile for tun0 across every adapter silkd creates.
const ADAPTER_GUID: GUID = GUID::from_u128(0x6b1f_9e52_3c0d_4a7e_8d14_5f2a_90c3_e7b1);
const RING_BYTES: u32 = 4 << 20;
const DEFAULT_MTU: u32 = 1500;
const BATCH: usize = 256 << 10;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const REDIAL_MIN: Duration = Duration::from_millis(50);
const REDIAL_MAX: Duration = Duration::from_secs(1);
const STOP_GRACE: Duration = Duration::from_secs(10);
const ZERO_HEADER: [u8; VNET_HDR_LEN] = [0; VNET_HDR_LEN];
const GUEST_HELLO: Hello = Hello {
    version: VERSION,
    offloads: 0,
    mtu: 0,
    flags: 0,
};

static WINTUN: OnceLock<Result<Api, String>> = OnceLock::new();
static LINK: Mutex<Option<Arc<Link>>> = Mutex::new(None);
static SWITCH: Mutex<()> = Mutex::new(());

enum Flow {
    Off,
    Closed,
}

struct Api {
    create_adapter: unsafe extern "system" fn(*const u16, *const u16, *const GUID) -> *mut c_void,
    close_adapter: unsafe extern "system" fn(*mut c_void),
    adapter_luid: unsafe extern "system" fn(*mut c_void, *mut NET_LUID_LH),
    start_session: unsafe extern "system" fn(*mut c_void, u32) -> *mut c_void,
    end_session: unsafe extern "system" fn(*mut c_void),
    read_wait_event: unsafe extern "system" fn(*mut c_void) -> HANDLE,
    receive: unsafe extern "system" fn(*mut c_void, *mut u32) -> *mut u8,
    release_receive: unsafe extern "system" fn(*mut c_void, *const u8),
    allocate_send: unsafe extern "system" fn(*mut c_void, u32) -> *mut u8,
    send: unsafe extern "system" fn(*mut c_void, *const u8),
}

impl Api {
    fn get() -> io::Result<&'static Api> {
        WINTUN
            .get_or_init(Api::load)
            .as_ref()
            .map_err(|e| io::Error::other(e.clone()))
    }

    fn load() -> Result<Api, String> {
        let name = wide("wintun.dll");
        // SAFETY: name is a NUL-terminated wide string that outlives the call.
        let module = unsafe {
            LoadLibraryExW(
                name.as_ptr(),
                std::ptr::null_mut(),
                LOAD_LIBRARY_SEARCH_APPLICATION_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32,
            )
        };
        if module.is_null() {
            return Err(format!("load wintun.dll: {}", io::Error::last_os_error()));
        }
        // SAFETY: each field type is the wintun.h prototype of the export it names, and the module is never unloaded.
        unsafe {
            Ok(Api {
                create_adapter: symbol(module, c"WintunCreateAdapter")?,
                close_adapter: symbol(module, c"WintunCloseAdapter")?,
                adapter_luid: symbol(module, c"WintunGetAdapterLUID")?,
                start_session: symbol(module, c"WintunStartSession")?,
                end_session: symbol(module, c"WintunEndSession")?,
                read_wait_event: symbol(module, c"WintunGetReadWaitEvent")?,
                receive: symbol(module, c"WintunReceivePacket")?,
                release_receive: symbol(module, c"WintunReleaseReceivePacket")?,
                allocate_send: symbol(module, c"WintunAllocateSendPacket")?,
                send: symbol(module, c"WintunSendPacket")?,
            })
        }
    }
}

struct Event(OwnedHandle);

impl Event {
    fn new() -> io::Result<Event> {
        // SAFETY: null attributes and name are valid, and the call returns a new handle or null.
        let raw = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: raw is a new event handle that nothing else owns.
        Ok(Event(unsafe { OwnedHandle::from_raw_handle(raw) }))
    }

    fn raw(&self) -> HANDLE {
        self.0.as_raw_handle()
    }

    fn set(&self) {
        // SAFETY: the handle is an open event owned by self.
        unsafe { SetEvent(self.raw()) };
    }

    fn reset(&self) {
        // SAFETY: the handle is an open event owned by self.
        unsafe { ResetEvent(self.raw()) };
    }

    fn wait(&self, timeout: Duration) -> bool {
        // SAFETY: the handle is an open event owned by self.
        unsafe { WaitForSingleObject(self.raw(), timeout.as_millis() as u32) == WAIT_OBJECT_0 }
    }
}

/// A Wintun adapter with its session; packet calls share `open` and a close takes it alone, so a close never races a packet call.
struct Tun {
    api: &'static Api,
    adapter: *mut c_void,
    session: *mut c_void,
    read_event: HANDLE,
    luid: NET_LUID_LH,
    open: RwLock<bool>,
}

// SAFETY: wintun session calls are thread-safe, and the handles are only used under `open`.
unsafe impl Send for Tun {}
// SAFETY: see the Send impl; a shared reference only reaches the handles under `open`.
unsafe impl Sync for Tun {}

impl Tun {
    fn create() -> io::Result<Tun> {
        let api = Api::get()?;
        let name = wide(IFNAME);
        let kind = wide(TUNNEL_TYPE);
        let started = Instant::now();
        // SAFETY: name and kind are NUL-terminated wide strings and the GUID is a live const.
        let adapter = unsafe { (api.create_adapter)(name.as_ptr(), kind.as_ptr(), &ADAPTER_GUID) };
        if adapter.is_null() {
            return Err(context("create adapter", io::Error::last_os_error()));
        }
        eprintln!(
            "silkd tun: adapter created in {} ms",
            started.elapsed().as_millis()
        );
        let mut luid = NET_LUID_LH { Value: 0 };
        // SAFETY: adapter is live and luid is a live local.
        unsafe { (api.adapter_luid)(adapter, &mut luid) };
        let mut tun = Tun {
            api,
            adapter,
            session: std::ptr::null_mut(),
            read_event: std::ptr::null_mut(),
            luid,
            open: RwLock::new(true),
        };
        // SAFETY: adapter is live.
        tun.session = unsafe { (api.start_session)(adapter, RING_BYTES) };
        if tun.session.is_null() {
            return Err(context("start session", io::Error::last_os_error()));
        }
        // SAFETY: session is live.
        tun.read_event = unsafe { (api.read_wait_event)(tun.session) };
        set_interface_mtu(&tun.luid, DEFAULT_MTU)?;
        add_address(&tun.luid)?;
        add_default_route(&tun.luid)?;
        Ok(tun)
    }

    fn receive_with<R>(&self, f: impl FnOnce(&[u8]) -> R) -> io::Result<Option<R>> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        if !*open {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let mut len = 0u32;
        // SAFETY: session is live under `open` and len is a live local.
        let packet = unsafe { (self.api.receive)(self.session, &mut len) };
        if packet.is_null() {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(code) if code == ERROR_NO_MORE_ITEMS as i32 => Ok(None),
                _ => Err(context("receive packet", err)),
            };
        }
        // SAFETY: wintun hands out len readable bytes at packet until they are released.
        let out = f(unsafe { std::slice::from_raw_parts(packet, len as usize) });
        // SAFETY: packet came from receive on this live session.
        unsafe { (self.api.release_receive)(self.session, packet) };
        Ok(Some(out))
    }

    fn send(&self, packet: &[u8]) -> bool {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        if !*open {
            return false;
        }
        let Ok(len) = u32::try_from(packet.len()) else {
            return true;
        };
        // SAFETY: session is live under `open`.
        let dst = unsafe { (self.api.allocate_send)(self.session, len) };
        if dst.is_null() {
            return true;
        }
        // SAFETY: dst has room for len bytes and packet is len bytes long; the buffers are disjoint.
        unsafe { std::ptr::copy_nonoverlapping(packet.as_ptr(), dst, packet.len()) };
        // SAFETY: dst came from allocate_send on this live session.
        unsafe { (self.api.send)(self.session, dst) };
        true
    }

    fn is_open(&self) -> bool {
        *self.open.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn close(&self) {
        let mut open = self.open.write().unwrap_or_else(PoisonError::into_inner);
        if !*open {
            return;
        }
        *open = false;
        if !self.session.is_null() {
            // SAFETY: session is live and is ended once, under `open`.
            unsafe { (self.api.end_session)(self.session) };
        }
        // SAFETY: adapter is live and is closed once, under `open`.
        unsafe { (self.api.close_adapter)(self.adapter) };
    }
}

impl Drop for Tun {
    fn drop(&mut self) {
        self.close();
    }
}

struct Conn {
    sock: Sock,
    ended: Event,
    closed: AtomicBool,
}

impl Conn {
    fn interrupt(&self) {
        self.closed.store(true, Ordering::Relaxed);
        self.sock.interrupt();
    }
}

struct Link {
    stopping: AtomicBool,
    wake: Event,
    exited: Event,
    conn: Mutex<Option<Arc<Conn>>>,
    tun: Mutex<Option<Arc<Tun>>>,
}

impl Link {
    fn redial(&self) {
        if let Some(conn) = sysutil::lock(&self.conn).as_ref() {
            conn.interrupt();
        }
        self.wake.set();
    }

    /// Stops the link and removes tun0 before returning, even when the link thread is stuck in a socket call.
    fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.redial();
        if !self.exited.wait(STOP_GRACE) {
            eprintln!("silkd tun: link thread did not stop in {STOP_GRACE:?}");
        }
        self.close_tun();
    }

    fn configured(&self) -> bool {
        sysutil::lock(&self.tun).is_some()
    }

    fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    fn close_tun(&self) {
        if let Some(tun) = sysutil::lock(&self.tun).take() {
            tun.close();
        }
    }

    fn tun(&self) -> io::Result<Arc<Tun>> {
        if let Some(tun) = sysutil::lock(&self.tun).as_ref()
            && tun.is_open()
        {
            return Ok(Arc::clone(tun));
        }
        let tun = Arc::new(Tun::create()?);
        let mut slot = sysutil::lock(&self.tun);
        if self.is_stopping() {
            tun.close();
            return Err(io::ErrorKind::Interrupted.into());
        }
        *slot = Some(Arc::clone(&tun));
        Ok(tun)
    }
}

/// Handles `tun_up`: creates tun0 with its address and route and starts its link, or makes a running link dial again.
pub fn up() -> io::Result<()> {
    let _switch = sysutil::lock(&SWITCH);
    loop {
        let mut slot = sysutil::lock(&LINK);
        let Some(link) = slot.as_ref() else {
            *slot = Some(spawn_link(Some(Tun::create()?))?);
            return Ok(());
        };
        if link.configured() {
            link.redial();
            return Ok(());
        }
        let boot = slot.take();
        drop(slot);
        if let Some(boot) = boot {
            boot.stop();
        }
    }
}

/// Handles `tun_down`: stops the link and removes tun0 with its routes before returning.
pub fn down() {
    let _switch = sysutil::lock(&SWITCH);
    let link = sysutil::lock(&LINK).take();
    if let Some(link) = link {
        link.stop();
    }
}

/// Asks the host at boot; tun0 exists only after the host answers on, and a refused dial or an off answer leaves none.
pub fn ask_at_boot() {
    let _switch = sysutil::lock(&SWITCH);
    let mut slot = sysutil::lock(&LINK);
    if slot.is_some() {
        return;
    }
    match spawn_link(None) {
        Ok(link) => *slot = Some(link),
        Err(e) => eprintln!("silkd tun: {e}"),
    }
}

fn spawn_link(tun: Option<Tun>) -> io::Result<Arc<Link>> {
    let link = Arc::new(Link {
        stopping: AtomicBool::new(false),
        wake: Event::new()?,
        exited: Event::new()?,
        conn: Mutex::new(None),
        tun: Mutex::new(tun.map(Arc::new)),
    });
    let me = Arc::clone(&link);
    std::thread::Builder::new()
        .name("silkd-tun".into())
        .spawn(move || run_link(&me))?;
    Ok(link)
}

fn run_link(me: &Arc<Link>) {
    let mut wait = REDIAL_MIN;
    while !me.is_stopping() {
        me.wake.reset();
        if me.is_stopping() {
            break;
        }
        match Sock::connect(VMADDR_CID_HOST, HOST_VSOCK_PORT) {
            Ok(sock) => match session(me, sock) {
                Ok(Flow::Off) => break,
                Ok(Flow::Closed) => wait = REDIAL_MIN,
                Err(e) => {
                    if !me.is_stopping() {
                        eprintln!("silkd tun: {e}");
                    }
                    if !me.configured() {
                        break;
                    }
                }
            },
            Err(_) if !me.configured() => break,
            Err(_) => {}
        }
        me.wake.wait(wait);
        wait = (wait * 2).min(REDIAL_MAX);
    }
    let mut slot = sysutil::lock(&LINK);
    me.close_tun();
    if slot.as_ref().is_some_and(|l| Arc::ptr_eq(l, me)) {
        *slot = None;
    }
    drop(slot);
    me.exited.set();
}

fn session(me: &Link, sock: Sock) -> io::Result<Flow> {
    let conn = Arc::new(Conn {
        sock,
        ended: Event::new()?,
        closed: AtomicBool::new(false),
    });
    {
        let mut slot = sysutil::lock(&me.conn);
        if me.is_stopping() {
            return Ok(Flow::Closed);
        }
        *slot = Some(Arc::clone(&conn));
    }
    let flow = run_session(me, &conn);
    let interrupted = conn.closed.load(Ordering::Relaxed);
    conn.interrupt();
    *sysutil::lock(&me.conn) = None;
    flow.or_else(|e| {
        if interrupted || peer_gone(&e) {
            Ok(Flow::Closed)
        } else {
            Err(e)
        }
    })
}

fn run_session(me: &Link, conn: &Arc<Conn>) -> io::Result<Flow> {
    conn.sock.send_all(&GUEST_HELLO.encode())?;
    let (hello_tx, hello_rx) = sync_channel(1);
    let (go_tx, go_rx) = sync_channel(1);
    let rx_conn = Arc::clone(conn);
    std::thread::Builder::new()
        .name("silkd-tun-rx".into())
        .spawn(move || read_side(&rx_conn, &hello_tx, &go_rx))?;
    let host = hello_rx
        .recv_timeout(HELLO_TIMEOUT)
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tun hello: no answer"))??;
    if host.version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("tun hello: host speaks version {}", host.version),
        ));
    }
    if host.flags & FLAG_ON == 0 {
        return Ok(Flow::Off);
    }
    let tun = me.tun()?;
    if host.mtu != 0 {
        set_interface_mtu(&tun.luid, host.mtu.into())?;
    }
    let _ = go_tx.send(Arc::clone(&tun));
    pump_up(conn, &tun, &me.wake)?;
    Ok(Flow::Closed)
}

fn read_side(conn: &Conn, hello_tx: &SyncSender<io::Result<Hello>>, go_rx: &Receiver<Arc<Tun>>) {
    let _ = conn.sock.set_recv_timeout(Some(HELLO_TIMEOUT));
    let hello = read_hello(&conn.sock);
    let ok = hello.is_ok();
    if hello_tx.send(hello).is_ok() && ok {
        let _ = conn.sock.set_recv_timeout(None);
        if let Ok(tun) = go_rx.recv()
            && let Err(e) = pump_down(conn, &tun)
            && !conn.closed.load(Ordering::Relaxed)
            && !peer_gone(&e)
        {
            eprintln!("silkd tun: {e}");
        }
    }
    conn.ended.set();
}

fn read_hello(sock: &Sock) -> io::Result<Hello> {
    let mut b = [0u8; HELLO_LEN];
    let mut at = 0;
    while at < b.len() {
        match sock.recv(&mut b[at..])? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => at += n,
        }
    }
    Hello::decode(&b)
}

fn pump_up(conn: &Conn, tun: &Tun, wake: &Event) -> io::Result<()> {
    // the first signalled handle wins, so the exits come before the ring.
    let events = [wake.raw(), conn.ended.raw(), tun.read_event];
    let mut batch = Vec::with_capacity(BATCH);
    while !conn.closed.load(Ordering::Relaxed) {
        if needs_flush(batch.len()) {
            flush(conn, &mut batch)?;
        }
        if tun
            .receive_with(|packet| append_frame(&mut batch, packet))
            .inspect_err(|_| tun.close())?
            .is_none()
        {
            flush(conn, &mut batch)?;
            // SAFETY: events holds three handles that stay open for the call.
            let rc = unsafe { WaitForMultipleObjects(3, events.as_ptr(), 0, INFINITE) };
            match rc {
                2 => {}
                0 | 1 => break,
                _ => return Err(io::Error::last_os_error()),
            }
        }
    }
    Ok(())
}

fn pump_down(conn: &Conn, tun: &Tun) -> io::Result<()> {
    let mut buf = vec![0u8; BATCH];
    let (mut start, mut end) = (0, 0);
    loop {
        while let Some(len) = next_frame(&buf[start..end])? {
            if let Some(packet) = down_payload(&buf[start + 4..start + 4 + len])
                && !tun.send(packet)
            {
                return Ok(());
            }
            start += 4 + len;
        }
        if conn.closed.load(Ordering::Relaxed) {
            return Ok(());
        }
        (start, end) = compact(&mut buf, start, end);
        match conn.sock.recv(&mut buf[end..])? {
            0 => return Ok(()),
            n => end += n,
        }
    }
}

fn flush(conn: &Conn, batch: &mut Vec<u8>) -> io::Result<()> {
    if !batch.is_empty() {
        conn.sock.send_all(batch)?;
        batch.clear();
    }
    Ok(())
}

fn needs_flush(batch_len: usize) -> bool {
    batch_len + 4 + MAX_FRAME > BATCH
}

fn append_frame(batch: &mut Vec<u8>, packet: &[u8]) {
    if !(20..=MAX_FRAME - VNET_HDR_LEN).contains(&packet.len()) || packet[0] >> 4 != 4 {
        return;
    }
    batch.extend_from_slice(&((VNET_HDR_LEN + packet.len()) as u32).to_le_bytes());
    batch.extend_from_slice(&ZERO_HEADER);
    batch.extend_from_slice(packet);
}

fn down_payload(body: &[u8]) -> Option<&[u8]> {
    let (header, packet) = body.split_at_checked(VNET_HDR_LEN)?;
    (header == ZERO_HEADER && !packet.is_empty()).then_some(packet)
}

fn peer_gone(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
    )
}

fn set_interface_mtu(luid: &NET_LUID_LH, mtu: u32) -> io::Result<()> {
    let mut row = MIB_IPINTERFACE_ROW::default();
    // SAFETY: row is a live row the call fills.
    unsafe { InitializeIpInterfaceEntry(&mut row) };
    row.Family = AF_INET;
    row.InterfaceLuid = *luid;
    // SAFETY: row is a live row with family and luid set.
    win32(unsafe { GetIpInterfaceEntry(&mut row) }).map_err(|e| context("get interface", e))?;
    row.SitePrefixLength = 0;
    row.NlMtu = mtu;
    // SAFETY: row is a live row the get call filled.
    win32(unsafe { SetIpInterfaceEntry(&mut row) }).map_err(|e| context("set mtu", e))
}

fn add_address(luid: &NET_LUID_LH) -> io::Result<()> {
    let mut row = MIB_UNICASTIPADDRESS_ROW::default();
    // SAFETY: row is a live row the call fills.
    unsafe { InitializeUnicastIpAddressEntry(&mut row) };
    row.InterfaceLuid = *luid;
    row.Address.Ipv4 = sockaddr(GUEST_ADDR);
    row.OnLinkPrefixLength = PREFIX;
    row.DadState = IpDadStatePreferred;
    // SAFETY: row is a live, initialized row.
    win32(unsafe { CreateUnicastIpAddressEntry(&row) }).map_err(|e| context("add address", e))
}

fn add_default_route(luid: &NET_LUID_LH) -> io::Result<()> {
    let mut row = MIB_IPFORWARD_ROW2::default();
    // SAFETY: row is a live row the call fills.
    unsafe { InitializeIpForwardEntry(&mut row) };
    row.InterfaceLuid = *luid;
    row.DestinationPrefix.Prefix.Ipv4 = sockaddr(Ipv4Addr::UNSPECIFIED);
    row.DestinationPrefix.PrefixLength = 0;
    row.NextHop.Ipv4 = sockaddr(PEER_ADDR);
    // SAFETY: row is a live, initialized row.
    win32(unsafe { CreateIpForwardEntry2(&row) }).map_err(|e| context("add route", e))
}

fn win32(rc: u32) -> io::Result<()> {
    match rc {
        0 => Ok(()),
        rc => Err(io::Error::from_raw_os_error(rc as i32)),
    }
}

fn sockaddr(addr: Ipv4Addr) -> SOCKADDR_IN {
    SOCKADDR_IN {
        sin_family: AF_INET,
        sin_addr: IN_ADDR {
            S_un: IN_ADDR_0 {
                S_addr: u32::from_ne_bytes(addr.octets()),
            },
        },
        ..Default::default()
    }
}

fn context(what: &str, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

unsafe fn symbol<F: Copy>(module: HMODULE, name: &CStr) -> Result<F, String> {
    const { assert!(size_of::<F>() == size_of::<usize>()) };
    // SAFETY: module is a loaded library and name is NUL-terminated.
    let Some(addr) = (unsafe { GetProcAddress(module, name.as_ptr().cast()) }) else {
        return Err(format!("wintun.dll has no {}", name.to_string_lossy()));
    };
    // SAFETY: the caller promises F is this export's prototype, and the assert above checks its size.
    Ok(unsafe { std::mem::transmute_copy::<_, F>(&addr) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ipv4(len: usize) -> Vec<u8> {
        let mut p = vec![0u8; len];
        p[0] = 0x45;
        p
    }

    #[test]
    fn append_frame_writes_length_zero_header_and_packet() {
        let mut batch = Vec::new();
        append_frame(&mut batch, &ipv4(40));
        assert_eq!(&batch[..4], &50u32.to_le_bytes());
        assert_eq!(&batch[4..14], &[0u8; 10]);
        assert_eq!(batch[14], 0x45);
        assert_eq!(batch.len(), 4 + 10 + 40);
    }

    #[test]
    fn appended_frames_parse_back_whole() {
        let mut batch = Vec::new();
        append_frame(&mut batch, &ipv4(20));
        append_frame(&mut batch, &ipv4(1500));
        let first = next_frame(&batch).unwrap().unwrap();
        assert_eq!(first, 30);
        let rest = &batch[4 + first..];
        let second = next_frame(rest).unwrap().unwrap();
        assert_eq!(second, 1510);
        assert_eq!(down_payload(&rest[4..4 + second]).unwrap().len(), 1500);
    }

    #[test]
    fn append_frame_drops_anything_but_ipv4() {
        let mut batch = Vec::new();
        let mut v6 = ipv4(60);
        v6[0] = 0x60;
        append_frame(&mut batch, &v6);
        append_frame(&mut batch, &ipv4(19));
        append_frame(&mut batch, &[]);
        append_frame(&mut batch, &ipv4(MAX_FRAME - VNET_HDR_LEN + 1));
        assert!(batch.is_empty());
        append_frame(&mut batch, &ipv4(MAX_FRAME - VNET_HDR_LEN));
        assert_eq!(batch.len(), 4 + MAX_FRAME);
    }

    #[test]
    fn needs_flush_only_when_a_maximal_frame_no_longer_fits() {
        assert!(!needs_flush(0));
        assert!(!needs_flush(BATCH - 4 - MAX_FRAME));
        assert!(needs_flush(BATCH - 4 - MAX_FRAME + 1));
    }

    #[test]
    fn down_payload_needs_an_all_zero_header_and_a_packet() {
        let mut body = vec![0u8; VNET_HDR_LEN];
        body.extend_from_slice(&ipv4(28));
        assert_eq!(down_payload(&body).unwrap().len(), 28);
        for i in 0..VNET_HDR_LEN {
            let mut bad = body.clone();
            bad[i] = 1;
            assert!(down_payload(&bad).is_none(), "header byte {i}");
        }
        assert!(down_payload(&body[..VNET_HDR_LEN]).is_none());
        assert!(down_payload(&body[..VNET_HDR_LEN - 1]).is_none());
    }

    #[test]
    fn a_vanished_peer_is_not_an_error() {
        for kind in [
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::NotConnected,
        ] {
            assert!(peer_gone(&kind.into()), "{kind:?}");
        }
        assert!(!peer_gone(&io::ErrorKind::TimedOut.into()));
    }

    #[test]
    fn sockaddr_keeps_network_byte_order() {
        let a = sockaddr(GUEST_ADDR);
        // SAFETY: S_addr is the u32 view of the address bytes the constructor wrote.
        let bytes = unsafe { a.sin_addr.S_un.S_addr }.to_ne_bytes();
        assert_eq!(bytes, [100, 64, 0, 2]);
        assert_eq!(a.sin_family, AF_INET);
    }
}
