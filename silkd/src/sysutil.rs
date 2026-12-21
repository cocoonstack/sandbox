//! Small OS helpers and syscall wrappers.

use std::borrow::Cow;
use std::io::Read;
#[cfg(target_os = "linux")]
use std::net::Ipv4Addr;
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

#[cfg(unix)]
use nix::fcntl::{FcntlArg, OFlag, fcntl};
#[cfg(unix)]
use tokio::io::unix::AsyncFd;
use tokio::process::Command;

#[cfg(unix)]
pub const SIGKILL: i32 = libc::SIGKILL;
/// Windows has one kill; the wire names it 9.
#[cfg(windows)]
pub const SIGKILL: i32 = 9;

/// Forwarded into every exec that has no direct route: the loopback proxy relay is its only way out.
const FORWARDED: [&str; 6] = [
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
];

/// The claim's environment the host writes, in systemd EnvironmentFile syntax.
const CLAIM_ENV_PATH: &str = "/run/silkd.env";

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// The FORWARDED values in silkd's own environment, read once: the unit environment is fixed.
static PROXY_VARS: LazyLock<Vec<(&'static str, String)>> =
    LazyLock::new(|| snapshot_proxy(|key| std::env::var(key).ok()));
static DIRECT: LazyLock<Vec<(&'static str, &'static str)>> =
    LazyLock::new(|| compose_env(true, &PROXY_VARS));
static RELAYED: LazyLock<Vec<(&'static str, &'static str)>> =
    LazyLock::new(|| compose_env(false, &PROXY_VARS));

/// A suffix unique within this process, enough to name a temp file; not cryptographic.
pub fn tmp_suffix() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// A 128-bit CSPRNG hex token, used where an in-sandbox command must not forge the value.
pub fn rand_token() -> std::io::Result<String> {
    let mut b = [0u8; 16];
    if !fill_random(&mut b) {
        return Err(std::io::Error::other(
            "no entropy source for a session marker",
        ));
    }
    Ok(format!("{:032x}", u128::from_be_bytes(b)))
}

/// Sends `sig` to the group led by `pgid`, so a command's children share its fate; ESRCH is ignored.
#[cfg(unix)]
pub fn signal_group(pgid: u32, sig: i32) {
    // kill(2) reads pid 0 as silkd's own process group.
    if let Ok(pgid) = libc::pid_t::try_from(pgid)
        && pgid != 0
    {
        // SAFETY: kill(2) takes no pointers.
        unsafe { libc::kill(-pgid, sig) };
    }
}

#[cfg(target_os = "linux")]
pub fn pidfd_open(pid: u32) -> Option<OwnedFd> {
    let pid = libc::pid_t::try_from(pid).ok().filter(|&p| p > 0)?;
    // SAFETY: pidfd_open(2) takes no pointers.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    let raw = RawFd::try_from(raw).ok().filter(|&fd| fd >= 0)?;
    // SAFETY: raw is the fresh fd pidfd_open(2) just returned, owned by nothing else.
    Some(unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) })
}

#[cfg(all(unix, not(target_os = "linux")))]
pub fn pidfd_open(_pid: u32) -> Option<OwnedFd> {
    None
}

#[cfg(target_os = "linux")]
pub fn signal_pidfd_group(pidfd: &OwnedFd, pgid: u32, sig: i32) {
    let group = pidfd_send_signal(pidfd.as_fd(), sig, libc::PIDFD_SIGNAL_PROCESS_GROUP);
    if group.is_err_and(|e| e.raw_os_error() == Some(libc::EINVAL))
        && pidfd_send_signal(pidfd.as_fd(), 0, 0).is_ok()
    {
        signal_group(pgid, sig);
    }
}

#[cfg(unix)]
pub fn hang_up_session(sid: u32) {
    let Ok(procs) = std::fs::read_dir("/proc") else {
        return;
    };
    let mut groups = Vec::new();
    for stat in procs
        .flatten()
        .filter_map(|p| std::fs::read_to_string(p.path().join("stat")).ok())
    {
        let mut ids = stat
            .rsplit(')')
            .next()
            .unwrap_or_default()
            .split_ascii_whitespace()
            .skip(2)
            .map(str::parse::<u32>);
        if let (Some(Ok(pgid)), Some(Ok(session))) = (ids.next(), ids.next())
            && session == sid
            && pgid != sid
            && !groups.contains(&pgid)
        {
            groups.push(pgid);
        }
    }
    for pgid in groups {
        signal_group(pgid, libc::SIGHUP);
        signal_group(pgid, libc::SIGCONT);
    }
}

/// The environment every exec starts from; the proxy snapshot rides only where nothing routes directly.
pub fn base_env() -> &'static [(&'static str, &'static str)] {
    if crate::net::routes_directly() {
        &DIRECT
    } else {
        &RELAYED
    }
}

/// The claim's environment file every exec, session and pty parses after base_env; empty when the host wrote none.
pub fn claim_env() -> String {
    std::fs::read_to_string(CLAIM_ENV_PATH).unwrap_or_default()
}

pub fn apply_claim_env(cmd: &mut Command) {
    let claim = claim_env();
    cmd.envs(parse_env_file(&claim).iter().map(|(k, v)| (*k, &**v)));
}

/// Parses the subset the host writes: one `KEY="value"` per line, with systemd's double-quote escapes.
pub fn parse_env_file(text: &str) -> Vec<(&str, Cow<'_, str>)> {
    text.lines()
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key, unquote(value)))
        .collect()
}

/// Applies base_env's lane rule to an env-inheriting child: a routed NIC drops the proxy variables.
pub fn align_proxy_env(cmd: &mut Command) {
    align_proxy_env_for(cmd, crate::net::routes_directly());
}

/// Sets the command's cwd and, with a user, de-escalates onto it with the user's groups before entering cwd; returns that user's uid.
#[cfg(unix)]
pub fn apply_cwd_user(
    cmd: &mut Command,
    cwd: Option<&str>,
    user: Option<&str>,
) -> Result<Option<u32>, String> {
    let Some(user) = user else {
        if let Some(cwd) = cwd {
            cmd.current_dir(cwd);
        }
        return Ok(None);
    };
    let (uid, gid, home) = lookup_user(user)?;
    de_escalate(cmd, user, uid, gid, cwd)?;
    cmd.env("HOME", home);
    cmd.env("USER", user);
    Ok(Some(uid))
}

#[cfg(unix)]
pub fn apply_owner(cmd: &mut Command, path: &str) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if meta.uid() == 0 || !nix::unistd::geteuid().is_root() {
        return;
    }
    cmd.uid(meta.uid()).gid(meta.gid());
    if let Ok(Some(pw)) = nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(meta.uid())) {
        cmd.env("HOME", pw.dir).env("USER", pw.name);
    }
}

#[cfg(unix)]
pub fn start_in(cmd: &mut Command, dir: &OwnedFd) -> std::io::Result<()> {
    let dir = dir.try_clone()?;
    // SAFETY: fchdir is async-signal-safe and the hook owns `dir`, so the fd is open at every spawn.
    unsafe { cmd.pre_exec(move || nix::unistd::fchdir(&dir).map_err(std::io::Error::from)) };
    Ok(())
}

/// Opens a pty, returning the (master, slave) fds; both are close-on-exec from birth and the master is non-blocking.
#[cfg(unix)]
pub fn openpty(cols: u16, rows: u16) -> std::io::Result<(OwnedFd, OwnedFd)> {
    let master = nix::pty::posix_openpt(OFlag::O_RDWR | OFlag::O_NOCTTY | OFlag::O_CLOEXEC)?;
    nix::pty::grantpt(&master)?;
    nix::pty::unlockpt(&master)?;
    let slave = nix::fcntl::open(
        pty_name(&master)?.as_str(),
        OFlag::O_RDWR | OFlag::O_NOCTTY | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    let master = OwnedFd::from(master);
    set_winsize(master.as_raw_fd(), cols, rows)?;
    set_nonblocking(master.as_fd(), true)?;
    Ok((master, slave))
}

#[cfg(unix)]
pub fn watch_fd<T: AsFd + AsRawFd>(fd: T) -> std::io::Result<AsyncFd<T>> {
    // SAFETY: AsFd's I/O-safety contract keeps the raw fd open while `fd`, and so the AsyncFd, lives.
    unsafe { AsyncFd::register(fd) }.map_err(|e| e.into_parts().1)
}

/// Resizes a pty via TIOCSWINSZ on its master fd.
#[cfg(unix)]
pub fn set_winsize(fd: RawFd, cols: u16, rows: u16) -> std::io::Result<()> {
    let ws = libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: ws is an initialized winsize that outlives the call.
    let rc = unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &ws) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Makes the child a session leader with fd 0 as its controlling terminal.
#[cfg(unix)]
pub fn adopt_controlling_tty(cmd: &mut Command) {
    // SAFETY: make_controlling_tty runs only async-signal-safe syscalls, the contract for a post-fork pre_exec hook.
    unsafe {
        cmd.pre_exec(make_controlling_tty);
    }
}

/// Locks a std mutex, panicking on poisoning: silkd's critical sections never panic.
#[allow(clippy::unwrap_used)]
pub fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap()
}

/// Maps a wait() status to the shell convention (128 + signal when killed).
#[cfg(unix)]
pub fn exit_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    status.signal().map_or(-1, |s| 128 + s)
}

/// Unwraps a piped child stdio handle; absent means the spawn contract broke.
pub fn take_pipe<T>(pipe: Option<T>, name: &str) -> std::io::Result<T> {
    pipe.ok_or_else(|| std::io::Error::other(format!("child {name} not piped")))
}

#[cfg(windows)]
pub fn exit_code(status: ExitStatus) -> i32 {
    status.code().unwrap_or(-1)
}

#[cfg(windows)]
pub fn apply_cwd_user(
    cmd: &mut Command,
    cwd: Option<&str>,
    user: Option<&str>,
) -> Result<Option<u32>, String> {
    if user.is_some() {
        return Err("user is not supported on windows".to_string());
    }
    if let Some(cwd) = cwd {
        cmd.current_dir(cwd);
    }
    Ok(None)
}

/// Puts the suspended process into a new job object, then resumes it; the caller kills the process on error.
#[cfg(windows)]
pub fn job_start(
    child: &tokio::process::Child,
) -> std::io::Result<std::os::windows::io::OwnedHandle> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};

    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
    };
    use windows_sys::Win32::System::JobObjects::{AssignProcessToJobObject, CreateJobObjectW};
    use windows_sys::Win32::System::Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME};

    let (Some(process), Some(pid)) = (child.raw_handle(), child.id()) else {
        return Err(std::io::Error::other("no process handle"));
    };
    // SAFETY: a null attribute block and a null name are the documented defaults.
    let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if job.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: job is the fresh handle CreateJobObjectW just returned, owned by nothing else.
    let job = unsafe { OwnedHandle::from_raw_handle(job) };
    // SAFETY: job is open and owned here, and process is the open handle child owns for its lifetime.
    if unsafe { AssignProcessToJobObject(job.as_raw_handle(), process) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: CreateToolhelp32Snapshot takes no pointers.
    let snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snap.is_null() || snap == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: snap is the fresh handle CreateToolhelp32Snapshot just returned, owned by nothing else.
    let snap = unsafe { OwnedHandle::from_raw_handle(snap) };
    // SAFETY: THREADENTRY32 is plain data and all-zero is a valid value.
    let mut entry: THREADENTRY32 = unsafe { std::mem::zeroed() };
    entry.dwSize = size_of::<THREADENTRY32>() as u32;
    let mut resumed = false;
    // SAFETY: snap is an open snapshot and entry is a live THREADENTRY32 with dwSize set.
    let mut more = unsafe { Thread32First(snap.as_raw_handle(), &mut entry) } != 0;
    while more {
        if entry.th32OwnerProcessID == pid {
            // SAFETY: OpenThread takes no pointers.
            let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if thread.is_null() {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: thread is the fresh handle OpenThread just returned, owned by nothing else.
            let thread = unsafe { OwnedHandle::from_raw_handle(thread) };
            // SAFETY: thread is an open handle with the suspend-resume right.
            if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
                return Err(std::io::Error::last_os_error());
            }
            resumed = true;
        }
        // SAFETY: snap is an open snapshot and entry is a live THREADENTRY32 with dwSize set.
        more = unsafe { Thread32Next(snap.as_raw_handle(), &mut entry) } != 0;
    }
    if !resumed {
        return Err(std::io::Error::other("no thread to resume"));
    }
    Ok(job)
}

/// Reports whether any adapter is neither loopback nor a tunnel; true when the adapter list cannot be read.
#[cfg(windows)]
pub fn has_physical_nic() -> bool {
    use windows_sys::Win32::Foundation::ERROR_BUFFER_OVERFLOW;
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        GAA_FLAG_SKIP_ANYCAST, GAA_FLAG_SKIP_DNS_SERVER, GAA_FLAG_SKIP_MULTICAST,
        GAA_FLAG_SKIP_UNICAST, GetAdaptersAddresses, IF_TYPE_SOFTWARE_LOOPBACK, IF_TYPE_TUNNEL,
        IP_ADAPTER_ADDRESSES_LH,
    };
    use windows_sys::Win32::Networking::WinSock::AF_UNSPEC;

    let flags = GAA_FLAG_SKIP_UNICAST
        | GAA_FLAG_SKIP_ANYCAST
        | GAA_FLAG_SKIP_MULTICAST
        | GAA_FLAG_SKIP_DNS_SERVER;
    let mut size = 16 * 1024u32;
    for _ in 0..3 {
        let mut buf = vec![0u64; (size as usize).div_ceil(8)];
        let head = buf.as_mut_ptr().cast::<IP_ADAPTER_ADDRESSES_LH>();
        // SAFETY: head points at a zeroed buffer of at least `size` bytes, 8-aligned, and size is a live local.
        let rc = unsafe {
            GetAdaptersAddresses(AF_UNSPEC as u32, flags, std::ptr::null(), head, &mut size)
        };
        match rc {
            0 => {
                let mut next = head.cast_const();
                while !next.is_null() {
                    // SAFETY: the call filled a valid list in buf, which outlives this walk.
                    let adapter = unsafe { &*next };
                    if adapter.IfType != IF_TYPE_SOFTWARE_LOOPBACK
                        && adapter.IfType != IF_TYPE_TUNNEL
                    {
                        return true;
                    }
                    next = adapter.Next;
                }
                return false;
            }
            ERROR_BUFFER_OVERFLOW => {}
            rc => {
                eprintln!(
                    "silkd egress: adapter probe: {}",
                    std::io::Error::from_raw_os_error(rc as i32)
                );
                return true;
            }
        }
    }
    eprintln!("silkd egress: adapter probe: adapter list kept growing");
    true
}

/// Ends every process in the job with exit code 137, the shell's 128 + SIGKILL.
#[cfg(windows)]
pub fn terminate_job(job: &std::os::windows::io::OwnedHandle) {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::System::JobObjects::TerminateJobObject;

    // SAFETY: job is an open job handle that outlives the call.
    unsafe { TerminateJobObject(job.as_raw_handle(), 137) };
}

/// Opens tun device `name` with a virtio-net header leading every packet.
#[cfg(target_os = "linux")]
pub fn tun_open(name: &str) -> std::io::Result<OwnedFd> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/net/tun")?;
    let mut req = ifreq(name)?;
    req.ifr_ifru.ifru_flags =
        (libc::IFF_TUN | libc::IFF_NO_PI | libc::IFF_VNET_HDR) as libc::c_short;
    // SAFETY: file is an open tun control fd; req is an initialized ifreq that outlives the call.
    check(unsafe { libc::ioctl(file.as_raw_fd(), libc::TUNSETIFF, &mut req) })?;
    Ok(file.into())
}

#[cfg(target_os = "linux")]
pub fn vsock_connect_start(cid: u32, port: u32) -> std::io::Result<OwnedFd> {
    // SAFETY: socket(2) takes no pointers.
    let raw = unsafe {
        libc::socket(
            libc::AF_VSOCK,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
    };
    check(raw)?;
    // SAFETY: raw is the fresh fd socket(2) just returned, owned by nothing else.
    let fd = unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) };
    // SAFETY: sockaddr_vm is plain data and all-zero is a valid value.
    let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
    addr.svm_cid = cid;
    addr.svm_port = port;
    // SAFETY: addr is an initialized sockaddr_vm and the length passed is its size.
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&raw const addr).cast(),
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    match check(rc) {
        Err(e) if e.raw_os_error() != Some(libc::EINPROGRESS) => Err(e),
        _ => Ok(fd),
    }
}

#[cfg(target_os = "linux")]
pub fn vsock_accept(listener: BorrowedFd<'_>) -> std::io::Result<(OwnedFd, u32)> {
    // SAFETY: sockaddr_vm is plain data and all-zero is a valid value.
    let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
    // SAFETY: addr and len are live locals sized for a sockaddr_vm.
    let raw = unsafe {
        libc::accept4(
            listener.as_raw_fd(),
            (&raw mut addr).cast(),
            &raw mut len,
            libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
        )
    };
    check(raw)?;
    // SAFETY: raw is the fresh fd accept4(2) just returned, owned by nothing else.
    let fd = unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) };
    Ok((fd, addr.svm_cid))
}

/// Sets the `TUN_F_*` offloads the tun reader accepts; the kernel refuses a bit it does not know.
#[cfg(target_os = "linux")]
pub fn tun_set_offload(fd: RawFd, flags: u32) -> std::io::Result<()> {
    // SAFETY: TUNSETOFFLOAD takes its argument by value.
    check(unsafe { libc::ioctl(fd, libc::TUNSETOFFLOAD, libc::c_ulong::from(flags)) })
}

/// Assigns `addr/prefix` to interface `name` and brings it up.
#[cfg(target_os = "linux")]
pub fn if_up(name: &str, addr: Ipv4Addr, prefix: u8) -> std::io::Result<()> {
    let sock = ctl_socket()?;
    let fd = sock.as_raw_fd();
    let mut req = ifreq(name)?;
    req.ifr_ifru.ifru_addr = inet_sockaddr(addr);
    if_ioctl(fd, libc::SIOCSIFADDR, &mut req)?;
    req.ifr_ifru.ifru_netmask = inet_sockaddr(prefix_mask(prefix));
    if_ioctl(fd, libc::SIOCSIFNETMASK, &mut req)?;
    if_ioctl(fd, libc::SIOCGIFFLAGS, &mut req)?;
    // SAFETY: SIOCGIFFLAGS just filled ifru_flags.
    let flags = unsafe { req.ifr_ifru.ifru_flags };
    req.ifr_ifru.ifru_flags = flags | libc::IFF_UP as libc::c_short;
    if_ioctl(fd, libc::SIOCSIFFLAGS, &mut req)
}

#[cfg(target_os = "linux")]
pub fn if_set_mtu(name: &str, mtu: u16) -> std::io::Result<()> {
    let sock = ctl_socket()?;
    let mut req = ifreq(name)?;
    req.ifr_ifru.ifru_mtu = libc::c_int::from(mtu);
    if_ioctl(sock.as_raw_fd(), libc::SIOCSIFMTU, &mut req)
}

#[cfg(target_os = "linux")]
pub fn route_add(
    dev: &str,
    dst: Ipv4Addr,
    prefix: u8,
    gateway: Option<Ipv4Addr>,
) -> std::io::Result<()> {
    let sock = ctl_socket()?;
    let name = std::ffi::CString::new(dev)?;
    // SAFETY: rtentry is plain data and all-zero is a valid value, a null rt_dev included.
    let mut rt: libc::rtentry = unsafe { std::mem::zeroed() };
    rt.rt_dst = inet_sockaddr(dst);
    rt.rt_genmask = inet_sockaddr(prefix_mask(prefix));
    rt.rt_flags = libc::RTF_UP;
    if let Some(gw) = gateway {
        rt.rt_gateway = inet_sockaddr(gw);
        rt.rt_flags |= libc::RTF_GATEWAY;
    }
    rt.rt_dev = name.as_ptr().cast_mut();
    // SAFETY: rt is initialized and rt_dev points into `name`, which outlives the call.
    check(unsafe { libc::ioctl(sock.as_raw_fd(), libc::SIOCADDRT as _, &mut rt) })
}

#[cfg(unix)]
pub fn set_nonblocking(fd: BorrowedFd<'_>, on: bool) -> std::io::Result<()> {
    let flags = OFlag::from_bits_retain(fcntl(fd, FcntlArg::F_GETFL)?);
    let next = if on {
        flags | OFlag::O_NONBLOCK
    } else {
        flags - OFlag::O_NONBLOCK
    };
    if next != flags {
        fcntl(fd, FcntlArg::F_SETFL(next))?;
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_all_fd(fd: BorrowedFd<'_>, mut buf: &[u8]) -> std::io::Result<()> {
    while !buf.is_empty() {
        match nix::unistd::write(fd, buf) {
            Ok(n) => buf = &buf[n..],
            Err(nix::errno::Errno::EINTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Fills `buf` from blocking `fd`, failing with TimedOut once `timeout` passes.
#[cfg(unix)]
pub fn read_exact_fd(
    fd: BorrowedFd<'_>,
    buf: &mut [u8],
    timeout: std::time::Duration,
) -> std::io::Result<()> {
    let deadline = std::time::Instant::now() + timeout;
    let mut got = 0;
    while got < buf.len() {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let mut pfd = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: pfd is one initialized pollfd that outlives the call.
        match unsafe { libc::poll(&mut pfd, 1, ms) } {
            0 => return Err(std::io::ErrorKind::TimedOut.into()),
            r if r < 0 => {
                let e = std::io::Error::last_os_error();
                if e.kind() != std::io::ErrorKind::Interrupted {
                    return Err(e);
                }
                continue;
            }
            _ => {}
        }
        match nix::unistd::read(fd, &mut buf[got..]) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => got += n,
            Err(nix::errno::Errno::EINTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

#[cfg(unix)]
fn make_controlling_tty() -> std::io::Result<()> {
    // SAFETY: setsid and ioctl take no pointers, so no memory precondition applies.
    unsafe {
        if libc::setsid() < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

/// Fills `b` from the OS CSPRNG without blocking a tokio worker; /dev/urandom covers the fallback.
fn fill_random(b: &mut [u8]) -> bool {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: getrandom writes at most b.len() bytes into b's live buffer.
        let n = unsafe { libc::getrandom(b.as_mut_ptr().cast(), b.len(), libc::GRND_NONBLOCK) };
        if n == b.len() as isize {
            return true;
        }
    }
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(b))
        .is_ok()
}

#[cfg(target_os = "linux")]
fn pty_name(master: &nix::pty::PtyMaster) -> nix::Result<String> {
    nix::pty::ptsname_r(master)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn pty_name(master: &nix::pty::PtyMaster) -> nix::Result<String> {
    static PTSNAME: Mutex<()> = Mutex::new(());
    let _serial = lock(&PTSNAME);
    // SAFETY: PTSNAME serializes every ptsname call in silkd, so its static buffer is copied before another call reuses it.
    unsafe { nix::pty::ptsname(master) }
}

fn align_proxy_env_for(cmd: &mut Command, direct: bool) {
    if !direct {
        return;
    }
    for key in FORWARDED {
        cmd.env_remove(key);
    }
}

fn compose_env<'a>(
    direct: bool,
    proxy: &'a [(&'static str, String)],
) -> Vec<(&'static str, &'a str)> {
    let mut env = vec![
        (
            "PATH",
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        ),
        ("TERM", "xterm-256color"),
    ];
    if !direct {
        env.extend(proxy.iter().map(|(k, v)| (*k, v.as_str())));
    }
    env
}

fn snapshot_proxy(get: impl Fn(&str) -> Option<String>) -> Vec<(&'static str, String)> {
    FORWARDED
        .iter()
        .filter_map(|&key| match get(key) {
            Some(v) if !v.is_empty() => Some((key, v)),
            _ => None,
        })
        .collect()
}

fn unquote(value: &str) -> Cow<'_, str> {
    let Some(inner) = value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
        return Cow::Borrowed(value);
    };
    if !inner.contains('\\') {
        return Cow::Borrowed(inner);
    }
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some(e @ ('"' | '\\' | '$' | '`')) => out.push(e),
            Some(e) => {
                out.push('\\');
                out.push(e);
            }
            None => out.push('\\'),
        }
    }
    Cow::Owned(out)
}

#[cfg(target_os = "linux")]
fn de_escalate(
    cmd: &mut Command,
    user: &str,
    uid: u32,
    gid: u32,
    cwd: Option<&str>,
) -> Result<(), String> {
    use nix::unistd::{Gid, Uid};
    if !nix::unistd::geteuid().is_root() {
        cmd.uid(uid).gid(gid);
        if let Some(cwd) = cwd {
            cmd.current_dir(cwd);
        }
        return Ok(());
    }
    let name = std::ffi::CString::new(user).map_err(|e| format!("user {user:?}: {e}"))?;
    let groups = nix::unistd::getgrouplist(&name, Gid::from_raw(gid))
        .map_err(|e| format!("look up groups of {user:?}: {e}"))?;
    let dir = cwd
        .map(std::ffi::CString::new)
        .transpose()
        .map_err(|e| format!("cwd: {e}"))?;
    // SAFETY: setgroups, setgid, setuid and chdir are async-signal-safe, the contract for a post-fork pre_exec hook.
    unsafe {
        cmd.pre_exec(move || {
            nix::unistd::setgroups(&groups)?;
            nix::unistd::setgid(Gid::from_raw(gid))?;
            nix::unistd::setuid(Uid::from_raw(uid))?;
            if let Some(dir) = &dir {
                nix::unistd::chdir(dir.as_c_str())?;
            }
            Ok(())
        })
    };
    Ok(())
}

#[cfg(all(unix, not(target_os = "linux")))]
fn de_escalate(
    cmd: &mut Command,
    _user: &str,
    uid: u32,
    gid: u32,
    cwd: Option<&str>,
) -> Result<(), String> {
    cmd.uid(uid).gid(gid);
    if let Some(cwd) = cwd {
        cmd.current_dir(cwd);
    }
    Ok(())
}

#[cfg(unix)]
fn lookup_user(user: &str) -> Result<(u32, u32, PathBuf), String> {
    match nix::unistd::User::from_name(user) {
        Ok(Some(pw)) => Ok((pw.uid.as_raw(), pw.gid.as_raw(), pw.dir)),
        Ok(None) => Err(format!("unknown user {user:?}")),
        Err(e) => Err(format!("look up user {user:?}: {e}")),
    }
}

#[cfg(target_os = "linux")]
fn ctl_socket() -> std::io::Result<std::net::UdpSocket> {
    std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
}

#[cfg(target_os = "linux")]
fn ifreq(name: &str) -> std::io::Result<libc::ifreq> {
    if name.len() >= libc::IFNAMSIZ || name.as_bytes().contains(&0) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid interface name {name:?}"),
        ));
    }
    // SAFETY: ifreq is plain data and all-zero is a valid value.
    let mut req: libc::ifreq = unsafe { std::mem::zeroed() };
    for (d, s) in req.ifr_name.iter_mut().zip(name.bytes()) {
        *d = libc::c_char::from_ne_bytes([s]);
    }
    Ok(req)
}

#[cfg(target_os = "linux")]
fn if_ioctl(fd: RawFd, request: libc::c_ulong, req: &mut libc::ifreq) -> std::io::Result<()> {
    // SAFETY: fd is an open socket; req is an initialized ifreq that outlives the call.
    check(unsafe { libc::ioctl(fd, request as _, req) })
}

#[cfg(target_os = "linux")]
fn inet_sockaddr(addr: Ipv4Addr) -> libc::sockaddr {
    let mut sa_data = [0; 14];
    for (d, s) in sa_data[2..6].iter_mut().zip(addr.octets()) {
        *d = libc::c_char::from_ne_bytes([s]);
    }
    libc::sockaddr {
        sa_family: libc::AF_INET as libc::sa_family_t,
        sa_data,
    }
}

#[cfg(target_os = "linux")]
fn prefix_mask(prefix: u8) -> Ipv4Addr {
    Ipv4Addr::from(u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0))
}

#[cfg(target_os = "linux")]
fn pidfd_send_signal(pidfd: BorrowedFd<'_>, sig: i32, flags: libc::c_uint) -> std::io::Result<()> {
    // SAFETY: a null siginfo makes the kernel build the default one, so no pointer is read.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            sig,
            std::ptr::null::<libc::siginfo_t>(),
            flags,
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn check(rc: libc::c_int) -> std::io::Result<()> {
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_in_holds_its_directory_after_the_callers_fd_closes() {
        let dir = tempfile::tempdir().unwrap();
        let fd = OwnedFd::from(std::fs::File::open(dir.path()).unwrap());
        let mut cmd = Command::new("pwd");
        start_in(&mut cmd, &fd).unwrap();
        drop(fd);
        let out = cmd.output().await.unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            dir.path().canonicalize().unwrap().to_string_lossy()
        );
    }

    #[test]
    fn openpty_fds_are_close_on_exec_and_the_master_non_blocking() {
        let (master, slave) = openpty(80, 24).unwrap();
        for fd in [&master, &slave] {
            let fd_flags =
                nix::fcntl::FdFlag::from_bits_retain(fcntl(fd, FcntlArg::F_GETFD).unwrap());
            assert!(fd_flags.contains(nix::fcntl::FdFlag::FD_CLOEXEC));
        }
        let fl = OFlag::from_bits_retain(fcntl(&master, FcntlArg::F_GETFL).unwrap());
        assert!(fl.contains(OFlag::O_NONBLOCK));
    }

    #[test]
    fn base_env_has_path_and_term() {
        let env = base_env();
        assert!(env.iter().any(|(k, _)| *k == "PATH"));
        assert!(env.iter().any(|(k, _)| *k == "TERM"));
    }

    #[test]
    fn base_env_forwards_only_the_proxy_variables() {
        let proxy = snapshot_proxy(|key| match key {
            "http_proxy" => Some("http://127.0.0.1:3128".to_string()),
            "HTTPS_PROXY" => Some(String::new()),
            _ => Some("2048".to_string()),
        });
        let env = compose_env(false, &proxy);
        assert_eq!(
            env.iter()
                .find(|(k, _)| *k == "http_proxy")
                .map(|(_, v)| *v),
            Some("http://127.0.0.1:3128"),
        );
        assert!(
            !env.iter().any(|(k, _)| *k == "SILKD_PORT"),
            "silkd's own settings must not reach the guest's commands",
        );
        assert!(
            !env.iter().any(|(k, _)| *k == "HTTPS_PROXY"),
            "an empty variable must not be forwarded",
        );
    }

    #[test]
    fn base_env_forwards_nothing_when_the_nic_routes() {
        let proxy = snapshot_proxy(|_| Some("http://127.0.0.1:3128".to_string()));
        let env = compose_env(true, &proxy);
        assert!(
            !env.iter().any(|(k, _)| *k == "http_proxy"),
            "proxy variables must stay off a lane that routes directly",
        );
    }

    #[test]
    fn align_proxy_env_scrubs_only_where_the_nic_routes() {
        let removed = |cmd: &Command| cmd.as_std().get_envs().filter(|(_, v)| v.is_none()).count();
        let mut direct = Command::new("true");
        align_proxy_env_for(&mut direct, true);
        assert_eq!(removed(&direct), FORWARDED.len());

        let mut relayed = Command::new("true");
        align_proxy_env_for(&mut relayed, false);
        assert_eq!(removed(&relayed), 0);
    }

    #[test]
    fn parse_env_file_reads_what_the_host_writes() {
        let text = "A=\"plain\"\nB=\"a \\\"quoted\\\" \\$HOME \\\\ path \\`x\\`\"\nC=bare\nnot-an-entry\nD=\"keep \\n\"\n";
        let want = vec![
            ("A", Cow::from("plain")),
            ("B", Cow::from("a \"quoted\" $HOME \\ path `x`")),
            ("C", Cow::from("bare")),
            ("D", Cow::from("keep \\n")),
        ];
        assert_eq!(parse_env_file(text), want);
    }

    #[test]
    fn parse_env_file_of_an_empty_file_is_empty() {
        assert!(parse_env_file("").is_empty());
    }

    #[test]
    fn unknown_user_rejected() {
        assert!(lookup_user("definitely-not-a-user-xyz").is_err());
    }

    #[test]
    fn root_resolves() {
        let (uid, _, home) = lookup_user("root").expect("root must exist");
        assert_eq!(uid, 0);
        assert!(!home.as_os_str().is_empty());
    }
}
