//! Small OS helpers and syscall wrappers.

use std::borrow::Cow;
use std::io::Read;
#[cfg(target_os = "linux")]
use std::net::Ipv4Addr;
#[cfg(any(windows, test))]
use std::net::Ipv6Addr;
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::ExitStatus;
#[cfg(windows)]
use std::sync::atomic::AtomicI8;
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

#[cfg(windows)]
const PROXY_UNWRITTEN: i8 = -1;
#[cfg(windows)]
const PROXY_CLEARED: i8 = 0;
#[cfg(windows)]
const PROXY_SET: i8 = 1;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// The FORWARDED values in silkd's own environment, read once: the unit environment is fixed.
static PROXY_VARS: LazyLock<Vec<(&'static str, String)>> =
    LazyLock::new(|| snapshot_proxy(|key| std::env::var(key).ok()));
#[cfg(windows)]
static SYSTEM_PROXY: LazyLock<Option<SystemProxy>> = LazyLock::new(|| system_proxy(&PROXY_VARS));
#[cfg(windows)]
static PROXY_APPLIED: AtomicI8 = AtomicI8::new(PROXY_UNWRITTEN);
#[cfg(windows)]
static PROXY_APPLY: Mutex<()> = Mutex::new(());
static DIRECT: LazyLock<Vec<(&'static str, &'static str)>> =
    LazyLock::new(|| compose_env(true, &PROXY_VARS));
static RELAYED: LazyLock<Vec<(&'static str, &'static str)>> =
    LazyLock::new(|| compose_env(false, &PROXY_VARS));

#[cfg(any(windows, test))]
#[derive(Debug, PartialEq)]
struct SystemProxy {
    server: String,
    bypass: String,
}

#[cfg(any(windows, test))]
#[derive(Debug)]
enum WinHttpProxy {
    Direct,
    Named { server: String, bypass: String },
    Other,
}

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

#[cfg(windows)]
pub fn sync_system_proxy(direct: bool) {
    let want = wanted_system_proxy(direct, SYSTEM_PROXY.as_ref());
    let state = if want.is_some() {
        PROXY_SET
    } else {
        PROXY_CLEARED
    };
    if PROXY_APPLIED.load(Ordering::Acquire) == state {
        return;
    }
    let _apply = lock(&PROXY_APPLY);
    if PROXY_APPLIED.load(Ordering::Acquire) == state {
        return;
    }
    let winhttp_current = read_winhttp_proxy().is_ok_and(|current| winhttp_matches(&current, want));
    match apply_system_proxy(want, winhttp_current) {
        Ok(()) => PROXY_APPLIED.store(state, Ordering::Release),
        Err(e) => eprintln!("silkd: system proxy: {e}"),
    }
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

/// Ends every process in the job with exit code 137, the shell's 128 + SIGKILL.
#[cfg(windows)]
pub fn terminate_job(job: &std::os::windows::io::OwnedHandle) {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::System::JobObjects::TerminateJobObject;

    // SAFETY: job is an open job handle that outlives the call.
    unsafe { TerminateJobObject(job.as_raw_handle(), 137) };
}

/// Puts silkd in a job object whose only handle closes at silkd's exit, which ends every process silkd started.
#[cfg(windows)]
pub fn kill_children_on_exit() -> std::io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};

    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // SAFETY: a null attribute block and a null name are the documented defaults.
    let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if job.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: job is the fresh handle CreateJobObjectW just returned, owned by nothing else.
    let job = unsafe { OwnedHandle::from_raw_handle(job) };
    // SAFETY: JOBOBJECT_EXTENDED_LIMIT_INFORMATION is plain data and all-zero is a valid value.
    let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: job is open and owned here, and limits is a live struct of the size passed.
    let set = unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    };
    if set == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: job is open and owned here, and GetCurrentProcess returns a handle that is always valid.
    if unsafe { AssignProcessToJobObject(job.as_raw_handle(), GetCurrentProcess()) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    std::mem::forget(job);
    Ok(())
}

/// Sets the system clock to `unix_ms` after enabling the privilege that allows it.
#[cfg(windows)]
pub fn set_system_time(unix_ms: u64) -> std::io::Result<()> {
    use windows_sys::Win32::Foundation::{FILETIME, SYSTEMTIME};
    use windows_sys::Win32::Security::SE_SYSTEMTIME_NAME;
    use windows_sys::Win32::System::SystemInformation::SetSystemTime;
    use windows_sys::Win32::System::Time::FileTimeToSystemTime;

    let ticks = filetime_from_unix_ms(unix_ms).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "time out of range")
    })?;
    enable_privilege(SE_SYSTEMTIME_NAME)?;
    let file_time = FILETIME {
        dwLowDateTime: ticks as u32,
        dwHighDateTime: (ticks >> 32) as u32,
    };
    let mut time = SYSTEMTIME {
        wYear: 0,
        wMonth: 0,
        wDayOfWeek: 0,
        wDay: 0,
        wHour: 0,
        wMinute: 0,
        wSecond: 0,
        wMilliseconds: 0,
    };
    // SAFETY: file_time and time are live locals the call reads and fills.
    if unsafe { FileTimeToSystemTime(&file_time, &mut time) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: time is an initialized SYSTEMTIME in UTC.
    if unsafe { SetSystemTime(&time) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
fn enable_privilege(name: windows_sys::core::PCWSTR) -> std::io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};

    use windows_sys::Win32::Foundation::{ERROR_NOT_ALL_ASSIGNED, LUID};
    use windows_sys::Win32::Security::{
        AdjustTokenPrivileges, LUID_AND_ATTRIBUTES, LookupPrivilegeValueW, SE_PRIVILEGE_ENABLED,
        TOKEN_ADJUST_PRIVILEGES, TOKEN_PRIVILEGES, TOKEN_QUERY,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut raw = std::ptr::null_mut();
    // SAFETY: the pseudo handle is always valid and raw is a live local the call fills.
    if unsafe {
        OpenProcessToken(
            GetCurrentProcess(),
            TOKEN_ADJUST_PRIVILEGES | TOKEN_QUERY,
            &mut raw,
        )
    } == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: raw is a new token handle that nothing else owns.
    let token = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut luid = LUID {
        LowPart: 0,
        HighPart: 0,
    };
    // SAFETY: name is a NUL-terminated wide string and luid is a live local.
    if unsafe { LookupPrivilegeValueW(std::ptr::null(), name, &mut luid) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let state = TOKEN_PRIVILEGES {
        PrivilegeCount: 1,
        Privileges: [LUID_AND_ATTRIBUTES {
            Luid: luid,
            Attributes: SE_PRIVILEGE_ENABLED,
        }],
    };
    // SAFETY: token is an open token with adjust access and state is a live TOKEN_PRIVILEGES.
    let adjusted = unsafe {
        AdjustTokenPrivileges(
            token.as_raw_handle(),
            0,
            &state,
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    let err = std::io::Error::last_os_error();
    if adjusted == 0 || err.raw_os_error() == Some(ERROR_NOT_ALL_ASSIGNED as i32) {
        return Err(std::io::Error::new(
            err.kind(),
            format!("enable privilege: {err}"),
        ));
    }
    Ok(())
}

/// Creates this OS boot's marker key and returns a fresh boot id, or `None` when the key already exists. The key is volatile, so a reboot removes it and a silkd restart keeps it.
#[cfg(windows)]
pub fn claim_boot_id() -> std::io::Result<Option<String>> {
    use windows_sys::Win32::System::Registry::{
        HKEY, HKEY_LOCAL_MACHINE, KEY_READ, KEY_WOW64_64KEY, REG_CREATED_NEW_KEY,
        REG_OPTION_VOLATILE, RegCloseKey, RegCreateKeyExW,
    };

    let path: Vec<u16> = r"SOFTWARE\silkd\boot"
        .encode_utf16()
        .chain(Some(0))
        .collect();
    let mut key: HKEY = std::ptr::null_mut();
    let mut disposition = 0;
    // SAFETY: path is NUL-terminated, the optional pointers are null and key and disposition are live locals.
    let rc = unsafe {
        RegCreateKeyExW(
            HKEY_LOCAL_MACHINE,
            path.as_ptr(),
            0,
            std::ptr::null(),
            REG_OPTION_VOLATILE,
            KEY_READ | KEY_WOW64_64KEY,
            std::ptr::null(),
            &mut key,
            &mut disposition,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc as i32));
    }
    // SAFETY: key was opened by the call above and is closed once.
    unsafe { RegCloseKey(key) };
    if disposition != REG_CREATED_NEW_KEY {
        return Ok(None);
    }
    let mut bytes = [0u8; 16];
    if !fill_random(&mut bytes) {
        return Err(std::io::Error::other("no entropy source for a boot id"));
    }
    Ok(Some(uuid_v4(bytes)))
}

#[cfg(windows)]
fn apply_system_proxy(proxy: Option<&SystemProxy>, winhttp_current: bool) -> std::io::Result<()> {
    use windows_sys::Win32::System::Registry::{REG_DWORD, REG_SZ};

    if !winhttp_current {
        set_winhttp_proxy(proxy)?;
    }
    match proxy {
        Some(p) => {
            registry_set_system("ProxyServer", REG_SZ, &wide_bytes(&p.server))?;
            registry_set_system("ProxyOverride", REG_SZ, &wide_bytes(&p.bypass))?;
            registry_set_system("ProxyEnable", REG_DWORD, &1u32.to_le_bytes())
        }
        None => registry_set_system("ProxyEnable", REG_DWORD, &0u32.to_le_bytes()),
    }
}

#[cfg(windows)]
fn read_winhttp_proxy() -> std::io::Result<WinHttpProxy> {
    use windows_sys::Win32::Networking::WinHttp::{
        WINHTTP_ACCESS_TYPE_NAMED_PROXY, WINHTTP_ACCESS_TYPE_NO_PROXY, WINHTTP_PROXY_INFO,
        WinHttpGetDefaultProxyConfiguration,
    };

    let mut info = WINHTTP_PROXY_INFO {
        dwAccessType: 0,
        lpszProxy: std::ptr::null_mut(),
        lpszProxyBypass: std::ptr::null_mut(),
    };
    // SAFETY: info is a live WINHTTP_PROXY_INFO the call fills.
    if unsafe { WinHttpGetDefaultProxyConfiguration(&mut info) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let server = take_wide(info.lpszProxy);
    let bypass = take_wide(info.lpszProxyBypass);
    Ok(match info.dwAccessType {
        WINHTTP_ACCESS_TYPE_NO_PROXY => WinHttpProxy::Direct,
        WINHTTP_ACCESS_TYPE_NAMED_PROXY => WinHttpProxy::Named { server, bypass },
        _ => WinHttpProxy::Other,
    })
}

#[cfg(windows)]
fn take_wide(ptr: *mut u16) -> String {
    use windows_sys::Win32::Foundation::GlobalFree;

    if ptr.is_null() {
        return String::new();
    }
    // SAFETY: ptr is a NUL-terminated wide string WinHttpGetDefaultProxyConfiguration allocated with GlobalAlloc; it is read once, then freed once with GlobalFree.
    unsafe {
        let mut len = 0;
        while *ptr.add(len) != 0 {
            len += 1;
        }
        let text = String::from_utf16_lossy(std::slice::from_raw_parts(ptr, len));
        GlobalFree(ptr.cast());
        text
    }
}

#[cfg(windows)]
fn set_winhttp_proxy(proxy: Option<&SystemProxy>) -> std::io::Result<()> {
    use std::os::windows::process::CommandExt;
    use std::process::Stdio;

    use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

    // netsh, because WinHttpSetDefaultProxyConfiguration is deprecated since Windows 8.1.
    let mut netsh = std::process::Command::new("netsh");
    match proxy {
        Some(p) => {
            netsh
                .args(["winhttp", "set", "proxy"])
                .arg(format!("proxy-server={}", p.server));
            if !p.bypass.is_empty() {
                netsh.arg(format!("bypass-list={}", p.bypass));
            }
        }
        None => {
            netsh.args(["winhttp", "reset", "proxy"]);
        }
    }
    let status = netsh
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .status()?;
    if !status.success() {
        return Err(std::io::Error::other(format!("netsh winhttp: {status}")));
    }
    Ok(())
}

#[cfg(windows)]
fn registry_set_system(
    name: &str,
    kind: windows_sys::Win32::System::Registry::REG_VALUE_TYPE,
    data: &[u8],
) -> std::io::Result<()> {
    use windows_sys::Win32::System::Registry::{HKEY_USERS, RegSetKeyValueW};

    let key = wide(r".DEFAULT\Software\Microsoft\Windows\CurrentVersion\Internet Settings");
    let name = wide(name);
    // SAFETY: key and name are NUL-terminated wide strings and data is a live slice of the length passed.
    let rc = unsafe {
        RegSetKeyValueW(
            HKEY_USERS,
            key.as_ptr(),
            name.as_ptr(),
            kind,
            data.as_ptr().cast(),
            data.len() as u32,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc as i32));
    }
    Ok(())
}

#[cfg(windows)]
fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

#[cfg(windows)]
fn wide_bytes(s: &str) -> Vec<u8> {
    wide(s).into_iter().flat_map(u16::to_le_bytes).collect()
}

/// Formats 16 random bytes as a version 4 UUID.
#[cfg(any(windows, test))]
fn uuid_v4(mut b: [u8; 16]) -> String {
    b[6] = b[6] & 0x0f | 0x40;
    b[8] = b[8] & 0x3f | 0x80;
    let h = u128::from_be_bytes(b);
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        h >> 96,
        (h >> 80) & 0xffff,
        (h >> 64) & 0xffff,
        (h >> 48) & 0xffff,
        h & 0xffff_ffff_ffff
    )
}

/// The FILETIME tick count (100 ns since 1601) of `unix_ms`, or `None` when it overflows.
#[cfg(any(windows, test))]
fn filetime_from_unix_ms(unix_ms: u64) -> Option<u64> {
    unix_ms
        .checked_mul(10_000)?
        .checked_add(116_444_736_000_000_000)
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
    #[cfg(windows)]
    {
        use windows_sys::Win32::Security::Cryptography::{
            BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom,
        };

        // SAFETY: BCryptGenRandom writes b.len() bytes into b's live buffer and the null algorithm selects the system RNG.
        let status = unsafe {
            BCryptGenRandom(
                std::ptr::null_mut(),
                b.as_mut_ptr(),
                b.len() as u32,
                BCRYPT_USE_SYSTEM_PREFERRED_RNG,
            )
        };
        if status == 0 {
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

#[cfg(any(windows, test))]
fn system_proxy(vars: &[(&'static str, String)]) -> Option<SystemProxy> {
    let var = |lower: &str, upper: &str| {
        let find = |name: &str| vars.iter().find(|(k, _)| *k == name);
        find(lower).or_else(|| find(upper)).map(|(_, v)| v.as_str())
    };
    let server = var("http_proxy", "HTTP_PROXY")?;
    let server = server.strip_prefix("http://").unwrap_or(server);
    let server = server.strip_suffix('/').unwrap_or(server);
    if server.is_empty() || server.contains("://") {
        return None;
    }
    let bypass = var("no_proxy", "NO_PROXY")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(bypass_entry)
        .collect::<Vec<_>>()
        .join(";");
    Some(SystemProxy {
        server: server.to_owned(),
        bypass,
    })
}

#[cfg(any(windows, test))]
fn bypass_entry(entry: &str) -> Cow<'_, str> {
    if entry.parse::<Ipv6Addr>().is_ok() {
        Cow::Owned(format!("[{entry}]"))
    } else {
        Cow::Borrowed(entry)
    }
}

#[cfg(any(windows, test))]
fn winhttp_matches(current: &WinHttpProxy, want: Option<&SystemProxy>) -> bool {
    match (current, want) {
        (WinHttpProxy::Direct, None) => true,
        (WinHttpProxy::Named { server, bypass }, Some(p)) => {
            *server == p.server && *bypass == p.bypass
        }
        _ => false,
    }
}

#[cfg(any(windows, test))]
fn wanted_system_proxy(direct: bool, proxy: Option<&SystemProxy>) -> Option<&SystemProxy> {
    proxy.filter(|_| !direct)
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

#[cfg(test)]
mod portable_tests {
    use super::{
        SystemProxy, WinHttpProxy, filetime_from_unix_ms, system_proxy, uuid_v4,
        wanted_system_proxy, winhttp_matches,
    };

    #[cfg(windows)]
    const JOB_HELPER: &str = "SILKD_TEST_JOB_HELPER";

    #[test]
    fn an_equal_named_proxy_and_bypass_needs_no_write() {
        let want = proxy("127.0.0.1:3128", "localhost;127.0.0.1");
        assert!(winhttp_matches(
            &named("127.0.0.1:3128", "localhost;127.0.0.1"),
            Some(&want)
        ));
        let no_bypass = proxy("127.0.0.1:3128", "");
        assert!(winhttp_matches(
            &named("127.0.0.1:3128", ""),
            Some(&no_bypass)
        ));
    }

    #[test]
    fn a_different_server_or_bypass_needs_a_write() {
        let want = proxy("127.0.0.1:3128", "localhost");
        assert!(!winhttp_matches(
            &named("10.0.0.1:3128", "localhost"),
            Some(&want)
        ));
        assert!(!winhttp_matches(
            &named("127.0.0.1:3128", "other"),
            Some(&want)
        ));
        assert!(!winhttp_matches(&named("127.0.0.1:3128", ""), Some(&want)));
    }

    #[test]
    fn no_proxy_matches_a_cleared_want_only() {
        let want = proxy("127.0.0.1:3128", "");
        assert!(winhttp_matches(&WinHttpProxy::Direct, None));
        assert!(!winhttp_matches(&WinHttpProxy::Direct, Some(&want)));
        assert!(!winhttp_matches(&named("127.0.0.1:3128", ""), None));
        assert!(!winhttp_matches(&WinHttpProxy::Other, None));
        assert!(!winhttp_matches(&WinHttpProxy::Other, Some(&want)));
    }

    #[test]
    fn the_server_is_the_http_proxy_without_its_scheme_and_trailing_slash() {
        assert_eq!(
            system_proxy(&vars(&[("http_proxy", "http://127.0.0.1:3128")])),
            Some(proxy("127.0.0.1:3128", ""))
        );
        assert_eq!(
            system_proxy(&vars(&[("http_proxy", "http://127.0.0.1:3128/")])),
            Some(proxy("127.0.0.1:3128", ""))
        );
        assert_eq!(
            system_proxy(&vars(&[("http_proxy", "127.0.0.1:3128")])),
            Some(proxy("127.0.0.1:3128", ""))
        );
    }

    #[test]
    fn a_server_with_another_scheme_gives_no_system_proxy() {
        assert_eq!(
            system_proxy(&vars(&[("http_proxy", "socks5://127.0.0.1:1080")])),
            None
        );
        assert_eq!(system_proxy(&vars(&[("http_proxy", "http://")])), None);
    }

    #[test]
    fn the_bypass_joins_no_proxy_entries_with_semicolons() {
        let got = system_proxy(&vars(&[
            ("http_proxy", "http://127.0.0.1:3128"),
            ("no_proxy", "localhost,127.0.0.1,::1,169.254.169.254"),
        ]));
        assert_eq!(
            got,
            Some(proxy(
                "127.0.0.1:3128",
                "localhost;127.0.0.1;[::1];169.254.169.254"
            ))
        );
    }

    #[test]
    fn the_bypass_brackets_a_bare_ipv6_literal_only() {
        let got = system_proxy(&vars(&[
            ("http_proxy", "http://127.0.0.1:3128"),
            ("no_proxy", "fd00::1,[::1],example.com"),
        ]));
        assert_eq!(
            got,
            Some(proxy("127.0.0.1:3128", "[fd00::1];[::1];example.com"))
        );
    }

    #[test]
    fn the_bypass_drops_spaces_and_empty_entries() {
        let got = system_proxy(&vars(&[
            ("http_proxy", "http://127.0.0.1:3128"),
            ("no_proxy", " localhost , ,127.0.0.1,,"),
        ]));
        assert_eq!(got, Some(proxy("127.0.0.1:3128", "localhost;127.0.0.1")));
    }

    #[test]
    fn uppercase_names_serve_when_the_lowercase_ones_are_absent() {
        let got = system_proxy(&vars(&[
            ("HTTP_PROXY", "http://127.0.0.1:3128"),
            ("NO_PROXY", "localhost"),
        ]));
        assert_eq!(got, Some(proxy("127.0.0.1:3128", "localhost")));
        let both = system_proxy(&vars(&[
            ("http_proxy", "http://10.0.0.1:1"),
            ("HTTP_PROXY", "http://127.0.0.1:3128"),
        ]));
        assert_eq!(both, Some(proxy("10.0.0.1:1", "")));
    }

    #[test]
    fn a_direct_route_wants_no_system_proxy_even_with_variables() {
        let set = system_proxy(&vars(&[("http_proxy", "http://127.0.0.1:3128")]));
        assert_eq!(wanted_system_proxy(true, set.as_ref()), None);
        assert_eq!(
            wanted_system_proxy(false, set.as_ref()),
            Some(&proxy("127.0.0.1:3128", ""))
        );
    }

    #[test]
    fn a_relayed_route_without_http_proxy_wants_no_system_proxy() {
        let none = system_proxy(&vars(&[("no_proxy", "localhost")]));
        assert_eq!(none, None);
        assert_eq!(wanted_system_proxy(false, none.as_ref()), None);
    }

    #[test]
    fn uuid_v4_sets_the_version_and_variant_bits() {
        assert_eq!(uuid_v4([0xff; 16]), "ffffffff-ffff-4fff-bfff-ffffffffffff");
        assert_eq!(uuid_v4([0; 16]), "00000000-0000-4000-8000-000000000000");
        let id = uuid_v4(*b"0123456789abcdef");
        assert_eq!(id.len(), 36);
        assert_eq!(id.matches('-').count(), 4);
        assert_eq!(&id[14..15], "4");
    }

    #[test]
    fn filetime_counts_from_1601_in_100_ns_ticks() {
        assert_eq!(filetime_from_unix_ms(0), Some(116_444_736_000_000_000));
        assert_eq!(
            filetime_from_unix_ms(1_735_689_600_000),
            Some(133_801_632_000_000_000)
        );
        assert_eq!(filetime_from_unix_ms(u64::MAX), None);
    }

    #[cfg(windows)]
    #[test]
    fn a_request_env_key_replaces_a_claim_key_of_another_case() {
        let mut cmd = std::process::Command::new("cmd");
        cmd.envs(
            super::parse_env_file("Path=\"claim\"\n")
                .iter()
                .map(|(k, v)| (*k, &**v)),
        );
        cmd.envs([("PATH", "request")]);
        let paths: Vec<_> = cmd
            .get_envs()
            .filter(|(k, _)| k.eq_ignore_ascii_case("path"))
            .collect();
        assert_eq!(paths.len(), 1);
        assert_eq!(paths[0].1, Some(std::ffi::OsStr::new("request")));
    }

    #[cfg(windows)]
    #[test]
    fn a_killed_process_takes_its_children_with_it() {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};

        if std::env::var_os(JOB_HELPER).is_some() {
            super::kill_children_on_exit().expect("job");
            let mut child = Command::new("ping")
                .args(["-n", "120", "127.0.0.1"])
                .stdout(Stdio::null())
                .spawn()
                .expect("spawn ping");
            println!("CHILD {}", child.id());
            child.wait().expect("wait ping");
            return;
        }
        let mut helper = Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "sysutil::portable_tests::a_killed_process_takes_its_children_with_it",
                "--nocapture",
            ])
            .env(JOB_HELPER, "1")
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn helper");
        let pid = BufReader::new(helper.stdout.take().expect("helper stdout"))
            .lines()
            .map_while(Result::ok)
            .find_map(|line| line.strip_prefix("CHILD ").map(str::to_owned))
            .expect("helper printed no child pid");
        assert!(
            lists_pid(&pid),
            "child {pid} is not running before the kill"
        );
        helper.kill().expect("kill helper");
        helper.wait().expect("wait helper");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while lists_pid(&pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "child {pid} outlived its killed parent"
            );
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    fn named(server: &str, bypass: &str) -> WinHttpProxy {
        WinHttpProxy::Named {
            server: server.to_owned(),
            bypass: bypass.to_owned(),
        }
    }

    #[cfg(windows)]
    fn lists_pid(pid: &str) -> bool {
        let out = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
            .output()
            .expect("tasklist");
        String::from_utf8_lossy(&out.stdout).contains(&format!("\"{pid}\""))
    }

    fn vars(pairs: &[(&'static str, &str)]) -> Vec<(&'static str, String)> {
        pairs.iter().map(|&(k, v)| (k, v.to_owned())).collect()
    }

    fn proxy(server: &str, bypass: &str) -> SystemProxy {
        SystemProxy {
            server: server.to_owned(),
            bypass: bypass.to_owned(),
        }
    }
}
