//! silkd library surface, exposed so integration tests can drive the server in-process.

pub mod boot;
#[cfg(any(windows, test))]
mod bridge;
pub mod exec;
#[cfg(unix)]
pub mod find;
pub mod forward;
pub mod fs;
#[cfg(unix)]
pub mod git;
pub mod imds;
#[cfg(unix)]
pub mod lsp;
pub mod net;
pub mod net_egress;
pub mod proc;
pub mod proto;
#[cfg(unix)]
pub mod pty;
pub mod server;
#[cfg(unix)]
pub mod session;
pub mod sysutil;
#[cfg(unix)]
pub mod tree;
pub mod tun;
#[cfg(target_os = "linux")]
mod tun_uring;
#[cfg(windows)]
mod tun_win;
pub mod vsock;
#[cfg(windows)]
mod vsock_win;
#[cfg(unix)]
pub mod watch;
