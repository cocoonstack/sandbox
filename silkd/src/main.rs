//! silkd: the in-guest daemon serving newline-JSON RPC frames over hybrid-vsock; `proto::Request` is the verb list.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;

use silkd::server::State;
#[cfg(unix)]
use silkd::session;
use silkd::{imds, net_egress, vsock};

const DEFAULT_PORT: u32 = 2048;
#[cfg(windows)]
const GUEST_DIRS: [&str; 2] = ["/run", "/etc"];

#[tokio::main]
async fn main() {
    let port = std::env::var("SILKD_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_PORT);

    #[cfg(windows)]
    if let Err(e) = silkd::sysutil::kill_children_on_exit() {
        eprintln!("silkd: job: {e}");
    }
    #[cfg(windows)]
    make_guest_dirs();
    let state = Arc::new(State::new());
    #[cfg(unix)]
    tokio::spawn(session::reap_loop(
        state.sessions.clone(),
        session::IDLE_TTL,
        session::REAP_INTERVAL,
    ));
    // no lane gate needed: an unwired host refuses the per-conn vsock dial.
    tokio::spawn(relay(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, net_egress::LOOPBACK_PORT),
        net_egress::HOST_VSOCK_PORT,
    ));
    tokio::spawn(relay(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, net_egress::SOCKS_LOOPBACK_PORT),
        net_egress::SOCKS_HOST_VSOCK_PORT,
    ));
    let dns = SocketAddrV4::new(net_egress::DNS_ADDR, net_egress::DNS_PORT);
    tokio::spawn(relay(dns, net_egress::DNS_HOST_VSOCK_PORT));
    tokio::spawn(datagrams(dns, net_egress::DNS_DATAGRAM_HOST_VSOCK_PORT));
    #[cfg(any(target_os = "linux", windows))]
    silkd::tun::ask_at_boot();
    tokio::spawn(async {
        if let Err(e) = imds::serve().await {
            eprintln!("silkd imds: {e}");
        }
    });
    #[cfg(any(target_os = "linux", windows))]
    silkd::boot::notify_host().await;
    if let Err(e) = vsock::serve(port, state).await {
        eprintln!("silkd: fatal: {e}");
        std::process::exit(1);
    }
}

#[cfg(windows)]
fn make_guest_dirs() {
    for dir in GUEST_DIRS {
        if let Err(e) = std::fs::create_dir_all(dir) {
            eprintln!("silkd: create {dir}: {e}");
        }
    }
}

async fn relay(listen: SocketAddrV4, host_vsock_port: u32) {
    if let Err(e) = net_egress::serve(listen, host_vsock_port).await {
        eprintln!("silkd egress: relay on {listen}: {e}");
    }
}

async fn datagrams(listen: SocketAddrV4, host_vsock_port: u32) {
    if let Err(e) = net_egress::serve_datagrams(listen, host_vsock_port).await {
        eprintln!("silkd egress: datagrams on {listen}: {e}");
    }
}
