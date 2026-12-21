//! Guest network-lane detection: the egress lane has a device-backed NIC, the none lane only virtual interfaces.

use std::fs::File;
use std::io::Read;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicI8, Ordering};

/// File the host writes with its lane verdict, `relay` or `direct`; on the root filesystem so a guest reboot keeps it.
const LANE_FILE: &str = "/etc/silkd-lane";

/// The lane file's verdict once read: -1 not yet present, 0 direct, 1 relay.
static LANE: AtomicI8 = AtomicI8::new(-1);
/// Probed once: the NIC set is fixed for the guest's life.
#[cfg(unix)]
static DEVICE_BACKED: LazyLock<bool> = LazyLock::new(|| {
    let Ok(entries) = std::fs::read_dir("/sys/class/net") else {
        return true;
    };
    entries.flatten().any(|e| e.path().join("device").exists())
});
/// SILKD_NET decoded once: operator config, fixed at service start.
static SILKD_NET: LazyLock<Option<bool>> =
    LazyLock::new(|| match std::env::var("SILKD_NET").as_deref() {
        Ok("none") => Some(false),
        Ok("egress") => Some(true),
        _ => None,
    });

/// Reports whether execs route directly: a NIC the host did not mark as relayed.
#[cfg(unix)]
pub fn routes_directly() -> bool {
    if !has_egress() {
        return false;
    }
    // the host writes the verdict before the golden snapshot or on a cold boot, so a present verdict latches; only absence re-reads.
    let relay = match LANE.load(Ordering::Relaxed) {
        -1 => lane_verdict(LANE_FILE)
            .inspect(|&r| LANE.store(i8::from(r), Ordering::Relaxed))
            .unwrap_or(false),
        v => v == 1,
    };
    !relay
}

/// Reports whether execs route directly: the lane verdict alone decides, since sandboxd writes one on every egress-lane guest and none elsewhere; the system proxy follows the same answer.
#[cfg(windows)]
pub fn routes_directly() -> bool {
    let verdict = match LANE.load(Ordering::Relaxed) {
        -1 => lane_verdict(LANE_FILE).inspect(|&r| LANE.store(i8::from(r), Ordering::Relaxed)),
        v => Some(v == 1),
    };
    let direct = decide(*SILKD_NET, verdict);
    crate::sysutil::sync_system_proxy(direct);
    direct
}

/// Reports whether the guest can reach a network; only a `device`-backed interface counts, since the kernel auto-creates virtual tunnels.
#[cfg(unix)]
fn has_egress() -> bool {
    SILKD_NET.unwrap_or_else(|| *DEVICE_BACKED)
}

/// Operator `none` wins, then a present verdict; with neither, only operator `egress` routes directly.
#[cfg(windows)]
fn decide(operator: Option<bool>, verdict: Option<bool>) -> bool {
    match (operator, verdict) {
        (Some(false), _) => false,
        (_, Some(relay)) => !relay,
        (operator, None) => operator == Some(true),
    }
}

/// Reads the lane file: `Some(true)` for relay, `Some(false)` for direct, `None` while the host has not written it.
fn lane_verdict(path: &str) -> Option<bool> {
    let mut buf = [0u8; 8];
    let n = File::open(path).and_then(|mut f| f.read(&mut buf)).ok()?;
    Some(buf[..n].trim_ascii() == b"relay")
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    use super::decide;
    use super::lane_verdict;

    #[test]
    fn lane_file_decides_relay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lane");
        let text = path.to_str().unwrap();
        assert_eq!(lane_verdict(text), None);
        std::fs::write(&path, "direct\n").unwrap();
        assert_eq!(lane_verdict(text), Some(false));
        std::fs::write(&path, "relay\n").unwrap();
        assert_eq!(lane_verdict(text), Some(true));
    }

    #[cfg(windows)]
    #[test]
    fn a_present_verdict_decides() {
        assert!(decide(None, Some(false)));
        assert!(!decide(None, Some(true)));
        assert!(decide(Some(true), Some(false)));
        assert!(!decide(Some(true), Some(true)));
    }

    #[cfg(windows)]
    #[test]
    fn no_verdict_routes_directly_only_on_operator_egress() {
        assert!(!decide(None, None));
        assert!(decide(Some(true), None));
        assert!(!decide(Some(false), None));
    }

    #[cfg(windows)]
    #[test]
    fn operator_none_beats_any_verdict() {
        assert!(!decide(Some(false), Some(false)));
        assert!(!decide(Some(false), Some(true)));
    }

    #[cfg(windows)]
    #[test]
    fn the_system_proxy_is_wanted_exactly_where_execs_do_not_route_directly() {
        for (operator, verdict, wanted) in [
            (None, Some(true), true),
            (None, Some(false), false),
            (None, None, true),
            (Some(true), None, false),
            (Some(false), Some(false), true),
            (Some(false), Some(true), true),
            (Some(false), None, true),
        ] {
            assert_eq!(
                !decide(operator, verdict),
                wanted,
                "{operator:?} {verdict:?}"
            );
        }
    }
}
