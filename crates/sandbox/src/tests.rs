use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use tempfile::tempdir;

use crate::{
    ExecutionPolicy, IpSafety, NetworkAccess, SandboxMode, SsrfError, canonicalize_for_write,
    check_literal_ip_host, classify_ip, recheck_write_target_before_write, required_write_mode,
};

#[test]
fn minimum_write_mode_covers_all_targets_and_is_enforced_at_commit() {
    let ws = tempdir().unwrap();
    // 临时目录本身经过软链接时，也必须从规范化后的根选取兄弟目标。
    let temporary = canonicalize_for_write(&std::env::temp_dir()).unwrap();
    let outside_target =
        canonicalize_for_write(&temporary.with_file_name("__pagent_sandbox_outside__")).unwrap();
    let inside_target = canonicalize_for_write(&ws.path().join("nested").join("new.rs")).unwrap();

    let ro_policy = ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    assert!(recheck_write_target_before_write(&ro_policy, &inside_target).is_err());
    let inside = required_write_mode(ws.path(), std::slice::from_ref(&inside_target)).unwrap();
    assert_eq!(inside, SandboxMode::WorkspaceWrite);
    let ww_policy = ExecutionPolicy::new(ws.path(), inside, NetworkAccess::Disabled);
    assert!(recheck_write_target_before_write(&ww_policy, &inside_target).is_ok());
    assert!(recheck_write_target_before_write(&ww_policy, &outside_target).is_err());
    let targets = [inside_target, outside_target];
    let batch = required_write_mode(ws.path(), &targets).unwrap();
    assert_eq!(batch, SandboxMode::FullAccess);
    let full = ExecutionPolicy::new(ws.path(), batch, NetworkAccess::Disabled);
    assert_eq!(full.network(), NetworkAccess::Enabled);
    for target in targets {
        assert!(recheck_write_target_before_write(&full, &target).is_ok());
    }
}

#[test]
fn ssrf_blocks_private_loopback_and_embedded_ips_and_literal_host_precheck() {
    assert!(matches!(
        check_literal_ip_host("[::1]"),
        Err(SsrfError::Blocked {
            reason: "loopback",
            ..
        })
    ));
    assert!(check_literal_ip_host("1.1.1.1").is_ok());
    assert!(check_literal_ip_host("example.com").is_ok());

    assert_eq!(
        classify_ip(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))),
        IpSafety::Allowed
    );
    assert!(matches!(
        classify_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0, 0, 0, 0, 0, 0xffff, 0x0a00, 0x0001
        ))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0x0064, 0xff9b, 0, 0, 0, 0, 0x7f00, 0x0001
        ))),
        IpSafety::Blocked { .. }
    ));
    // IPv4-compatible (::127.0.0.1)、IPv4-translated、NAT64 local-use、Teredo、AWS IPv6 metadata
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0x7f00, 0x0001))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0, 0, 0, 0, 0xffff, 0, 0xa9fe, 0xa9fe
        ))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0x0064, 0xff9b, 1, 0, 0, 0, 0xa9fe, 0xa9fe
        ))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0, 0x4136, 0xe378, 0x8000, 0x63bf, 0x3fff, 0xfdd2
        ))),
        IpSafety::Blocked { .. }
    ));
    assert!(matches!(
        classify_ip(IpAddr::V6(Ipv6Addr::new(
            0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254
        ))),
        IpSafety::Blocked { .. }
    ));
}
