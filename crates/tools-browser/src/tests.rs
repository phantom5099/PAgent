use crate::cdp::{DomainWhitelistStore, LoopbackCdpUrl, NavTargetUrl};

#[test]
fn loopback_cdp_url_rejects_remote_hosts_and_nav_url_blocks_ssrf_ips() {
    assert!(LoopbackCdpUrl::parse(None).is_ok());
    assert!(LoopbackCdpUrl::parse(Some("ws://127.0.0.1:9222/devtools/page/1")).is_ok());
    assert!(LoopbackCdpUrl::parse(Some("ws://[::1]:9222/devtools/page/1")).is_ok());
    assert!(LoopbackCdpUrl::parse(Some("ws://evil.example.com:9222/devtools")).is_err());
    assert!(LoopbackCdpUrl::parse(Some("wss://127.0.0.1:9222/devtools")).is_err());
    assert!(LoopbackCdpUrl::parse(Some("ws://[::1]evil.com:9222/devtools")).is_err());
    assert!(LoopbackCdpUrl::parse(Some("ws://[::1/devtools")).is_err());
    assert!(LoopbackCdpUrl::parse(Some("ws://127.0.0.1:0/devtools")).is_err());

    // 涵盖八进制、十进制整数、十六进制、简写与私网 IPv4/IPv6 的 WHATWG SSRF 绕过向量
    for blocked in [
        "http://127.0.0.1:8080/admin",
        "http://169.254.169.254/latest",
        "http://012.0.0.1/",
        "http://0177.0.0.1/",
        "http://2130706433/",
        "http://0x7f000001/",
        "http://127.1/",
        "http://0xa9fea9fe/",
        "http://127.0.0.1./",
        "http://example.com:0/",
        "file:///C:/Windows/win.ini",
    ] {
        assert!(
            NavTargetUrl::parse(blocked).is_err(),
            "expected SSRF rejection for {blocked}"
        );
    }
    assert!(NavTargetUrl::parse("https://93.184.216.34/page").is_ok());

    let bad_err = NavTargetUrl::parse("https://user:nav-secret-pw@[::1/login?token=nav-token-456")
        .unwrap_err();
    assert!(!bad_err.contains("nav-secret-pw"));
    assert!(!bad_err.contains("nav-token-456"));
}

#[test]
fn domain_whitelist_is_scoped_per_session_and_cleared_on_session_close() {
    let store = DomainWhitelistStore::default();
    assert!(!store.is_allowed("s1", "example.com"));
    store.allow_from_navigate("s1", "Example.COM");
    assert!(store.is_allowed("s1", "example.com"));
    assert!(!store.is_allowed("s2", "example.com"));
    store.clear_session("s1");
    assert!(!store.is_allowed("s1", "example.com"));
}
