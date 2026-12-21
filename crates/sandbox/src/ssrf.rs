//! 对字面 IP 和 DNS 返回的每个地址应用同一套 SSRF 拦截规则。

use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    str::FromStr,
};

use thiserror::Error;

/// DNS 解析或字面主机 SSRF 校验失败原因（强类型错误，供 `reqwest::Error` 来源链 `downcast_ref` 精确识别）。
#[derive(Debug, Error)]
pub enum SsrfError {
    /// 主机字面 IP 或解析结果命中非公网/保留地址段。
    #[error("SSRF blocked {target}: {ip} ({reason})")]
    Blocked {
        /// 目标描述或主机名。
        target: String,
        /// 被拦截的 IP 地址。
        ip: IpAddr,
        /// 拒绝分类标签。
        reason: &'static str,
    },
    /// DNS 解析返回空地址集。
    #[error("DNS returned no addresses for '{host}'")]
    EmptyResolution {
        /// 目标主机名。
        host: String,
    },
    /// DNS 查询失败。
    #[error("DNS lookup failed for '{host}': {source}")]
    ResolveFailed {
        /// 目标主机名。
        host: String,
        /// 底层网络解析错误。
        #[source]
        source: io::Error,
    },
}

impl SsrfError {
    /// 当错误属于明确的 SSRF 地址拦截或空解析结果时返回 `true`（区别于临时 DNS 故障）。
    #[must_use]
    pub const fn is_policy_block(&self) -> bool {
        match self {
            Self::Blocked { .. } | Self::EmptyResolution { .. } => true,
            Self::ResolveFailed { .. } => false,
        }
    }
}

/// 目标 IP 地址的 SSRF 安全分类结果（不可通过权限提权放开）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IpSafety {
    /// 地址未命中拦截规则。此结果不表示网络可达或已取得联网许可。
    Allowed,
    /// 命中本地/私网/保留地址段，强制拒绝。
    Blocked {
        /// 拒绝原因分类标签。
        reason: &'static str,
    },
}

/// 按地址段对单个 IP 分类。部分 IPv6 格式还会检查其中嵌入的 IPv4 地址。
#[must_use]
pub fn classify_ip(ip: IpAddr) -> IpSafety {
    match ip {
        IpAddr::V4(v4) => classify_ipv4(v4),
        IpAddr::V6(v6) => classify_ipv6(v6),
    }
}

/// 检查字面 IPv4 或 IPv6 地址，接受方括号包裹的 IPv6。
/// 非字面地址直接返回成功，域名仍需在连接时通过 [`resolve_and_verify_host`]。
pub fn check_literal_ip_host(host: &str) -> Result<(), SsrfError> {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = IpAddr::from_str(bare) {
        match classify_ip(ip) {
            IpSafety::Allowed => Ok(()),
            IpSafety::Blocked { reason } => Err(SsrfError::Blocked {
                target: format!("literal IP '{host}'"),
                ip,
                reason,
            }),
        }
    } else {
        Ok(())
    }
}

/// 预检主机、执行 DNS 查询并返回可供连接的地址。调用方应使用这组结果，避免再次解析。
///
/// 地址集为空或任一地址被拦截时拒绝整组结果，查询失败返回 [`SsrfError::ResolveFailed`]。
pub async fn resolve_and_verify_host(host: &str, port: u16) -> Result<Vec<SocketAddr>, SsrfError> {
    check_literal_ip_host(host)?;
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((bare, port))
        .await
        .map_err(|source| SsrfError::ResolveFailed {
            host: host.to_owned(),
            source,
        })?
        .collect();
    if addrs.is_empty() {
        return Err(SsrfError::EmptyResolution {
            host: host.to_owned(),
        });
    }
    for addr in &addrs {
        match classify_ip(addr.ip()) {
            IpSafety::Allowed => {}
            IpSafety::Blocked { reason } => {
                return Err(SsrfError::Blocked {
                    target: format!("resolved host '{host}'"),
                    ip: addr.ip(),
                    reason,
                });
            }
        }
    }
    Ok(addrs)
}

fn classify_ipv4(v4: Ipv4Addr) -> IpSafety {
    let [a, b, _, _] = v4.octets();
    if v4.is_loopback() {
        return IpSafety::Blocked { reason: "loopback" };
    }
    if v4.is_unspecified() || a == 0 {
        return IpSafety::Blocked {
            reason: "unspecified",
        };
    }
    if v4.is_private() {
        return IpSafety::Blocked {
            reason: "private_rfc1918",
        };
    }
    if v4.is_link_local() {
        // 含 AWS/GCP/Azure 云元数据地址 169.254.169.254
        return IpSafety::Blocked {
            reason: "link_local_or_metadata",
        };
    }
    // RFC 6598 运营商级 NAT (100.64.0.0/10)
    if a == 100 && (64..=127).contains(&b) {
        return IpSafety::Blocked { reason: "cgnat" };
    }
    // 基准测试与保留网段 (198.18.0.0/15, 224.0.0.0/4+, 广播)
    if (a == 198 && (b == 18 || b == 19)) || v4.is_multicast() || v4.is_broadcast() || a >= 240 {
        return IpSafety::Blocked { reason: "reserved" };
    }
    IpSafety::Allowed
}

fn classify_ipv6(v6: Ipv6Addr) -> IpSafety {
    if v6.is_loopback() {
        return IpSafety::Blocked { reason: "loopback" };
    }
    if v6.is_unspecified() {
        return IpSafety::Blocked {
            reason: "unspecified",
        };
    }
    if v6.is_multicast() {
        return IpSafety::Blocked {
            reason: "multicast",
        };
    }

    let [s0, s1, s2, s3, s4, s5, s6, s7] = v6.segments();
    // IPv4-mapped (::ffff:0:0/96)
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return classify_ipv4(mapped);
    }
    // IPv4-compatible (::/96) 与 IPv4-translated (::ffff:0:0:0/96)
    if s0 == 0 && s1 == 0 && s2 == 0 && s3 == 0 && s5 == 0 && (s4 == 0 || s4 == 0xffff) {
        return classify_ipv4(Ipv4Addr::from((u32::from(s6) << 16) | u32::from(s7)));
    }
    // NAT64 well-known prefix (64:ff9b::/96)
    if s0 == 0x0064 && s1 == 0xff9b && s2 == 0 && s3 == 0 && s4 == 0 && s5 == 0 {
        return classify_ipv4(Ipv4Addr::from((u32::from(s6) << 16) | u32::from(s7)));
    }
    // NAT64 local-use prefix (64:ff9b:1::/48, RFC 8215)
    if s0 == 0x0064 && s1 == 0xff9b && s2 == 0x0001 {
        return IpSafety::Blocked {
            reason: "nat64_local",
        };
    }
    // 6to4 prefix (2002::/16) 嵌入 IPv4 地址
    if s0 == 0x2002 {
        return classify_ipv4(Ipv4Addr::from((u32::from(s1) << 16) | u32::from(s2)));
    }
    // Teredo tunneling (2001::/32)：可封装任意内网 IPv4，一律拒绝
    if s0 == 0x2001 && s1 == 0x0000 {
        return IpSafety::Blocked { reason: "teredo" };
    }
    // Unique Local Address (fc00::/7，含 AWS IPv6 元数据 fd00:ec2::254)
    if (s0 & 0xfe00) == 0xfc00 {
        return IpSafety::Blocked { reason: "ula" };
    }
    // Link-Local (fe80::/10) 与 Site-Local 废弃段 (fec0::/10)
    if (s0 & 0xffc0) == 0xfe80 || (s0 & 0xffc0) == 0xfec0 {
        return IpSafety::Blocked {
            reason: "link_local",
        };
    }
    IpSafety::Allowed
}
