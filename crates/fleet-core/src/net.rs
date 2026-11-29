use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// A CIDR block (`10.0.0.0/8`, `fd00::/8`, or a bare address meaning a single host).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpCidr {
    addr: IpAddr,
    prefix: u8,
}

impl IpCidr {
    /// Returns `true` when `ip` falls inside this block. IPv4-mapped IPv6 addresses are compared
    /// as IPv4 so `::ffff:10.0.0.1` cannot slip past an IPv4 block (or into one) by encoding.
    #[must_use]
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, canonical_ip(ip)) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                prefix_matches(&net.octets(), &ip.octets(), self.prefix)
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                prefix_matches(&net.octets(), &ip.octets(), self.prefix)
            }
            _ => false,
        }
    }
}

impl std::str::FromStr for IpCidr {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let (addr_part, prefix_part) = match raw.split_once('/') {
            Some((addr, prefix)) => (addr, Some(prefix)),
            None => (raw, None),
        };
        let addr: IpAddr = addr_part
            .trim()
            .parse()
            .map_err(|_| "CIDR must be an IP address with an optional /prefix")?;
        let addr = canonical_ip(addr);
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix_part {
            None => max,
            Some(p) => p
                .trim()
                .parse::<u8>()
                .map_err(|_| "CIDR prefix must be a number")?,
        };
        if prefix > max {
            return Err("CIDR prefix is out of range");
        }
        Ok(Self { addr, prefix })
    }
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 @ IpAddr::V4(_) => v4,
    }
}

fn prefix_matches(net: &[u8], ip: &[u8], prefix: u8) -> bool {
    let full = usize::from(prefix / 8);
    let rem = prefix % 8;
    if net[..full] != ip[..full] {
        return false;
    }
    if rem == 0 {
        return true;
    }
    let mask = 0xffu8 << (8 - rem);
    (net[full] & mask) == (ip[full] & mask)
}

/// Operator-level exceptions to the default egress hardening (ADR 0009). Sandbox owners cannot set
/// these; only whoever launches the server/CLI can.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperatorNetPolicy {
    /// Blocked-by-default ranges the operator explicitly lets sandboxes reach (for example a LAN
    /// control plane). Every other blocked range stays blocked.
    pub allowed_cidrs: Vec<IpCidr>,
    /// Extra `CONNECT` ports allowed in addition to 443.
    pub extra_connect_ports: Vec<u16>,
}

impl OperatorNetPolicy {
    /// Returns `true` when `ip` is reachable: not in a hardened range, or explicitly allowed.
    #[must_use]
    pub fn permits_ip(&self, ip: IpAddr) -> bool {
        !is_blocked_ip(ip) || self.allowed_cidrs.iter().any(|cidr| cidr.contains(ip))
    }
}

/// Returns `true` if `ip` belongs to ANY RFC 6890 non-global / private / loopback /
/// link-local / metadata / CGNAT / NAT64 / tunneling / documentation / multicast / reserved
/// range that untrusted sandboxes must never reach.
#[must_use]
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

#[must_use]
fn is_blocked_ipv4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_documentation()
        || v4.is_unspecified()
        || v4.is_multicast()
        // 0.0.0.0/8 ("this network")
        || o[0] == 0
        // 100.64.0.0/10 (Shared Address Space / CGNAT, RFC 6598)
        || (o[0] == 100 && (o[1] & 0b1100_0000) == 64)
        // 192.0.0.0/24 (IETF protocol assignments, RFC 6890)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        // 192.88.99.0/24 (6to4 relay anycast, RFC 7526)
        || (o[0] == 192 && o[1] == 88 && o[2] == 99)
        // 198.18.0.0/15 (benchmarking / common internal service mesh, RFC 2544)
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        // 224.0.0.0/4 multicast + 240.0.0.0/4 reserved
        || o[0] >= 224
}

#[must_use]
fn is_blocked_ipv6(v6: Ipv6Addr) -> bool {
    if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() {
        return true;
    }

    // Check IPv4-mapped (::ffff:0:0/96) and legacy IPv4-compatible (::/96).
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return is_blocked_ipv4(mapped);
    }
    if let Some(compat) = v6.to_ipv4() {
        return is_blocked_ipv4(compat);
    }

    let s = v6.segments();
    // Unique local addresses (fc00::/7)
    if (s[0] & 0xfe00) == 0xfc00 {
        return true;
    }
    // Link-local unicast (fe80::/10)
    if (s[0] & 0xffc0) == 0xfe80 {
        return true;
    }
    // Deprecated site-local (fec0::/10)
    if (s[0] & 0xffc0) == 0xfec0 {
        return true;
    }
    // Discard-only (100::/64, RFC 6666)
    if s[0] == 0x0100 && s[1] == 0 && s[2] == 0 && s[3] == 0 {
        return true;
    }
    // NAT64 well-known prefix (64:ff9b::/96, RFC 6052) -> embeds IPv4
    if s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 0 && s[3] == 0 && s[4] == 0 && s[5] == 0 {
        return true;
    }
    // NAT64 local-use prefix (64:ff9b:1::/48, RFC 8215)
    if s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 0x0001 {
        return true;
    }
    // IPv4-translated addresses (::ffff:0:0:0/96, RFC 2765)
    if s[0] == 0 && s[1] == 0 && s[2] == 0 && s[3] == 0 && s[4] == 0xffff && s[5] == 0 {
        return true;
    }
    // Teredo tunneling (2001::/32, RFC 4380)
    if s[0] == 0x2001 && s[1] == 0x0000 {
        return true;
    }
    // Benchmarking (2001:2::/48, RFC 5180)
    if s[0] == 0x2001 && s[1] == 0x0002 && s[2] == 0x0000 {
        return true;
    }
    // ORCHID (2001:10::/28) & ORCHIDv2 (2001:20::/28)
    if s[0] == 0x2001 && ((s[1] & 0xfff0) == 0x0010 || (s[1] & 0xfff0) == 0x0020) {
        return true;
    }
    // Documentation (2001:db8::/32, RFC 3849)
    if s[0] == 0x2001 && s[1] == 0x0db8 {
        return true;
    }
    // 6to4 tunneling (2002::/16, RFC 3056) -> embeds IPv4
    if s[0] == 0x2002 {
        return true;
    }

    false
}

/// Strictly normalizes a target hostname or IP literal to lowercase ASCII without trailing dot.
///
/// Rejects whitespace, control characters, wildcards, backslashes, zone IDs, malformed brackets,
/// empty labels (`..`), and invalid DNS label characters.
#[must_use]
pub fn normalize_host(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return None;
    }

    // Bracketed IPv6 literal (`[::1]`).
    if raw.starts_with('[') || raw.ends_with(']') {
        let inner = raw.strip_prefix('[')?.strip_suffix(']')?;
        let ipv6: Ipv6Addr = inner.parse().ok()?;
        return Some(ipv6.to_string());
    }

    // Unbracketed IPv4/IPv6 literal.
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return Some(ip.to_string());
    }

    // DNS hostname (allow at most one trailing dot).
    let stripped = raw.strip_suffix('.').unwrap_or(raw);
    if stripped.is_empty() || stripped.len() > 253 {
        return None;
    }
    let lowered = stripped.to_ascii_lowercase();
    for label in lowered.split('.') {
        if label.is_empty() || label.len() > 63 {
            return None;
        }
        if label.starts_with('-') || label.ends_with('-') {
            return None;
        }
        if !label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return None;
        }
    }
    Some(lowered)
}

/// Validates an egress or secret allowlist host pattern (exact hostname/IP or `*.suffix`).
#[must_use]
pub fn is_valid_host_pattern(raw: &str) -> bool {
    if let Some(suffix) = raw.strip_prefix("*.") {
        // Wildcard patterns must target a real DNS domain (not an IP address or bare TLD).
        let Some(norm_suffix) = normalize_host(suffix) else {
            return false;
        };
        if norm_suffix.parse::<IpAddr>().is_ok() {
            return false;
        }
        norm_suffix.contains('.')
    } else {
        normalize_host(raw).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_all_rfc6890_special_and_translation_ranges() -> Result<(), Box<dyn std::error::Error>>
    {
        let blocked = [
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "192.168.1.1",
            "198.18.0.1",
            "198.19.255.254",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:169.254.169.254",
            "::ffff:127.0.0.1",
            "::ffff:0:10.0.0.1",
            "64:ff9b::169.254.169.254",
            "64:ff9b:1::10.0.0.1",
            "100::1",
            "2001::1",
            "2001:2::1",
            "2001:10::1",
            "2001:20::1",
            "2001:db8::1",
            "2002:7f00:0001::1",
            "fc00::1",
            "fd12::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
        ];
        for raw in blocked {
            let ip: IpAddr = raw.parse()?;
            assert!(is_blocked_ip(ip), "expected {raw} to be blocked");
        }

        let public = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "2606:2800:220:1:248:1893:25c8:1946",
        ];
        for raw in public {
            let ip: IpAddr = raw.parse()?;
            assert!(!is_blocked_ip(ip), "expected {raw} to be allowed");
        }
        Ok(())
    }

    #[test]
    fn normalizes_hosts_and_validates_patterns_strictly() {
        assert_eq!(
            normalize_host("API.OpenAI.COM."),
            Some("api.openai.com".into())
        );
        assert_eq!(normalize_host("[::1]"), Some("::1".into()));
        assert_eq!(normalize_host("a..example.com"), None);
        assert_eq!(normalize_host("*.example.com"), None);
        assert_eq!(normalize_host("evil\\host.com"), None);
        assert_eq!(normalize_host("[fe80::1%eth0]"), None);
        assert_eq!(normalize_host("-bad.example.com"), None);
        assert_eq!(normalize_host("bad.example.com.."), None);

        assert!(is_valid_host_pattern("api.openai.com"));
        assert!(is_valid_host_pattern("*.npmjs.org"));
        assert!(!is_valid_host_pattern("*"));
        assert!(!is_valid_host_pattern("*."));
        assert!(!is_valid_host_pattern("*.com"));
        assert!(!is_valid_host_pattern("*.1.2.3.4"));
        assert!(!is_valid_host_pattern("a.*.example.com"));
    }

    #[test]
    fn cidr_parses_matches_and_normalizes_mapped_addresses()
    -> Result<(), Box<dyn std::error::Error>> {
        let net: IpCidr = "100.64.0.0/10".parse()?;
        assert!(net.contains("100.127.255.255".parse()?));
        assert!(!net.contains("100.128.0.1".parse()?));
        assert!(net.contains("::ffff:100.64.0.9".parse()?));
        let host: IpCidr = "127.0.0.1".parse()?;
        assert!(host.contains("127.0.0.1".parse()?));
        assert!(!host.contains("127.0.0.2".parse()?));
        assert!("10.0.0.0/33".parse::<IpCidr>().is_err());
        assert!("not-an-ip/8".parse::<IpCidr>().is_err());
        Ok(())
    }

    #[test]
    fn operator_policy_only_unblocks_listed_ranges() -> Result<(), Box<dyn std::error::Error>> {
        let policy = OperatorNetPolicy {
            allowed_cidrs: vec!["192.168.1.0/24".parse()?],
            extra_connect_ports: vec![],
        };
        assert!(policy.permits_ip("192.168.1.20".parse()?));
        assert!(!policy.permits_ip("192.168.2.20".parse()?));
        assert!(!policy.permits_ip("169.254.169.254".parse()?));
        assert!(policy.permits_ip("93.184.216.34".parse()?));
        Ok(())
    }
}
