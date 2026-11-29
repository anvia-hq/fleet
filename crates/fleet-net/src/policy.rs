use fleet_core::EgressPolicy;

pub use fleet_core::{is_valid_host_pattern, normalize_host};

/// Matches a normalized hostname against an allowlist pattern (`exact.host` or `*.suffix.tld`).
///
/// Rejects malformed hosts, wildcards in target hostnames, and invalid patterns.
#[must_use]
pub fn host_matches_pattern(host: &str, pattern: &str) -> bool {
    let Some(norm_host) = normalize_host(host) else {
        return false;
    };
    if !is_valid_host_pattern(pattern) {
        return false;
    }

    if let Some(suffix_raw) = pattern.strip_prefix("*.") {
        let Some(suffix) = normalize_host(suffix_raw) else {
            return false;
        };
        if norm_host.len() <= suffix.len() + 1 {
            return false;
        }
        norm_host
            .strip_suffix(&suffix)
            .is_some_and(|prefix| prefix.ends_with('.'))
    } else {
        normalize_host(pattern).is_some_and(|norm_pattern| norm_host == norm_pattern)
    }
}

/// Evaluates whether an outbound connection to `host` is permitted by `policy`.
#[must_use]
pub fn is_egress_allowed(policy: &EgressPolicy, host: &str) -> bool {
    match policy {
        EgressPolicy::Disabled => false,
        EgressPolicy::Unrestricted => normalize_host(host).is_some(),
        EgressPolicy::Allowlist { hosts } => hosts
            .iter()
            .any(|pattern| host_matches_pattern(host, pattern)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_exact_and_wildcard_hosts_safely() {
        assert!(host_matches_pattern("api.openai.com", "api.openai.com"));
        assert!(host_matches_pattern("API.OpenAI.COM.", "api.openai.com"));
        assert!(!host_matches_pattern(
            "evil-api.openai.com",
            "api.openai.com"
        ));

        assert!(host_matches_pattern("pkg.npmjs.org", "*.npmjs.org"));
        assert!(host_matches_pattern("a.b.npmjs.org", "*.npmjs.org"));
        assert!(!host_matches_pattern("npmjs.org", "*.npmjs.org"));
        assert!(!host_matches_pattern("evilnpmjs.org", "*.npmjs.org"));
        assert!(!host_matches_pattern("*.npmjs.org", "*.npmjs.org"));
        assert!(!host_matches_pattern("a..npmjs.org", "*.npmjs.org"));
        assert!(!host_matches_pattern("api.openai.com", "*"));
        assert!(!host_matches_pattern("api.openai.com", "*."));
    }

    #[test]
    fn evaluates_egress_policy_variants() {
        assert!(!is_egress_allowed(&EgressPolicy::Disabled, "example.com"));

        let policy = EgressPolicy::Allowlist {
            hosts: vec!["api.github.com".into(), "*.crates.io".into()],
        };
        assert!(is_egress_allowed(&policy, "api.github.com"));
        assert!(is_egress_allowed(&policy, "static.crates.io"));
        assert!(!is_egress_allowed(&policy, "evil.example.com"));

        assert!(is_egress_allowed(
            &EgressPolicy::Unrestricted,
            "anything.example.org"
        ));
        assert!(!is_egress_allowed(&EgressPolicy::Unrestricted, "bad host"));
    }
}
