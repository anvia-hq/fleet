use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{Ordering, compiler_fence};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use fleet_core::{CoreError, SecretBinding, SecretProvider};
use fleet_proto::SandboxId;
use thiserror::Error;
use uuid::Uuid;

use crate::policy::host_matches_pattern;

/// Wrapper around raw secret bytes that redacts `Debug`, omits `Display`/`Serialize`,
/// and overwrites its memory buffer with zeros on `Drop`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(Vec<u8>);

impl SecretValue {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into().into_bytes())
    }

    #[must_use]
    pub fn expose(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or_default()
    }

    #[must_use]
    pub fn expose_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<String> for SecretValue {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for SecretValue {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl Drop for SecretValue {
    fn drop(&mut self) {
        self.0.fill(0);
        compiler_fence(Ordering::SeqCst);
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretValue([REDACTED])")
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SecretPolicyError {
    #[error("blocked secret exfiltration attempt for '{env_var}' to unallowlisted host '{host}'")]
    ExfiltrationBlocked { env_var: String, host: String },
    #[error(
        "blocked secret placeholder for '{env_var}' in disallowed location ({location}); secrets are only substituted in outbound HTTPS headers"
    )]
    DisallowedLocation {
        env_var: String,
        location: &'static str,
    },
    #[error("secret vault lock is unavailable")]
    VaultUnavailable,
}

#[derive(Debug, Clone)]
struct VaultEntry {
    owner_sandbox: Option<SandboxId>,
    binding: SecretBinding,
    value: SecretValue,
}

/// Host-side secret vault mapping opaque guest placeholders (`__FLEET_SECRET_...__`)
/// to real credential values that never cross into the guest VM (ADR 0006).
#[derive(Debug, Default, Clone)]
pub struct SecretVault {
    entries: Arc<RwLock<HashMap<String, VaultEntry>>>,
}

impl SecretVault {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a global (unscoped) secret on the host and returns its opaque `SecretBinding`.
    /// Only replaces prior unscoped entries for the same `env_var` without evicting per-sandbox entries.
    pub fn register(
        &self,
        env_var: impl Into<String>,
        raw_value: impl Into<SecretValue>,
        allowed_hosts: Vec<String>,
    ) -> Result<SecretBinding, CoreError> {
        self.register_inner(None, env_var.into(), raw_value.into(), allowed_hosts)
    }

    /// Registers a secret strictly scoped to `sandbox_id` so concurrent sandboxes (e.g., in
    /// `fleet-server`) can bind the same `env_var` independently and have their secrets
    /// zeroized and evicted automatically on `detach()`.
    ///
    /// Per-sandbox entries never evict existing entries for the same `(sandbox_id, env_var)`,
    /// preventing colliding creation attempts from clobbering a live sandbox's secrets.
    pub fn register_for_sandbox(
        &self,
        sandbox_id: &SandboxId,
        env_var: impl Into<String>,
        raw_value: impl Into<SecretValue>,
        allowed_hosts: Vec<String>,
    ) -> Result<SecretBinding, CoreError> {
        self.register_inner(
            Some(sandbox_id.clone()),
            env_var.into(),
            raw_value.into(),
            allowed_hosts,
        )
    }

    fn register_inner(
        &self,
        owner_sandbox: Option<SandboxId>,
        env_var: String,
        secret_value: SecretValue,
        allowed_hosts: Vec<String>,
    ) -> Result<SecretBinding, CoreError> {
        let raw_bytes = secret_value.expose_bytes();
        if raw_bytes.is_empty()
            || raw_bytes.iter().any(|&b| {
                b == 0 || b == b'\r' || b == b'\n' || (b < 0x20 && b != b'\t') || b == 0x7f
            })
        {
            return Err(CoreError::InvalidConfig(
                "secret value must be non-empty and must not contain CR, LF, NUL, or control characters",
            ));
        }
        let token = Uuid::new_v4().simple().to_string();
        let placeholder = format!("__FLEET_SECRET_{token}__");
        let binding = SecretBinding {
            env_var: env_var.clone(),
            placeholder: placeholder.clone(),
            allowed_hosts,
        };
        binding.validate()?;

        let mut guard = self
            .entries
            .write()
            .map_err(|_| CoreError::Network("secret vault lock poisoned".into()))?;
        // Only evict prior global entries on unscoped `register()`. Per-sandbox entries
        // are keyed by fresh UUIDv4 placeholders and must never clobber a live sandbox.
        if owner_sandbox.is_none() {
            guard.retain(|_, entry| {
                !(entry.owner_sandbox.is_none() && entry.binding.env_var == env_var)
            });
        }
        guard.insert(
            placeholder,
            VaultEntry {
                owner_sandbox,
                binding: binding.clone(),
                value: secret_value,
            },
        );
        Ok(binding)
    }

    /// Removes a previously registered placeholder from the vault.
    pub fn unregister(&self, placeholder: &str) -> Result<(), CoreError> {
        let mut guard = self
            .entries
            .write()
            .map_err(|_| CoreError::Network("secret vault lock poisoned".into()))?;
        guard.remove(placeholder);
        Ok(())
    }

    /// Removes and zeroizes all secrets scoped to `sandbox_id`.
    pub fn unregister_sandbox(&self, sandbox_id: &SandboxId) -> Result<usize, CoreError> {
        let mut guard = self
            .entries
            .write()
            .map_err(|_| CoreError::Network("secret vault lock poisoned".into()))?;
        let before = guard.len();
        guard.retain(|_, entry| entry.owner_sandbox.as_ref() != Some(sandbox_id));
        Ok(before.saturating_sub(guard.len()))
    }

    /// Inspects an outbound HTTPS header value for any secret placeholder bound to this sandbox.
    ///
    /// - If a placeholder is present and `host` matches `binding.allowed_hosts`, substitutes the
    ///   real secret value and sets `substituted = true`.
    /// - If a placeholder is present and `host` is NOT allowlisted for that secret, returns
    ///   `Err(SecretPolicyError::ExfiltrationBlocked)`.
    pub fn inspect_and_substitute_header(
        &self,
        host: &str,
        value: &str,
        bindings: &[SecretBinding],
    ) -> Result<(String, bool), SecretPolicyError> {
        if bindings.is_empty() {
            return Ok((value.to_string(), false));
        }

        let guard = self
            .entries
            .read()
            .map_err(|_| SecretPolicyError::VaultUnavailable)?;
        let mut current = value.to_string();
        let mut substituted = false;

        for binding in bindings {
            if binding.placeholder.is_empty() || !current.contains(&binding.placeholder) {
                continue;
            }
            let allowed = binding
                .allowed_hosts
                .iter()
                .any(|pattern| host_matches_pattern(host, pattern));
            if !allowed {
                return Err(SecretPolicyError::ExfiltrationBlocked {
                    env_var: binding.env_var.clone(),
                    host: host.to_string(),
                });
            }
            if let Some(entry) = guard.get(&binding.placeholder) {
                current = current.replace(&binding.placeholder, entry.value.expose());
                substituted = true;
            }
        }

        Ok((current, substituted))
    }

    /// Rejects any registered secret placeholder found in a disallowed location
    /// (e.g., plaintext HTTP, URL path/query, or request body).
    pub fn reject_placeholders_in_str(
        &self,
        input: &str,
        bindings: &[SecretBinding],
        location: &'static str,
    ) -> Result<(), SecretPolicyError> {
        for binding in bindings {
            if !binding.placeholder.is_empty() && input.contains(&binding.placeholder) {
                return Err(SecretPolicyError::DisallowedLocation {
                    env_var: binding.env_var.clone(),
                    location,
                });
            }
        }
        Ok(())
    }

    /// Rejects any registered secret placeholder found in arbitrary bytes (e.g., request body).
    pub fn reject_placeholders_in_bytes(
        &self,
        bytes: &[u8],
        bindings: &[SecretBinding],
        location: &'static str,
    ) -> Result<(), SecretPolicyError> {
        for binding in bindings {
            let needle = binding.placeholder.as_bytes();
            if needle.is_empty() {
                continue;
            }
            if contains_subslice(bytes, needle) {
                return Err(SecretPolicyError::DisallowedLocation {
                    env_var: binding.env_var.clone(),
                    location,
                });
            }
        }
        Ok(())
    }

    /// Returns raw secret byte patterns (plus percent-encoded and standard base64 forms)
    /// for scrubbing upstream responses on secret-bearing HTTPS requests.
    pub fn scrub_patterns_for_bindings(
        &self,
        bindings: &[SecretBinding],
    ) -> Result<Vec<SecretValue>, SecretPolicyError> {
        if bindings.is_empty() {
            return Ok(Vec::new());
        }
        let guard = self
            .entries
            .read()
            .map_err(|_| SecretPolicyError::VaultUnavailable)?;
        let mut patterns = Vec::new();
        for binding in bindings {
            if let Some(entry) = guard.get(&binding.placeholder) {
                let raw = entry.value.expose();
                if !raw.is_empty() {
                    patterns.push(SecretValue::new(raw));
                    let pct = percent_encode_ascii(raw.as_bytes());
                    if pct != raw {
                        patterns.push(SecretValue::new(pct));
                    }
                    let b64 = base64_encode(raw.as_bytes());
                    if !b64.is_empty() && b64 != raw {
                        patterns.push(SecretValue::new(b64));
                    }
                }
            }
        }
        Ok(patterns)
    }

    /// Returns the registered unscoped `SecretBinding` for a given `env_var` if present.
    pub fn binding_for_env(&self, env_var: &str) -> Result<Option<SecretBinding>, CoreError> {
        let guard = self
            .entries
            .read()
            .map_err(|_| CoreError::Network("secret vault lock poisoned".into()))?;
        Ok(guard
            .values()
            .find(|entry| entry.owner_sandbox.is_none() && entry.binding.env_var == env_var)
            .map(|entry| entry.binding.clone()))
    }
}

/// Streaming byte redactor that scrubs any occurrences of active raw secrets from
/// upstream HTTP responses—even when a secret spans adjacent TCP read chunks.
pub struct ResponseScrubber {
    patterns: Vec<SecretValue>,
    max_pat_len: usize,
    pending: Vec<u8>,
}

impl ResponseScrubber {
    #[must_use]
    pub fn new(patterns: Vec<SecretValue>) -> Self {
        let max_pat_len = patterns
            .iter()
            .map(|p| p.expose_bytes().len())
            .max()
            .unwrap_or(0);
        Self {
            patterns,
            max_pat_len,
            pending: Vec::new(),
        }
    }

    /// Feeds the next upstream chunk and returns safe, redacted bytes ready to flush downstream.
    #[must_use]
    pub fn push_chunk(&mut self, chunk: &[u8]) -> Vec<u8> {
        if self.max_pat_len == 0 {
            return chunk.to_vec();
        }
        self.pending.extend_from_slice(chunk);
        self.redact_pending_in_place();

        let keep = self.max_pat_len.saturating_sub(1);
        if self.pending.len() <= keep {
            return Vec::new();
        }
        let emit_len = self.pending.len() - keep;
        self.pending.drain(..emit_len).collect()
    }

    /// Flushes remaining buffered bytes at EOF after redacting any trailing secret match.
    #[must_use]
    pub fn finish(&mut self) -> Vec<u8> {
        if self.max_pat_len > 0 {
            self.redact_pending_in_place();
        }
        std::mem::take(&mut self.pending)
    }

    fn redact_pending_in_place(&mut self) {
        for pat in &self.patterns {
            let needle = pat.expose_bytes();
            if needle.is_empty() || self.pending.len() < needle.len() {
                continue;
            }
            if contains_subslice(&self.pending, needle) {
                let replacement = length_preserving_redaction(needle.len());
                self.pending = replace_subslice(&self.pending, needle, &replacement);
            }
        }
    }
}

impl Drop for ResponseScrubber {
    fn drop(&mut self) {
        self.pending.fill(0);
        compiler_fence(Ordering::SeqCst);
    }
}

/// `SecretProvider` adapter backed by `SecretVault`.
pub struct HostSecretProvider {
    vault: SecretVault,
}

impl HostSecretProvider {
    #[must_use]
    pub fn new(vault: SecretVault) -> Self {
        Self { vault }
    }
}

#[async_trait]
impl SecretProvider for HostSecretProvider {
    async fn resolve_bindings(&self, names: &[String]) -> Result<Vec<SecretBinding>, CoreError> {
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let binding = self.vault.binding_for_env(name)?.ok_or_else(|| {
                CoreError::Network(format!("secret '{name}' is not registered in host vault"))
            })?;
            out.push(binding);
        }
        Ok(out)
    }
}

/// Produces a redaction marker of the exact same byte length as the secret so HTTP/1.1
/// `Content-Length` and `Transfer-Encoding: chunked` upstream responses remain strictly valid.
fn length_preserving_redaction(len: usize) -> Vec<u8> {
    const PREFIX: &[u8] = b"[REDACTED";
    if len < PREFIX.len() + 1 {
        return vec![b'*'; len];
    }
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(PREFIX);
    out.resize(len - 1, b'*');
    out.push(b']');
    out
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn replace_subslice(haystack: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return haystack.to_vec();
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut i = 0;
    while i < haystack.len() {
        if i + needle.len() <= haystack.len() && &haystack[i..i + needle.len()] == needle {
            out.extend_from_slice(replacement);
            i += needle.len();
        } else {
            out.push(haystack[i]);
            i += 1;
        }
    }
    out
}

fn percent_encode_ascii(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(hex_upper(b >> 4));
            out.push(hex_upper(b & 0x0f));
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => char::from(b'0' + nibble),
        10..=15 => char::from(b'A' + (nibble - 10)),
        _ => '0',
    }
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(char::from(TABLE[((n >> 18) & 0x3f) as usize]));
        out.push(char::from(TABLE[((n >> 12) & 0x3f) as usize]));
        out.push(char::from(TABLE[((n >> 6) & 0x3f) as usize]));
        out.push(char::from(TABLE[(n & 0x3f) as usize]));
    }
    let rem = chunks.remainder();
    match rem.len() {
        1 => {
            let n = u32::from(rem[0]) << 16;
            out.push(char::from(TABLE[((n >> 18) & 0x3f) as usize]));
            out.push(char::from(TABLE[((n >> 12) & 0x3f) as usize]));
            out.push('=');
            out.push('=');
        }
        2 => {
            let n = (u32::from(rem[0]) << 16) | (u32::from(rem[1]) << 8);
            out.push(char::from(TABLE[((n >> 18) & 0x3f) as usize]));
            out.push(char::from(TABLE[((n >> 12) & 0x3f) as usize]));
            out.push(char::from(TABLE[((n >> 6) & 0x3f) as usize]));
            out.push('=');
        }
        _ => {}
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secret_value_in_debug() {
        let secret = SecretValue::new("sk-top-secret-12345");
        let debug = format!("{secret:?}");
        assert!(!debug.contains("sk-top-secret"));
        assert!(debug.contains("REDACTED"));
    }

    #[test]
    fn substitutes_header_on_allowed_host_and_blocks_elsewhere()
    -> Result<(), Box<dyn std::error::Error>> {
        let vault = SecretVault::new();
        let binding = vault.register(
            "OPENAI_API_KEY",
            "sk-real-secret-value",
            vec!["api.openai.com".into()],
        )?;
        assert!(!binding.placeholder.contains("sk-real"));

        let header = format!("Bearer {}", binding.placeholder);
        let (ok, substituted) = vault.inspect_and_substitute_header(
            "api.openai.com",
            &header,
            std::slice::from_ref(&binding),
        )?;
        assert!(substituted);
        assert_eq!(ok, "Bearer sk-real-secret-value");

        let blocked = vault.inspect_and_substitute_header(
            "evil.com",
            &header,
            std::slice::from_ref(&binding),
        );
        assert!(matches!(
            blocked,
            Err(SecretPolicyError::ExfiltrationBlocked { .. })
        ));

        let body_blocked = vault.reject_placeholders_in_bytes(
            header.as_bytes(),
            std::slice::from_ref(&binding),
            "request body",
        );
        assert!(matches!(
            body_blocked,
            Err(SecretPolicyError::DisallowedLocation { .. })
        ));

        // Empty placeholder binding must never panic (no windows(0)).
        let bad_binding = SecretBinding {
            env_var: "EMPTY".into(),
            placeholder: String::new(),
            allowed_hosts: vec!["api.openai.com".into()],
        };
        vault.reject_placeholders_in_bytes(b"hello", &[bad_binding], "request body")?;

        // CR/LF/NUL in secret values must be rejected to prevent HTTP header injection.
        assert!(
            vault
                .register(
                    "BAD_CRLF",
                    "sk-val\r\nX-Injected: 1",
                    vec!["api.openai.com".into()]
                )
                .is_err()
        );
        assert!(
            vault
                .register("BAD_LF", "sk-val\n", vec!["api.openai.com".into()])
                .is_err()
        );
        assert!(
            vault
                .register("BAD_NUL", "sk-val\0", vec!["api.openai.com".into()])
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn per_sandbox_secret_scoping_isolates_concurrent_sandboxes_and_evicts_cleanly()
    -> Result<(), Box<dyn std::error::Error>> {
        let vault = SecretVault::new();
        let sbx_a = SandboxId::new("sbx-a")?;
        let sbx_b = SandboxId::new("sbx-b")?;

        let bind_a = vault.register_for_sandbox(
            &sbx_a,
            "OPENAI_API_KEY",
            "sk-secret-alpha",
            vec!["api.openai.com".into()],
        )?;
        let bind_b = vault.register_for_sandbox(
            &sbx_b,
            "OPENAI_API_KEY",
            "sk-secret-beta",
            vec!["api.openai.com".into()],
        )?;
        assert_ne!(bind_a.placeholder, bind_b.placeholder);

        let (sub_a, ok_a) = vault.inspect_and_substitute_header(
            "api.openai.com",
            &bind_a.placeholder,
            std::slice::from_ref(&bind_a),
        )?;
        let (sub_b, ok_b) = vault.inspect_and_substitute_header(
            "api.openai.com",
            &bind_b.placeholder,
            std::slice::from_ref(&bind_b),
        )?;
        assert!(ok_a && ok_b);
        assert_eq!(sub_a, "sk-secret-alpha");
        assert_eq!(sub_b, "sk-secret-beta");

        assert_eq!(vault.unregister_sandbox(&sbx_a)?, 1);
        // sbx_b must remain untouched when sbx_a is evicted.
        let (sub_b2, ok_b2) = vault.inspect_and_substitute_header(
            "api.openai.com",
            &bind_b.placeholder,
            std::slice::from_ref(&bind_b),
        )?;
        assert!(ok_b2);
        assert_eq!(sub_b2, "sk-secret-beta");
        Ok(())
    }

    #[test]
    fn response_scrubber_redacts_secrets_split_across_chunks()
    -> Result<(), Box<dyn std::error::Error>> {
        let vault = SecretVault::new();
        let binding = vault.register(
            "OPENAI_API_KEY",
            "sk-super/secret+token",
            vec!["api.openai.com".into()],
        )?;
        let patterns = vault.scrub_patterns_for_bindings(&[binding])?;
        let mut scrubber = ResponseScrubber::new(patterns);

        let mut output = Vec::new();
        output.extend_from_slice(&scrubber.push_chunk(b"echo: sk-super/"));
        output.extend_from_slice(&scrubber.push_chunk(b"secret+token and b64="));
        output.extend_from_slice(
            &scrubber.push_chunk(base64_encode(b"sk-super/secret+token").as_bytes()),
        );
        output.extend_from_slice(&scrubber.finish());

        let text = String::from_utf8(output)?;
        assert!(!text.contains("sk-super/secret+token"));
        assert!(!text.contains(&base64_encode(b"sk-super/secret+token")));
        assert!(text.contains("[REDACTED"));
        Ok(())
    }
}
