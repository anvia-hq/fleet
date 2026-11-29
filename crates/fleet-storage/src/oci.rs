use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::Duration;

use fleet_core::{CoreError, ImageSummary};
use reqwest::header::{ACCEPT, AUTHORIZATION, WWW_AUTHENTICATE};
use reqwest::redirect;
use serde::Deserialize;
use tracing::debug;

use crate::safe_path::validate_sha256_digest;
use crate::store::{CachedImageManifest, ContentStore, sha256_hex};

const DEFAULT_REGISTRY: &str = "registry-1.docker.io";
const MANIFEST_ACCEPT: &str = "application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.v2+json, \
    application/vnd.oci.image.index.v1+json, \
    application/vnd.docker.distribution.manifest.list.v2+json";
const HTTP_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_REDIRECTS: usize = 5;
const MAX_TOKEN_BYTES: usize = 256 * 1024;
const MAX_MANIFEST_BYTES: usize = 10 * 1024 * 1024;
const MAX_BLOB_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageReference {
    pub scheme: String,
    pub registry: String,
    pub repository: String,
    pub reference: String,
}

impl ImageReference {
    /// Parses `[http://|https://][registry/]repository[:tag|@digest]`.
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.chars().any(char::is_whitespace)
            || trimmed.contains('?')
            || trimmed.contains('#')
            || trimmed.contains('\0')
        {
            return Err(CoreError::InvalidConfig(
                "image reference must be non-empty without whitespace, '?', '#', or NUL",
            ));
        }

        let (explicit_scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
            (Some("http"), r)
        } else if let Some(r) = trimmed.strip_prefix("https://") {
            (Some("https"), r)
        } else {
            (None, trimmed)
        };

        let (name_part, reference) = if let Some((name, digest)) = rest.split_once('@') {
            let _ = validate_sha256_digest(digest)
                .map_err(|_| CoreError::InvalidConfig("invalid sha256 image digest"))?;
            (name, digest.to_string())
        } else {
            // Only treat the last `:` after the last `/` as a tag separator (not registry port).
            let slash_pos = rest.rfind('/');
            let colon_pos = rest.rfind(':');
            match (colon_pos, slash_pos) {
                (Some(c), Some(s)) if c > s => (&rest[..c], rest[c + 1..].to_string()),
                (Some(c), None) => (&rest[..c], rest[c + 1..].to_string()),
                _ => (rest, "latest".to_string()),
            }
        };

        if name_part.contains('@') {
            return Err(CoreError::InvalidConfig(
                "image reference must not contain extra '@'",
            ));
        }
        validate_reference_token(&reference)?;

        let (registry, repository) = match name_part.split_once('/') {
            Some((first, remainder))
                if first.contains('.') || first.contains(':') || first == "localhost" =>
            {
                let registry = if first == "docker.io" || first == "index.docker.io" {
                    DEFAULT_REGISTRY.to_string()
                } else {
                    first.to_string()
                };
                (registry, remainder.to_string())
            }
            Some(_) => (DEFAULT_REGISTRY.to_string(), name_part.to_string()),
            None => (DEFAULT_REGISTRY.to_string(), format!("library/{name_part}")),
        };

        validate_registry(&registry)?;
        validate_repository(&repository)?;

        let is_local = is_local_registry(&registry);
        let scheme = match explicit_scheme {
            Some("http") if !is_local => {
                return Err(CoreError::InvalidConfig(
                    "plaintext http:// is only permitted for local registries (localhost/127.0.0.1/[::1])",
                ));
            }
            Some(s) => s.to_string(),
            None if is_local => "http".to_string(),
            None => "https".to_string(),
        };

        Ok(Self {
            scheme,
            registry,
            repository,
            reference,
        })
    }

    #[must_use]
    pub fn is_local(&self) -> bool {
        is_local_registry(&self.registry)
    }

    #[must_use]
    pub fn canonical_string(&self) -> String {
        if self.reference.starts_with("sha256:") {
            format!("{}/{}@{}", self.registry, self.repository, self.reference)
        } else {
            format!("{}/{}:{}", self.registry, self.repository, self.reference)
        }
    }
}

fn validate_registry(registry: &str) -> Result<(), CoreError> {
    if registry.is_empty()
        || registry.contains('/')
        || registry.contains('@')
        || registry.contains("..")
    {
        return Err(CoreError::InvalidConfig("invalid OCI registry host"));
    }
    Ok(())
}

fn validate_repository(repo: &str) -> Result<(), CoreError> {
    if repo.is_empty() || repo.starts_with('/') || repo.ends_with('/') {
        return Err(CoreError::InvalidConfig("invalid OCI repository path"));
    }
    for segment in repo.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(CoreError::InvalidConfig("invalid OCI repository segment"));
        }
        if !segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(CoreError::InvalidConfig(
                "OCI repository contains invalid characters",
            ));
        }
    }
    Ok(())
}

fn validate_reference_token(reference: &str) -> Result<(), CoreError> {
    if reference.is_empty() {
        return Err(CoreError::InvalidConfig(
            "image tag/digest must not be empty",
        ));
    }
    if reference.starts_with("sha256:") {
        let _ = validate_sha256_digest(reference)
            .map_err(|_| CoreError::InvalidConfig("invalid sha256 image digest"))?;
        return Ok(());
    }
    if reference.contains('/') || reference.contains("..") {
        return Err(CoreError::InvalidConfig("invalid OCI image tag"));
    }
    if !reference
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(CoreError::InvalidConfig(
            "OCI image tag contains invalid characters",
        ));
    }
    Ok(())
}

fn is_local_registry(registry: &str) -> bool {
    let host = if let Some(rest) = registry.strip_prefix('[') {
        rest.split_once(']').map_or(registry, |(h, _)| h)
    } else {
        registry.split_once(':').map_or(registry, |(h, _)| h)
    };
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

fn is_disallowed_remote_host(host: &str) -> bool {
    let normalized = host
        .trim_matches(|c| c == '[' || c == ']')
        .to_ascii_lowercase();
    if normalized == "localhost" || normalized.ends_with(".localhost") {
        return true;
    }
    if let Ok(ip) = normalized.parse::<IpAddr>() {
        return is_non_public_ip(ip);
    }
    false
}

fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, _, _] = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || (a == 100 && (64..=127).contains(&b)) // CGNAT 100.64.0.0/10
        }
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (seg0 & 0xfe00) == 0xfc00 // ULA fc00::/7
                || (seg0 & 0xffc0) == 0xfe80 // link-local fe80::/10
        }
    }
}

fn validate_url_policy(
    url: &reqwest::Url,
    require_https: bool,
    allow_local: bool,
) -> Result<(), CoreError> {
    match url.scheme() {
        "https" => {}
        "http" if !require_https => {}
        other => {
            return Err(CoreError::Storage(format!(
                "disallowed URL scheme '{other}' for '{}'",
                url.as_str()
            )));
        }
    }
    let host = url
        .host_str()
        .ok_or_else(|| CoreError::Storage("URL is missing host".into()))?;
    if !allow_local && is_disallowed_remote_host(host) {
        return Err(CoreError::Storage(format!(
            "refusing OCI request to private/loopback/metadata host '{host}'"
        )));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct OciDescriptor {
    digest: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    platform: Option<OciPlatform>,
}

#[derive(Debug, Deserialize)]
struct OciPlatform {
    #[serde(default)]
    os: String,
    #[serde(default)]
    architecture: String,
}

#[derive(Debug, Deserialize)]
struct OciManifestOrIndex {
    #[serde(default)]
    manifests: Option<Vec<OciDescriptor>>,
    #[serde(default)]
    layers: Option<Vec<OciDescriptor>>,
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    token: Option<String>,
    access_token: Option<String>,
}

/// Minimal OCI Registry v2 pull client with Bearer auth, SSRF/redirect guards, and SHA-256 verification.
#[derive(Debug, Clone)]
pub struct OciClient {
    http_remote: reqwest::Client,
    http_local: reqwest::Client,
}

impl OciClient {
    pub fn new() -> Result<Self, CoreError> {
        let http_remote = build_http_client(true, false)?;
        let http_local = build_http_client(false, true)?;
        Ok(Self {
            http_remote,
            http_local,
        })
    }

    pub async fn pull(
        &self,
        store: &ContentStore,
        raw_reference: &str,
    ) -> Result<ImageSummary, CoreError> {
        let parsed = ImageReference::parse(raw_reference)?;
        let canonical = parsed.canonical_string();
        let allow_local = parsed.is_local();
        let require_https = parsed.scheme == "https";

        // Perform cache lookup off Tokio worker threads.
        let store_for_cache = store.clone();
        let canonical_for_cache = canonical.clone();
        let cached_hit =
            tokio::task::spawn_blocking(move || -> Result<Option<ImageSummary>, CoreError> {
                let Some(cached) = store_for_cache.load_image_manifest(&canonical_for_cache)?
                else {
                    return Ok(None);
                };
                let rootfs_ready = store_for_cache
                    .assembled_rootfs_dir(&cached.digest)
                    .is_ok_and(|p| p.is_dir());
                let blobs_ready = cached
                    .layer_digests
                    .iter()
                    .all(|d| store_for_cache.blob_path(d).is_ok_and(|p| p.is_file()));
                if rootfs_ready && blobs_ready {
                    Ok(Some(ImageSummary {
                        reference: cached.reference,
                        digest: cached.digest,
                        layer_count: cached.layer_digests.len(),
                        total_bytes: cached.total_bytes,
                    }))
                } else {
                    Ok(None)
                }
            })
            .await
            .map_err(|err| CoreError::Storage(format!("cache check task failed: {err}")))??;

        if let Some(summary) = cached_hit {
            debug!(image = %canonical, "using cached OCI image");
            return Ok(summary);
        }

        let manifest_url = format!(
            "{}://{}/v2/{}/manifests/{}",
            parsed.scheme, parsed.registry, parsed.repository, parsed.reference
        );
        let (mut token, manifest_bytes) = self
            .get_with_bearer(
                &manifest_url,
                None,
                Some(MANIFEST_ACCEPT),
                MAX_MANIFEST_BYTES,
                require_https,
                allow_local,
            )
            .await?;

        if parsed.reference.starts_with("sha256:") {
            let actual = format!("sha256:{}", sha256_hex(&manifest_bytes));
            if !actual.eq_ignore_ascii_case(&parsed.reference) {
                return Err(CoreError::Storage(format!(
                    "manifest digest mismatch: expected '{}', got '{actual}'",
                    parsed.reference
                )));
            }
        }

        let (resolved_digest, layers) = self
            .resolve_layers(
                &parsed,
                &mut token,
                &manifest_bytes,
                require_https,
                allow_local,
            )
            .await?;

        let mut layer_digests = Vec::with_capacity(layers.len());
        let mut total_bytes: u64 = 0;

        for layer in layers {
            let _ = validate_sha256_digest(&layer.digest)?;

            // Reuse an already cached layer blob if another image already pulled it.
            let store_check = store.clone();
            let digest_check = layer.digest.clone();
            let existing_size =
                tokio::task::spawn_blocking(move || -> Result<Option<u64>, CoreError> {
                    let path = store_check.blob_path(&digest_check)?;
                    match std::fs::metadata(&path) {
                        Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
                        _ => Ok(None),
                    }
                })
                .await
                .map_err(|err| CoreError::Storage(format!("blob cache check failed: {err}")))??;

            if let Some(size) = existing_size {
                total_bytes = total_bytes.saturating_add(size);
                layer_digests.push(layer.digest);
                continue;
            }

            let blob_url = format!(
                "{}://{}/v2/{}/blobs/{}",
                parsed.scheme, parsed.registry, parsed.repository, layer.digest
            );
            let (new_token, blob_bytes) = self
                .get_with_bearer(
                    &blob_url,
                    token.as_deref(),
                    None,
                    MAX_BLOB_BYTES,
                    require_https,
                    allow_local,
                )
                .await?;
            if new_token.is_some() {
                token = new_token;
            }
            total_bytes = total_bytes.saturating_add(blob_bytes.len() as u64);

            let store_clone = store.clone();
            let expected = layer.digest.clone();
            let verified_digest = tokio::task::spawn_blocking(move || {
                store_clone.put_blob_verified(Some(&expected), &blob_bytes)
            })
            .await
            .map_err(|err| CoreError::Storage(format!("blob write task failed: {err}")))??;

            layer_digests.push(verified_digest);
        }

        let cached = CachedImageManifest {
            reference: canonical,
            digest: resolved_digest,
            layer_digests,
            total_bytes,
        };
        let store_clone = store.clone();
        let cached_for_save = cached.clone();
        tokio::task::spawn_blocking(move || -> Result<(), CoreError> {
            let _ = store_clone.ensure_rootfs_assembled(&cached_for_save)?;
            store_clone.save_image_manifest(&cached_for_save)
        })
        .await
        .map_err(|err| CoreError::Storage(format!("rootfs assembly task failed: {err}")))??;

        Ok(ImageSummary {
            reference: cached.reference,
            digest: cached.digest,
            layer_count: cached.layer_digests.len(),
            total_bytes: cached.total_bytes,
        })
    }

    async fn resolve_layers(
        &self,
        parsed: &ImageReference,
        token: &mut Option<String>,
        manifest_bytes: &[u8],
        require_https: bool,
        allow_local: bool,
    ) -> Result<(String, Vec<OciDescriptor>), CoreError> {
        let doc: OciManifestOrIndex = serde_json::from_slice(manifest_bytes)
            .map_err(|err| CoreError::Storage(format!("invalid OCI manifest JSON: {err}")))?;

        if let Some(layers) = doc.layers {
            let digest = format!("sha256:{}", sha256_hex(manifest_bytes));
            return Ok((digest, layers));
        }

        if let Some(manifests) = doc.manifests {
            let target_arch = match std::env::consts::ARCH {
                "aarch64" => "arm64",
                "x86_64" => "amd64",
                other => other,
            };
            let chosen = manifests
                .iter()
                .find(|m| {
                    m.platform
                        .as_ref()
                        .is_some_and(|p| p.os == "linux" && p.architecture == target_arch)
                })
                .or_else(|| manifests.first())
                .ok_or_else(|| {
                    CoreError::Storage("OCI image index contains no manifests".into())
                })?;

            let _ = validate_sha256_digest(&chosen.digest)?;
            let sub_url = format!(
                "{}://{}/v2/{}/manifests/{}",
                parsed.scheme, parsed.registry, parsed.repository, chosen.digest
            );
            let (new_token, sub_bytes) = self
                .get_with_bearer(
                    &sub_url,
                    token.as_deref(),
                    Some(MANIFEST_ACCEPT),
                    MAX_MANIFEST_BYTES,
                    require_https,
                    allow_local,
                )
                .await?;
            if new_token.is_some() {
                *token = new_token;
            }
            let actual_sub_digest = format!("sha256:{}", sha256_hex(&sub_bytes));
            if !actual_sub_digest.eq_ignore_ascii_case(&chosen.digest) {
                return Err(CoreError::Storage(format!(
                    "platform manifest digest mismatch: expected '{}', got '{actual_sub_digest}'",
                    chosen.digest
                )));
            }
            let sub_doc: OciManifestOrIndex =
                serde_json::from_slice(&sub_bytes).map_err(|err| {
                    CoreError::Storage(format!("invalid platform manifest JSON: {err}"))
                })?;
            let layers = sub_doc.layers.ok_or_else(|| {
                CoreError::Storage("resolved platform manifest has no layers".into())
            })?;
            let _ = chosen.size;
            return Ok((actual_sub_digest, layers));
        }

        Err(CoreError::Storage(
            "OCI manifest contains neither 'layers' nor 'manifests'".into(),
        ))
    }

    async fn get_with_bearer(
        &self,
        url: &str,
        existing_token: Option<&str>,
        accept: Option<&str>,
        max_bytes: usize,
        require_https: bool,
        allow_local: bool,
    ) -> Result<(Option<String>, Vec<u8>), CoreError> {
        let parsed_url = reqwest::Url::parse(url)
            .map_err(|err| CoreError::Storage(format!("invalid OCI URL '{url}': {err}")))?;
        validate_url_policy(&parsed_url, require_https, allow_local)?;
        let http = if allow_local {
            &self.http_local
        } else {
            &self.http_remote
        };

        let mut req = http.get(parsed_url.clone());
        if let Some(accept_val) = accept {
            req = req.header(ACCEPT, accept_val);
        }
        if let Some(tok) = existing_token {
            req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
        }

        let resp = req
            .send()
            .await
            .map_err(|err| CoreError::Storage(format!("OCI request to '{url}' failed: {err}")))?;

        if resp.status() == reqwest::StatusCode::UNAUTHORIZED {
            let challenge = resp
                .headers()
                .get(WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    CoreError::Storage(format!(
                        "registry returned 401 for '{url}' without WWW-Authenticate header"
                    ))
                })?;
            let bearer_token = self
                .fetch_bearer_token(challenge, require_https, allow_local)
                .await?;

            let mut retry = http
                .get(parsed_url)
                .header(AUTHORIZATION, format!("Bearer {bearer_token}"));
            if let Some(accept_val) = accept {
                retry = retry.header(ACCEPT, accept_val);
            }
            let retry_resp = retry.send().await.map_err(|err| {
                CoreError::Storage(format!(
                    "authenticated OCI request to '{url}' failed: {err}"
                ))
            })?;
            if !retry_resp.status().is_success() {
                return Err(CoreError::Storage(format!(
                    "OCI registry returned {} for '{url}'",
                    retry_resp.status()
                )));
            }
            let bytes = read_bounded_body(retry_resp, max_bytes).await?;
            return Ok((Some(bearer_token), bytes));
        }

        if !resp.status().is_success() {
            return Err(CoreError::Storage(format!(
                "OCI registry returned {} for '{url}'",
                resp.status()
            )));
        }
        let bytes = read_bounded_body(resp, max_bytes).await?;
        Ok((existing_token.map(str::to_string), bytes))
    }

    async fn fetch_bearer_token(
        &self,
        challenge: &str,
        require_https: bool,
        allow_local: bool,
    ) -> Result<String, CoreError> {
        let params = parse_bearer_challenge(challenge)?;
        let realm = params.get("realm").ok_or_else(|| {
            CoreError::Storage("WWW-Authenticate Bearer header missing realm".into())
        })?;
        let realm_url = reqwest::Url::parse(realm).map_err(|err| {
            CoreError::Storage(format!("invalid Bearer realm URL '{realm}': {err}"))
        })?;
        validate_url_policy(&realm_url, require_https, allow_local)?;

        let http = if allow_local {
            &self.http_local
        } else {
            &self.http_remote
        };

        let mut query = Vec::new();
        if let Some(service) = params.get("service") {
            query.push(("service", service.as_str()));
        }
        if let Some(scope) = params.get("scope") {
            query.push(("scope", scope.as_str()));
        }

        let resp = http
            .get(realm_url)
            .query(&query)
            .send()
            .await
            .map_err(|err| CoreError::Storage(format!("OCI token request failed: {err}")))?;
        if !resp.status().is_success() {
            return Err(CoreError::Storage(format!(
                "OCI token endpoint returned {}",
                resp.status()
            )));
        }
        let body = read_bounded_body(resp, MAX_TOKEN_BYTES).await?;
        let payload: TokenResponse = serde_json::from_slice(&body)
            .map_err(|err| CoreError::Storage(format!("invalid OCI token JSON: {err}")))?;
        payload
            .token
            .or(payload.access_token)
            .ok_or_else(|| CoreError::Storage("OCI token response missing token field".into()))
    }
}

fn build_http_client(require_https: bool, allow_local: bool) -> Result<reqwest::Client, CoreError> {
    let policy = redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            return attempt.error("too many OCI HTTP redirects");
        }
        if let Err(err) = validate_url_policy(attempt.url(), require_https, allow_local) {
            return attempt.error(err.to_string());
        }
        attempt.follow()
    });
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .redirect(policy)
        .build()
        .map_err(|err| CoreError::Storage(format!("failed building HTTP client: {err}")))
}

async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, CoreError> {
    if let Some(len) = resp.content_length() {
        if len > max_bytes as u64 {
            return Err(CoreError::Storage(format!(
                "OCI response size {len} exceeds maximum allowed {max_bytes} bytes"
            )));
        }
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|err| CoreError::Storage(format!("failed reading OCI response chunk: {err}")))?
    {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(CoreError::Storage(format!(
                "OCI response exceeded maximum allowed {max_bytes} bytes"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn parse_bearer_challenge(header: &str) -> Result<BTreeMap<String, String>, CoreError> {
    let trimmed = header.trim();
    let Some((scheme, rest)) = trimmed.split_once(char::is_whitespace) else {
        return Err(CoreError::Storage(format!(
            "unsupported WWW-Authenticate header: '{header}'"
        )));
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(CoreError::Storage(format!(
            "unsupported WWW-Authenticate scheme: '{scheme}'"
        )));
    }

    let mut map = BTreeMap::new();
    let mut chars = rest.chars().peekable();
    while chars.peek().is_some() {
        while chars.peek().is_some_and(|c| c.is_whitespace() || *c == ',') {
            chars.next();
        }
        let mut key = String::new();
        while let Some(&c) = chars.peek() {
            if c == '=' || c == ',' {
                break;
            }
            key.push(c);
            chars.next();
        }
        if chars.next() != Some('=') {
            break;
        }
        let mut value = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            while let Some(c) = chars.next() {
                if c == '"' {
                    break;
                }
                if c == '\\' {
                    if let Some(escaped) = chars.next() {
                        value.push(escaped);
                    }
                } else {
                    value.push(c);
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                value.push(c);
                chars.next();
            }
        }
        let k = key.trim().to_ascii_lowercase();
        if !k.is_empty() {
            map.insert(k, value);
        }
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn parses_standard_image_references_and_rejects_spoofed_hosts() -> Result<(), CoreError> {
        let alpine = ImageReference::parse("alpine:3.20")?;
        assert_eq!(alpine.registry, DEFAULT_REGISTRY);
        assert_eq!(alpine.repository, "library/alpine");
        assert_eq!(alpine.reference, "3.20");
        assert_eq!(alpine.scheme, "https");

        let local = ImageReference::parse("127.0.0.1:5000/fleet/dev:v1")?;
        assert_eq!(local.scheme, "http");
        assert!(local.is_local());

        // Spoofed local prefixes must stay https and non-local.
        let spoofed = ImageReference::parse("localhost.attacker.com/app:v1")?;
        assert_eq!(spoofed.scheme, "https");
        assert!(!spoofed.is_local());

        for bad in [
            "",
            "alpine:",
            "http://example.com/app:v1",
            "example.com/app?x=1",
            "example.com/a/../b:v1",
        ] {
            assert!(
                ImageReference::parse(bad).is_err(),
                "expected rejection for '{bad}'"
            );
        }
        Ok(())
    }

    #[test]
    fn parses_quoted_bearer_challenge_with_commas() -> Result<(), CoreError> {
        let parsed = parse_bearer_challenge(
            "BEARER realm=\"https://auth.example.com/token\",service=\"reg\",scope=\"repo:a:pull,repo:b:pull\"",
        )?;
        assert_eq!(
            parsed.get("realm").map(String::as_str),
            Some("https://auth.example.com/token")
        );
        assert_eq!(
            parsed.get("scope").map(String::as_str),
            Some("repo:a:pull,repo:b:pull")
        );
        Ok(())
    }

    #[test]
    fn blocks_ssrf_to_metadata_and_private_ips() -> Result<(), Box<dyn std::error::Error>> {
        let metadata = reqwest::Url::parse("https://169.254.169.254/latest/meta-data")?;
        assert!(validate_url_policy(&metadata, true, false).is_err());

        let downgrade = reqwest::Url::parse("http://auth.example.com/token")?;
        assert!(validate_url_policy(&downgrade, true, false).is_err());

        let ok = reqwest::Url::parse("https://auth.example.com/token")?;
        assert!(validate_url_policy(&ok, true, false).is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn pulls_and_caches_oci_image_with_bearer_auth() -> Result<(), Box<dyn std::error::Error>>
    {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut tar_builder = tar::Builder::new(encoder);
        let payload = b"#!/bin/sh\necho ok\n";
        let mut header = tar::Header::new_gnu();
        header.set_size(payload.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        tar_builder.append_data(&mut header, "bin/hello.sh", &payload[..])?;
        let layer_bytes = tar_builder.into_inner()?.finish()?;
        let layer_digest = format!("sha256:{}", sha256_hex(&layer_bytes));

        let manifest_json = serde_json::json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "layers": [{
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": layer_digest,
                "size": layer_bytes.len()
            }]
        })
        .to_string();

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let server_layer = layer_bytes.clone();
        let server_manifest = manifest_json.clone();
        let server_digest = layer_digest.clone();
        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    break;
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let has_auth = req
                    .to_ascii_lowercase()
                    .contains("authorization: bearer secret-tok");

                if first_line.starts_with("GET /token") {
                    let body = r#"{"token":"secret-tok"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if !has_auth {
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer realm=\"http://{addr}/token\",service=\"test\",scope=\"repo:pull\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if first_line.starts_with("GET /v2/fleet/test/manifests/v1") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.oci.image.manifest.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        server_manifest.len(),
                        server_manifest
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if first_line
                    .starts_with(&format!("GET /v2/fleet/test/blobs/{server_digest}"))
                {
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        server_layer.len()
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&server_layer).await;
                }
            }
        });

        let dir = TempDir(std::env::temp_dir().join(format!("fleet-oci-{}", uuid::Uuid::new_v4())));
        let store = ContentStore::open(&dir.0)?;
        let client = OciClient::new()?;
        let reference = format!("{addr}/fleet/test:v1");

        let summary = client.pull(&store, &reference).await?;
        assert_eq!(summary.layer_count, 1);
        assert_eq!(summary.total_bytes, layer_bytes.len() as u64);
        assert!(
            store
                .assembled_rootfs_dir(&summary.digest)?
                .join("bin/hello.sh")
                .exists()
        );

        // Second pull hits the local content-addressed cache without needing the registry.
        server.await?;
        let cached_summary = client.pull(&store, &reference).await?;
        assert_eq!(cached_summary.digest, summary.digest);
        Ok(())
    }
}
