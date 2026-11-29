use std::net::Ipv6Addr;
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::{Instant, timeout_at};

use crate::policy::normalize_host;

pub const MAX_HEADER_BYTES: usize = 64 * 1024;
pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
pub const HEAD_READ_TIMEOUT: Duration = Duration::from_secs(15);
pub const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum HttpError {
    #[error("malformed HTTP request: {0}")]
    BadRequest(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("request timeout: {0}")]
    Timeout(String),
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("I/O error: {0}")]
    Io(String),
}

impl HttpError {
    #[must_use]
    pub const fn status_line(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "400 Bad Request",
            Self::Forbidden(_) => "403 Forbidden",
            Self::Timeout(_) => "408 Request Timeout",
            Self::PayloadTooLarge(_) => "413 Payload Too Large",
            Self::NotImplemented(_) => "501 Not Implemented",
            Self::Io(_) => "400 Bad Request",
        }
    }
}

#[derive(Debug, Clone)]
pub struct HttpRequestHead {
    pub method: String,
    pub target: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
}

impl HttpRequestHead {
    /// Returns the single validated `Host` header value if present.
    #[must_use]
    pub fn host_header(&self) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("host"))
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyFraming {
    None,
    ContentLength(usize),
    Chunked,
}

/// Reads and strictly parses an HTTP/1.1 request head per RFC 9112 within a single overall
/// deadline, returning `(head, remaining_body_prefix)` without ever discarding body bytes.
pub async fn read_http_head<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> Result<Option<(HttpRequestHead, Vec<u8>)>, HttpError> {
    let deadline = Instant::now() + HEAD_READ_TIMEOUT;
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];

    let head_end = loop {
        if let Some(pos) = find_crlf_crlf(&buf) {
            break pos;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(HttpError::PayloadTooLarge(
                "HTTP request headers exceed 64 KiB limit".into(),
            ));
        }

        let n = timeout_at(deadline, stream.read(&mut chunk))
            .await
            .map_err(|_| HttpError::Timeout("timed out reading HTTP request headers".into()))?
            .map_err(|err| HttpError::Io(err.to_string()))?;

        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(HttpError::BadRequest(
                "unexpected EOF while reading HTTP request headers".into(),
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    if head_end > MAX_HEADER_BYTES {
        return Err(HttpError::PayloadTooLarge(
            "HTTP request headers exceed 64 KiB limit".into(),
        ));
    }

    let head_bytes = &buf[..head_end];
    let body_prefix = buf[head_end + 4..].to_vec();
    let head = parse_http_head_bytes(head_bytes)?;
    Ok(Some((head, body_prefix)))
}

fn parse_http_head_bytes(head_bytes: &[u8]) -> Result<HttpRequestHead, HttpError> {
    let head_str = std::str::from_utf8(head_bytes)
        .map_err(|_| HttpError::BadRequest("HTTP headers must be valid UTF-8".into()))?;

    let mut lines = head_str.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| HttpError::BadRequest("missing HTTP request line".into()))?;

    if request_line.contains('\r') || request_line.contains('\n') {
        return Err(HttpError::BadRequest(
            "bare CR/LF forbidden in request line".into(),
        ));
    }

    // Strict RFC 9112 request-line: METHOD SP request-target SP HTTP-version (exactly 3 parts).
    let mut parts = request_line.split(' ');
    let method = parts
        .next()
        .ok_or_else(|| HttpError::BadRequest("missing HTTP method".into()))?;
    let target = parts
        .next()
        .ok_or_else(|| HttpError::BadRequest("missing HTTP request target".into()))?;
    let version = parts
        .next()
        .ok_or_else(|| HttpError::BadRequest("missing HTTP version".into()))?;
    if parts.next().is_some() {
        return Err(HttpError::BadRequest(
            "unexpected extra tokens in HTTP request line".into(),
        ));
    }

    if !is_valid_tchar_token(method) {
        return Err(HttpError::BadRequest(format!(
            "invalid HTTP method token '{method}'"
        )));
    }
    if target.is_empty() || target.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err(HttpError::BadRequest(
            "invalid characters in HTTP request target".into(),
        ));
    }
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(HttpError::BadRequest(format!(
            "unsupported HTTP version '{version}'"
        )));
    }

    let mut headers = Vec::new();
    let mut host_count = 0usize;

    for line in lines {
        if line.contains('\r') || line.contains('\n') {
            return Err(HttpError::BadRequest(
                "bare CR/LF forbidden in HTTP header".into(),
            ));
        }
        if line.is_empty() {
            continue;
        }
        // Reject obs-fold (leading whitespace on continuation line).
        if line.starts_with(' ') || line.starts_with('\t') {
            return Err(HttpError::BadRequest(
                "obsolete line folding (obs-fold) is forbidden".into(),
            ));
        }
        let Some((name, raw_val)) = line.split_once(':') else {
            return Err(HttpError::BadRequest(
                "malformed HTTP header without ':'".into(),
            ));
        };
        // RFC 9112 §5.1: NO whitespace allowed between field-name and colon; strictly tchar.
        if !is_valid_tchar_token(name) {
            return Err(HttpError::BadRequest(format!(
                "invalid HTTP header field-name '{name}'"
            )));
        }
        if raw_val
            .bytes()
            .any(|b| b == 0 || b == b'\r' || b == b'\n' || (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            return Err(HttpError::BadRequest(
                "invalid control character in HTTP header value".into(),
            ));
        }
        let value = raw_val.trim_matches(|c| c == ' ' || c == '\t').to_string();
        if name.eq_ignore_ascii_case("host") {
            host_count += 1;
            if host_count > 1 {
                return Err(HttpError::BadRequest(
                    "duplicate Host headers are forbidden".into(),
                ));
            }
        }
        headers.push((name.to_string(), value));
    }

    if version == "HTTP/1.1" && host_count == 0 {
        return Err(HttpError::BadRequest(
            "HTTP/1.1 request is missing required Host header".into(),
        ));
    }

    Ok(HttpRequestHead {
        method: method.to_string(),
        target: target.to_string(),
        version: version.to_string(),
        headers,
    })
}

/// Validates `Content-Length` and `Transfer-Encoding` strictly per RFC 9112 §6.3 to prevent
/// CL.TE / TE.CL / dual-CL HTTP request smuggling.
pub fn determine_body_framing(head: &HttpRequestHead) -> Result<BodyFraming, HttpError> {
    let mut content_lengths = Vec::new();
    let mut transfer_encodings = Vec::new();

    for (name, value) in &head.headers {
        if name.eq_ignore_ascii_case("content-length") {
            content_lengths.push(value.as_str());
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            transfer_encodings.push(value.as_str());
        }
    }

    if !transfer_encodings.is_empty() && !content_lengths.is_empty() {
        return Err(HttpError::BadRequest(
            "combining Transfer-Encoding and Content-Length is forbidden".into(),
        ));
    }

    if !transfer_encodings.is_empty() {
        if transfer_encodings.len() > 1 {
            return Err(HttpError::BadRequest(
                "multiple Transfer-Encoding headers are forbidden".into(),
            ));
        }
        let te = transfer_encodings[0].trim();
        if te.eq_ignore_ascii_case("chunked") {
            return Ok(BodyFraming::Chunked);
        }
        return Err(HttpError::NotImplemented(format!(
            "unsupported Transfer-Encoding '{te}'"
        )));
    }

    if content_lengths.len() > 1 {
        return Err(HttpError::BadRequest(
            "multiple Content-Length headers are forbidden".into(),
        ));
    }

    if let Some(raw_len) = content_lengths.first() {
        if raw_len.is_empty() || !raw_len.bytes().all(|b| b.is_ascii_digit()) {
            return Err(HttpError::BadRequest(format!(
                "invalid Content-Length '{raw_len}'"
            )));
        }
        let len = raw_len
            .parse::<usize>()
            .map_err(|_| HttpError::PayloadTooLarge("Content-Length overflows usize".into()))?;
        if len > MAX_BODY_BYTES {
            return Err(HttpError::PayloadTooLarge(format!(
                "request body exceeds {MAX_BODY_BYTES} byte limit"
            )));
        }
        return Ok(BodyFraming::ContentLength(len));
    }

    Ok(BodyFraming::None)
}

/// Reads the full request body (either `Content-Length` or decoded `Transfer-Encoding: chunked`)
/// within a single overall deadline and rejects premature EOF.
pub async fn read_request_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    framing: BodyFraming,
    prefix: Vec<u8>,
) -> Result<Vec<u8>, HttpError> {
    let deadline = Instant::now() + BODY_READ_TIMEOUT;
    match framing {
        BodyFraming::None => {
            if !prefix.is_empty() {
                return Err(HttpError::BadRequest(
                    "unexpected request body without Content-Length or Transfer-Encoding".into(),
                ));
            }
            Ok(Vec::new())
        }
        BodyFraming::ContentLength(content_len) => {
            if prefix.len() > content_len {
                return Err(HttpError::BadRequest(
                    "received extra bytes beyond Content-Length (pipelining/smuggling rejected)"
                        .into(),
                ));
            }
            let mut body = Vec::with_capacity(content_len);
            body.extend_from_slice(&prefix);
            let mut chunk = [0u8; 8192];
            while body.len() < content_len {
                let remaining = content_len - body.len();
                let to_read = remaining.min(chunk.len());
                let n = timeout_at(deadline, stream.read(&mut chunk[..to_read]))
                    .await
                    .map_err(|_| HttpError::Timeout("timed out reading request body".into()))?
                    .map_err(|err| HttpError::Io(err.to_string()))?;
                if n == 0 {
                    return Err(HttpError::BadRequest(
                        "unexpected EOF while reading Content-Length request body".into(),
                    ));
                }
                body.extend_from_slice(&chunk[..n]);
            }
            Ok(body)
        }
        BodyFraming::Chunked => read_chunked_body(stream, prefix, deadline).await,
    }
}

async fn read_chunked_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    mut raw: Vec<u8>,
    deadline: Instant,
) -> Result<Vec<u8>, HttpError> {
    let mut decoded = Vec::new();
    let mut cursor = 0usize;

    loop {
        // Read chunk-size line ending in \r\n.
        let line_end = loop {
            if let Some(rel) = find_crlf(&raw[cursor..]) {
                break cursor + rel;
            }
            if raw.len() - cursor > 1024 {
                return Err(HttpError::BadRequest("chunk size line too long".into()));
            }
            read_more_before_deadline(stream, &mut raw, deadline).await?;
        };

        let size_line = std::str::from_utf8(&raw[cursor..line_end])
            .map_err(|_| HttpError::BadRequest("invalid UTF-8 in chunk size".into()))?;
        if size_line.contains('\r') || size_line.contains('\n') {
            return Err(HttpError::BadRequest("bare CR/LF in chunk header".into()));
        }
        // Strip optional chunk extension (`;ext=val`) if present.
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        if hex_part.is_empty() || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(HttpError::BadRequest(format!(
                "invalid chunk size '{hex_part}'"
            )));
        }
        let chunk_size = usize::from_str_radix(hex_part, 16)
            .map_err(|_| HttpError::PayloadTooLarge("chunk size overflows usize".into()))?;
        cursor = line_end + 2;

        if chunk_size == 0 {
            // Consume optional trailer headers up to empty line `\r\n`, bounding cumulative bytes.
            let mut trailer_bytes = 0usize;
            loop {
                let trailer_end = loop {
                    if let Some(rel) = find_crlf(&raw[cursor..]) {
                        break cursor + rel;
                    }
                    if trailer_bytes.saturating_add(raw.len() - cursor) > MAX_HEADER_BYTES {
                        return Err(HttpError::PayloadTooLarge(
                            "chunk trailers too large".into(),
                        ));
                    }
                    read_more_before_deadline(stream, &mut raw, deadline).await?;
                };
                let line_bytes = (trailer_end - cursor) + 2;
                trailer_bytes = trailer_bytes.saturating_add(line_bytes);
                if trailer_bytes > MAX_HEADER_BYTES {
                    return Err(HttpError::PayloadTooLarge(
                        "chunk trailers too large".into(),
                    ));
                }
                if trailer_end == cursor {
                    cursor += 2;
                    break;
                }
                cursor = trailer_end + 2;
                if cursor > 64 * 1024 {
                    raw.drain(..cursor);
                    cursor = 0;
                }
            }
            if cursor != raw.len() {
                return Err(HttpError::BadRequest(
                    "unexpected trailing bytes after final chunk".into(),
                ));
            }
            return Ok(decoded);
        }

        if decoded.len().saturating_add(chunk_size) > MAX_BODY_BYTES {
            return Err(HttpError::PayloadTooLarge(format!(
                "chunked request body exceeds {MAX_BODY_BYTES} byte limit"
            )));
        }

        let needed = cursor + chunk_size + 2;
        while raw.len() < needed {
            read_more_before_deadline(stream, &mut raw, deadline).await?;
        }
        if &raw[cursor + chunk_size..needed] != b"\r\n" {
            return Err(HttpError::BadRequest(
                "missing CRLF after chunk payload".into(),
            ));
        }
        decoded.extend_from_slice(&raw[cursor..cursor + chunk_size]);
        cursor = needed;

        // Compact consumed prefix periodically so buffer stays bounded.
        if cursor > 64 * 1024 {
            raw.drain(..cursor);
            cursor = 0;
        }
    }
}

async fn read_more_before_deadline<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    deadline: Instant,
) -> Result<(), HttpError> {
    let mut tmp = [0u8; 8192];
    let n = timeout_at(deadline, stream.read(&mut tmp))
        .await
        .map_err(|_| HttpError::Timeout("timed out reading chunked request body".into()))?
        .map_err(|err| HttpError::Io(err.to_string()))?;
    if n == 0 {
        return Err(HttpError::BadRequest(
            "unexpected EOF while reading chunked request body".into(),
        ));
    }
    buf.extend_from_slice(&tmp[..n]);
    Ok(())
}

/// Parses an HTTP forward-proxy target (`http://host[:port][/path[?query]]` or origin-form + `Host`).
/// Cross-checks any `Host` header against the target authority to block domain fronting.
pub fn parse_http_proxy_target(head: &HttpRequestHead) -> Result<(String, u16, String), HttpError> {
    if head.target.len() >= 7 && head.target[..7].eq_ignore_ascii_case("http://") {
        let rest = &head.target[7..];
        let split_idx = rest.find(['/', '?']);
        let (authority, origin_path) = match split_idx {
            Some(idx) if rest.as_bytes()[idx] == b'?' => {
                (&rest[..idx], format!("/{}", &rest[idx..]))
            }
            Some(idx) => (&rest[..idx], rest[idx..].to_string()),
            None => (rest, "/".to_string()),
        };
        if authority.contains('@') {
            return Err(HttpError::BadRequest(
                "userinfo in proxy URI authority is forbidden".into(),
            ));
        }
        let (host, port) = parse_host_port(authority, 80)?;
        verify_host_header_matches(head, &host, port, 80)?;
        Ok((host, port, origin_path))
    } else if head.target.starts_with('/') {
        let host_header = head
            .host_header()
            .ok_or_else(|| HttpError::BadRequest("missing Host header".into()))?;
        let (host, port) = parse_host_port(host_header, 80)?;
        Ok((host, port, head.target.clone()))
    } else {
        Err(HttpError::BadRequest(
            "unsupported HTTP proxy request target scheme".into(),
        ))
    }
}

/// Validates an inner HTTPS MITM request target and `Host` header against the `CONNECT`
/// tunnel authority `(expected_host, expected_port)` to prevent CDN/reverse-proxy domain fronting.
pub fn validate_mitm_inner_target(
    head: &HttpRequestHead,
    expected_host: &str,
    expected_port: u16,
) -> Result<String, HttpError> {
    verify_host_header_matches(head, expected_host, expected_port, 443)?;

    if head.target.starts_with('/') {
        Ok(head.target.clone())
    } else if head.target.len() >= 8 && head.target[..8].eq_ignore_ascii_case("https://") {
        let rest = &head.target[8..];
        let split_idx = rest.find(['/', '?']);
        let (authority, origin_path) = match split_idx {
            Some(idx) if rest.as_bytes()[idx] == b'?' => {
                (&rest[..idx], format!("/{}", &rest[idx..]))
            }
            Some(idx) => (&rest[..idx], rest[idx..].to_string()),
            None => (rest, "/".to_string()),
        };
        if authority.contains('@') {
            return Err(HttpError::BadRequest(
                "userinfo in HTTPS request target is forbidden".into(),
            ));
        }
        let (target_host, target_port) = parse_host_port(authority, 443)?;
        if target_host != expected_host || target_port != expected_port {
            return Err(HttpError::Forbidden(format!(
                "HTTPS request target '{target_host}:{target_port}' does not match CONNECT authority '{expected_host}:{expected_port}'"
            )));
        }
        Ok(origin_path)
    } else {
        Err(HttpError::BadRequest(
            "HTTPS request target must be origin-form starting with '/'".into(),
        ))
    }
}

/// Verifies that if a `Host` header is present, its normalized host (and optional port) strictly
/// matches `(expected_host, expected_port)`.
pub fn verify_host_header_matches(
    head: &HttpRequestHead,
    expected_host: &str,
    expected_port: u16,
    default_port: u16,
) -> Result<(), HttpError> {
    let Some(raw_host_hdr) = head.host_header() else {
        return Ok(());
    };
    let (hdr_host, hdr_port) = parse_host_port(raw_host_hdr, default_port)?;
    if hdr_host != expected_host {
        return Err(HttpError::Forbidden(format!(
            "Host header '{hdr_host}' does not match target host '{expected_host}'"
        )));
    }
    // If the Host header explicitly specified a port (or differs from expected_port when non-default),
    // require an exact match.
    let explicit_port = has_explicit_port(raw_host_hdr);
    if (explicit_port || expected_port != default_port) && hdr_port != expected_port {
        return Err(HttpError::Forbidden(format!(
            "Host header port {hdr_port} does not match target port {expected_port}"
        )));
    }
    Ok(())
}

/// Formats a canonical HTTP/1.1 `Host` header value from a validated normalized host and port.
#[must_use]
pub fn format_host_header(host: &str, port: u16, default_port: u16) -> String {
    let host_part = if host.parse::<Ipv6Addr>().is_ok() {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    if port == default_port {
        host_part
    } else {
        format!("{host_part}:{port}")
    }
}

/// Strictly parses `host[:port]` or `[ipv6][:port]`, rejecting port `0`, extra colons,
/// malformed brackets, or invalid hostnames.
pub fn parse_host_port(authority: &str, default_port: u16) -> Result<(String, u16), HttpError> {
    let trimmed = authority.trim();
    if trimmed.is_empty() {
        return Err(HttpError::BadRequest("empty authority".into()));
    }

    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((addr_str, tail)) = rest.split_once(']') else {
            return Err(HttpError::BadRequest(
                "unclosed IPv6 bracket in authority".into(),
            ));
        };
        let ipv6: Ipv6Addr = addr_str
            .parse()
            .map_err(|_| HttpError::BadRequest("invalid IPv6 literal in authority".into()))?;
        let port = if tail.is_empty() {
            default_port
        } else if let Some(port_str) = tail.strip_prefix(':') {
            parse_nonzero_port(port_str)?
        } else {
            return Err(HttpError::BadRequest(
                "unexpected characters after IPv6 literal".into(),
            ));
        };
        return Ok((ipv6.to_string(), port));
    }

    // Outside brackets, allow at most ONE colon (`host:port`).
    let mut colon_iter = trimmed.match_indices(':');
    let (host_raw, port) = match (colon_iter.next(), colon_iter.next()) {
        (None, _) => (trimmed, default_port),
        (Some((idx, _)), None) => {
            let port = parse_nonzero_port(&trimmed[idx + 1..])?;
            (&trimmed[..idx], port)
        }
        (Some(_), Some(_)) => {
            return Err(HttpError::BadRequest(
                "multiple colons in authority without IPv6 brackets".into(),
            ));
        }
    };

    let host = normalize_host(host_raw)
        .ok_or_else(|| HttpError::BadRequest(format!("invalid host '{host_raw}'")))?;
    Ok((host, port))
}

fn has_explicit_port(authority: &str) -> bool {
    let trimmed = authority.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split_once(']')
            .is_some_and(|(_, tail)| tail.starts_with(':'))
    } else {
        trimmed.contains(':')
    }
}

fn parse_nonzero_port(raw: &str) -> Result<u16, HttpError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(HttpError::BadRequest(format!("invalid port '{raw}'")));
    }
    let port: u16 = raw
        .parse()
        .map_err(|_| HttpError::BadRequest(format!("port out of range '{raw}'")))?;
    if port == 0 {
        return Err(HttpError::BadRequest("port 0 is forbidden".into()));
    }
    Ok(port)
}

fn is_valid_tchar_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn find_crlf_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_smuggling_bare_lf_whitespace_colon_and_duplicate_headers() {
        // Bare LF inside header value
        assert!(
            parse_http_head_bytes(b"GET / HTTP/1.1\r\nHost: a.com\r\nX-Test: a\nHost: b.com")
                .is_err()
        );
        // Whitespace before colon
        assert!(parse_http_head_bytes(b"GET / HTTP/1.1\r\nHost : a.com").is_err());
        // Duplicate Host header
        assert!(parse_http_head_bytes(b"GET / HTTP/1.1\r\nHost: a.com\r\nHost: b.com").is_err());
        // Missing Host in HTTP/1.1
        assert!(parse_http_head_bytes(b"GET / HTTP/1.1").is_err());
        // Extra token on request line
        assert!(parse_http_head_bytes(b"GET / HTTP/1.1 EXTRA\r\nHost: a.com").is_err());
    }

    #[test]
    fn rejects_dual_content_length_and_cl_te_combinations() -> Result<(), Box<dyn std::error::Error>>
    {
        let cl_te = parse_http_head_bytes(
            b"POST / HTTP/1.1\r\nHost: a.com\r\nContent-Length: 4\r\nTransfer-Encoding: chunked",
        )?;
        assert!(matches!(
            determine_body_framing(&cl_te),
            Err(HttpError::BadRequest(_))
        ));

        let dual_cl = parse_http_head_bytes(
            b"POST / HTTP/1.1\r\nHost: a.com\r\nContent-Length: 4\r\nContent-Length: 4",
        )?;
        assert!(matches!(
            determine_body_framing(&dual_cl),
            Err(HttpError::BadRequest(_))
        ));

        let bad_cl =
            parse_http_head_bytes(b"POST / HTTP/1.1\r\nHost: a.com\r\nContent-Length: abc")?;
        assert!(matches!(
            determine_body_framing(&bad_cl),
            Err(HttpError::BadRequest(_))
        ));

        let gzip_te =
            parse_http_head_bytes(b"POST / HTTP/1.1\r\nHost: a.com\r\nTransfer-Encoding: gzip")?;
        assert!(matches!(
            determine_body_framing(&gzip_te),
            Err(HttpError::NotImplemented(_))
        ));
        Ok(())
    }

    #[test]
    fn blocks_http_and_mitm_domain_fronting_and_parses_query_uris()
    -> Result<(), Box<dyn std::error::Error>> {
        let fronted =
            parse_http_head_bytes(b"GET http://allowed.com/v1 HTTP/1.1\r\nHost: evil.com")?;
        assert!(matches!(
            parse_http_proxy_target(&fronted),
            Err(HttpError::Forbidden(_))
        ));

        let query_uri =
            parse_http_head_bytes(b"GET HTTP://Allowed.COM?k=v HTTP/1.1\r\nHost: allowed.com")?;
        let (host, port, path) = parse_http_proxy_target(&query_uri)?;
        assert_eq!(host, "allowed.com");
        assert_eq!(port, 80);
        assert_eq!(path, "/?k=v");

        let mitm_fronted = parse_http_head_bytes(b"GET /v1 HTTP/1.1\r\nHost: attacker.cdn.com")?;
        assert!(matches!(
            validate_mitm_inner_target(&mitm_fronted, "allowed.cdn.com", 443),
            Err(HttpError::Forbidden(_))
        ));

        assert!(parse_host_port("::1", 80).is_err());
        assert!(parse_host_port("example.com:0", 80).is_err());
        assert_eq!(parse_host_port("[::1]:443", 80)?, ("::1".into(), 443));
        Ok(())
    }

    #[tokio::test]
    async fn decodes_chunked_body_and_preserves_body_prefix_without_truncation()
    -> Result<(), Box<dyn std::error::Error>> {
        let wire = b"POST /upload HTTP/1.1\r\nHost: api.example.com\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        let mut cursor = &wire[..];
        let (head, prefix) = read_http_head(&mut cursor)
            .await?
            .ok_or("expected request head")?;
        let framing = determine_body_framing(&head)?;
        assert_eq!(framing, BodyFraming::Chunked);
        let body = read_request_body(&mut cursor, framing, prefix).await?;
        assert_eq!(body, b"hello world");

        // Cumulative chunked trailers exceeding MAX_HEADER_BYTES must be rejected with 413.
        let mut huge_trailers =
            b"POST /t HTTP/1.1\r\nHost: api.example.com\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"
                .to_vec();
        for _ in 0..((MAX_HEADER_BYTES / 8) + 32) {
            huge_trailers.extend_from_slice(b"X: 123\r\n");
        }
        huge_trailers.extend_from_slice(b"\r\n");
        let mut cursor2 = &huge_trailers[..];
        let (head2, prefix2) = read_http_head(&mut cursor2)
            .await?
            .ok_or("expected head2")?;
        let err = read_request_body(&mut cursor2, determine_body_framing(&head2)?, prefix2).await;
        assert!(matches!(err, Err(HttpError::PayloadTooLarge(_))));
        Ok(())
    }
}
