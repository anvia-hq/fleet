use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use fleet_core::CoreError;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::TlsConnector;

const MAX_LEAF_CACHE_ENTRIES: usize = 256;
const CERT_BACKDATE: Duration = Duration::from_secs(3_600);
const LEAF_TTL: Duration = Duration::from_secs(24 * 3_600);
const CA_TTL: Duration = Duration::from_secs(7 * 24 * 3_600);

struct LeafCache {
    entries: HashMap<String, Arc<ServerConfig>>,
    order: VecDeque<String>,
}

impl LeafCache {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&self, host: &str) -> Option<Arc<ServerConfig>> {
        self.entries.get(host).cloned()
    }

    fn insert(&mut self, host: String, cfg: Arc<ServerConfig>) {
        if let Some(existing) = self.entries.get_mut(&host) {
            *existing = cfg;
            return;
        }
        if self.entries.len() >= MAX_LEAF_CACHE_ENTRIES {
            if let Some(evicted) = self.order.pop_front() {
                self.entries.remove(&evicted);
            }
        }
        self.order.push_back(host.clone());
        self.entries.insert(host, cfg);
    }
}

/// Ephemeral per-sandbox root Certificate Authority for host-mediated HTTPS secret injection
/// (ADR 0006). Private keys never leave host memory and are discarded on sandbox teardown.
pub struct SandboxCa {
    ca_cert: Arc<Certificate>,
    ca_key: Arc<KeyPair>,
    ca_pem: String,
    leaf_cache: Mutex<LeafCache>,
}

impl SandboxCa {
    /// Generates a fresh ephemeral root CA off the Tokio async worker pool.
    pub async fn generate_async() -> Result<Self, CoreError> {
        tokio::task::spawn_blocking(Self::generate_blocking)
            .await
            .map_err(|err| CoreError::Network(format!("CA keygen task failed: {err}")))?
    }

    fn generate_blocking() -> Result<Self, CoreError> {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let now = SystemTime::now();
        params.not_before = now.checked_sub(CERT_BACKDATE).unwrap_or(now).into();
        params.not_after = (now + CA_TTL).into();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "fleet Ephemeral Sandbox CA");
        dn.push(DnType::OrganizationName, "fleet");
        params.distinguished_name = dn;

        let ca_key = KeyPair::generate().map_err(|err| {
            CoreError::Network(format!("failed generating ephemeral CA key: {err}"))
        })?;
        let ca_cert = params.self_signed(&ca_key).map_err(|err| {
            CoreError::Network(format!("failed self-signing ephemeral CA: {err}"))
        })?;
        let ca_pem = ca_cert.pem();

        Ok(Self {
            ca_cert: Arc::new(ca_cert),
            ca_key: Arc::new(ca_key),
            ca_pem,
            leaf_cache: Mutex::new(LeafCache::new()),
        })
    }

    #[must_use]
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca_pem
    }

    /// Returns a cached or freshly signed TLS `ServerConfig` for `host`, running ECDSA keygen
    /// and X.509 signing on a blocking thread so Tokio workers stay responsive.
    pub async fn server_config_for_host_async(
        &self,
        host: &str,
    ) -> Result<Arc<ServerConfig>, CoreError> {
        {
            let guard = self
                .leaf_cache
                .lock()
                .map_err(|_| CoreError::Network("leaf cert cache lock poisoned".into()))?;
            if let Some(cfg) = guard.get(host) {
                return Ok(cfg);
            }
        }

        let ca_cert = Arc::clone(&self.ca_cert);
        let ca_key = Arc::clone(&self.ca_key);
        let host_owned = host.to_string();

        let server_cfg = tokio::task::spawn_blocking(move || {
            sign_leaf_server_config(&host_owned, &ca_cert, &ca_key)
        })
        .await
        .map_err(|err| CoreError::Network(format!("leaf cert signing task failed: {err}")))??;

        let mut guard = self
            .leaf_cache
            .lock()
            .map_err(|_| CoreError::Network("leaf cert cache lock poisoned".into()))?;
        guard.insert(host.to_string(), Arc::clone(&server_cfg));
        Ok(server_cfg)
    }
}

fn sign_leaf_server_config(
    host: &str,
    ca_cert: &Certificate,
    ca_key: &KeyPair,
) -> Result<Arc<ServerConfig>, CoreError> {
    let mut params = CertificateParams::new(vec![host.to_string()]).map_err(|err| {
        CoreError::Network(format!(
            "invalid TLS SAN host '{host}' for leaf cert: {err}"
        ))
    })?;
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let now = SystemTime::now();
    params.not_before = now.checked_sub(CERT_BACKDATE).unwrap_or(now).into();
    params.not_after = (now + LEAF_TTL).into();

    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, host);
    params.distinguished_name = dn;

    let leaf_key = KeyPair::generate()
        .map_err(|err| CoreError::Network(format!("failed generating leaf key: {err}")))?;
    let leaf_cert = params
        .signed_by(&leaf_key, ca_cert, ca_key)
        .map_err(|err| {
            CoreError::Network(format!("failed signing leaf cert for '{host}': {err}"))
        })?;

    let cert_chain = vec![
        CertificateDer::from(leaf_cert.der().to_vec()),
        CertificateDer::from(ca_cert.der().to_vec()),
    ];
    let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der()));

    let mut server_cfg =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|err| CoreError::Network(format!("failed configuring TLS versions: {err}")))?
            .with_no_client_auth()
            .with_single_cert(cert_chain, private_key)
            .map_err(|err| {
                CoreError::Network(format!("failed building leaf ServerConfig: {err}"))
            })?;

    server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(server_cfg))
}

/// Builds a `tokio-rustls` client connector verifying upstream certificates against Mozilla's
/// `webpki-roots` bundle (plus any test-only roots in unit tests).
pub fn build_upstream_tls_connector(
    extra_roots: &[CertificateDer<'static>],
) -> Result<TlsConnector, CoreError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    for cert in extra_roots {
        roots
            .add(cert.clone())
            .map_err(|err| CoreError::Network(format!("invalid extra TLS root cert: {err}")))?;
    }

    let mut client_cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|err| CoreError::Network(format!("failed configuring upstream TLS: {err}")))?
            .with_root_certificates(roots)
            .with_no_client_auth();
    client_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(client_cfg)))
}
