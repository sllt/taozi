#![forbid(unsafe_code)]

//! Pure-Rust `rustls` + `quinn` mTLS 1.3 configuration (`ALPN = "taozi/1"`)
//! and X.509 peer certificate identity verification against `Hello.node_name`.
//!
//! Strictly avoids mutating any process-global `rustls::crypto::CryptoProvider`
//! singleton: every [`ClusterTlsConfig`] builds isolated client & server TLS
//! configs with an explicit `Arc<CryptoProvider>` (`ring`).

use std::sync::Arc;
use std::time::Duration;

use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::RootCertStore;
use rustls::crypto::ring;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::error::ClusterError;

/// Strict ALPN protocol identifier negotiated over QUIC + mTLS 1.3.
pub const ALPN_TAOZI_V1: &[u8] = b"taozi/1";

/// Default TLS server name (SNI) verified against peer certificates.
pub const DEFAULT_CLUSTER_SERVER_NAME: &str = "taozi.cluster";

/// URI SAN prefix used to bind arbitrary validated `NodeName`s in X.509 certs.
pub const NODE_URI_SAN_PREFIX: &str = "taozi://";

/// Mutual TLS 1.3 credentials and CA trust store for a [`ClusterNode`](crate::ClusterNode).
#[derive(Clone)]
pub struct ClusterTlsConfig {
    /// Trusted CA root certificate(s) in DER format (verifies BOTH server and client certs!).
    pub ca_certs_der: Vec<Vec<u8>>,
    /// This node's certificate chain in DER format (leaf first).
    pub cert_chain_der: Vec<Vec<u8>>,
    /// This node's PKCS#8 private key in DER format.
    pub private_key_pkcs8_der: Vec<u8>,
    /// SNI / DNS name verified on outbound peer connections (default: `"taozi.cluster"`).
    pub server_name: String,
    /// ALPN protocol list (default: `[b"taozi/1"]`, must be non-empty).
    pub alpn: Vec<Vec<u8>>,
    /// When `true` (default), enforces that the peer's verified X.509 leaf
    /// certificate carries `Hello.node_name` in its DNS SAN, `taozi://<node>`
    /// URI SAN, or Subject CN — preventing same-CA node impersonation!
    pub verify_peer_node_name: bool,
}

impl std::fmt::Debug for ClusterTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterTlsConfig")
            .field("ca_certs_count", &self.ca_certs_der.len())
            .field("cert_chain_len", &self.cert_chain_der.len())
            .field("server_name", &self.server_name)
            .field("alpn", &self.alpn)
            .field("verify_peer_node_name", &self.verify_peer_node_name)
            .finish_non_exhaustive()
    }
}

impl ClusterTlsConfig {
    /// Creates an mTLS 1.3 configuration using the default ALPN `"taozi/1"`,
    /// cluster SNI `"taozi.cluster"`, and peer node-name certificate binding enabled.
    pub fn new(
        ca_certs_der: Vec<Vec<u8>>,
        cert_chain_der: Vec<Vec<u8>>,
        private_key_pkcs8_der: Vec<u8>,
    ) -> Self {
        Self {
            ca_certs_der,
            cert_chain_der,
            private_key_pkcs8_der,
            server_name: String::from(DEFAULT_CLUSTER_SERVER_NAME),
            alpn: vec![ALPN_TAOZI_V1.to_vec()],
            verify_peer_node_name: true,
        }
    }

    /// Overrides the SNI / server name used when dialing peers.
    #[must_use]
    pub fn with_server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = name.into();
        self
    }

    /// Overrides the negotiated ALPN protocol list (must be non-empty).
    #[must_use]
    pub fn with_alpn(mut self, alpn: Vec<Vec<u8>>) -> Self {
        self.alpn = alpn;
        self
    }

    /// Explicitly enables or disables X.509 peer certificate `node_name` binding.
    #[must_use]
    pub const fn with_verify_peer_node_name(mut self, enabled: bool) -> Self {
        self.verify_peer_node_name = enabled;
        self
    }

    fn validate_alpn(&self) -> Result<(), ClusterError> {
        if self.alpn.is_empty() || self.alpn.iter().any(Vec::is_empty) {
            return Err(ClusterError::Tls(String::from(
                "ALPN protocol list must contain at least one non-empty entry",
            )));
        }
        Ok(())
    }

    fn build_root_store(&self) -> Result<Arc<RootCertStore>, ClusterError> {
        if self.ca_certs_der.is_empty() {
            return Err(ClusterError::Tls(String::from(
                "at least one CA root certificate is required for mTLS 1.3",
            )));
        }
        let mut roots = RootCertStore::empty();
        for der in &self.ca_certs_der {
            roots
                .add(CertificateDer::from(der.clone()))
                .map_err(|e| ClusterError::Tls(format!("invalid CA certificate: {e}")))?;
        }
        Ok(Arc::new(roots))
    }

    fn cert_chain(&self) -> Result<Vec<CertificateDer<'static>>, ClusterError> {
        if self.cert_chain_der.is_empty() {
            return Err(ClusterError::Tls(String::from(
                "node certificate chain must not be empty",
            )));
        }
        Ok(self
            .cert_chain_der
            .iter()
            .cloned()
            .map(CertificateDer::from)
            .collect())
    }

    fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.private_key_pkcs8_der.clone()))
    }

    /// Builds a `quinn::ServerConfig` enforcing **mandatory mutual TLS 1.3**
    /// client certificate verification and ALPN negotiation.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Tls`] if any certificate, private key, ALPN, or
    /// verifier setup fails.
    pub fn build_server_config(
        &self,
        transport: Arc<quinn::TransportConfig>,
    ) -> Result<quinn::ServerConfig, ClusterError> {
        self.validate_alpn()?;
        let provider = Arc::new(ring::default_provider());
        let roots = self.build_root_store()?;
        let client_verifier =
            WebPkiClientVerifier::builder_with_provider(roots, Arc::clone(&provider))
                .build()
                .map_err(|e| ClusterError::Tls(format!("client verifier error: {e}")))?;

        let mut tls = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| ClusterError::Tls(format!("TLS 1.3 server version error: {e}")))?
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(self.cert_chain()?, self.private_key())
            .map_err(|e| ClusterError::Tls(format!("server cert/key error: {e}")))?;
        tls.alpn_protocols.clone_from(&self.alpn);
        tls.max_early_data_size = 0;

        let quic_tls = QuicServerConfig::try_from(tls)
            .map_err(|e| ClusterError::Tls(format!("QUIC server TLS config error: {e}")))?;
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(quic_tls));
        server.transport_config(transport);
        Ok(server)
    }

    /// Builds a `quinn::ClientConfig` enforcing **mandatory mutual TLS 1.3**
    /// server verification + client certificate presentation and ALPN negotiation.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Tls`] if any certificate, private key, or ALPN fails.
    pub fn build_client_config(
        &self,
        transport: Arc<quinn::TransportConfig>,
    ) -> Result<quinn::ClientConfig, ClusterError> {
        self.validate_alpn()?;
        let provider = Arc::new(ring::default_provider());
        let roots = self.build_root_store()?;

        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| ClusterError::Tls(format!("TLS 1.3 client version error: {e}")))?
            .with_root_certificates(roots)
            .with_client_auth_cert(self.cert_chain()?, self.private_key())
            .map_err(|e| ClusterError::Tls(format!("client cert/key error: {e}")))?;
        tls.alpn_protocols.clone_from(&self.alpn);

        let quic_tls = QuicClientConfig::try_from(tls)
            .map_err(|e| ClusterError::Tls(format!("QUIC client TLS config error: {e}")))?;
        let mut client = quinn::ClientConfig::new(Arc::new(quic_tls));
        client.transport_config(transport);
        Ok(client)
    }
}

/// Verifies that `peer_identity` from an authenticated `quinn::Connection`
/// contains a leaf X.509 certificate authorizing `claimed_node_name` via DNS
/// SAN, `taozi://<node_name>` URI SAN, or Subject Common Name (CN).
///
/// # Errors
///
/// Returns [`ClusterError::Tls`] if the peer presented no certificate or none
/// of its authorized identities match `claimed_node_name`.
pub fn verify_peer_identity_node_name(
    conn: &quinn::Connection,
    claimed_node_name: &str,
) -> Result<(), ClusterError> {
    let Some(identity_any) = conn.peer_identity() else {
        return Err(ClusterError::Tls(String::from(
            "mTLS connection missing peer certificate identity",
        )));
    };
    let Ok(certs) = identity_any.downcast::<Vec<CertificateDer<'static>>>() else {
        return Err(ClusterError::Tls(String::from(
            "unexpected peer identity type on QUIC connection",
        )));
    };
    let Some(leaf) = certs.first() else {
        return Err(ClusterError::Tls(String::from(
            "peer presented empty certificate chain",
        )));
    };
    if cert_der_authorizes_node(leaf.as_ref(), claimed_node_name) {
        Ok(())
    } else {
        Err(ClusterError::Tls(format!(
            "peer X.509 certificate does not authorize claimed node_name `{claimed_node_name}`"
        )))
    }
}

/// Pure-Rust, zero-unsafe, bounded ASN.1 DER extractor verifying whether an
/// X.509 leaf certificate authorizes `node_name` in its `SubjectAltName`
/// (`dNSName` or `URI` `taozi://<node_name>`) or Subject `CN` (OID `2.5.4.3`).
pub fn cert_der_authorizes_node(cert_der: &[u8], node_name: &str) -> bool {
    // OID 2.5.4.3 (id-at-commonName)
    const OID_CN: &[u8] = &[0x55, 0x04, 0x03];
    // OID 2.5.29.17 (id-ce-subjectAltName)
    const OID_SAN: &[u8] = &[0x55, 0x1d, 0x11];

    let Ok((cert_body, _)) = der_read_tlv(cert_der, 0x30) else {
        return false;
    };
    let Ok((mut tbs, _)) = der_read_tlv(cert_body, 0x30) else {
        return false;
    };

    // Optional explicit [0] version tag.
    if tbs.first() == Some(&0xa0) {
        let Ok((_, rest)) = der_read_tlv(tbs, 0xa0) else {
            return false;
        };
        tbs = rest;
    }
    // Skip serialNumber, signature, issuer, validity (4 fields).
    for _ in 0..4 {
        let Ok((_, _, rest)) = der_read_any(tbs) else {
            return false;
        };
        tbs = rest;
    }
    // Subject (SEQUENCE of RDN SETs).
    let Ok((subject_body, mut rest)) = der_read_tlv(tbs, 0x30) else {
        return false;
    };
    if subject_has_cn(subject_body, OID_CN, node_name) {
        return true;
    }

    // Walk remaining TBSCertificate fields looking for explicit [3] extensions.
    let expected_uri = format!("{NODE_URI_SAN_PREFIX}{node_name}");
    while !rest.is_empty() {
        let Ok((tag, val, next)) = der_read_any(rest) else {
            return false;
        };
        rest = next;
        if tag == 0xa3
            && let Ok((mut exts, _)) = der_read_tlv(val, 0x30)
        {
            while !exts.is_empty() {
                let Ok((ext_body, next_ext)) = der_read_tlv(exts, 0x30) else {
                    return false;
                };
                exts = next_ext;
                let Ok((oid, mut ext_rest)) = der_read_tlv(ext_body, 0x06) else {
                    continue;
                };
                if oid != OID_SAN {
                    continue;
                }
                // Optional BOOLEAN critical flag.
                if ext_rest.first() == Some(&0x01) {
                    let Ok((_, after_bool)) = der_read_tlv(ext_rest, 0x01) else {
                        continue;
                    };
                    ext_rest = after_bool;
                }
                if let Ok((san_octets, _)) = der_read_tlv(ext_rest, 0x04)
                    && let Ok((mut general_names, _)) = der_read_tlv(san_octets, 0x30)
                {
                    while !general_names.is_empty() {
                        let Ok((gn_tag, gn_val, gn_next)) = der_read_any(general_names) else {
                            break;
                        };
                        general_names = gn_next;
                        // 0x82 = dNSName, 0x86 = uniformResourceIdentifier
                        if gn_tag == 0x82
                            && std::str::from_utf8(gn_val).is_ok_and(|s| s == node_name)
                        {
                            return true;
                        }
                        if gn_tag == 0x86
                            && std::str::from_utf8(gn_val).is_ok_and(|s| s == expected_uri)
                        {
                            return true;
                        }
                    }
                }
            }
        }
    }
    false
}

fn subject_has_cn(mut subject: &[u8], oid_cn: &[u8], expected: &str) -> bool {
    while !subject.is_empty() {
        let Ok((mut rdn_set, next_rdn)) = der_read_tlv(subject, 0x31) else {
            return false;
        };
        subject = next_rdn;
        while !rdn_set.is_empty() {
            let Ok((ava, next_ava)) = der_read_tlv(rdn_set, 0x30) else {
                return false;
            };
            rdn_set = next_ava;
            let Ok((oid, val_rest)) = der_read_tlv(ava, 0x06) else {
                continue;
            };
            if oid == oid_cn
                && let Ok((str_tag, str_bytes, _)) = der_read_any(val_rest)
                && matches!(str_tag, 0x0c | 0x13 | 0x16 | 0x14)
                && std::str::from_utf8(str_bytes).is_ok_and(|s| s == expected)
            {
                return true;
            }
        }
    }
    false
}

fn der_read_tlv(input: &[u8], expected_tag: u8) -> Result<(&[u8], &[u8]), ()> {
    let (tag, val, rest) = der_read_any(input)?;
    if tag == expected_tag {
        Ok((val, rest))
    } else {
        Err(())
    }
}

fn der_read_any(input: &[u8]) -> Result<(u8, &[u8], &[u8]), ()> {
    let &tag = input.first().ok_or(())?;
    let &len_byte = input.get(1).ok_or(())?;
    let (len, hdr_len) = if len_byte & 0x80 == 0 {
        (usize::from(len_byte), 2usize)
    } else {
        let n = usize::from(len_byte & 0x7f);
        if n == 0 || n > 4 || input.len() < 2 + n {
            return Err(());
        }
        let mut v = 0usize;
        for &b in &input[2..2 + n] {
            v = (v << 8) | usize::from(b);
        }
        (v, 2 + n)
    };
    let end = hdr_len.checked_add(len).ok_or(())?;
    if input.len() < end {
        return Err(());
    }
    Ok((tag, &input[hdr_len..end], &input[end..]))
}

/// Constructs a tuned `quinn::TransportConfig` for cluster peer links.
///
/// # Errors
///
/// Returns [`ClusterError::Tls`] if the configured idle timeout cannot be represented.
pub fn build_transport_config(
    idle_timeout: Duration,
    keepalive: Option<Duration>,
    stream_receive_window: u32,
    receive_window: u32,
    max_uni_streams: u32,
) -> Result<Arc<quinn::TransportConfig>, ClusterError> {
    let mut cfg = quinn::TransportConfig::default();
    let idle: quinn::IdleTimeout = idle_timeout
        .try_into()
        .map_err(|e| ClusterError::Tls(format!("invalid QUIC idle timeout: {e}")))?;
    cfg.max_idle_timeout(Some(idle));
    cfg.keep_alive_interval(keepalive);
    cfg.stream_receive_window(quinn::VarInt::from_u32(stream_receive_window));
    cfg.receive_window(quinn::VarInt::from_u32(receive_window));
    cfg.max_concurrent_uni_streams(quinn::VarInt::from_u32(max_uni_streams));
    cfg.max_concurrent_bidi_streams(quinn::VarInt::from_u32(16));
    Ok(Arc::new(cfg))
}

/// Self-signed in-memory mTLS 1.3 CA & leaf certificate generator for tests,
/// benchmarks, and dual-process local cluster deployments.
#[cfg(any(test, feature = "test-pki"))]
pub struct TestClusterPki {
    ca_cert: rcgen::Certificate,
    ca_key: rcgen::KeyPair,
}

#[cfg(any(test, feature = "test-pki"))]
impl TestClusterPki {
    /// Generates a fresh self-signed CA keypair and certificate.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Tls`] if certificate generation fails.
    pub fn generate(ca_common_name: &str) -> Result<Self, ClusterError> {
        let mut params = rcgen::CertificateParams::new(Vec::new())
            .map_err(|e| ClusterError::Tls(format!("CA params error: {e}")))?;
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, ca_common_name);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
        ];
        let ca_key = rcgen::KeyPair::generate()
            .map_err(|e| ClusterError::Tls(format!("CA keygen error: {e}")))?;
        let ca_cert = params
            .self_signed(&ca_key)
            .map_err(|e| ClusterError::Tls(format!("CA self-sign error: {e}")))?;
        Ok(Self { ca_cert, ca_key })
    }

    /// Returns the CA root certificate in DER format.
    pub fn ca_der(&self) -> Vec<u8> {
        self.ca_cert.der().to_vec()
    }

    /// Issues a leaf mTLS 1.3 certificate signed by this CA for `node_name`,
    /// valid for both client auth and server auth with Subject CN `node_name`,
    /// URI SAN `taozi://<node_name>`, DNS SAN `"taozi.cluster"`, `"localhost"`,
    /// and IP SANs `127.0.0.1` / `::1`.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Tls`] if signing fails.
    pub fn issue_node(&self, node_name: &str) -> Result<ClusterTlsConfig, ClusterError> {
        let mut sans = vec![
            String::from(DEFAULT_CLUSTER_SERVER_NAME),
            String::from("localhost"),
        ];
        if node_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.'))
            && !node_name.is_empty()
            && !node_name.starts_with('-')
            && !node_name.ends_with('-')
        {
            sans.push(node_name.to_owned());
        }
        let mut params = rcgen::CertificateParams::new(sans)
            .map_err(|e| ClusterError::Tls(format!("leaf params error: {e}")))?;
        if let Ok(uri) = rcgen::Ia5String::try_from(format!("{NODE_URI_SAN_PREFIX}{node_name}")) {
            params.subject_alt_names.push(rcgen::SanType::URI(uri));
        }
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                std::net::Ipv4Addr::LOCALHOST,
            )));
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V6(
                std::net::Ipv6Addr::LOCALHOST,
            )));
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, node_name);
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_key = rcgen::KeyPair::generate()
            .map_err(|e| ClusterError::Tls(format!("leaf keygen error: {e}")))?;
        let leaf_cert = params
            .signed_by(&leaf_key, &self.ca_cert, &self.ca_key)
            .map_err(|e| ClusterError::Tls(format!("leaf sign error: {e}")))?;
        Ok(ClusterTlsConfig::new(
            vec![self.ca_der()],
            vec![leaf_cert.der().to_vec()],
            leaf_key.serialize_der(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cert_der_authorizes_only_issued_node_name() {
        let pki = TestClusterPki::generate("id-ca").unwrap();
        let cfg = pki.issue_node("node_alpha").unwrap();
        let leaf = &cfg.cert_chain_der[0];
        assert!(cert_der_authorizes_node(leaf, "node_alpha"));
        assert!(!cert_der_authorizes_node(leaf, "node_beta"));
        assert!(!cert_der_authorizes_node(b"not-a-der-cert", "node_alpha"));
    }
}
