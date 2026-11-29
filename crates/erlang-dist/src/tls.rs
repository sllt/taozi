#![forbid(unsafe_code)]

//! Optional `inet_tls` distribution transport configuration using `rustls` +
//! `tokio-rustls` with explicit per-node `ring` `CryptoProvider` (zero global
//! singleton state!).

use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::error::DistError;

/// Mutual-TLS / TLS configuration for Erlang `inet_tls` distribution transport.
///
/// Per OTP `inet_tls_dist` specification, TLS distribution connections use
/// `packet = 4` (4-byte big-endian length prefix) during BOTH handshake AND data phases.
#[derive(Clone)]
pub struct DistTlsConfig {
    /// Local certificate chain (leaf first, DER encoded).
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// Local private key (DER encoded).
    pub private_key: Arc<PrivateKeyDer<'static>>,
    /// Trusted CA root certificates for verifying peer certificates.
    pub root_certs: Vec<CertificateDer<'static>>,
    /// SNI server name used when dialing peers (e.g. `"localhost"` or cluster domain).
    pub server_name: String,
    /// Require mutual client certificate verification (recommended `true`).
    pub require_client_auth: bool,
}

impl std::fmt::Debug for DistTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DistTlsConfig")
            .field("cert_chain_len", &self.cert_chain.len())
            .field("root_certs_len", &self.root_certs.len())
            .field("server_name", &self.server_name)
            .field("require_client_auth", &self.require_client_auth)
            .finish_non_exhaustive()
    }
}

impl DistTlsConfig {
    /// Builds a [`DistTlsConfig`] from DER-encoded leaf cert, private key, and CA roots.
    pub fn new(
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
        root_certs: Vec<CertificateDer<'static>>,
        server_name: impl Into<String>,
    ) -> Self {
        Self {
            cert_chain,
            private_key: Arc::new(private_key),
            root_certs,
            server_name: server_name.into(),
            require_client_auth: true,
        }
    }

    /// Configures whether mutual client certificate auth is required.
    #[must_use]
    pub const fn with_require_client_auth(mut self, required: bool) -> Self {
        self.require_client_auth = required;
        self
    }

    /// Builds `tokio-rustls` acceptor, connector, and validated SNI `ServerName`
    /// using an explicit `ring` `CryptoProvider` (never touches process-global state!).
    ///
    /// # Errors
    ///
    /// Returns [`DistError::Tls`] if certificates, private key, roots, or SNI are invalid.
    pub fn build_endpoints(
        &self,
    ) -> Result<(TlsAcceptor, TlsConnector, ServerName<'static>), DistError> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());

        let mut roots = RootCertStore::empty();
        for cert in &self.root_certs {
            roots
                .add(cert.clone())
                .map_err(|e| DistError::Tls(format!("invalid CA root cert: {e}")))?;
        }
        let roots = Arc::new(roots);

        let server_builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| DistError::Tls(format!("server protocol versions: {e}")))?;

        let server_cfg = if self.require_client_auth {
            let verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&roots),
                Arc::clone(&provider),
            )
            .build()
            .map_err(|e| DistError::Tls(format!("client verifier: {e}")))?;
            server_builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(self.cert_chain.clone(), self.private_key.clone_key())
                .map_err(|e| DistError::Tls(format!("server cert/key: {e}")))?
        } else {
            server_builder
                .with_no_client_auth()
                .with_single_cert(self.cert_chain.clone(), self.private_key.clone_key())
                .map_err(|e| DistError::Tls(format!("server cert/key: {e}")))?
        };

        let client_cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| DistError::Tls(format!("client protocol versions: {e}")))?
            .with_root_certificates(roots)
            .with_client_auth_cert(self.cert_chain.clone(), self.private_key.clone_key())
            .map_err(|e| DistError::Tls(format!("client cert/key: {e}")))?;

        let sni = ServerName::try_from(self.server_name.clone())
            .map_err(|e| DistError::Tls(format!("invalid SNI `{}`: {e}", self.server_name)))?;

        Ok((
            TlsAcceptor::from(Arc::new(server_cfg)),
            TlsConnector::from(Arc::new(client_cfg)),
            sni,
        ))
    }
}
