//! TLS server config for the TCP listener (feature = "tls").
//!
//! Builds a rustls `ServerConfig` that REQUIRES a client certificate signed by
//! the configured CA (mutual TLS). The config is held behind an `ArcSwap` so a
//! SIGHUP can hot-swap freshly-rotated certs without dropping connections — the
//! TCP accept loop reads the current `Arc<ServerConfig>` at each accept.
//!
//! Crypto provider: ring, explicitly, to match the rest of the workspace.

use std::{path::Path, sync::Arc};

use arc_swap::ArcSwap;
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

/// Errors that can occur while loading TLS certificates or building the `ServerConfig`.
#[derive(Debug)]
pub enum TlsConfigError {
    Io {
        path: String,
        source: std::io::Error,
    },
    NoCertsFound(String),
    NoPrivateKey(String),
    Verifier(String),
    Rustls(rustls::Error),
}

impl std::fmt::Display for TlsConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { path, source } => write!(f, "reading '{path}': {source}"),
            Self::NoCertsFound(p) => write!(f, "no certificates found in '{p}'"),
            Self::NoPrivateKey(p) => write!(f, "no private key found in '{p}'"),
            Self::Verifier(e) => write!(f, "building client-cert verifier: {e}"),
            Self::Rustls(e) => write!(f, "rustls: {e}"),
        }
    }
}

impl std::error::Error for TlsConfigError {}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    use rustls_pki_types::pem::PemObject;
    let p = path.display().to_string();
    // Read the file ourselves so a missing/unreadable file stays a clean Io error;
    // parse the PEM via rustls-pki-types (S16 — off the unmaintained
    // rustls-pemfile).
    let pem = std::fs::read(path).map_err(|source| TlsConfigError::Io {
        path: p.clone(),
        source,
    })?;
    let certs: Vec<_> = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<_, _>>()
        .map_err(|_| TlsConfigError::NoCertsFound(p.clone()))?;
    if certs.is_empty() {
        return Err(TlsConfigError::NoCertsFound(p));
    }
    Ok(certs)
}

fn load_key(path: &Path) -> Result<PrivateKeyDer<'static>, TlsConfigError> {
    use rustls_pki_types::pem::PemObject;
    let p = path.display().to_string();
    let pem = std::fs::read(path).map_err(|source| TlsConfigError::Io {
        path: p.clone(),
        source,
    })?;
    PrivateKeyDer::from_pem_slice(&pem).map_err(|_| TlsConfigError::NoPrivateKey(p))
}

/// Build a rustls `ServerConfig` that requires mutual TLS.
///
/// The server presents `cert_path` / `key_path` to the client, and the client
/// MUST present a certificate signed by the CA in `client_ca_path`. The
/// ring crypto provider is used explicitly, matching the workspace
/// convention.
pub fn build_server_config(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: &Path,
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    let certs = load_certs(cert_path)?;
    let key = load_key(key_path)?;

    let mut roots = RootCertStore::empty();
    for ca in load_certs(client_ca_path)? {
        roots
            .add(ca)
            .map_err(|e| TlsConfigError::Verifier(e.to_string()))?;
    }
    // `load_certs` already returns `NoCertsFound` if the CA file has no certs,
    // so after a successful `load_certs(client_ca_path)?` the loop always adds
    // ≥1 root — `roots.is_empty()` can never be true here.

    // `builder_with_provider` requires the client cert verifier to use the same
    // provider as the server config.  Both calls below pass the ring provider
    // explicitly; neither relies on any global default.
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    // `WebPkiClientVerifier::builder_with_provider(...).build()` produces a
    // verifier with the default (Deny) anonymous policy, meaning a client
    // certificate is REQUIRED — anonymous clients are rejected.
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(|e| TlsConfigError::Verifier(e.to_string()))?;

    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(TlsConfigError::Rustls)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(TlsConfigError::Rustls)?;

    Ok(Arc::new(config))
}

/// A `ServerConfig` that can be atomically hot-reloaded (e.g. on SIGHUP) by
/// re-reading the cert/key/CA files and storing the new `Arc<ServerConfig>`
/// into the inner `ArcSwap`.
///
/// The TCP accept loop calls `current()` at each accept; in-flight TLS
/// handshakes that already took their `Arc<ServerConfig>` reference are
/// unaffected by a concurrent `reload()`.
#[derive(Clone)]
pub struct ReloadableServerConfig {
    inner: Arc<ArcSwap<ServerConfig>>,
    cert_path: std::path::PathBuf,
    key_path: std::path::PathBuf,
    client_ca_path: std::path::PathBuf,
}

impl ReloadableServerConfig {
    /// Load the initial config from the given paths.
    pub fn load(
        cert_path: std::path::PathBuf,
        key_path: std::path::PathBuf,
        client_ca_path: std::path::PathBuf,
    ) -> Result<Self, TlsConfigError> {
        let cfg = build_server_config(&cert_path, &key_path, &client_ca_path)?;
        Ok(Self {
            inner: Arc::new(ArcSwap::from(cfg)),
            cert_path,
            key_path,
            client_ca_path,
        })
    }

    /// Return the current `Arc<ServerConfig>`.  Cheap — no allocation.
    pub fn current(&self) -> Arc<ServerConfig> {
        self.inner.load_full()
    }

    /// Atomically swap in a freshly-built `ServerConfig` from the same paths.
    ///
    /// Fails without touching the running config if cert/key/CA cannot be
    /// re-parsed (fail-safe: the old config continues to be used).
    pub fn reload(&self) -> Result<(), TlsConfigError> {
        let cfg = build_server_config(&self.cert_path, &self.key_path, &self.client_ca_path)?;
        self.inner.store(cfg);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Audit #46: the material comes from weir-testkit and goes into a
    // private per-test directory that is removed on drop, not into fixed,
    // predictable names in the shared temp dir.
    use weir_testkit::tls::{TempPemDir, ca_and_leaf};

    #[test]
    fn builds_with_valid_cert_key_ca() {
        let dir = TempPemDir::new("socket_tls_valid");
        let (cert_p, key_p, ca_p) = ca_and_leaf().write_to(&dir);
        assert!(build_server_config(&cert_p, &key_p, &ca_p).is_ok());
    }

    #[test]
    fn rejects_missing_ca_file() {
        let dir = TempPemDir::new("socket_tls_missing_ca");
        let (cert_p, key_p, _ca_p) = ca_and_leaf().write_to(&dir);
        let missing = std::path::Path::new("/nonexistent/ca.pem");
        assert!(matches!(
            build_server_config(&cert_p, &key_p, missing),
            Err(TlsConfigError::Io { .. })
        ));
    }

    #[test]
    fn rejects_key_cert_mismatch() {
        let dir = TempPemDir::new("socket_tls_mismatch");
        let (cert_p, _key_p, ca_p) = ca_and_leaf().write_to(&dir);
        let key_p = dir.write("key.pem", &ca_and_leaf().key_pem);
        // rustls 0.23: with_single_cert calls CertifiedKey::from_der which
        // validates SubjectPublicKeyInfo matches.  A mismatched key/cert pair
        // is caught at build time and surfaces as TlsConfigError::Rustls.
        assert!(matches!(
            build_server_config(&cert_p, &key_p, &ca_p),
            Err(TlsConfigError::Rustls(_))
        ));
    }

    #[test]
    fn rejects_empty_ca() {
        let dir = TempPemDir::new("socket_tls_empty_ca");
        let (cert_p, key_p, _ca_p) = ca_and_leaf().write_to(&dir);
        let empty_ca = dir.write("ca.pem", "# no certs here\n");
        assert!(matches!(
            build_server_config(&cert_p, &key_p, &empty_ca),
            Err(TlsConfigError::NoCertsFound(_))
        ));
    }

    #[test]
    fn reload_swaps_config() {
        let dir = TempPemDir::new("socket_tls_reload");
        let (cert_p, key_p, ca_p) = ca_and_leaf().write_to(&dir);
        let r = ReloadableServerConfig::load(cert_p, key_p, ca_p).unwrap();
        let before = r.current();
        assert!(r.reload().is_ok());
        let after = r.current();
        assert!(!Arc::ptr_eq(&before, &after));
    }

    #[test]
    fn reload_failure_keeps_serving() {
        let dir = TempPemDir::new("socket_tls_reload_fail");
        let (cert_p, key_p, ca_p) = ca_and_leaf().write_to(&dir);
        let r = ReloadableServerConfig::load(cert_p.clone(), key_p, ca_p).unwrap();
        let before = r.current();
        std::fs::write(&cert_p, b"not a cert").unwrap();
        assert!(r.reload().is_err());
        assert!(
            std::sync::Arc::ptr_eq(&before, &r.current()),
            "failed reload must retain old config"
        );
    }
}
