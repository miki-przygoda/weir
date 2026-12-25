//! TLS test fixtures: generate a throwaway CA, a server cert, and client certs
//! (valid, wrong-CA, expired) for the TCP+mTLS integration tests.

use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

/// A private directory under the temp dir for throwaway PEM files, removed with
/// everything in it when the value is dropped.
///
/// Its name carries the tag, the process id and a per-process counter, so two
/// tests, or two test processes, never share one (audit #47). It is created
/// with `create_dir`, not `create_dir_all`, so a directory another user put
/// there first is an error rather than a place to write keys into, and its mode
/// is `0o700` whatever the umask (weir-server's tests run some code under
/// `0o177`).
pub struct TempPemDir {
    path: PathBuf,
}

impl TempPemDir {
    pub fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("weir-tls-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir(&path).unwrap_or_else(|e| panic!("create {}: {e}", path.display()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Writes `pem` to `name` in this directory at mode `0o600`, replacing what
    /// was there (a rotation test rewrites its material in place).
    pub fn write(&self, name: &str, pem: &str) -> PathBuf {
        let p = self.path.join(name);
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            opts.mode(0o600);
            let mut f = opts.open(&p).unwrap();
            // `mode` applies only at creation, and through the umask.
            f.set_permissions(std::fs::Permissions::from_mode(0o600))
                .unwrap();
            f.write_all(pem.as_bytes()).unwrap();
        }
        #[cfg(not(unix))]
        opts.open(&p).unwrap().write_all(pem.as_bytes()).unwrap();
        p
    }
}

impl Drop for TempPemDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A CA and one leaf (`weir-test`) signed by it, as PEM: the material
/// weir-server's unit tests build a server config from (audit #46).
pub struct CaAndLeaf {
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
}

impl CaAndLeaf {
    /// Writes `cert.pem`, `key.pem` and `ca.pem` into `dir`; returns
    /// `(cert, key, ca)` paths.
    pub fn write_to(&self, dir: &TempPemDir) -> (PathBuf, PathBuf, PathBuf) {
        (
            dir.write("cert.pem", &self.cert_pem),
            dir.write("key.pem", &self.key_pem),
            dir.write("ca.pem", &self.ca_pem),
        )
    }
}

/// A fresh CA and a `weir-test` leaf signed by it.
pub fn ca_and_leaf() -> CaAndLeaf {
    let ca = make_ca();
    let (cert_pem, key_pem) = leaf(&ca, "weir-test", false);
    CaAndLeaf {
        ca_pem: ca.cert.pem(),
        cert_pem,
        key_pem,
    }
}

/// A bundle of PEM material written to temp files, with paths the daemon and
/// client can read. The files live in a [`TempPemDir`] of their own and are
/// removed when the fixture is dropped, so keep the fixture alive as long as
/// anything reads its paths.
pub struct TlsFixture {
    pub ca_cert_path: PathBuf,
    pub server_cert_path: PathBuf,
    pub server_key_path: PathBuf,
    pub client_cert_path: PathBuf,
    pub client_key_path: PathBuf,
    pub wrong_ca_client_cert_path: PathBuf,
    pub wrong_ca_client_key_path: PathBuf,
    pub expired_client_cert_path: PathBuf,
    pub expired_client_key_path: PathBuf,
    _dir: TempPemDir,
}

struct Ca {
    cert: rcgen::Certificate,
    key: rcgen::KeyPair,
}

fn make_ca() -> Ca {
    let mut params = rcgen::CertificateParams::new(vec![]).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Ca { cert, key }
}

fn leaf(ca: &Ca, cn: &str, expired: bool) -> (String, String) {
    let mut params = rcgen::CertificateParams::new(vec![cn.to_string()]).unwrap();
    if expired {
        params.not_before = rcgen::date_time_ymd(2000, 1, 1);
        params.not_after = rcgen::date_time_ymd(2000, 1, 2);
    }
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
    (cert.pem(), key.serialize_pem())
}

impl TlsFixture {
    /// `tag` names the temp subdir, for a human reading the temp dir; the
    /// subdir is unique per call whatever the tag.
    pub fn generate(tag: &str) -> Self {
        let dir = TempPemDir::new(&format!("fixture-{tag}"));

        let ca = make_ca();
        let other_ca = make_ca();

        let (server_cert, server_key) = leaf(&ca, "weir-server", false);
        let (client_cert, client_key) = leaf(&ca, "weir-client", false);
        let (wrong_cert, wrong_key) = leaf(&other_ca, "evil-client", false);
        let (exp_cert, exp_key) = leaf(&ca, "stale-client", true);

        Self {
            ca_cert_path: dir.write("ca.pem", &ca.cert.pem()),
            server_cert_path: dir.write("server.pem", &server_cert),
            server_key_path: dir.write("server.key", &server_key),
            client_cert_path: dir.write("client.pem", &client_cert),
            client_key_path: dir.write("client.key", &client_key),
            wrong_ca_client_cert_path: dir.write("wrong.pem", &wrong_cert),
            wrong_ca_client_key_path: dir.write("wrong.key", &wrong_key),
            expired_client_cert_path: dir.write("expired.pem", &exp_cert),
            expired_client_key_path: dir.write("expired.key", &exp_key),
            _dir: dir,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_generates_all_pem_files() {
        let fx = TlsFixture::generate("smoke");
        for p in [
            &fx.ca_cert_path,
            &fx.server_cert_path,
            &fx.server_key_path,
            &fx.client_cert_path,
            &fx.client_key_path,
            &fx.wrong_ca_client_cert_path,
            &fx.wrong_ca_client_key_path,
            &fx.expired_client_cert_path,
            &fx.expired_client_key_path,
        ] {
            assert!(p.exists(), "missing {}", p.display());
        }
        assert!(std::fs::metadata(&fx.ca_cert_path).unwrap().len() > 0);
    }

    /// Audit #47: two test processes (or two tests) on one tag used to share a
    /// directory and overwrite each other's keys.
    #[test]
    fn two_fixtures_on_one_tag_get_their_own_directories() {
        let a = TlsFixture::generate("same_tag");
        let b = TlsFixture::generate("same_tag");
        assert_ne!(a.ca_cert_path.parent(), b.ca_cert_path.parent());
        assert_ne!(
            std::fs::read(&a.server_key_path).unwrap(),
            std::fs::read(&b.server_key_path).unwrap()
        );
    }

    /// Audit #47: the keys stayed in the temp dir for good.
    #[test]
    fn dropping_a_fixture_removes_its_files() {
        let fx = TlsFixture::generate("dropped");
        let dir = fx.ca_cert_path.parent().unwrap().to_path_buf();
        assert!(dir.exists());
        drop(fx);
        assert!(!dir.exists(), "{} survived the fixture", dir.display());
    }

    /// Audit #47: keys were written at the umask's mode, usually world-readable.
    #[cfg(unix)]
    #[test]
    fn fixture_keys_are_private_to_the_user() {
        use std::os::unix::fs::PermissionsExt;
        let fx = TlsFixture::generate("modes");
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(fx.ca_cert_path.parent().unwrap()), 0o700);
        for p in [&fx.server_key_path, &fx.client_key_path, &fx.ca_cert_path] {
            assert_eq!(mode(p), 0o600, "{}", p.display());
        }
    }

    /// Audit #46: the shared single-CA material weir-server's unit tests use,
    /// written into a private directory that goes with the value.
    #[test]
    fn ca_and_leaf_verifies_and_its_dir_is_removed_on_drop() {
        let m = ca_and_leaf();
        assert!(m.ca_pem.contains("BEGIN CERTIFICATE"));
        assert!(m.cert_pem.contains("BEGIN CERTIFICATE"));
        assert!(m.key_pem.contains("PRIVATE KEY"));
        let dir = TempPemDir::new("ca_and_leaf");
        let (cert, key, ca) = m.write_to(&dir);
        for p in [&cert, &key, &ca] {
            assert!(p.starts_with(dir.path()));
            assert!(p.exists());
        }
        let path = dir.path().to_path_buf();
        drop(dir);
        assert!(!path.exists());
    }
}
