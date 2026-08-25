#![allow(dead_code)]
//! Test-only TLS certificate generation for the `rfc7047_tls` harness.
//!
//! Uses `rcgen` (pure Rust, no external `openssl` binary required) to build
//! a self-signed CA and CA-signed server/client leaf certificates, written
//! out to a `tempfile::TempDir` so `ovsdb-server` and the OVSDB client can
//! read them from disk (`tls::Options` takes `PathBuf`s).

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair,
};
use std::fs;
use std::path::PathBuf;
use tempfile::TempDir;

use super::{Context, Result};

/// A generated CA plus server and client leaf certificates, all written to
/// disk under `dir`.
pub struct TlsFixture {
    pub dir: TempDir,
    pub ca_cert: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

fn new_ca(common_name: &str) -> Result<(CertificateParams, KeyPair)> {
    let key = KeyPair::generate().context("generate CA key pair")?;
    let mut params =
        CertificateParams::new(Vec::<String>::new()).context("build CA certificate params")?;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, common_name);
    params.distinguished_name = dn;
    Ok((params, key))
}

fn write(dir: &TempDir, name: &str, contents: &str) -> Result<PathBuf> {
    let path = dir.path().join(name);
    fs::write(&path, contents).with_context(|| format!("write {name} to temp dir"))?;
    Ok(path)
}

/// Build a CA plus server/client certs. `server_sans` should include every
/// host/IP the test client will connect through (e.g. `127.0.0.1`,
/// `localhost`).
pub fn build(server_sans: &[&str]) -> Result<TlsFixture> {
    let dir = tempfile::tempdir().context("create tls fixture temp dir")?;

    let (ca_params, ca_key) = new_ca("ovsdb-test-ca")?;
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .context("self-sign CA certificate")?;
    let issuer = Issuer::new(ca_params, &ca_key);

    let server_key = KeyPair::generate().context("generate server key pair")?;
    let mut server_params = CertificateParams::new(
        server_sans
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>(),
    )
    .context("build server certificate params")?;
    let mut server_dn = DistinguishedName::new();
    server_dn.push(DnType::CommonName, "ovsdb-test-server");
    server_params.distinguished_name = server_dn;
    let server_cert = server_params
        .signed_by(&server_key, &issuer)
        .context("sign server certificate")?;

    let client_key = KeyPair::generate().context("generate client key pair")?;
    let mut client_params =
        CertificateParams::new(Vec::<String>::new()).context("build client certificate params")?;
    let mut client_dn = DistinguishedName::new();
    client_dn.push(DnType::CommonName, "ovsdb-test-client");
    client_params.distinguished_name = client_dn;
    let client_cert = client_params
        .signed_by(&client_key, &issuer)
        .context("sign client certificate")?;

    let ca_cert_path = write(&dir, "ca.pem", &ca_cert.pem())?;
    let server_cert_path = write(&dir, "server.pem", &server_cert.pem())?;
    let server_key_path = write(&dir, "server-key.pem", &server_key.serialize_pem())?;
    let client_cert_path = write(&dir, "client.pem", &client_cert.pem())?;
    let client_key_path = write(&dir, "client-key.pem", &client_key.serialize_pem())?;

    Ok(TlsFixture {
        dir,
        ca_cert: ca_cert_path,
        server_cert: server_cert_path,
        server_key: server_key_path,
        client_cert: client_cert_path,
        client_key: client_key_path,
    })
}

/// Build a second, unrelated self-signed CA (does not share a key with any
/// fixture from `build`), for negative "wrong CA" tests.
///
/// Returns the backing `TempDir` alongside the cert path; the caller must
/// keep the `TempDir` alive for as long as the path is used.
pub fn build_unrelated_ca() -> Result<(TempDir, PathBuf)> {
    let dir = tempfile::tempdir().context("create unrelated ca temp dir")?;
    let (ca_params, ca_key) = new_ca("ovsdb-test-unrelated-ca")?;
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .context("self-sign unrelated CA certificate")?;
    let path = write(&dir, "unrelated-ca.pem", &ca_cert.pem())?;
    Ok((dir, path))
}
