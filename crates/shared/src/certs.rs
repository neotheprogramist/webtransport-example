use std::{fs, path::Path};

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use tracing::{info, warn};

use crate::error::CertError;

pub fn generate_self_signed_cert(
    cert_path: impl AsRef<Path>,
    key_path: impl AsRef<Path>,
) -> Result<(), CertError> {
    let cert_path = cert_path.as_ref();
    let key_path = key_path.as_ref();

    info!("Generating self-signed TLS certificate with ECDSA P-256");

    let key_pair = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::new(vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ])?;

    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "localhost");
    params.distinguished_name = dn;

    params.not_before = rcgen::date_time_ymd(2024, 1, 1);
    params.not_after = rcgen::date_time_ymd(2025, 12, 31);

    let cert = params.self_signed(&key_pair)?;

    if let Some(parent) = cert_path.parent() {
        fs::create_dir_all(parent)?;
    }

    fs::write(cert_path, cert.pem())?;
    info!("Certificate written to: {}", cert_path.display());

    fs::write(key_path, key_pair.serialize_pem())?;
    info!("Private key written to: {}", key_path.display());

    Ok(())
}

pub fn ensure_certs_exist(
    cert_path: impl AsRef<Path>,
    key_path: impl AsRef<Path>,
) -> Result<(), CertError> {
    let cert_path = cert_path.as_ref();
    let key_path = key_path.as_ref();

    let cert_exists = cert_path.exists();
    let key_exists = key_path.exists();

    if cert_exists && key_exists {
        info!(
            "TLS certificates already exist: cert={}, key={}",
            cert_path.display(),
            key_path.display()
        );
        return Ok(());
    }

    if cert_exists || key_exists {
        warn!(
            "Only one certificate file exists (cert={}, key={}). Regenerating both.",
            cert_exists, key_exists
        );
    }

    generate_self_signed_cert(cert_path, key_path)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_generate_self_signed_cert() {
        let temp_dir = TempDir::new().unwrap();
        let cert_path = temp_dir.path().join("cert.pem");
        let key_path = temp_dir.path().join("key.pem");

        generate_self_signed_cert(&cert_path, &key_path).unwrap();

        assert!(cert_path.exists());
        assert!(key_path.exists());

        let cert_content = fs::read_to_string(&cert_path).unwrap();
        assert!(cert_content.contains("BEGIN CERTIFICATE"));
        assert!(cert_content.contains("END CERTIFICATE"));

        let key_content = fs::read_to_string(&key_path).unwrap();
        assert!(key_content.contains("BEGIN PRIVATE KEY"));
        assert!(key_content.contains("END PRIVATE KEY"));
    }

    #[test]
    fn test_ensure_certs_exist_creates_new() {
        let temp_dir = TempDir::new().unwrap();
        let cert_path = temp_dir.path().join("cert.pem");
        let key_path = temp_dir.path().join("key.pem");

        ensure_certs_exist(&cert_path, &key_path).unwrap();

        assert!(cert_path.exists());
        assert!(key_path.exists());
    }

    #[test]
    fn test_ensure_certs_exist_skips_existing() {
        let temp_dir = TempDir::new().unwrap();
        let cert_path = temp_dir.path().join("cert.pem");
        let key_path = temp_dir.path().join("key.pem");

        ensure_certs_exist(&cert_path, &key_path).unwrap();

        let cert_metadata = fs::metadata(&cert_path).unwrap();
        let key_metadata = fs::metadata(&key_path).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(10));
        ensure_certs_exist(&cert_path, &key_path).unwrap();

        let new_cert_metadata = fs::metadata(&cert_path).unwrap();
        let new_key_metadata = fs::metadata(&key_path).unwrap();

        assert_eq!(
            cert_metadata.modified().unwrap(),
            new_cert_metadata.modified().unwrap()
        );
        assert_eq!(
            key_metadata.modified().unwrap(),
            new_key_metadata.modified().unwrap()
        );
    }

    #[test]
    fn test_ensure_certs_exist_regenerates_partial() {
        let temp_dir = TempDir::new().unwrap();
        let cert_path = temp_dir.path().join("cert.pem");
        let key_path = temp_dir.path().join("key.pem");

        fs::write(&cert_path, "fake cert").unwrap();

        ensure_certs_exist(&cert_path, &key_path).unwrap();

        assert!(cert_path.exists());
        assert!(key_path.exists());

        let cert_content = fs::read_to_string(&cert_path).unwrap();
        assert!(cert_content.contains("BEGIN CERTIFICATE"));
    }
}
