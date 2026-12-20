//! Trust on the way out, the same for the S3 targets and the webhook: the roots of the system
//! (the file named by `SSL_CERT_FILE`, else the system's store; in the image
//! `/etc/ssl/certs/ca-certificates.crt`) and, beside them, the certificates of an own CA (PEM).

use anyhow::{Context, Result};

/// The configuration of an S3 target with an HTTP client that trusts the own CA beside the
/// system's roots.
pub fn s3_with_ca(conf: aws_sdk_s3::config::Builder, ca: &[u8]) -> Result<aws_sdk_s3::config::Builder> {
    use aws_smithy_http_client::tls;
    let trust = tls::TrustStore::default().with_native_roots(true).with_pem_certificate(ca.to_vec());
    let ctx = tls::TlsContext::builder().with_trust_store(trust).build().context("TLS context with the own CA")?;
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::AwsLc))
        .tls_context(ctx)
        .build_https();
    Ok(conf.http_client(http))
}

/// A client for plain HTTPS requests (the webhook): the system's roots, the own CA beside them,
/// no redirects (a redirect would be a second name on the way out).
pub fn http_client(timeout: std::time::Duration, ca: Option<&[u8]>) -> reqwest::Client {
    let mut b = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .tls_built_in_native_certs(true);
    if let Some(pem) = ca {
        for c in reqwest::Certificate::from_pem_bundle(pem).unwrap_or_default() {
            b = b.add_root_certificate(c);
        }
    }
    b.build().expect("http client")
}
