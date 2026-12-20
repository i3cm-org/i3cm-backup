//! TLS with an own CA: an S3 target and the webhook reach a server whose certificate an own CA
//! issued only when that CA is given; without it the handshake fails. The server is local, its
//! certificate (for `localhost`) and the CA are test files.

use i3cm_shipper::alerts::{Alerter, alert};
use i3cm_shipper::store::{ObjectStore, S3Config, S3Keys, S3Store};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const CA: &[u8] = include_bytes!("support/test-ca.pem");
const CERT: &[u8] = include_bytes!("support/test-localhost.pem");
const KEY: &[u8] = include_bytes!("support/test-localhost.key");

#[derive(Default)]
struct Seen {
    handshakes: AtomicUsize,
    refused: AtomicUsize,
}

/// A TLS server on a free port that answers every request with `404` (an S3 store without the
/// object) or `200` (a webhook): handshakes that worked, and those that failed.
async fn server(status: &'static str) -> (u16, Arc<Seen>) {
    let certs = vec![CertificateDer::from_pem_slice(CERT).unwrap()];
    let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
    let cfg = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Seen::default());
    let s = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else { return };
            let (acceptor, s) = (acceptor.clone(), s.clone());
            tokio::spawn(async move {
                match acceptor.accept(tcp).await {
                    Ok(mut tls) => {
                        s.handshakes.fetch_add(1, Ordering::SeqCst);
                        let mut buf = vec![0u8; 64 << 10];
                        let mut got = vec![];
                        // the head of the request; a body is not needed
                        while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                            match tls.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => got.extend_from_slice(&buf[..n]),
                            }
                        }
                        let _ = tls
                            .write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes())
                            .await;
                        let _ = tls.shutdown().await;
                    }
                    Err(_) => {
                        s.refused.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
        }
    });
    (port, seen)
}

fn s3(port: u16) -> S3Config {
    toml::from_str(&format!("endpoint = \"https://localhost:{port}\"\nbucket = \"b\"")).unwrap()
}

fn keys() -> S3Keys {
    S3Keys {
        access_key: "a".into(),
        secret_key: "s".into(),
    }
}

#[tokio::test]
async fn s3_target_with_and_without_the_own_ca() {
    let (port, seen) = server("404 Not Found").await;
    let with = S3Store::with_keys(&s3(port), &keys(), Some(CA)).unwrap();
    // the request reaches the server (whatever the answer means to the store)
    let _ = with.get("x").await;
    assert!(seen.handshakes.load(Ordering::SeqCst) >= 1);
    assert_eq!(seen.refused.load(Ordering::SeqCst), 0);
    let (port, seen) = server("404 Not Found").await;
    let without = S3Store::with_keys(&s3(port), &keys(), None).unwrap();
    assert!(without.get("x").await.is_err(), "the system's roots do not know the own CA");
    // the request never reached the server
    assert_eq!(seen.handshakes.load(Ordering::SeqCst), 0);
    assert!(seen.refused.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn webhook_with_and_without_the_own_ca() {
    for (ca, delivered) in [(Some(CA), true), (None, false)] {
        let (port, seen) = server("200 OK").await;
        let a = Alerter::with_ca(Some(format!("https://localhost:{port}/hook")), ca);
        let mut active = Default::default();
        let mut outbox = vec![];
        let now = chrono::Utc::now();
        a.sync(&mut active, "t", vec![alert("backup.lag_warn", "warn", "t", None, now, "x")], &mut outbox, now)
            .await;
        assert_eq!(outbox.is_empty(), delivered, "{ca:?}");
        assert_eq!(seen.handshakes.load(Ordering::SeqCst) >= 1, delivered);
    }
}
