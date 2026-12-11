use crate::NetError;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::ring;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::sync::{Arc, Mutex};

pub const ALPN_EHCOPY: &[u8] = b"ehcopy/1";

pub type CapturedFingerprint = Arc<Mutex<Option<[u8; 32]>>>;

#[allow(deprecated)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    ring::default_provider()
}

/// Generate cryptographically random bytes using rustls's ring CSPRNG.
pub fn random_bytes<const N: usize>() -> Result<[u8; N], NetError> {
    let mut buf = [0u8; N];
    ring_provider()
        .secure_random
        .fill(&mut buf)
        .map_err(|_| NetError::Tls("CSPRNG failure".to_string()))?;
    Ok(buf)
}

/// Generate a human-readable one-time pairing token (e.g., `EHC-A1B2-C3D4-E5F6`).
pub fn generate_random_token() -> String {
    let bytes = random_bytes::<6>().unwrap_or([0x42; 6]);
    format!(
        "EHC-{:02X}{:02X}-{:02X}{:02X}-{:02X}{:02X}",
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5]
    )
}

/// Derive a 32-byte key from a pairing token and compute a keyed BLAKE3 proof
/// bound to both the server's ephemeral certificate fingerprint and client nonce.
pub fn compute_auth_tag(
    token: &str,
    cert_fingerprint: &[u8; 32],
    client_nonce: &[u8; 32],
) -> [u8; 32] {
    let key = blake3::derive_key("ehcopy-v1-pairing-psk", token.as_bytes());
    let mut material = [0u8; 64];
    material[..32].copy_from_slice(cert_fingerprint);
    material[32..].copy_from_slice(client_nonce);
    *blake3::keyed_hash(&key, &material).as_bytes()
}

/// Constant-time equality check for 32-byte authentication tags.
pub fn verify_auth_tag(expected: &[u8; 32], provided: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (a, b) in expected.iter().zip(provided.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

pub struct EphemeralCert {
    pub cert_der: CertificateDer<'static>,
    pub key_der: PrivateKeyDer<'static>,
    pub fingerprint: [u8; 32],
}

/// Generate an ephemeral self-signed TLS 1.3 certificate for zero-install server mode.
pub fn generate_ephemeral_cert() -> Result<EphemeralCert, NetError> {
    let certified = rcgen::generate_simple_self_signed(vec!["ehcopy.local".to_string()])
        .map_err(|e| NetError::Tls(e.to_string()))?;
    let cert_der = CertificateDer::from(certified.cert.der().to_vec());
    let key_der =
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()));
    let fingerprint = *blake3::hash(cert_der.as_ref()).as_bytes();
    Ok(EphemeralCert {
        cert_der,
        key_der,
        fingerprint,
    })
}

pub fn make_server_config(cert: &EphemeralCert) -> Result<quinn::ServerConfig, NetError> {
    let provider = Arc::new(ring_provider());
    let mut tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| NetError::Tls(e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert_der.clone()], cert.key_der.clone_key())
        .map_err(|e| NetError::Tls(e.to_string()))?;
    tls_cfg.alpn_protocols = vec![ALPN_EHCOPY.to_vec()];

    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls_cfg)
        .map_err(|e| NetError::Tls(e.to_string()))?;
    let mut server_cfg = quinn::ServerConfig::with_crypto(Arc::new(quic_crypto));

    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_bidi_streams(64u32.into());
    transport.keep_alive_interval(Some(std::time::Duration::from_secs(5)));
    server_cfg.transport_config(Arc::new(transport));

    Ok(server_cfg)
}

/// Custom TLS 1.3 verifier that captures the server's ephemeral certificate fingerprint
/// so the subsequent pairing-token proof binds authentication directly to the TLS cert.
#[derive(Debug)]
struct TokenPinnedCertVerifier {
    captured_fingerprint: Arc<Mutex<Option<[u8; 32]>>>,
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for TokenPinnedCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let fp = *blake3::hash(end_entity.as_ref()).as_bytes();
        *self.captured_fingerprint.lock().unwrap() = Some(fp);
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }
}

pub fn make_client_config() -> Result<(quinn::ClientConfig, CapturedFingerprint), NetError> {
    let captured = Arc::new(Mutex::new(None));
    let provider = Arc::new(ring_provider());
    let verifier = Arc::new(TokenPinnedCertVerifier {
        captured_fingerprint: Arc::clone(&captured),
        supported: provider.signature_verification_algorithms,
    });

    let mut tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| NetError::Tls(e.to_string()))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    tls_cfg.alpn_protocols = vec![ALPN_EHCOPY.to_vec()];

    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls_cfg)
        .map_err(|e| NetError::Tls(e.to_string()))?;
    let mut client_cfg = quinn::ClientConfig::new(Arc::new(quic_crypto));

    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(std::time::Duration::from_secs(5)));
    client_cfg.transport_config(Arc::new(transport));

    Ok((client_cfg, captured))
}
