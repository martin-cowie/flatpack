//! The TLS half of the test FTP client: a throwaway certificate, `AUTH TLS`,
//! and protected passive-mode data channels.

use super::FtpClient;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use std::io::{BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

pub type TlsStream = StreamOwned<ClientConnection, TcpStream>;

/// A self-signed certificate for `localhost`, and its private key.
pub struct Certificate {
    pub certificate_pem: String,
    pub key_pem: String,
    der: CertificateDer<'static>,
}

impl Certificate {
    pub fn generate() -> Self {
        let generated = rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
        Certificate {
            certificate_pem: generated.cert.pem(),
            key_pem: generated.signing_key.serialize_pem(),
            der: generated.cert.der().clone(),
        }
    }

    /// Returns a client configuration trusting only this certificate. Connections sharing one
    /// configuration can resume each other's TLS sessions.
    pub fn client_config(&self) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.der.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let result = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(result)
    }
}

/// Starts a TLS client session over `stream`. The handshake happens on first use.
pub fn tls_stream(config: &Arc<ClientConfig>, stream: TcpStream) -> TlsStream {
    let name = ServerName::try_from("localhost").unwrap();
    StreamOwned::new(ClientConnection::new(config.clone(), name).unwrap(), stream)
}

impl FtpClient {
    /// Sends `AUTH TLS` and returns a client whose control channel is encrypted.
    pub fn auth_tls(mut self, config: &Arc<ClientConfig>) -> FtpClient<TlsStream> {
        self.command_expecting("234", "AUTH TLS");
        let stream = tls_stream(config, self.reader.into_inner());
        FtpClient {
            reader: BufReader::new(stream),
        }
    }
}

impl FtpClient<TlsStream> {
    fn passive_tcp_stream(&mut self) -> TcpStream {
        let response = self.command_expecting("227", "PASV");
        let (host, port) = super::parse_pasv(&response);
        TcpStream::connect((host, port)).unwrap()
    }

    /// Uploads `content` over a data channel encrypted with `data_config`, returning the
    /// final reply. Requires `PROT P`.
    pub fn store_protected(
        &mut self,
        data_config: &Arc<ClientConfig>,
        remote_name: &str,
        content: &[u8],
    ) -> String {
        let tcp = self.passive_tcp_stream();
        self.command_expecting("150", &format!("STOR {remote_name}"));
        let mut data = tls_stream(data_config, tcp);
        let sent = data.write_all(content).and_then(|()| {
            data.conn.send_close_notify();
            data.flush()
        });
        if sent.is_ok() {
            let _ = data.sock.shutdown(std::net::Shutdown::Write);
        }
        self.read_response()
    }

    /// Downloads a file over an encrypted data channel. Requires `PROT P`.
    pub fn retrieve_protected(
        &mut self,
        data_config: &Arc<ClientConfig>,
        remote_name: &str,
    ) -> (String, Vec<u8>) {
        let tcp = self.passive_tcp_stream();
        self.command_expecting("150", &format!("RETR {remote_name}"));
        let mut content = Vec::new();
        tls_stream(data_config, tcp)
            .read_to_end(&mut content)
            .unwrap();
        (self.read_response(), content)
    }
}
