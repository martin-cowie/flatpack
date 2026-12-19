//! Black-box tests of FTPS: the real `flatpack` binary with an `[ftps]` table,
//! driven over TLS.

mod common;

use common::tls::{Certificate, TlsStream};
use common::{run_until_exit, startup_log, FtpClient, TestServer, PASSWORD, USERNAME};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;

const PLAINTEXT_WARNING: &str = "FTP is not encrypted";

fn config(brokers: &str, certificate_file: &str, key_file: &str) -> String {
    format!(
        r#"
            [ftps]
            certificate_file = "{certificate_file}"
            key_file = "{key_file}"

            [kafka]
            brokers = "{brokers}"
            default_topic = "rust-topic"
        "#
    )
}

struct FtpsServer {
    server: TestServer,
    certificate: Certificate,
    _kafka: MockCluster<'static, DefaultProducerContext>,
}

impl FtpsServer {
    fn start() -> Self {
        let kafka = MockCluster::new(1).expect("failed to start the mock Kafka cluster");
        let certificate = Certificate::generate();
        let server = TestServer::start_with_files(
            &config(&kafka.bootstrap_servers(), "cert.pem", "key.pem"),
            &[
                ("cert.pem", &certificate.certificate_pem),
                ("key.pem", &certificate.key_pem),
            ],
        );
        FtpsServer {
            server,
            certificate,
            _kafka: kafka,
        }
    }

    fn log_in_over_tls(&self) -> (FtpClient<TlsStream>, std::sync::Arc<rustls::ClientConfig>) {
        let tls = self.certificate.client_config();
        let mut client = self.server.connect().auth_tls(&tls);
        let reply = client.login(USERNAME, PASSWORD);
        assert!(reply.starts_with("230"), "login failed: {reply}");
        client.command_expecting("200", "PBSZ 0");
        (client, tls)
    }
}

#[test]
fn transfers_a_file_over_tls() {
    let ftps = FtpsServer::start();
    let (mut client, tls) = ftps.log_in_over_tls();
    client.command_expecting("200", "PROT P");

    let stored = client.store_protected(&tls, "hello.txt", b"hello world");
    assert!(stored.starts_with('2'), "STOR failed: {stored}");

    let (retrieved, content) = client.retrieve_protected(&tls, "hello.txt");
    assert!(retrieved.starts_with('2'), "RETR failed: {retrieved}");
    assert_eq!(content, b"hello world");
}

#[test]
fn refuses_a_data_connection_that_does_not_resume_the_control_session() {
    let ftps = FtpsServer::start();
    let (mut client, _) = ftps.log_in_over_tls();
    client.command_expecting("200", "PROT P");

    let unrelated = ftps.certificate.client_config();
    let reply = client.store_protected(&unrelated, "hello.txt", b"hello world");

    assert!(!reply.starts_with('2'), "STOR was accepted: {reply}");
}

#[test]
fn refuses_a_plaintext_login() {
    let ftps = FtpsServer::start();
    let mut client = ftps.server.connect();

    client.command_expecting("534", &format!("USER {USERNAME}"));
    client.command_expecting("534", &format!("PASS {PASSWORD}"));
}

#[test]
fn refuses_a_transfer_over_an_unprotected_data_connection() {
    let ftps = FtpsServer::start();
    let (mut client, _) = ftps.log_in_over_tls();

    for command in ["PASV", "EPSV", "STOR a.txt", "RETR a.txt", "LIST"] {
        client.command_expecting("534", command);
    }
    client.command_expecting("200", "PROT C");
    client.command_expecting("534", "PASV");
}

#[test]
fn does_not_warn_about_plaintext_when_ftps_is_configured() {
    let certificate = Certificate::generate();
    let dir = tempfile::tempdir().unwrap();
    let certificate_file = dir.path().join("cert.pem");
    let key_file = dir.path().join("key.pem");
    std::fs::write(&certificate_file, certificate.certificate_pem).unwrap();
    std::fs::write(&key_file, certificate.key_pem).unwrap();

    let log = startup_log(&config(
        "127.0.0.1:1",
        certificate_file.to_str().unwrap(),
        key_file.to_str().unwrap(),
    ));

    assert!(!log.contains(PLAINTEXT_WARNING), "{log}");
}

#[test]
fn warns_about_plaintext_without_an_ftps_table() {
    let log = startup_log("[kafka]\nbrokers = \"127.0.0.1:1\"\ndefault_topic = \"t\"\n");

    assert!(log.contains(PLAINTEXT_WARNING), "{log}");
}

fn assert_refuses_to_start(certificate_file: &str, key_file: &str) {
    let output = run_until_exit(&config("127.0.0.1:1", certificate_file, key_file));

    let log = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{log}");
    for expected in ["Cannot build FTP server", certificate_file, key_file] {
        assert!(log.contains(expected), "no {expected:?} in: {log}");
    }
}

#[test]
fn refuses_to_start_when_the_files_are_missing() {
    assert_refuses_to_start("missing-cert.pem", "missing-key.pem");
}

#[test]
fn refuses_to_start_when_the_files_are_not_pem() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "not a certificate").unwrap();
    let path = file.path().to_str().unwrap();

    assert_refuses_to_start(path, path);
}

#[test]
fn refuses_to_start_when_the_key_does_not_match_the_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let certificate_file = dir.path().join("cert.pem");
    let key_file = dir.path().join("key.pem");
    std::fs::write(&certificate_file, Certificate::generate().certificate_pem).unwrap();
    std::fs::write(&key_file, Certificate::generate().key_pem).unwrap();

    assert_refuses_to_start(
        certificate_file.to_str().unwrap(),
        key_file.to_str().unwrap(),
    );
}
