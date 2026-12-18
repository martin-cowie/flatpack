//! Black-box tests that spawn the real `flatpack` binary and drive it as
//! an FTP client would, over a real TCP connection. Unlike the unit tests in
//! `src/`, these exercise `main.rs` end to end: CLI parsing, config loading,
//! server startup, and the full command-handling stack.

mod common;

use common::{log_until, run_until_exit, startup_log, FtpClient, TestServer, PASSWORD, USERNAME};

#[test]
fn logs_in_with_correct_credentials() {
    let server = TestServer::start();
    let mut client = server.connect();

    let reply = client.login(USERNAME, PASSWORD);
    assert!(reply.starts_with('2'), "expected a 2xx reply, got: {reply}");
}

#[test]
fn rejects_login_when_kafka_is_unreachable() {
    let server = TestServer::start_with_config(
        r#"
            [kafka]
            brokers = "127.0.0.1:1"
            default_topic = "rust-topic"
            auth_timeout_ms = 500
        "#,
    );
    let mut client = server.connect();

    let reply = client.login(USERNAME, PASSWORD);
    assert!(reply.starts_with('5'), "expected a 5xx reply, got: {reply}");
}

#[test]
fn stores_and_retrieves_a_file() {
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);

    let store_reply = client.store("hello.txt", b"hello world");
    assert!(store_reply.starts_with('2'), "STOR failed: {store_reply}");

    let (retrieve_reply, content) = client.retrieve("hello.txt");
    assert!(
        retrieve_reply.starts_with('2'),
        "RETR failed: {retrieve_reply}"
    );
    assert_eq!(content, b"hello world");
}

#[test]
fn renames_a_file() {
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);
    client.store("old.txt", b"content");

    let rnfr = client.command("RNFR old.txt");
    assert!(rnfr.starts_with('3'), "RNFR failed: {rnfr}");
    let rnto = client.command("RNTO new.txt");
    assert!(rnto.starts_with('2'), "RNTO failed: {rnto}");

    let (retrieve_reply, content) = client.retrieve("new.txt");
    assert!(retrieve_reply.starts_with('2'));
    assert_eq!(content, b"content");
}

#[test]
fn deletes_a_file() {
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);
    client.store("doomed.txt", b"bye");

    let dele = client.command("DELE doomed.txt");
    assert!(dele.starts_with('2'), "DELE failed: {dele}");

    let (retrieve_reply, _) = client.retrieve("doomed.txt");
    assert!(
        retrieve_reply.starts_with('5'),
        "expected RETR of a deleted file to fail: {retrieve_reply}"
    );
}

#[test]
fn site_send_without_a_file_name_is_a_syntax_error() {
    // Exercises the SITE SEND command wiring end-to-end without needing a
    // reachable Kafka broker - the argument-parsing failure happens before
    // any Kafka connection is attempted.
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);

    let reply = client.command("SITE SEND");
    assert!(
        reply.starts_with('5'),
        "expected a 5xx syntax error, got: {reply}"
    );
}

#[test]
fn site_hash_reports_the_digest_of_an_uploaded_file() {
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);
    client.store("abc.txt", b"abc");

    let sha256 = client.command_expecting("213", "SITE HASH abc.txt");
    let md5 = client.command_expecting("213", "SITE HASH -a MD5 abc.txt");
    let missing = client.command_expecting("550", "SITE HASH missing.txt");

    assert!(
        sha256.contains(
            "SHA-256 ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad abc.txt"
        ),
        "{sha256}"
    );
    assert!(
        md5.contains("MD5 900150983cd24fb0d6963f7d28e17f72 abc.txt"),
        "{md5}"
    );
    assert!(missing.contains("missing.txt"), "{missing}");
}

#[test]
fn site_hash_with_an_unknown_algorithm_is_a_syntax_error() {
    let server = TestServer::start();
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);
    client.store("abc.txt", b"abc");

    client.command_expecting("501", "SITE HASH -a ROT13 abc.txt");
}

#[test]
fn site_hash_refuses_a_client_that_is_not_logged_in() {
    let server = TestServer::start();
    let mut client = server.connect();

    client.command_expecting("530", "SITE HASH abc.txt");
}

#[test]
fn passive_data_channels_use_the_configured_port_range() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let server =
        TestServer::start_with_server_settings(&format!("passive_ports = \"{port}-{port}\""));
    let mut client = server.connect();
    client.login(USERNAME, PASSWORD);

    let data = client.passive_data_channel();

    assert_eq!(data.peer_addr().unwrap().port(), port);
}

#[test]
fn each_session_gets_isolated_storage() {
    let server = TestServer::start();

    let mut first = server.connect();
    first.login(USERNAME, PASSWORD);
    first.store("only-in-first-session.txt", b"secret");

    let mut second = server.connect();
    second.login(USERNAME, PASSWORD);
    let (retrieve_reply, _) = second.retrieve("only-in-first-session.txt");
    assert!(
        retrieve_reply.starts_with('5'),
        "second session should not see the first session's files"
    );
}

#[test]
fn second_instance_on_the_same_port_fails_to_start_and_says_why() {
    let server = TestServer::start();
    let mut conflicting = TestServer::start_conflicting(&server);

    let status = conflicting
        .wait()
        .expect("failed to wait on conflicting instance");
    assert!(
        !status.success(),
        "a second instance on the same port should fail to start"
    );

    let mut stderr = String::new();
    use std::io::Read;
    conflicting
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains("already in use") || stderr.contains("FTP server failed to listen"),
        "expected a clear reason in stderr, got: {stderr}"
    );
}

#[test]
fn refuses_to_start_without_the_kafka_table() {
    let output = run_until_exit(
        r#"
        "#,
    );

    assert!(
        !output.status.success(),
        "the server should not start without [kafka]"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("missing field `kafka`"),
        "expected a clear reason, got: {stderr}"
    );
    assert!(
        !stderr.contains(PASSWORD),
        "stderr should not reveal passwords: {stderr}"
    );
}

#[test]
fn refuses_to_start_without_brokers() {
    let output = run_until_exit(
        r#"
            [kafka]
            default_topic = "rust-topic"
        "#,
    );

    assert!(
        !output.status.success(),
        "the server should not start without brokers"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("missing field `brokers`"),
        "expected a clear reason, got: {stderr}"
    );
    assert!(
        !stderr.contains(PASSWORD),
        "stderr should not reveal passwords: {stderr}"
    );
}

#[test]
fn warns_at_startup_that_plaintext_logins_are_unauthenticated() {
    let log = startup_log(
        r#"
            [kafka]
            brokers = "127.0.0.1:1"
            default_topic = "rust-topic"
        "#,
    );

    assert!(
        log.contains("not authenticated"),
        "expected the PLAINTEXT warning, got: {log}"
    );
}

#[test]
fn does_not_warn_at_startup_when_sasl_authenticates_logins() {
    let log = startup_log(
        r#"
            [kafka]
            brokers = "127.0.0.1:1"
            default_topic = "rust-topic"
            security_protocol = "SASL_PLAINTEXT"
            sasl_mechanism = "SCRAM-SHA-256"
        "#,
    );

    assert!(
        !log.contains("not authenticated"),
        "unexpected PLAINTEXT warning: {log}"
    );
}

#[test]
fn logs_why_a_login_failed_when_kafka_is_unreachable() {
    let log = log_until(
        r#"
            [kafka]
            brokers = "127.0.0.1:1"
            default_topic = "rust-topic"
            auth_timeout_ms = 1000
        "#,
        |port| {
            FtpClient::connect(port).login(USERNAME, PASSWORD);
        },
        "Failed login attempt",
    );

    assert!(log.contains("Kafka is unreachable"), "{log}");
    assert!(log.contains("Connection refused"), "{log}");
}

fn failed_login_log(log_level_line: &str) -> String {
    log_until(
        &format!(
            r#"
                [server]
                {log_level_line}

                [kafka]
                brokers = "127.0.0.1:1"
                default_topic = "rust-topic"
                auth_timeout_ms = 500
            "#
        ),
        |port| {
            FtpClient::connect(port).login(USERNAME, PASSWORD);
        },
        "Failed login attempt",
    )
}

#[test]
fn log_level_defaults_to_info_which_hides_debug_messages() {
    let log = failed_login_log("");

    assert!(log.contains("INFO"), "{log}");
    assert!(!log.contains("DEBG"), "{log}");
}

#[test]
fn log_level_debug_shows_debug_messages() {
    let log = failed_login_log(r#"log_level = "debug""#);

    assert!(log.contains("DEBG"), "{log}");
}

#[test]
fn refuses_to_start_with_an_unknown_log_level() {
    let output = run_until_exit(
        r#"
            [server]
            log_level = "loud"

            [kafka]
            brokers = "127.0.0.1:1"
            default_topic = "rust-topic"
        "#,
    );

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("loud") || stderr.contains("log_level"),
        "expected a clear reason, got: {stderr}"
    );
}
