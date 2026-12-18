use async_trait::async_trait;
use clap::Parser;
use libunftp::options::{
    Reply, ReplyCode, SiteCommandContext, SiteCommandHandler, SiteCommandHelp,
};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use serde::Deserialize;
use std::time::Duration;

use crate::auth::KafkaUser;
use crate::session_command::{logged_in_user, parse_arguments};
use crate::storage::MemStorage;

// MARK: Config

/// Kafka settings, loaded from the required `[kafka]` table in `config.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawKafkaConfig")]
pub struct KafkaConfig {
    /// Comma-separated `host:port` list, passed to librdkafka as `bootstrap.servers`.
    pub brokers: String,
    /// Topic a Session starts with, used by `SITE SEND` until `SITE TOPIC` changes it.
    pub default_topic: String,
    /// How long to wait for a message's delivery.
    pub message_timeout_ms: u64,
    /// How long a login waits for the cluster to accept or reject the credentials.
    pub auth_timeout_ms: u64,
    /// How the bridge talks to the cluster.
    pub security_protocol: SecurityProtocol,
    /// SASL mechanism; present exactly when `security_protocol` is `SASL_PLAINTEXT`.
    pub sasl_mechanism: Option<SaslMechanism>,
}

/// The librdkafka `security.protocol` values the bridge supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
pub enum SecurityProtocol {
    #[default]
    #[serde(rename = "PLAINTEXT")]
    Plaintext,
    #[serde(rename = "SASL_PLAINTEXT")]
    SaslPlaintext,
    //TODO SSL/TLS editions of both of these - see https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html
}

impl SecurityProtocol {
    /// The value librdkafka expects for `security.protocol`.
    pub fn as_librdkafka(self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "PLAINTEXT",
            SecurityProtocol::SaslPlaintext => "SASL_PLAINTEXT",
        }
    }
}

/// The librdkafka `sasl.mechanism` values the bridge supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum SaslMechanism {
    #[serde(rename = "PLAIN")]
    Plain,
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
    //TODO: GSSAPI and OAUTHBEARER
}

impl SaslMechanism {
    /// The value librdkafka expects for `sasl.mechanism`.
    pub fn as_librdkafka(self) -> &'static str {
        match self {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// The `[kafka]` table as written, before cross-field validation.
#[derive(Debug, Deserialize)]
struct RawKafkaConfig {
    brokers: String,
    default_topic: String,
    #[serde(default = "KafkaConfig::default_message_timeout_ms")]
    message_timeout_ms: u64,
    #[serde(default = "KafkaConfig::default_auth_timeout_ms")]
    auth_timeout_ms: u64,
    #[serde(default)]
    security_protocol: SecurityProtocol,
    sasl_mechanism: Option<SaslMechanism>,
}

impl TryFrom<RawKafkaConfig> for KafkaConfig {
    type Error = String;

    fn try_from(raw: RawKafkaConfig) -> Result<Self, Self::Error> {
        if raw.security_protocol == SecurityProtocol::SaslPlaintext && raw.sasl_mechanism.is_none()
        {
            return Err(
                "sasl_mechanism is required when security_protocol is SASL_PLAINTEXT".to_string(),
            );
        }
        Ok(KafkaConfig {
            brokers: raw.brokers,
            default_topic: raw.default_topic,
            message_timeout_ms: raw.message_timeout_ms,
            auth_timeout_ms: raw.auth_timeout_ms,
            security_protocol: raw.security_protocol,
            sasl_mechanism: raw.sasl_mechanism,
        })
    }
}

impl KafkaConfig {
    /// How long to wait for a message's delivery, as configured by `message_timeout_ms`.
    pub fn message_timeout(&self) -> Duration {
        Duration::from_millis(self.message_timeout_ms)
    }

    /// How long a login waits for the cluster to accept or reject the credentials, as
    /// configured by `auth_timeout_ms`.
    pub fn auth_timeout(&self) -> Duration {
        Duration::from_millis(self.auth_timeout_ms)
    }

    fn default_message_timeout_ms() -> u64 {
        5000
    }

    fn default_auth_timeout_ms() -> u64 {
        5000
    }
}

// MARK: Options

#[derive(Parser, Debug)]
#[command(no_binary_name = true)]
struct SendArgs {
    /// Kafka topic to publish to (defaults to the configured default_topic)
    #[arg(short, long)]
    topic: Option<String>,

    /// Kafka message key (defaults to each file's name)
    #[arg(long)]
    key: Option<String>,

    /// Kafka message header as NAME=VALUE; may be repeated
    #[arg(long = "header", value_name = "NAME=VALUE", value_parser = SendArgs::parse_header)]
    headers: Vec<(String, String)>,

    file_names: Vec<String>,
}

impl SendArgs {
    fn parse(raw: &str) -> Result<Self, Reply> {
        let args: Self = parse_arguments(raw)?;
        if args.file_names.is_empty() {
            return Err(Reply::new(
                ReplyCode::ParameterSyntaxError,
                "Missing file names",
            ));
        }
        Ok(args)
    }

    /// Parses a `NAME=VALUE` header argument, splitting on the first `=` so the value may contain `=`.
    ///
    /// # Errors
    /// Returns a message when there is no `=` or the name is empty.
    fn parse_header(raw: &str) -> Result<(String, String), String> {
        match raw.split_once('=') {
            Some((name, value)) if !name.is_empty() => Ok((name.to_string(), value.to_string())),
            _ => Err(format!("expected NAME=VALUE, got \"{raw}\"")),
        }
    }
}

/// Builds a message's headers from the command line's `--header` pairs, in order.
fn make_headers(pairs: &[(String, String)]) -> OwnedHeaders {
    pairs
        .iter()
        .fold(OwnedHeaders::new(), |headers, (name, value)| {
            headers.insert(Header {
                key: name,
                value: Some(value.as_str()),
            })
        })
}

// MARK: Implementation

/// Publishes uploaded files to Kafka: `SITE SEND`.
#[derive(Debug)]
pub struct KafkaSendHandler;

#[async_trait]
impl SiteCommandHandler<MemStorage, KafkaUser> for KafkaSendHandler {
    fn help(&self) -> SiteCommandHelp {
        SiteCommandHelp::new("Publish uploaded files to Kafka, removing each once sent")
    }

    async fn handle(&self, context: &SiteCommandContext<MemStorage, KafkaUser>) -> Reply {
        let user = match logged_in_user(context) {
            Ok(user) => user,
            Err(refusal) => return refusal,
        };
        // Get and verify arguments
        let args = match SendArgs::parse(context.arguments()) {
            Ok(args) => args,
            Err(reply) => return reply,
        };
        let topic = args.topic.unwrap_or_else(|| user.session_topic());

        let producer = user.producer();

        // Send each file as a discrete message
        let mut results = Vec::new();
        let mut all_ok = true;
        for file_name in &args.file_names {
            let payload = match context.storage().contents(file_name) {
                Ok(payload) => payload,
                Err(e) => {
                    results.push(format!("\"{}\": {:?}", file_name, e));
                    all_ok = false;
                    continue;
                }
            };

            let key = args.key.as_deref().unwrap_or(file_name);
            let message = FutureRecord::to(&topic)
                .key(key)
                .payload(payload.as_ref())
                .headers(make_headers(&args.headers));
            match producer.send(message, Duration::from_secs(0)).await {
                Ok(delivery) => {
                    context.storage().remove_if_unchanged(file_name, &payload);
                    results.push(format!(
                        "Sent file \"{}\" as message to {}. {:?}",
                        file_name, topic, delivery
                    ));
                }
                Err((kerr, _)) => {
                    results.push(format!("\"{}\": {:?}", file_name, kerr));
                    all_ok = false;
                }
            }
        }

        let reply_code = if all_ok {
            ReplyCode::CommandOkay
        } else {
            ReplyCode::LocalError
        };
        Reply::new_multiline(reply_code, results)
    }
}

// MARK: Tests

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_command::LoggedIn;
    use crate::test_support::{context, is_code, session_user, session_user_with_message_timeout};
    use libunftp::options::SiteCommandHandler;
    use rdkafka::message::Headers;
    use unftp_core::auth::DefaultUser;
    use unftp_core::storage::StorageBackend;

    /// A `config.toml` holding only the `[kafka]` table.
    #[derive(Debug, Deserialize)]
    struct Config {
        kafka: KafkaConfig,
    }

    fn send_context(arguments: &str) -> SiteCommandContext<MemStorage, KafkaUser> {
        context(
            "SEND",
            arguments,
            Some(session_user("127.0.0.1:1", "test-topic")),
        )
    }

    #[tokio::test]
    async fn run_rejects_missing_file_names_without_touching_storage_or_kafka() {
        let reply = LoggedIn(KafkaSendHandler).handle(&send_context("")).await;
        assert!(is_code(&reply, ReplyCode::ParameterSyntaxError));
    }

    #[tokio::test]
    async fn run_reports_missing_files_per_name_without_a_reachable_broker() {
        let ctx = send_context("missing.txt");
        let reply = LoggedIn(KafkaSendHandler).handle(&ctx).await;
        assert!(is_code(&reply, ReplyCode::LocalError));
    }

    #[tokio::test]
    async fn run_keeps_a_file_whose_delivery_fails() {
        let user = session_user_with_message_timeout("127.0.0.1:1", "test-topic", 200);
        let ctx = context("SEND", "a.txt", Some(user));
        ctx.storage()
            .put(
                &DefaultUser,
                std::io::Cursor::new(b"a".to_vec()),
                "a.txt",
                0,
            )
            .await
            .unwrap();

        let reply = LoggedIn(KafkaSendHandler).handle(&ctx).await;

        assert!(is_code(&reply, ReplyCode::LocalError));
        assert_eq!(ctx.storage().file_names(), vec!["a.txt".to_string()]);
    }

    #[test]
    fn kafka_config_requires_the_kafka_table() {
        let err = toml::from_str::<Config>("").unwrap_err();
        assert!(err.to_string().contains("kafka"), "{err}");
    }

    #[test]
    fn kafka_config_requires_brokers() {
        let err = toml::from_str::<Config>(
            r#"
                [kafka]
                default_topic = "custom-topic"
            "#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("brokers"), "{err}");
    }

    #[test]
    fn kafka_config_requires_default_topic() {
        let err = toml::from_str::<Config>(
            r#"
                [kafka]
                brokers = "my-broker:9092"
            "#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("default_topic"), "{err}");
    }

    #[test]
    fn kafka_config_reads_every_field() {
        let config: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "kafka1:9092,kafka2:9092"
                default_topic = "custom-topic"
                message_timeout_ms = 10000
            "#,
        )
        .unwrap();
        assert_eq!(config.kafka.brokers, "kafka1:9092,kafka2:9092");
        assert_eq!(config.kafka.default_topic, "custom-topic");
        assert_eq!(config.kafka.message_timeout_ms, 10000);
    }

    #[test]
    fn kafka_config_message_timeout_defaults_to_5000() {
        let config: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
            "#,
        )
        .unwrap();
        assert_eq!(config.kafka.message_timeout_ms, 5000);
    }

    #[test]
    fn kafka_config_security_protocol_defaults_to_plaintext() {
        let config: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
            "#,
        )
        .unwrap();
        assert_eq!(config.kafka.security_protocol, SecurityProtocol::Plaintext);
    }

    #[test]
    fn kafka_config_auth_timeout_defaults_to_5000_and_can_be_overridden() {
        let default: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
            "#,
        )
        .unwrap();
        let overridden: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
                auth_timeout_ms = 1500
            "#,
        )
        .unwrap();
        assert_eq!(default.kafka.auth_timeout_ms, 5000);
        assert_eq!(overridden.kafka.auth_timeout_ms, 1500);
    }

    #[test]
    fn kafka_config_timeouts_are_read_as_durations_from_their_millisecond_keys() {
        let configured: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
                message_timeout_ms = 10000
                auth_timeout_ms = 1500
            "#,
        )
        .unwrap();
        let defaulted: Config = toml::from_str(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
            "#,
        )
        .unwrap();

        assert_eq!(configured.kafka.message_timeout(), Duration::from_secs(10));
        assert_eq!(configured.kafka.auth_timeout(), Duration::from_millis(1500));
        assert_eq!(defaulted.kafka.message_timeout(), Duration::from_secs(5));
        assert_eq!(defaulted.kafka.auth_timeout(), Duration::from_secs(5));
    }

    #[test]
    fn kafka_config_rejects_unsupported_security_protocols_and_mechanisms() {
        for (protocol, mechanism) in [
            ("SSL", "PLAIN"),
            ("SASL_SSL", "PLAIN"),
            ("SASL_PLAINTEXT", "GSSAPI"),
            ("SASL_PLAINTEXT", "OAUTHBEARER"),
        ] {
            let result = toml::from_str::<Config>(&format!(
                "[kafka]\nbrokers = \"b:9092\"\ndefault_topic = \"t\"\nsecurity_protocol = \"{protocol}\"\nsasl_mechanism = \"{mechanism}\"\n"
            ));
            assert!(
                result.is_err(),
                "{protocol} with {mechanism} should be rejected"
            );
        }
    }

    #[test]
    fn kafka_config_accepts_each_supported_sasl_mechanism() {
        for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
            let config: Config = toml::from_str(&format!(
                "[kafka]\nbrokers = \"b:9092\"\ndefault_topic = \"t\"\nsecurity_protocol = \"SASL_PLAINTEXT\"\nsasl_mechanism = \"{mechanism}\"\n"
            ))
            .unwrap();
            assert!(config.kafka.sasl_mechanism.is_some(), "{mechanism}");
        }
    }

    #[test]
    fn kafka_config_sasl_plaintext_requires_a_sasl_mechanism() {
        let err = toml::from_str::<Config>(
            r#"
                [kafka]
                brokers = "my-broker:9092"
                default_topic = "custom-topic"
                security_protocol = "SASL_PLAINTEXT"
            "#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("sasl_mechanism"), "{err}");
    }

    #[test]
    fn parses_plain_file_names() {
        let args = SendArgs::parse("file1.txt file2.txt").unwrap();
        assert_eq!(args.file_names, vec!["file1.txt", "file2.txt"]);
        assert_eq!(args.topic, None);
        assert_eq!(args.key, None);
        assert!(args.headers.is_empty());
    }

    #[test]
    fn parses_repeated_headers_in_order() {
        let args = SendArgs::parse("--header a=1 --header \"b=two words\" f.txt").unwrap();
        assert_eq!(
            args.headers,
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "two words".to_string()),
            ]
        );
        assert_eq!(args.file_names, vec!["f.txt"]);
    }

    #[test]
    fn header_value_may_contain_equals() {
        assert_eq!(
            SendArgs::parse_header("a=b=c"),
            Ok(("a".to_string(), "b=c".to_string()))
        );
    }

    #[test]
    fn header_value_may_be_empty() {
        assert_eq!(
            SendArgs::parse_header("a="),
            Ok(("a".to_string(), String::new()))
        );
    }

    #[test]
    fn rejects_header_without_equals() {
        let err = SendArgs::parse("--header noequals f.txt").unwrap_err();
        assert!(is_code(&err, ReplyCode::ParameterSyntaxError));
    }

    #[test]
    fn rejects_header_with_empty_name() {
        assert!(SendArgs::parse_header("=value").is_err());
    }

    #[test]
    fn message_headers_follow_argument_order() {
        let headers = make_headers(&[
            ("b".to_string(), "2".to_string()),
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "3".to_string()),
        ]);
        let pairs: Vec<(&str, &[u8])> = headers.iter().map(|h| (h.key, h.value.unwrap())).collect();
        assert_eq!(
            pairs,
            vec![
                ("b", b"2".as_slice()),
                ("a", b"1".as_slice()),
                ("b", b"3".as_slice()),
            ]
        );
    }

    #[test]
    fn parses_quoted_file_name_with_embedded_spaces() {
        let args = SendArgs::parse("\"my file.txt\"").unwrap();
        assert_eq!(args.file_names, vec!["my file.txt"]);
    }

    #[test]
    fn accepts_short_topic_flag() {
        let args = SendArgs::parse("-t my-topic f.txt").unwrap();
        assert_eq!(args.topic, Some("my-topic".to_string()));
    }

    #[test]
    fn parses_topic_and_key_alongside_quoted_file_names() {
        let args =
            SendArgs::parse("--topic my-topic --key my-key \"my file.txt\" other.txt").unwrap();
        assert_eq!(args.topic, Some("my-topic".to_string()));
        assert_eq!(args.key, Some("my-key".to_string()));
        assert_eq!(args.file_names, vec!["my file.txt", "other.txt"]);
    }

    #[test]
    fn rejects_unbalanced_quotes() {
        let err = SendArgs::parse("\"unterminated").unwrap_err();
        assert!(is_code(&err, ReplyCode::ParameterSyntaxError));
    }

    #[test]
    fn rejects_missing_file_names() {
        let err = SendArgs::parse("--topic my-topic").unwrap_err();
        assert!(is_code(&err, ReplyCode::ParameterSyntaxError));
    }
}
