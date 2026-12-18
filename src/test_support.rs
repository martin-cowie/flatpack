//! Fixtures shared by the unit tests of the `SITE` command handlers.

use libunftp::options::{Reply, ReplyCode, SiteCommandContext};
use rdkafka::config::ClientConfig;
use std::sync::Arc;

use crate::auth::{AuthContext, KafkaUser, Login, SessionProducer};
use crate::storage::MemStorage;

/// A user whose producer is configured for `brokers`, with `topic` as the Session topic.
pub fn session_user(brokers: &str, topic: &str) -> KafkaUser {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", brokers);
    let producer: SessionProducer = client_config
        .create_with_context(AuthContext::default())
        .unwrap();
    let login = Login::new(producer, client_config);
    KafkaUser::new("alice".to_string(), login, topic.to_string())
}

/// Like [`session_user`], but a message that cannot be delivered is given up on after `message_timeout_ms`.
pub fn session_user_with_message_timeout(
    brokers: &str,
    topic: &str,
    message_timeout_ms: u64,
) -> KafkaUser {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", brokers);
    client_config.set("message.timeout.ms", message_timeout_ms.to_string());
    let producer: SessionProducer = client_config
        .create_with_context(AuthContext::default())
        .unwrap();
    let login = Login::new(producer, client_config);
    KafkaUser::new("alice".to_string(), login, topic.to_string())
}

/// A `SITE <command> <arguments>` context with fresh storage; `user` is `None` for a client not logged in.
pub fn context(
    command: &str,
    arguments: &str,
    user: Option<KafkaUser>,
) -> SiteCommandContext<MemStorage, KafkaUser> {
    let context = SiteCommandContext::new(command, arguments, Arc::new(MemStorage::new()));
    match user {
        Some(user) => context.with_username("alice").with_user(Some(user)),
        None => context,
    }
}

/// Whether `reply` carries `expected`, whether single- or multi-line.
pub fn is_code(reply: &Reply, expected: ReplyCode) -> bool {
    matches!(reply, Reply::CodeAndMsg { code, .. } if *code == expected)
        || matches!(reply, Reply::MultiLine { code, .. } if *code == expected)
}
