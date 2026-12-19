mod auth;
mod config;
mod ftps;
mod handoff;
mod kafka;
mod server_config;
mod session_command;
mod storage;
#[cfg(test)]
mod test_support;
mod topics;

use auth::{KafkaAuthenticator, KafkaUser};
use clap::Parser;
use config::Config;
use ftps::FtpsConfig;
use kafka::{KafkaSendHandler, SecurityProtocol};
use libunftp::options::FtpsRequired;
use libunftp::ServerBuilder;
use server_config::LogLevel;
use session_command::LoggedIn;
use slog::{o, Drain};
use std::sync::Arc;
use storage::MemStorage;
use topics::{TopicHandler, TopicsHandler};
use unftp_site_hash::HashCommandHandler;

const BIN_NAME: &str = env!("CARGO_BIN_NAME");

#[derive(Parser)]
struct Cli {
    /// Path to the configuration file
    #[arg(short, long, default_value = "config.toml")]
    config: std::path::PathBuf,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    let executable_name = std::env::args()
        .next()
        .and_then(|arg| {
            let name = std::path::Path::new(&arg).file_name();
            name.map(|name| name.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| BIN_NAME.into());

    let config = match Config::from_path(&cli.config) {
        Ok(config) => config,
        Err(e) => {
            eprintln!(
                "Cannot load {}: {}",
                cli.config.display(),
                describe_error(&*e)
            );
            return std::process::ExitCode::FAILURE;
        }
    };
    let logger = make_logger(config.server.log_level);
    let port = config.server.port;
    let passive_ports = config.server.passive_ports.to_range();
    let ftps_config = config.ftps;
    let kafka_config = config.kafka;

    if ftps_config.is_none() {
        slog::warn!(
            logger,
            "no [ftps] table: FTP is not encrypted, and Kafka credentials and file contents cross the network in clear text"
        );
    }

    if kafka_config.security_protocol == SecurityProtocol::Plaintext {
        slog::warn!(
            logger,
            "security_protocol is PLAINTEXT: FTP logins are not authenticated, any username and password is accepted"
        );
    }

    let server_greeting: &'static str = Box::leak(
        format!(
            "{} ready. Default topic: {}. Use \"SITE SEND file-name\" to send file content to Kafka. All files uploaded by FTP are dropped at session close.",
            executable_name,
            kafka_config.default_topic
        )
        .into_boxed_str(),
    );

    let metadata_timeout = kafka_config.message_timeout();
    let authenticator = KafkaAuthenticator::new(kafka_config, logger.clone());
    let user_detail_provider = authenticator.user_detail_provider();

    let builder =
        ServerBuilder::with_authenticator(Box::new(MemStorage::new), Arc::new(authenticator))
            .user_detail_provider(Arc::new(user_detail_provider))
            .logger(logger.clone())
            .greeting(server_greeting)
            .passive_ports(passive_ports)
            .site_command("send", LoggedIn(KafkaSendHandler))
            .site_command("topics", LoggedIn(TopicsHandler::new(metadata_timeout)))
            .site_command("topic", LoggedIn(TopicHandler::new(metadata_timeout)))
            .site_command("hash", LoggedIn(HashCommandHandler::default()));
    let server = match with_ftps(builder, ftps_config.as_ref()).build() {
        Ok(server) => server,
        Err(e) => {
            let ftps_files = ftps_config.map(describe_ftps_files).unwrap_or_default();
            slog::error!(
                logger,
                "Cannot build FTP server{}: {}",
                ftps_files,
                describe_error(&e)
            );
            return std::process::ExitCode::FAILURE;
        }
    };

    let bind_address = format!("0.0.0.0:{}", port);
    slog::info!(logger, "FTP server listening on {}", bind_address);
    if let Err(e) = server.listen(bind_address.clone()).await {
        slog::error!(
            logger,
            "FTP server failed to listen on {}: {}",
            bind_address,
            describe_error(&e)
        );
        return std::process::ExitCode::FAILURE;
    }

    std::process::ExitCode::SUCCESS
}

/// Returns `builder` with FTPS enabled and compulsory on both connections, or unchanged when
/// there is no `[ftps]` table.
fn with_ftps(
    builder: ServerBuilder<MemStorage, KafkaUser>,
    ftps_config: Option<&FtpsConfig>,
) -> ServerBuilder<MemStorage, KafkaUser> {
    match ftps_config {
        Some(ftps) => builder
            .ftps(&ftps.certificate_file, &ftps.key_file)
            .ftps_required(FtpsRequired::All, FtpsRequired::All),
        None => builder,
    }
}

/// Names the `[ftps]` files, as libunftp's TLS errors do not say which file was at fault.
fn describe_ftps_files(ftps: FtpsConfig) -> String {
    format!(
        " with [ftps] certificate_file \"{}\" and key_file \"{}\"",
        ftps.certificate_file.display(),
        ftps.key_file.display()
    )
}

fn make_logger(level: LogLevel) -> slog::Logger {
    let decorator = slog_term::TermDecorator::new().build();
    let drain = slog_async::Async::new(slog_term::FullFormat::new(decorator).build().fuse())
        .build()
        .filter_level(level.as_slog())
        .fuse();
    slog::Logger::root(drain, o!())
}

/// Renders an error together with its full source chain, e.g.
/// "server error: io error: Address already in use (os error 48)".
fn describe_error(err: &(dyn std::error::Error + 'static)) -> String {
    let mut msg = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        msg.push_str(": ");
        msg.push_str(&e.to_string());
        source = e.source();
    }
    msg
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_path_defaults_to_config_toml() {
        let cli = Cli::try_parse_from(["flatpack"]).unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("config.toml"));
    }

    #[test]
    fn config_path_can_be_given_on_the_command_line() {
        let cli = Cli::try_parse_from(["flatpack", "--config", "/etc/flatpack.toml"]).unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("/etc/flatpack.toml"));
    }
}
