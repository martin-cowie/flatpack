use serde::{Deserialize, Deserializer};
use std::ops::RangeInclusive;
use std::str::FromStr;

const DEFAULT_PORT: u16 = 2121;
const DEFAULT_PASSIVE_PORTS: RangeInclusive<u16> = 50000..=65535;

/// Server settings, loaded from the optional `[server]` table in `config.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    /// The TCP port the FTP server listens on; 2121 when left out.
    pub port: u16,
    /// The TCP ports the server may open for passive-mode data transfers, written
    /// `"<first>-<last>"`; `50000-65535` when left out.
    pub passive_ports: PortRange,
    /// The least severe messages to log; `info` when left out.
    pub log_level: LogLevel,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            port: DEFAULT_PORT,
            passive_ports: PortRange(DEFAULT_PASSIVE_PORTS),
            log_level: LogLevel::default(),
        }
    }
}

/// A non-empty range of TCP ports, written `"<first>-<last>"` in `config.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortRange(RangeInclusive<u16>);

impl PortRange {
    /// Returns the ports as a range, both ends included.
    pub fn to_range(&self) -> RangeInclusive<u16> {
        self.0.clone()
    }
}

impl FromStr for PortRange {
    type Err = String;

    /// Parses `"<first>-<last>"`.
    ///
    /// # Errors
    /// Returns a message when the text is not two port numbers joined by `-`,
    /// when a port is 0, or when `<first>` is greater than `<last>`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid =
            || format!("expected \"<first>-<last>\", such as \"50000-50099\", got \"{text}\"");
        let (first, last) = text.split_once('-').ok_or_else(invalid)?;
        let first: u16 = first.trim().parse().map_err(|_| invalid())?;
        let last: u16 = last.trim().parse().map_err(|_| invalid())?;
        if first == 0 || first > last {
            Err(invalid())
        } else {
            Ok(PortRange(first..=last))
        }
    }
}

impl<'de> Deserialize<'de> for PortRange {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// How verbose the server's log is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Trace,
    Debug,
    #[default]
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub fn as_slog(self) -> slog::Level {
        match self {
            LogLevel::Trace => slog::Level::Trace,
            LogLevel::Debug => slog::Level::Debug,
            LogLevel::Info => slog::Level::Info,
            LogLevel::Warn => slog::Level::Warning,
            LogLevel::Error => slog::Level::Error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    const KAFKA_TABLE: &str = "[kafka]\nbrokers = \"b:9092\"\ndefault_topic = \"t\"\n";

    fn parse(server_table: &str) -> Result<ServerConfig, toml::de::Error> {
        Config::parse(&format!("{server_table}\n{KAFKA_TABLE}")).map(|config| config.server)
    }

    #[test]
    fn server_table_is_optional_and_log_level_defaults_to_info() {
        let config = parse("").unwrap();
        assert_eq!(config.log_level, LogLevel::Info);
    }

    #[test]
    fn reads_every_log_level() {
        for (name, expected) in [
            ("trace", LogLevel::Trace),
            ("debug", LogLevel::Debug),
            ("info", LogLevel::Info),
            ("warn", LogLevel::Warn),
            ("error", LogLevel::Error),
        ] {
            let config = parse(&format!("[server]\nlog_level = \"{name}\"\n")).unwrap();
            assert_eq!(config.log_level, expected, "{name}");
        }
    }

    #[test]
    fn rejects_an_unknown_log_level() {
        let err = parse("[server]\nlog_level = \"loud\"\n").unwrap_err();
        assert!(
            err.to_string().contains("log_level") || err.to_string().contains("loud"),
            "{err}"
        );
    }

    #[test]
    fn port_defaults_to_2121() {
        assert_eq!(parse("").unwrap().port, DEFAULT_PORT);
    }

    #[test]
    fn reads_the_port() {
        assert_eq!(parse("[server]\nport = 2200\n").unwrap().port, 2200);
    }

    #[test]
    fn rejects_an_invalid_port() {
        for value in ["70000", "-1", "\"ftp\""] {
            let err = parse(&format!("[server]\nport = {value}\n")).unwrap_err();
            assert!(
                err.to_string().contains("port") || err.to_string().contains(value),
                "{value}: {err}"
            );
        }
    }

    #[test]
    fn passive_ports_default_to_50000_through_65535() {
        assert_eq!(parse("").unwrap().passive_ports.to_range(), 50000..=65535);
    }

    #[test]
    fn reads_the_passive_ports() {
        let config = parse("[server]\npassive_ports = \"50000-50099\"\n").unwrap();
        assert_eq!(config.passive_ports.to_range(), 50000..=50099);
    }

    #[test]
    fn a_single_passive_port_is_a_valid_range() {
        let config = parse("[server]\npassive_ports = \"50000-50000\"\n").unwrap();
        assert_eq!(config.passive_ports.to_range(), 50000..=50000);
    }

    #[test]
    fn rejects_an_invalid_passive_port_range() {
        for value in [
            "50099-50000",
            "0-10",
            "50000",
            "a-b",
            "50000-70000",
            "-",
            "",
        ] {
            let err = parse(&format!("[server]\npassive_ports = \"{value}\"\n")).unwrap_err();
            assert!(err.to_string().contains("<first>-<last>"), "{value}: {err}");
        }
    }

    #[test]
    fn maps_to_slog_levels() {
        assert_eq!(LogLevel::Warn.as_slog(), slog::Level::Warning);
        assert_eq!(LogLevel::Trace.as_slog(), slog::Level::Trace);
    }
}
