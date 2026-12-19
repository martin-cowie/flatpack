use serde::Deserialize;
use std::path::PathBuf;

/// FTPS settings, loaded from the optional `[ftps]` table in `config.toml`.
///
/// When the table is present, TLS is compulsory on both the control and data connections.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FtpsConfig {
    /// The PEM file holding the server's certificate chain, relative to the working directory.
    pub certificate_file: PathBuf,
    /// The PEM file holding the certificate's private key, relative to the working directory.
    pub key_file: PathBuf,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    const KAFKA_TABLE: &str = "[kafka]\nbrokers = \"b:9092\"\ndefault_topic = \"t\"\n";

    fn parse(ftps_table: &str) -> Result<Option<FtpsConfig>, toml::de::Error> {
        Config::parse(&format!("{ftps_table}\n{KAFKA_TABLE}")).map(|config| config.ftps)
    }

    #[test]
    fn ftps_table_is_optional() {
        assert_eq!(parse("").unwrap(), None);
    }

    #[test]
    fn reads_the_certificate_and_key_paths() {
        let result = parse("[ftps]\ncertificate_file = \"c.pem\"\nkey_file = \"k.pem\"\n").unwrap();
        assert_eq!(
            result,
            Some(FtpsConfig {
                certificate_file: "c.pem".into(),
                key_file: "k.pem".into(),
            })
        );
    }

    #[test]
    fn rejects_a_table_missing_either_path() {
        for (table, missing) in [
            ("[ftps]\ncertificate_file = \"c.pem\"\n", "key_file"),
            ("[ftps]\nkey_file = \"k.pem\"\n", "certificate_file"),
        ] {
            let err = parse(table).unwrap_err();
            assert!(err.to_string().contains(missing), "{err}");
        }
    }

    #[test]
    fn rejects_an_unknown_ftps_key() {
        let err = parse("[ftps]\ncertificate_file = \"c\"\nkey_file = \"k\"\nrequired = false\n")
            .unwrap_err();
        assert!(err.to_string().contains("required"), "{err}");
    }
}
