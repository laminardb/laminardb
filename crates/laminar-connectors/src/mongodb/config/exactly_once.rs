//! Sink options that apply only to exactly-once delivery.

use crate::config::ConnectorConfig;
use crate::connector::staged_output::{validate_epoch_max_bytes, DEFAULT_EPOCH_MAX_BYTES};
use crate::connector::DeliveryGuarantee;
use crate::error::ConnectorError;

pub(crate) const DEFAULT_COMMIT_COLLECTION: &str = "laminardb_commits";
pub(super) const OPTIONS: [&str; 2] = ["commit.collection", "epoch.max.bytes"];

/// How an exactly-once `MongoDB` sink stages and records its commits.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactlyOnceConfig {
    /// Collection of the target database that records each sink's last published checkpoint. The
    /// sink creates it when it is missing.
    pub commit_collection: String,

    /// Most output one node holds for one checkpoint, in bytes of BSON with 128 bytes per write.
    pub epoch_max_bytes: usize,
}

impl Default for ExactlyOnceConfig {
    fn default() -> Self {
        Self {
            commit_collection: DEFAULT_COMMIT_COLLECTION.into(),
            epoch_max_bytes: DEFAULT_EPOCH_MAX_BYTES,
        }
    }
}

impl ExactlyOnceConfig {
    /// The options of a sink whose pipeline delivers exactly-once, `None` for a weaker guarantee.
    pub(super) fn from_config(config: &ConnectorConfig) -> Result<Option<Self>, ConnectorError> {
        let delivery = config
            .get_parsed::<DeliveryGuarantee>("delivery.guarantee")?
            .unwrap_or_default();
        if delivery != DeliveryGuarantee::ExactlyOnce {
            if let Some(option) = OPTIONS.iter().find(|key| config.get(key).is_some()) {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB sink property '{option}' is used only with exactly-once delivery"
                )));
            }
            return Ok(None);
        }
        let mut options = Self::default();
        if let Some(name) = config.get("commit.collection") {
            options.commit_collection = name.to_string();
        }
        if let Some(bytes) = config.get_parsed::<usize>("epoch.max.bytes")? {
            options.epoch_max_bytes = bytes;
        }
        Ok(Some(options))
    }

    pub(super) fn validate(&self, target_collection: &str) -> Result<(), ConnectorError> {
        crate::config::require_non_empty(&self.commit_collection, "commit.collection")?;
        if self.commit_collection == target_collection {
            return Err(ConnectorError::ConfigurationError(
                "commit.collection must differ from the target collection".into(),
            ));
        }
        validate_epoch_max_bytes(self.epoch_max_bytes)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ConnectorConfig;
    use crate::mongodb::MongoDbSinkConfig;

    fn parse(options: &[(&str, &str)]) -> Result<MongoDbSinkConfig, String> {
        let mut config = ConnectorConfig::new("mongodb-sink");
        for (key, value) in [
            ("connection.uri", "mongodb://localhost:27017"),
            ("database", "app"),
            ("collection", "out"),
        ]
        .iter()
        .chain(options)
        {
            config.set(*key, *value);
        }
        MongoDbSinkConfig::from_config(&config).map_err(|error| error.to_string())
    }

    #[test]
    fn the_options_need_exactly_once_delivery() {
        assert_eq!(parse(&[]).unwrap().exactly_once, None);
        for option in [
            ("commit.collection", "commits"),
            ("epoch.max.bytes", "1048576"),
        ] {
            for delivery in [None, Some(("delivery.guarantee", "at-least-once"))] {
                let options: Vec<_> = delivery.into_iter().chain([option]).collect();
                let refused = parse(&options).unwrap_err();
                assert!(refused.contains(option.0), "{refused}");
            }
        }
    }

    #[test]
    fn exactly_once_options_have_defaults_and_bounds() {
        const EXACT: (&str, &str) = ("delivery.guarantee", "exactly-once");
        let defaults = parse(&[EXACT]).unwrap().exactly_once.unwrap();
        assert_eq!(defaults.commit_collection, "laminardb_commits");
        assert_eq!(defaults.epoch_max_bytes, 64 * 1024 * 1024);
        let set = [
            EXACT,
            ("commit.collection", "commits"),
            ("epoch.max.bytes", "1048576"),
        ];
        let set = parse(&set).unwrap().exactly_once.unwrap();
        assert_eq!(set.commit_collection, "commits");
        assert_eq!(set.epoch_max_bytes, 1_048_576);

        for (option, reason) in [
            (("commit.collection", "out"), "must differ"),
            (("commit.collection", ""), "commit.collection"),
            (("epoch.max.bytes", "0"), "epoch.max.bytes"),
            (("epoch.max.bytes", "268435457"), "epoch.max.bytes"),
            (("timeseries.time_field", "ts"), "time series"),
        ] {
            let refused = parse(&[EXACT, option]).unwrap_err();
            assert!(refused.contains(reason), "{refused}");
        }
    }
}
