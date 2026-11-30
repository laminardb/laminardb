//! A stream's subject partitions: the `{{partition(n, …)}}` token its subject transform writes
//! into every subject it stores. Channel `c` of a split source reads the messages whose partition
//! token is `c`, so the channels split the stream without overlap.
//!
//! Every check fails closed. A stored subject outside the transform's destination, or a
//! destination token whose value is not one subject token, would hold messages no channel reads.

use std::num::NonZeroU32;

use async_nats::jetstream::stream;

use super::cursor::{SplitLayout, StreamIncarnation};
use crate::error::ConnectorError;

/// One token of the transform's destination.
#[derive(Debug)]
enum DestinationToken {
    Literal(String),
    /// The value of one `*` of the transform's source: `{{wildcard(k)}}` or `$k`.
    Wildcard,
    /// The rest of the subject: `>`.
    Rest,
    /// `{{partition(n, …)}}`, with its partition count.
    Partition(u32),
}

/// How a stream partitions its subjects, as a split source opened it.
#[derive(Debug)]
pub(super) struct StreamPartitions {
    /// The transform's destination as the stream declares it. A split cursor holds positions
    /// only for this destination.
    destination: String,
    tokens: Vec<DestinationToken>,
    splits: NonZeroU32,
}

impl StreamPartitions {
    /// The partitions of a stream that `splits` channels read through the configured `filters`.
    pub(super) fn of_stream(
        config: &stream::Config,
        splits: NonZeroU32,
        filters: &[String],
    ) -> Result<Self, ConnectorError> {
        let destination = partitioned_destination(config)?;
        let tokens = parse_destination(&config.name, destination)?;
        let mut counts = tokens.iter().filter_map(|token| match token {
            DestinationToken::Partition(count) => Some(*count),
            _ => None,
        });
        let count = match (counts.next(), counts.next()) {
            (Some(count), None) => count,
            (None, _) => {
                return Err(refused(
                    &config.name,
                    "its subject transform writes no {{partition(n, …)}} token",
                ));
            }
            (Some(_), Some(_)) => {
                return Err(refused(
                    &config.name,
                    "its subject transform writes more than one partition token",
                ));
            }
        };
        if count != splits.get() {
            return Err(refused(
                &config.name,
                &format!("its subject transform writes {count} partitions, not splits = {splits}"),
            ));
        }
        if config.max_consumers > 0 && i64::from(splits.get()) > i64::from(config.max_consumers) {
            return Err(refused(
                &config.name,
                &format!(
                    "max_consumers = {} is below splits = {splits}, one consumer per channel",
                    config.max_consumers
                ),
            ));
        }
        let partitions = Self {
            destination: destination.to_owned(),
            tokens,
            splits,
        };
        if let Some(uncovered) = (0..splits.get())
            .map(|channel| partitions.channel_filter(channel))
            .find(|channel| !filters.iter().any(|filter| covers(filter, channel)))
        {
            return Err(refused(
                &config.name,
                &format!(
                    "the configured subject filters {filters:?} do not cover the channel \
                     '{uncovered}'"
                ),
            ));
        }
        Ok(partitions)
    }

    pub(super) fn splits(&self) -> NonZeroU32 {
        self.splits
    }

    /// The layout of a split cursor over these partitions of `stream`.
    pub(super) fn layout<'a>(&'a self, stream: &'a StreamIncarnation) -> SplitLayout<'a> {
        SplitLayout {
            stream,
            partition_destination: &self.destination,
            splits: self.splits,
        }
    }

    /// The subject filter of channel `channel`: the destination with its partition token set.
    pub(super) fn channel_filter(&self, channel: u32) -> String {
        let tokens: Vec<String> = self
            .tokens
            .iter()
            .map(|token| match token {
                DestinationToken::Literal(literal) => literal.clone(),
                DestinationToken::Wildcard => "*".to_owned(),
                DestinationToken::Rest => ">".to_owned(),
                DestinationToken::Partition(_) => channel.to_string(),
            })
            .collect();
        tokens.join(".")
    }

    /// Refuse a stream whose layout changed since the source opened it: messages it stores from
    /// then on may carry a partition token no channel reads.
    pub(super) fn require_unchanged(&self, config: &stream::Config) -> Result<(), ConnectorError> {
        let destination = partitioned_destination(config)?;
        if destination == self.destination {
            return Ok(());
        }
        Err(refused(
            &config.name,
            &format!(
                "its subject transform now writes '{destination}', not '{}'",
                self.destination
            ),
        ))
    }
}

/// The destination of the stream's subject transform, once every message the stream stores
/// passes through it.
fn partitioned_destination(config: &stream::Config) -> Result<&str, ConnectorError> {
    if config.mirror.is_some()
        || config
            .sources
            .as_ref()
            .is_some_and(|sources| !sources.is_empty())
    {
        return Err(refused(
            &config.name,
            "it mirrors or sources another stream, whose messages bypass its subject transform",
        ));
    }
    let Some(transform) = &config.subject_transform else {
        return Err(refused(
            &config.name,
            "it has no subject transform with a {{partition(n, …)}} token",
        ));
    };
    if let Some(subject) = config
        .subjects
        .iter()
        .find(|subject| !covers(&transform.source, subject))
    {
        return Err(refused(
            &config.name,
            &format!(
                "it stores subject '{subject}' outside its transform's source '{}' without a \
                 partition token",
                transform.source
            ),
        ));
    }
    Ok(&transform.destination)
}

/// The destination's tokens. Only tokens whose value is exactly one subject token are accepted;
/// a function inside a longer token is stored literally by the server.
fn parse_destination(
    stream: &str,
    destination: &str,
) -> Result<Vec<DestinationToken>, ConnectorError> {
    let parts: Vec<&str> = destination.split('.').collect();
    let last = parts.len() - 1;
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| match *part {
            ">" if index == last => Ok(DestinationToken::Rest),
            part if part.len() > 1
                && part.starts_with('$')
                && part[1..].bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                Ok(DestinationToken::Wildcard)
            }
            part if part.starts_with("{{") && part.ends_with("}}") => {
                mapping_function(&part[2..part.len() - 2])
                    .ok_or_else(|| unsupported_token(stream, part))
            }
            part if part.is_empty() || part.contains(['*', '>', '{', '}', '$']) => {
                Err(unsupported_token(stream, part))
            }
            part => Ok(DestinationToken::Literal(part.to_owned())),
        })
        .collect()
}

/// `wildcard(k)` or `partition(n, k…)`, names in any case, spaces allowed.
fn mapping_function(body: &str) -> Option<DestinationToken> {
    let (name, arguments) = body.trim().strip_suffix(')')?.split_once('(')?;
    let arguments: Vec<&str> = arguments.split(',').map(str::trim).collect();
    match name.trim().to_ascii_lowercase().as_str() {
        "wildcard" if arguments.len() == 1 => Some(DestinationToken::Wildcard),
        "partition" if arguments.len() >= 2 => arguments[0]
            .parse::<u32>()
            .ok()
            .filter(|partitions| *partitions > 0)
            .map(DestinationToken::Partition),
        _ => None,
    }
}

/// Whether every subject `narrow` matches also matches `wide`.
fn covers(wide: &str, narrow: &str) -> bool {
    let mut wide = wide.split('.');
    let mut narrow = narrow.split('.');
    loop {
        match (wide.next(), narrow.next()) {
            (None, None) | (Some(">"), Some(_)) => return true,
            (Some(_), Some(">")) => return false,
            (Some("*"), Some(_)) => {}
            (Some(wide), Some(narrow)) if wide == narrow => {}
            _ => return false,
        }
    }
}

fn unsupported_token(stream: &str, token: &str) -> ConnectorError {
    refused(
        stream,
        &format!(
            "its subject transform writes '{token}', which may not be one subject token; only \
             literals, {{{{wildcard(k)}}}}, $k, a trailing > and one {{{{partition(n, …)}}}} are \
             read"
        ),
    )
}

fn refused(stream: &str, reason: &str) -> ConnectorError {
    ConnectorError::ConfigurationError(format!(
        "[LDB-5059] splits cannot read stream '{stream}': {reason}"
    ))
}

#[cfg(test)]
mod tests {
    use async_nats::jetstream::stream::{Source, SubjectTransform};

    use super::*;

    fn partitioned(subjects: &[&str], source: &str, destination: &str) -> stream::Config {
        stream::Config {
            name: "ORDERS".into(),
            subjects: subjects
                .iter()
                .map(|subject| (*subject).to_owned())
                .collect(),
            subject_transform: Some(SubjectTransform {
                source: source.into(),
                destination: destination.into(),
            }),
            ..stream::Config::default()
        }
    }

    fn splits(count: u32) -> NonZeroU32 {
        NonZeroU32::new(count).unwrap()
    }

    fn filters(filters: &[&str]) -> Vec<String> {
        filters.iter().map(|filter| (*filter).to_owned()).collect()
    }

    fn refusal(config: &stream::Config, count: u32, configured: &[&str]) -> String {
        StreamPartitions::of_stream(config, splits(count), &filters(configured))
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn each_channel_reads_its_partition_token() {
        let config = partitioned(
            &["orders.*"],
            "orders.*",
            "orders.{{partition(4,1)}}.{{wildcard(1)}}",
        );
        let partitions =
            StreamPartitions::of_stream(&config, splits(4), &filters(&["orders.>"])).unwrap();
        assert_eq!(partitions.channel_filter(0), "orders.0.*");
        assert_eq!(partitions.channel_filter(3), "orders.3.*");
        partitions.require_unchanged(&config).unwrap();
    }

    #[test]
    fn legacy_wildcards_names_in_any_case_and_a_trailing_rest_are_read() {
        let config = partitioned(
            &["g.eu.*.>", "g.us.*.>"],
            "g.*.*.>",
            "g.{{ Partition(2, 1, 2) }}.$1.{{WILDCARD(2)}}.>",
        );
        let partitions =
            StreamPartitions::of_stream(&config, splits(2), &filters(&["x", "g.>"])).unwrap();
        assert_eq!(partitions.channel_filter(1), "g.1.*.*.>");
    }

    #[test]
    fn a_stream_with_unpartitioned_subjects_is_refused() {
        let wider = partitioned(&["w.>"], "w.*", "w.{{partition(2,1)}}.{{wildcard(1)}}");
        assert!(refusal(&wider, 2, &["w.>"]).contains("stores subject 'w.>'"));
        let mut untransformed = wider.clone();
        untransformed.subject_transform = None;
        assert!(refusal(&untransformed, 2, &["w.>"]).contains("no subject transform"));
        let mut sourced = partitioned(&["w.*"], "w.*", "w.{{partition(2,1)}}.{{wildcard(1)}}");
        sourced.sources = Some(vec![Source {
            name: "OTHER".into(),
            ..Source::default()
        }]);
        assert!(refusal(&sourced, 2, &["w.>"]).contains("bypass"));
    }

    #[test]
    fn a_destination_token_that_may_not_be_one_subject_token_is_refused() {
        for destination in [
            "p.x{{partition(2,1)}}.{{wildcard(1)}}",
            "p.{{partition(2,1)}}.{{split(1,-)}}",
            "p.{{partition(2,1)}}.{{partition(3,1)}}",
            "p.{{wildcard(1)}}",
            "p.{{partition(0,1)}}.{{wildcard(1)}}",
            "p.>.{{partition(2,1)}}",
        ] {
            let config = partitioned(&["p.*"], "p.*", destination);
            let refusal = refusal(&config, 2, &["p.>"]);
            assert!(refusal.contains("[LDB-5059]"), "{destination}: {refusal}");
        }
    }

    #[test]
    fn a_count_consumer_limit_or_filter_that_does_not_fit_is_refused() {
        let config = partitioned(
            &["orders.*"],
            "orders.*",
            "orders.{{partition(4,1)}}.{{wildcard(1)}}",
        );
        assert!(refusal(&config, 8, &["orders.>"]).contains("writes 4 partitions"));
        assert!(
            refusal(&config, 4, &["orders.0.*"]).contains("do not cover the channel 'orders.1.*'")
        );
        StreamPartitions::of_stream(
            &config,
            splits(4),
            &filters(&["orders.0.*", "orders.1.*", "orders.2.*", "orders.3.>"]),
        )
        .unwrap();
        let mut limited = config.clone();
        limited.max_consumers = 3;
        assert!(refusal(&limited, 4, &["orders.>"]).contains("max_consumers = 3"));
    }

    #[test]
    fn a_transform_edited_after_open_is_refused() {
        let config = partitioned(
            &["orders.*"],
            "orders.*",
            "orders.{{partition(4,1)}}.{{wildcard(1)}}",
        );
        let partitions =
            StreamPartitions::of_stream(&config, splits(4), &filters(&["orders.>"])).unwrap();
        let mut edited = config.clone();
        edited.subject_transform = Some(SubjectTransform {
            source: "orders.*".into(),
            destination: "orders.{{partition(8,1)}}.{{wildcard(1)}}".into(),
        });
        let refusal = partitions
            .require_unchanged(&edited)
            .unwrap_err()
            .to_string();
        assert!(refusal.contains("now writes"), "{refusal}");
        let mut widened = config;
        widened.subjects.push("other.>".into());
        assert!(partitions.require_unchanged(&widened).is_err());
    }

    #[test]
    fn covers_matches_subject_wildcards() {
        assert!(covers("orders.>", "orders.*.*"));
        assert!(covers("orders.*.*", "orders.1.*"));
        assert!(covers("*.*", "a.b"));
        assert!(!covers("orders.*", "orders.*.*"));
        assert!(!covers("orders.*.*", "orders.>"));
        assert!(!covers("orders.1.*", "orders.*.*"));
        assert!(!covers("orders.>", "orders"));
    }
}
