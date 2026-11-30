use std::collections::HashMap;

use async_nats::jetstream::stream::{self, RetentionPolicy};

use std::num::NonZeroU32;
use std::time::Duration;

use time::OffsetDateTime;

use async_nats::jetstream::consumer::{self, DeliverPolicy as NatsDeliverPolicy};

use super::cursor::{SplitLayout, StreamIncarnation};
use super::reader::start_policy;
use super::*;
use crate::config::ConnectorConfig;
use crate::connector::split_ownership::split_input_channels;

fn incarnation() -> StreamIncarnation {
    StreamIncarnation {
        name: "ORDERS".into(),
        created_unix_nanos: 1_795_000_000_123_456_789,
    }
}

fn state(first_sequence: u64, last_sequence: u64) -> StreamState {
    StreamState {
        incarnation: incarnation(),
        first_sequence,
        last_sequence,
        replicated_max_age: None,
    }
}

fn replay_config(extra: &[(&str, &str)]) -> NatsSourceConfig {
    let mut properties: HashMap<String, String> = [
        ("servers", "nats://localhost:4222"),
        ("stream", "ORDERS"),
        ("subject", "orders.>"),
        ("consumer.mode", "replay"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    for (key, value) in extra {
        properties.insert((*key).to_owned(), (*value).to_owned());
    }
    NatsSourceConfig::from_config(&ConnectorConfig::with_properties("nats", properties)).unwrap()
}

#[test]
fn cursor_round_trips_both_positions() {
    for position in [ReplayPosition::Retained, ReplayPosition::Next(42)] {
        let cursor = ReplayCursor {
            stream: incarnation(),
            position,
        };
        let checkpoint = cursor.to_checkpoint();
        assert_eq!(
            checkpoint.input_channels(),
            Some(&[b"ORDERS@1795000000123456789".to_vec()][..])
        );
        assert_eq!(ReplayCursor::from_checkpoint(&checkpoint).unwrap(), cursor);
    }
}

#[test]
fn cursor_without_one_position_is_refused() {
    let checkpoint = ReplayCursor {
        stream: incarnation(),
        position: ReplayPosition::Next(7),
    }
    .to_checkpoint();

    let mut zero = checkpoint.clone();
    zero.set_offset("next_sequence", "0");
    assert!(ReplayCursor::from_checkpoint(&zero).is_err());

    let mut both = checkpoint;
    both.set_offset("start", "retained");
    assert!(ReplayCursor::from_checkpoint(&both).is_err());

    assert!(ReplayCursor::from_checkpoint(&SourceCheckpoint::new()).is_err());
}

const DESTINATION: &str = "orders.{{partition(3,1)}}.{{wildcard(1)}}";

fn split_layout(stream: &StreamIncarnation, splits: u32) -> SplitLayout<'_> {
    SplitLayout {
        stream,
        partition_destination: DESTINATION,
        splits: NonZeroU32::new(splits).unwrap(),
    }
}

/// A cursor over every channel, as one node or a merged cluster cut holds it.
fn split_cursor(positions: &[ReplayPosition]) -> (SourceCheckpoint, Vec<Vec<u8>>) {
    let stream = incarnation();
    let splits = u32::try_from(positions.len()).unwrap();
    let channels = split_input_channels("orders", NonZeroU32::new(splits).unwrap()).unwrap();
    let owned: std::collections::BTreeMap<u32, ReplayPosition> =
        (0..).zip(positions.iter().copied()).collect();
    let mut checkpoint = split_layout(&stream, splits).checkpoint(&owned);
    checkpoint.set_input_channels(channels.clone()).unwrap();
    (checkpoint, channels)
}

#[test]
fn split_cursor_round_trips_every_channel() {
    let positions = [
        ReplayPosition::Retained,
        ReplayPosition::Next(4),
        ReplayPosition::Next(19),
    ];
    let (checkpoint, channels) = split_cursor(&positions);
    let stream = incarnation();
    assert_eq!(
        split_layout(&stream, 3)
            .positions(&checkpoint, &channels)
            .unwrap(),
        positions
    );
}

#[test]
fn a_cursor_across_adding_removing_or_changing_splits_is_refused() {
    let (split, channels) = split_cursor(&[ReplayPosition::Next(4); 3]);
    let stream = incarnation();
    let error = ReplayCursor::from_checkpoint(&split)
        .unwrap_err()
        .to_string();
    assert!(error.contains("written with splits"), "{error}");

    let unsplit = ReplayCursor {
        stream: incarnation(),
        position: ReplayPosition::Next(4),
    }
    .to_checkpoint();
    let error = split_layout(&stream, 3)
        .positions(&unsplit, &channels)
        .unwrap_err()
        .to_string();
    assert!(error.contains("has no splits"), "{error}");

    let four = split_input_channels("orders", NonZeroU32::new(4).unwrap()).unwrap();
    let error = split_layout(&stream, 4)
        .positions(&split, &four)
        .unwrap_err()
        .to_string();
    assert!(error.contains("has 3 splits"), "{error}");
}

#[test]
fn a_split_cursor_of_another_layout_or_incarnation_is_refused() {
    let (checkpoint, channels) = split_cursor(&[ReplayPosition::Next(4); 3]);
    let recreated = StreamIncarnation {
        created_unix_nanos: 7,
        ..incarnation()
    };
    assert!(split_layout(&recreated, 3)
        .positions(&checkpoint, &channels)
        .unwrap_err()
        .to_string()
        .contains("deleted and recreated"));

    let stream = incarnation();
    let repartitioned = SplitLayout {
        partition_destination: "orders.{{partition(3,1)}}.x.{{wildcard(1)}}",
        ..split_layout(&stream, 3)
    };
    assert!(repartitioned
        .positions(&checkpoint, &channels)
        .unwrap_err()
        .to_string()
        .contains("subject transform changed"));

    let mut partial = checkpoint.clone();
    partial.set_input_channels(channels[..2].to_vec()).unwrap();
    assert!(split_layout(&stream, 3)
        .positions(&partial, &channels)
        .is_err());

    let mut stray = checkpoint;
    stray.set_offset("next_sequence", "4");
    assert!(split_layout(&stream, 3)
        .positions(&stray, &channels)
        .is_err());
}

#[test]
fn position_moves_past_reads_and_never_back() {
    assert_eq!(ReplayPosition::Retained.past(9), ReplayPosition::Next(10));
    assert_eq!(ReplayPosition::Next(5).past(9), ReplayPosition::Next(10));
    assert_eq!(ReplayPosition::Next(12).past(9), ReplayPosition::Next(12));
}

#[test]
fn only_sequences_below_the_position_were_read() {
    assert!(ReplayPosition::Next(10).has_passed(9));
    assert!(!ReplayPosition::Next(10).has_passed(10));
    assert!(!ReplayPosition::Retained.has_passed(1));
}

#[test]
fn row_positions_order_by_stream_sequence() {
    let positions = SourceRowPositions::of_sequences(b"ORDERS@1", &[3, 256, 70_000]).unwrap();
    assert_eq!(positions.partition().value(2), b"ORDERS@1");
    assert!(positions.order_key().value(0) < positions.order_key().value(1));
    assert!(positions.order_key().value(1) < positions.order_key().value(2));
    assert_eq!(positions.sub_offset().values(), &[0, 0, 0]);
}

#[test]
fn retention_past_the_position_is_refused_and_a_retained_start_is_not() {
    let trimmed = state(6, 10);
    assert!(trimmed.require_retained(ReplayPosition::Next(6)).is_ok());
    assert!(trimmed.require_retained(ReplayPosition::Next(11)).is_ok());
    let error = trimmed
        .require_retained(ReplayPosition::Next(2))
        .unwrap_err()
        .to_string();
    assert!(error.contains("starts at sequence 6"), "{error}");
    assert!(trimmed.require_retained(ReplayPosition::Retained).is_ok());
    assert!(state(0, 0)
        .require_retained(ReplayPosition::Next(1))
        .is_ok());
}

#[test]
fn a_fetch_may_lose_to_retention_only_what_it_delivered() {
    let trimmed = state(12, 20);
    // Delivered 10 and 11 one after another before retention removed them.
    assert!(trimmed
        .require_fetch_retained(ReplayPosition::Next(10), [10, 11, 12])
        .is_ok());
    // 10 was removed before the fetch delivered it.
    assert!(trimmed
        .require_fetch_retained(ReplayPosition::Next(10), [11, 12])
        .is_err());
    // Nothing delivered from 10 up to the new head.
    assert!(trimmed
        .require_fetch_retained(ReplayPosition::Next(10), [10])
        .is_err());
    assert!(trimmed
        .require_fetch_retained(ReplayPosition::Retained, [])
        .is_ok());
    // A consumer that started below the position delivered 8 and 9 again before 10 and 11.
    assert!(trimmed
        .require_fetch_retained(ReplayPosition::Next(10), [8, 9, 10, 11])
        .is_ok());
}

#[test]
fn a_replicated_max_age_stream_refuses_a_fetch_near_the_age_limit() {
    let at = |seconds| OffsetDateTime::from_unix_timestamp(seconds).unwrap();
    let max_age = Some(Duration::from_secs(60));
    let aged = StreamState {
        replicated_max_age: max_age,
        ..state(5, 20)
    };
    // 45 s old: 15 s from expiry, more than the margin.
    assert!(aged
        .require_clear_of_age_limit(10, at(100), at(145))
        .is_ok());
    // 55 s old: within 10 s of expiry, so a server whose clock runs ahead may have removed it.
    let error = aged
        .require_clear_of_age_limit(10, at(100), at(155))
        .unwrap_err()
        .to_string();
    assert!(error.contains("sequence 10"), "{error}");
    // One replica, or no max_age: the leader is the only server, or nothing expires by age.
    assert!(state(5, 20)
        .require_clear_of_age_limit(10, at(100), at(155))
        .is_ok());

    // A lookup is needed once the last message read is within twice the margin of expiry, or
    // nothing was read.
    assert!(!history::may_near_age_limit(
        max_age,
        Some(at(100)),
        at(139)
    ));
    assert!(history::may_near_age_limit(max_age, Some(at(100)), at(141)));
    assert!(history::may_near_age_limit(max_age, None, at(100)));
    assert!(!history::may_near_age_limit(None, None, at(100)));
}

#[test]
fn a_recreated_or_other_stream_is_refused() {
    let recreated = StreamState {
        incarnation: StreamIncarnation {
            created_unix_nanos: incarnation().created_unix_nanos + 1,
            ..incarnation()
        },
        ..state(1, 1)
    };
    let error = recreated
        .incarnation
        .require(&incarnation())
        .unwrap_err()
        .to_string();
    assert!(error.contains("recreated"), "{error}");
    let other = StreamIncarnation {
        name: "TRADES".into(),
        ..incarnation()
    };
    let error = state(1, 1)
        .incarnation
        .require(&other)
        .unwrap_err()
        .to_string();
    assert!(error.contains("another stream"), "{error}");
    assert!(state(1, 1).incarnation.require(&incarnation()).is_ok());
}

#[test]
fn streams_that_remove_unread_messages_are_refused() {
    let limits = stream::Config {
        name: "ORDERS".into(),
        retention: RetentionPolicy::Limits,
        max_messages_per_subject: -1,
        ..Default::default()
    };
    assert!(history::admit_settings(&limits).is_ok());
    for refused in [
        stream::Config {
            retention: RetentionPolicy::Interest,
            ..limits.clone()
        },
        stream::Config {
            retention: RetentionPolicy::WorkQueue,
            ..limits.clone()
        },
        stream::Config {
            max_messages_per_subject: 1,
            ..limits.clone()
        },
        stream::Config {
            allow_rollup: true,
            ..limits.clone()
        },
        stream::Config {
            allow_message_ttl: true,
            ..limits.clone()
        },
        stream::Config {
            num_replicas: 3,
            max_age: Duration::from_secs(20),
            ..limits.clone()
        },
    ] {
        let error = history::admit_settings(&refused).unwrap_err().to_string();
        assert!(error.contains("LDB-5049"), "{error}");
    }
    // One replica, or a max_age with room clear of the servers' clocks.
    for admitted in [
        stream::Config {
            max_age: Duration::from_secs(20),
            ..limits.clone()
        },
        stream::Config {
            num_replicas: 3,
            max_age: Duration::from_secs(21),
            ..limits.clone()
        },
    ] {
        assert!(history::admit_settings(&admitted).is_ok());
    }
}

#[test]
fn sealed_start_resolves_from_stream_state_alone() {
    let state = state(6, 10);
    // `all` seals the first sequence, so installation refuses it once retention passes it.
    assert_eq!(
        sealed_position(&replay_config(&[]), &state).unwrap(),
        ReplayPosition::Next(6)
    );
    assert_eq!(
        sealed_position(&replay_config(&[]), &self::state(0, 0)).unwrap(),
        ReplayPosition::Next(1)
    );
    assert_eq!(
        sealed_position(&replay_config(&[("deliver.policy", "new")]), &state).unwrap(),
        ReplayPosition::Next(11)
    );
    assert_eq!(
        sealed_position(
            &replay_config(&[
                ("deliver.policy", "by_start_sequence"),
                ("start.sequence", "8"),
            ]),
            &state
        )
        .unwrap(),
        ReplayPosition::Next(8)
    );
    let error = sealed_position(
        &replay_config(&[
            ("deliver.policy", "by_start_time"),
            ("start.time", "2026-11-28T00:00:00Z"),
        ]),
        &state,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("LDB-5057"), "{error}");
    // On a stream with replicas and max_age the first sequence may already be gone from some
    // servers.
    let aged = StreamState {
        replicated_max_age: Some(Duration::from_secs(60)),
        ..state
    };
    let error = sealed_position(&replay_config(&[]), &aged)
        .unwrap_err()
        .to_string();
    assert!(error.contains("max_age"), "{error}");
}

#[test]
fn consumer_is_ephemeral_without_acks_and_starts_at_the_position() {
    let filters = vec!["orders.>".to_owned()];
    let now = OffsetDateTime::from_unix_timestamp(1_000).unwrap();
    let config = consumer_config(&filters, start_policy(ReplayPosition::Next(17), None, now));
    assert_eq!(config.durable_name, None);
    assert_eq!(config.name, None);
    assert_eq!(config.ack_policy, consumer::AckPolicy::None);
    assert_eq!(config.filter_subjects, filters);
    assert!(matches!(
        config.deliver_policy,
        NatsDeliverPolicy::ByStartSequence { start_sequence: 17 }
    ));
    assert!(matches!(
        start_policy(ReplayPosition::Retained, None, now),
        NatsDeliverPolicy::All
    ));
    // On a stream with replicas and max_age, a start that has read nothing skips the messages
    // within twice the clock margin of expiry.
    let start = start_policy(ReplayPosition::Retained, Some(Duration::from_secs(60)), now);
    assert!(
        matches!(start, NatsDeliverPolicy::ByStartTime { start_time } if start_time.unix_timestamp() == 960),
        "{start:?}"
    );
    assert!(matches!(
        start_policy(ReplayPosition::Next(17), Some(Duration::from_secs(60)), now),
        NatsDeliverPolicy::ByStartSequence { start_sequence: 17 }
    ));
}
