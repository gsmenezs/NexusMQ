//! Stable topic ownership contract. Fixed-count topic ownership.
use crate::engine::Command;
use std::io;

const MAX_SHARDS: usize = 64;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Route {
    Shard(usize),
    Global,
}

#[derive(Clone, Copy)]
pub(crate) struct ShardRouter {
    count: usize,
}

fn stable_hash(topic: &str) -> u64 {
    topic.bytes().fold(FNV_OFFSET, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME)
    })
}

impl ShardRouter {
    pub(crate) fn new(count: usize) -> io::Result<Self> {
        if !(1..=MAX_SHARDS).contains(&count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shard count must be in 1..=64",
            ));
        }
        Ok(Self { count })
    }

    pub(crate) fn owner(&self, topic: &str) -> usize {
        if self.count == 1 {
            return 0;
        }
        (stable_hash(topic) % self.count as u64) as usize
    }

    pub(crate) fn route(&self, command: &Command) -> Route {
        match command.resource().0 {
            Some(topic) => Route::Shard(self.owner(topic)),
            None => Route::Global,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stable_hash_golden_vectors() {
        for (topic, expected) in [
            ("", 0xcbf2_9ce4_8422_2325),
            ("a", 0xaf63_dc4c_8601_ec8c),
            ("hello", 0xa430_d846_80aa_bd0b),
            ("pagamentos", 0xf91d_ba2f_c5ef_c6bc),
            ("Pagamentos", 0xcd62_3049_37ee_559c),
            ("orders.eu", 0x9f4b_b9f6_4c0c_fca4),
        ] {
            assert_eq!(stable_hash(topic), expected);
        }
    }

    #[test]
    fn shard_count_is_validated() {
        for count in [0, 65, usize::MAX] {
            assert!(ShardRouter::new(count).is_err());
        }
        for count in 1..=64 {
            assert!(ShardRouter::new(count).is_ok());
        }
    }

    #[test]
    fn ownership_is_stable_for_fixed_count() {
        for (count, expected) in [(1, 0), (3, 1), (8, 4), (64, 60)] {
            let first = ShardRouter::new(count).unwrap();
            let second = ShardRouter::new(count).unwrap();
            assert_eq!(first.owner("pagamentos"), expected);
            assert_eq!(second.owner("pagamentos"), expected);
        }
        // No lowercasing or normalization of names.
        let router = ShardRouter::new(64).unwrap();
        assert_eq!(router.owner("Pagamentos"), 28);
        assert_ne!(router.owner("pagamentos"), router.owner("Pagamentos"));
    }

    #[test]
    fn all_topic_commands_share_owner() {
        let commands = [
            json!({"op":"create_topic","topic":"pagamentos"}),
            json!({"op":"create_subscription","topic":"pagamentos","subscription":"q","mode":"queue"}),
            json!({"op":"publish","topic":"pagamentos","idempotency_key":"a","payload":{"v":1}}),
            json!({"op":"publish","topic":"pagamentos","idempotency_key":"b","payload":[2,3]}),
            json!({"op":"poll","topic":"pagamentos","subscription":"q"}),
            json!({"op":"ack","topic":"pagamentos","subscription":"q","offset":1,"receipt":2}),
            json!({"op":"nack","topic":"pagamentos","subscription":"other","offset":9,"receipt":10}),
            json!({"op":"fetch","topic":"pagamentos","subscription":"s","limit":2}),
            json!({"op":"commit","topic":"pagamentos","subscription":"s","expected":0,"next":1}),
            json!({"op":"reset_offset","topic":"pagamentos","subscription":"s","expected":1,"next":0}),
            json!({"op":"redrive","topic":"pagamentos","subscription":"q","offset":1}),
        ];
        for count in [1, 2, 3, 4, 8, 16, 64] {
            let router = ShardRouter::new(count).unwrap();
            let expected = Route::Shard(router.owner("pagamentos"));
            for value in &commands {
                let cmd: Command = serde_json::from_value(value.clone()).unwrap();
                assert_eq!(router.route(&cmd), expected);
            }
        }
    }

    #[test]
    fn global_commands_have_no_topic_owner() {
        for count in [1, 2, 8, 64] {
            let router = ShardRouter::new(count).unwrap();
            assert_eq!(router.route(&Command::Overview), Route::Global);
            assert_eq!(
                router.route(&Command::Audit { limit: Some(5) }),
                Route::Global
            );
        }
    }

    #[test]
    fn synthetic_topics_reach_every_shard() {
        for count in [1, 2, 3, 4, 8, 16, 64] {
            let router = ShardRouter::new(count).unwrap();
            let mut seen = vec![false; count];
            for i in 0..4096 {
                seen[router.owner(&format!("topic-{i}"))] = true;
            }
            assert!(seen.into_iter().all(|present| present));
        }
    }
}
