use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng, seq::SliceRandom};
use std::{
    collections::{BTreeMap, HashSet},
    ops::Range,
};
use thiserror::Error;
use tracing::info;

use crate::server::raft::{Message, NodeId, Output, Role, Term, Tick, node::Node};

struct Cluster {
    nodes: BTreeMap<NodeId, Node>,
    in_flight: Vec<Envelope>,
    rng: ChaCha8Rng,
    timer: Tick,
    msg_delay: Range<u64>,
    drop_probability: f64,
    duplicate_probability: f64,
    partitions: Option<Vec<Vec<NodeId>>>,
}

#[derive(Debug)]
struct Envelope {
    from: NodeId,
    to: NodeId,
    msg: Message,
    deliver_at: Tick,
}

#[derive(Debug, Error)]
enum ClusterError {
    #[error("assertion failed: {0}")]
    AssertionFailure(String),
    #[error("matrix failure at seed: {0} size: {1} cause: {2}")]
    MatrixFailure(u64, u64, String),
}

impl Cluster {
    fn new(
        n: u64,
        seed: u64,
        timeout_range: Range<u64>,
        heartbeat_interval: u64,
        msg_delay: Range<u64>,
        drop_probability: f64,
        duplicate_probability: f64,
    ) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut nodes = BTreeMap::new();
        for id in 0..n {
            let peers = (0..n).filter(|x| *x != id).collect();
            let seed = rng.random();
            let node = Node::new(id, peers, seed, timeout_range.clone(), heartbeat_interval);
            nodes.insert(id, node);
        }
        Self {
            nodes,
            in_flight: vec![],
            rng,
            timer: 0,
            msg_delay,
            drop_probability,
            duplicate_probability,
            partitions: None,
        }
    }

    fn tick_all(&mut self) {
        let mut nodes: Vec<&mut Node> = self.nodes.values_mut().collect();
        nodes.shuffle(&mut self.rng);
        for node in nodes {
            let outputs = node.tick();
            for output in outputs {
                match output {
                    Output::Send(msg) => self.in_flight.push(Envelope {
                        from: msg.from,
                        to: msg.to,
                        msg,
                        deliver_at: self.timer + self.rng.random_range(self.msg_delay.clone()),
                    }),
                    _ => todo!(),
                }
            }
        }
        // Checking once at the end of ticking all nodes is fine,
        // because ticking on it's own doesn't cause nodes to communicate
        // with each other. In deliver_due bellow, we check on each message
        // delivery.
        self.check_invariants();
        self.timer += 1;
    }

    fn deliver_due(&mut self) {
        let (mut to_send, mut remaining): (Vec<Envelope>, Vec<Envelope>) = self
            .in_flight
            .drain(..)
            .partition(|x| x.deliver_at <= self.timer);
        to_send.shuffle(&mut self.rng);
        for e in to_send {
            // check that if the sender is in a given partition, that the
            // receiver is also in that partition.
            if let Some(partitions) = &self.partitions
                && let Some(from_partition) = partitions.iter().find(|p| p.contains(&e.from))
                && !from_partition.contains(&e.to)
            {
                info!("skipping msg for partitioned nodes: {:?}", e);
                continue;
            }
            if self.rng.random_bool(self.drop_probability) {
                info!("dropping msg: {:?}", e);
                continue;
            }

            let node = self
                .nodes
                .get_mut(&e.to)
                .expect("node produced unexpected destination");
            let outputs = node.step(e.msg);
            for output in outputs {
                match output {
                    Output::Send(msg) => remaining.push(Envelope {
                        from: msg.from,
                        to: msg.to,
                        msg,
                        deliver_at: self.timer + self.rng.random_range(self.msg_delay.clone()),
                    }),
                    _ => todo!(),
                }
            }
            self.check_invariants();
        }
        self.in_flight = remaining;
    }

    fn partition(&mut self, partitions: Vec<Vec<NodeId>>) {
        self.partitions = Some(partitions);
    }

    fn heal(&mut self) {
        self.partitions = None;
    }

    fn check_invariants(&self) {
        // Invariant: check that there is never more than one node claiming to be
        // a leader for a given term.
        let leaders = self.leaders();
        let mut seen = HashSet::new();
        assert!(
            !leaders.iter().any(|l| !seen.insert(l.1)),
            "more than one leader found for the same term {:?} at {}",
            leaders,
            self.timer
        );
    }

    /// Tick the cluster until a predicate is reached, otherwise fail.
    fn tick_until<F>(&mut self, max_ticks: usize, predicate: F) -> Result<(), ClusterError>
    where
        F: Fn(&Cluster) -> bool,
    {
        for _ in 0..max_ticks {
            self.tick_all();
            self.deliver_due();
            if predicate(self) {
                return Ok(());
            }
        }
        Err(ClusterError::AssertionFailure(format!(
            "reached max ticks without predicate resolving: {}",
            max_ticks
        )))
    }

    /// Tick the cluster the provided number of ticks, asserting the predicate holds each time.
    /// Failes if the predicate is ever not true.
    fn assert_until<F>(&mut self, max_ticks: usize, predicate: F) -> Result<(), ClusterError>
    where
        F: Fn(&Cluster) -> bool,
    {
        for tick in 0..max_ticks {
            self.tick_all();
            self.deliver_due();
            if !predicate(self) {
                return Err(ClusterError::AssertionFailure(format!(
                    "predicate failed at tick: {}",
                    tick,
                )));
            }
        }
        Ok(())
    }

    fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.values().map(|n| n.id).collect()
    }

    fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .values()
            .filter(|n| n.role == Role::Leader)
            .map(|n| (n.id, n.term))
            .collect()
    }

    fn followers(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .values()
            .filter(|n| n.role == Role::Follower)
            .map(|n| (n.id, n.term))
            .collect()
    }

    fn candidates(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .values()
            .filter(|n| n.role == Role::Candidate)
            .map(|n| (n.id, n.term))
            .collect()
    }
}

// TODO:
// 1) stable leader isolation test
// 2) isolate more than one follower in a 5 node cluster
// 3) implement duplication
#[cfg(test)]
mod simulation_tests {
    use std::panic;

    use super::*;

    const CLUSTER_SIZES: &[u64] = &[3, 4, 5];
    const SEEDS: Range<u64> = 0..1000;
    const TIMEOUT_RANGE: Range<u64> = 150..300;
    const HEARTBEAT_INTERVAL: u64 = 15;
    const MSG_DELAY: Range<u64> = 10..20;
    const DROP_PROBABILITY: f64 = 0.2;
    const DUPLICATE_PROBABILITY: f64 = 0.2;
    const EXPECTED_UNSTABLE_ELECTION_TICKS: usize = 5000;
    const EXPECTED_STABLE_ELECTION_TICKS: usize = 2500;

    #[test]
    // Without drop probability, we expect that beyond an initial
    // minimum number of ticks, we elect a single leader and that
    // leader remains stably elected for the remainder of the
    // timeline at the first term.
    fn stable_leader_election() {
        run_test_matrix(|size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                0.0,
                0.0,
            );

            // Check that a leader is elected within bounded number of ticks.
            cluster
                .tick_until(EXPECTED_STABLE_ELECTION_TICKS, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();

            let (leader, initial_term) = *cluster.leaders().first().unwrap();

            // Check that the leader initially elected remains elected for a long time horizon.
            cluster
                .assert_until(5000, |cluster| {
                    cluster.leaders().len() == 1
                        && cluster.leaders().first().unwrap().0 == leader
                        && cluster.leaders().first().unwrap().1 == initial_term
                })
                .unwrap();
        });
    }

    #[test]
    // With drop probability, we can only expect that a leader
    // is elected _at some point_ within a bounded number of ticks,
    // but not necessarily that they remain a leader beyond that,
    // and not necessarily that the leader is elected in the first term.
    fn unstable_leader_election() {
        run_test_matrix(|size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                DROP_PROBABILITY,
                DUPLICATE_PROBABILITY,
            );

            // Check that a leader is elected within bounded number of ticks
            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();
        });
    }

    #[test]
    fn unstable_partition_leader_and_heal() {
        run_test_matrix(|size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                DROP_PROBABILITY,
                DUPLICATE_PROBABILITY,
            );

            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();

            let (first_leader, first_term) = *cluster
                .leaders()
                .iter()
                .max_by(|a, b| a.1.cmp(&b.1))
                .unwrap();
            let others = cluster
                .node_ids()
                .into_iter()
                .filter(|n| *n != first_leader)
                .collect();

            cluster.partition(vec![vec![first_leader], others]);

            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    cluster.leaders().iter().any(|l| l.1 > first_term)
                })
                .unwrap();

            // We expect a new leader to be elected that is not the first leader,
            // (who has been partitioned). We expect the new leader to have a higher term
            // than the partitioned leader.
            let (new_leader, new_term) = *cluster
                .leaders()
                .iter()
                .max_by(|a, b| a.1.cmp(&b.1))
                .unwrap();
            assert!(new_leader != first_leader);
            assert!(new_term > first_term);

            // We expect the first leader to remain leader at it's current term
            // while partitioned.
            let old_leader = cluster.nodes.get(&first_leader).unwrap();
            assert!(old_leader.role == Role::Leader);
            assert!(old_leader.term == first_term);

            cluster.heal();

            // After removing the partitioning, we expect the older, partitioned leader to rejoin
            // the cluster at the higher term.
            // Subtly, this encompasses asserting that the first leader rejoins the cluster as a follower,
            // since we are asserting that there is only a single leader at a higher term.
            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    cluster.leaders().len() == 1
                        && cluster.leaders().iter().any(|l| l.1 >= new_term)
                })
                .unwrap();
        });
    }

    #[test]
    fn partition_follower_and_heal() {
        run_test_matrix(|size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                DROP_PROBABILITY,
                DUPLICATE_PROBABILITY,
            );

            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();

            // isolate the first follower
            let (isolated_id, isolated_term) = *cluster.followers().first().unwrap();

            let others = cluster
                .node_ids()
                .into_iter()
                .filter(|n| *n != isolated_id)
                .collect();

            cluster.partition(vec![vec![isolated_id], others]);

            // Isolated follower should become an unelected candidate
            // with a term higher than the leaders, as it can not receive
            // a majority of votes within it's isolated partition.
            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    let candidate = cluster.nodes.get(&isolated_id).unwrap();
                    candidate.role == Role::Candidate && candidate.term > isolated_term
                })
                .unwrap();

            cluster.heal();

            // We expect the isolated follower-now-candidate to re-join the
            // cluster; When it joins, it's term may not be higher, as the
            // non-isolated cluster could have independantly elected a new
            // leader with a higher term itself. We simply assert that the
            // cluster can converge on a single leader
            cluster
                .tick_until(EXPECTED_UNSTABLE_ELECTION_TICKS, |cluster| {
                    cluster.leaders().len() == 1 && cluster.candidates().is_empty()
                })
                .unwrap();
        });
    }

    /// Run the given test across multiple cluster sizes and seeds
    fn run_test_matrix<F>(test: F)
    where
        F: Fn(u64, u64) + panic::RefUnwindSafe,
    {
        for size in CLUSTER_SIZES {
            for seed in SEEDS.clone() {
                let result = panic::catch_unwind(|| {
                    test(*size, seed);
                });
                if let Err(e) = result {
                    panic!(
                        "test failed with size: {}, seed: {}, cause: {:?}",
                        size, seed, e
                    );
                }
            }
        }
    }
}
