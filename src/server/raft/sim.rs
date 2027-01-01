use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng, seq::SliceRandom};
use std::{
    collections::{BTreeMap, HashSet},
    ops::Range,
};
use thiserror::Error;
use tracing::info;

use crate::{
    net::Command,
    server::raft::{
        Entry, Index, LogId, Message, NodeId, Output, ProposeError, Role, Term, Tick, node::Node,
    },
};

struct Cluster {
    nodes: BTreeMap<NodeId, Node>,
    applied: BTreeMap<NodeId, Vec<Entry>>,
    commited_term: BTreeMap<Index, Term>,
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
    #[error("failed to propose a command: {0}")]
    ProposeError(String),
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
        max_heartbeat_entries: usize,
    ) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut nodes = BTreeMap::new();
        for id in 0..n {
            let peers = (0..n).filter(|x| *x != id).collect();
            let seed = rng.random();
            let node = Node::new(
                id,
                peers,
                seed,
                timeout_range.clone(),
                heartbeat_interval,
                max_heartbeat_entries,
            );
            nodes.insert(id, node);
        }
        let mut applied = BTreeMap::new();
        for id in 0..n {
            applied.insert(id, vec![]);
        }
        Self {
            nodes,
            applied,
            commited_term: BTreeMap::new(),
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
        let mut nodes: Vec<NodeId> = self.nodes.keys().cloned().collect();
        nodes.shuffle(&mut self.rng);
        for id in nodes.into_iter() {
            let node = self.nodes.get_mut(&id).unwrap();
            let outputs = node.tick();
            for output in outputs {
                match output {
                    Output::Send(msg) => {
                        let mut envelopes = self.msg_to_envelopes(msg);
                        self.in_flight.append(&mut envelopes)
                    }
                    Output::Apply(entry) => self.apply(id, entry),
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

            let outputs = self.nodes.get_mut(&e.to).unwrap().step(e.msg);
            for output in outputs {
                match output {
                    Output::Send(msg) => {
                        let mut envelopes = self.msg_to_envelopes(msg);
                        remaining.append(&mut envelopes);
                    }
                    Output::Apply(entry) => self.apply(e.to, entry),
                    _ => info!("unsupported output type received: {:?}", output),
                }
            }
            self.check_invariants();
        }
        self.in_flight = remaining;
    }

    fn propose_any(&mut self, cmd: Command) -> Result<LogId, ClusterError> {
        let mut nodes: Vec<NodeId> = self.nodes.keys().cloned().collect();
        nodes.shuffle(&mut self.rng);

        for id in nodes {
            match self.propose(id, cmd.clone()) {
                Err(_) => continue,
                Ok(log_id) => return Ok(log_id),
            };
        }

        Err(ClusterError::ProposeError(format!(
            "failed to find a leader: {}",
            self.timer
        )))
    }

    fn propose(&mut self, id: NodeId, cmd: Command) -> Result<LogId, ClusterError> {
        let node = self.nodes.get_mut(&id).unwrap();
        match node.propose(cmd.clone()) {
            Err(ProposeError::NotLeader) => Err(ClusterError::ProposeError(format!(
                "sent proposed command to node that was not leader: {} {:?}",
                node.id, cmd
            ))),
            Ok((log_id, outputs)) => {
                for output in outputs {
                    match output {
                        Output::Send(msg) => {
                            let mut envelopes = self.msg_to_envelopes(msg);
                            self.in_flight.append(&mut envelopes)
                        }
                        Output::Apply(entry) => self.apply(id, entry),
                        _ => todo!(),
                    }
                }
                self.check_invariants();
                Ok(log_id)
            }
        }
    }

    fn msg_to_envelopes(&mut self, msg: Message) -> Vec<Envelope> {
        let mut instances = 1;
        if self.rng.random_bool(self.duplicate_probability) {
            info!("duplicating msg: {:?}", msg);
            instances += 1;
        }
        let mut envelopes = vec![];
        for _ in 0..instances {
            envelopes.push(Envelope {
                from: msg.from,
                to: msg.to,
                msg: msg.clone(),
                deliver_at: self.timer + self.rng.random_range(self.msg_delay.clone()),
            })
        }
        envelopes
    }

    fn apply(&mut self, id: NodeId, entry: Entry) {
        let term = self.nodes.get(&id).unwrap().term;
        self.commited_term.entry(entry.index).or_insert(term);
        self.applied.get_mut(&id).unwrap().push(entry)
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

        // Invariant: When two nodes agree on a given term at their highest index,
        // every log entry must match between their logs for all lower indexes.
        let nodes: Vec<_> = self.nodes.values().collect();
        for (i, a) in nodes.iter().enumerate() {
            for b in nodes[i + 1..].iter() {
                let tail = a.log.last_index().min(b.log.last_index());
                for index in (1..=tail).rev() {
                    let a_term = a.log.term_at(index);
                    let b_term = b.log.term_at(index);
                    if a_term == b_term {
                        let a_entries = a.log.entries(1, index as usize);
                        let b_entries = b.log.entries(1, index as usize);
                        assert_eq!(
                            a_entries, b_entries,
                            "log mismatch for same term between {} and {}",
                            a.id, b.id
                        );
                        break;
                    }
                }
            }
        }

        // Invariant: Indexes of applied entries must always be monotonicaly increasing
        // without gaps.
        for (node, applied) in self.applied.iter() {
            for (idx, entry) in applied.iter().enumerate() {
                assert_eq!(
                    idx + 1,
                    entry.index as usize,
                    "applied entries mismatch for node {}",
                    node
                );
            }
        }

        // Invariant: all node's applied entries must agree
        let (max_node, max_applied) = self.applied.iter().max_by_key(|(_, v)| v.len()).unwrap();
        for (node, applied) in self.applied.iter() {
            let common_applied = &max_applied[..applied.len()];
            assert_eq!(
                common_applied,
                &applied[..],
                "applied mismatch for node {} against max node {}",
                node,
                max_node
            );
        }

        // Inviariant check: All leaders for their given term, must have all applied
        // entries less-than or equal to that term.
        for leader in self.nodes.values().filter(|n| n.role == Role::Leader) {
            // Note: creation term != commited term (a stale leader from a term between creation
            // and commit doesn't violate leader completeness).
            let required: Vec<_> = max_applied
                .iter()
                .take_while(|e| self.commited_term[&e.index] <= leader.term)
                .collect();
            let leader_entries = leader.log.entries(1, required.len());
            assert_eq!(
                required,
                leader_entries.iter().collect::<Vec<&Entry>>(),
                "leader {} is missing max applied entries from {}",
                leader.id,
                max_node
            );
        }
    }

    /// Tick the cluster until a predicate is reached, otherwise fail.
    fn tick_until<F>(&mut self, max_ticks: u64, predicate: F) -> Result<(), ClusterError>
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
    fn assert_until<F>(&mut self, max_ticks: u64, predicate: F) -> Result<(), ClusterError>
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

    fn random_command(&mut self) -> Command {
        let key = self.rng.random::<u64>().to_string();
        Command::Remove { key }
    }
}

// TODO:
// 1) isolate more than one follower in a 5 node cluster
#[cfg(test)]
mod simulation_tests {
    use std::panic;

    use super::*;

    const CLUSTER_SIZES: &[u64] = &[3, 4, 5];
    const SEEDS: Range<u64> = 0..1000;
    const TIMEOUT_RANGE: Range<u64> = 150..300;
    const HEARTBEAT_INTERVAL: u64 = 15;
    const MSG_DELAY: Range<u64> = 10..20;
    const MAX_HEARTBEAT_ENTRIES: usize = 1000;
    const UNSTABLE_DROP_PROBABILITY: f64 = 0.2;
    const UNSTABLE_DUPLICATE_PROBABILITY: f64 = 0.2;
    const STABLE_DROP_PROBABILITY: f64 = 0.0;
    const STABLE_DUPLICATE_PROBABILITY: f64 = 1.0;

    // --- Assertion values ---
    const MARGIN: u64 = 30;
    // Allows some room for several split-votes to occur.
    const STABLE_INITIAL_ELECTION: u64 = 3 * TIMEOUT_RANGE.end;
    // How long we expect an invariant to hold across a long time horizon
    // under stable message delivery
    const STABLE_STABILITY_HORIZON: u64 = 3 * TIMEOUT_RANGE.end;
    // How long we anticipate it to take to elect
    // a new leader when partitioning occurs.
    // Allows for several split-votes to occur.
    const STABLE_PARTITION_ELECTION: u64 = 5 * (TIMEOUT_RANGE.end + MSG_DELAY.end);
    // How long we anticipate it to take for an old
    // leader to step-down when a partition is removed.
    const STABLE_HEAL_STEPDOWN: u64 = 2 * (HEARTBEAT_INTERVAL + MSG_DELAY.end);
    // We can not make as tight-of assumptions in the unstable scenarios
    // due to messsages being dropped.
    const STABLE_REPLICATION: u64 = MSG_DELAY.end * 2;
    const UNSTABLE_INITIAL_ELECTION: u64 = 4000;
    const UNSTABLE_PARTITION_ELECTION: u64 = 4000;
    const UNSTABLE_HEAL_CONVERGE: u64 = 4000;
    const UNSTABLE_ISOLATED_CANDIDATE: u64 = TIMEOUT_RANGE.end + MARGIN;

    #[test]
    // Without drop probability, and with full duplicate probability,
    // we expect that beyond an initial minimum number of ticks,
    // we elect a single leader and that leader remains stably elected
    // for the remainder of the timeline at it's initially elected term.
    fn stable_leader_election() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                STABLE_DROP_PROBABILITY,
                STABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            // Check that a leader is elected within bounded number of ticks.
            cluster
                .tick_until(STABLE_INITIAL_ELECTION, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();

            let (leader, initial_term) = *cluster.leaders().first().unwrap();

            // Check that the leader initially elected remains elected for a long time horizon.
            cluster
                .assert_until(STABLE_STABILITY_HORIZON, |cluster| {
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
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                UNSTABLE_DROP_PROBABILITY,
                UNSTABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            // Check that a leader is elected within bounded number of ticks
            cluster
                .tick_until(UNSTABLE_INITIAL_ELECTION, |cluster| {
                    !cluster.leaders().is_empty()
                })
                .unwrap();
        });
    }

    #[test]
    fn stable_partition_leader_and_heal() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                STABLE_DROP_PROBABILITY,
                STABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            cluster
                .tick_until(STABLE_INITIAL_ELECTION, |cluster| {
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
                .tick_until(STABLE_PARTITION_ELECTION, |cluster| {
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
                .tick_until(STABLE_HEAL_STEPDOWN, |cluster| {
                    cluster.leaders().len() == 1
                        && cluster.leaders().iter().any(|l| l.1 >= new_term)
                })
                .unwrap();

            // In the stable scenario, we can expect that the old leader does not itself,
            // become a new leader when it rejoins the group.
            let (final_leader, final_leader_term) = *cluster.leaders().first().unwrap();
            assert!(final_leader != first_leader);
            let old_leader = cluster.nodes.get(&first_leader).unwrap();
            assert!(old_leader.role == Role::Follower);
            assert!(old_leader.term == final_leader_term);

            cluster
                .assert_until(STABLE_STABILITY_HORIZON, |cluster| {
                    cluster.leaders().len() == 1
                        && cluster.leaders().first().unwrap().0 == final_leader
                        && cluster.leaders().first().unwrap().1 == final_leader_term
                })
                .unwrap();
        });
    }

    #[test]
    fn unstable_partition_leader_and_heal() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                UNSTABLE_DROP_PROBABILITY,
                UNSTABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            cluster
                .tick_until(UNSTABLE_INITIAL_ELECTION, |cluster| {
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
                .tick_until(UNSTABLE_PARTITION_ELECTION, |cluster| {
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
                .tick_until(UNSTABLE_HEAL_CONVERGE, |cluster| {
                    cluster.leaders().len() == 1
                        && cluster.leaders().iter().any(|l| l.1 >= new_term)
                })
                .unwrap();
        });
    }

    #[test]
    fn unstable_partition_follower_and_heal() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                UNSTABLE_DROP_PROBABILITY,
                UNSTABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            cluster
                .tick_until(UNSTABLE_INITIAL_ELECTION, |cluster| {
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
                .tick_until(UNSTABLE_ISOLATED_CANDIDATE, |cluster| {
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
                .tick_until(UNSTABLE_HEAL_CONVERGE, |cluster| {
                    cluster.leaders().len() == 1 && cluster.candidates().is_empty()
                })
                .unwrap();
        });
    }

    #[test]
    // We expect that under failure conditions (e.g, partitioning/healing,
    // message drops/duplication, etc.) that every proposed command that gets
    // commited eventually appears in every node's applied sequence once the network
    // heals.
    fn unstable_replication() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                UNSTABLE_DROP_PROBABILITY,
                UNSTABLE_DUPLICATE_PROBABILITY,
                MAX_HEARTBEAT_ENTRIES,
            );

            let mut partitioned = false;
            for _ in 0..1000 {
                cluster.tick_all();
                cluster.deliver_due();
                if cluster.rng.random_bool(0.05) {
                    let cmd = cluster.random_command();
                    let _ = cluster.propose_any(cmd);
                }
                if cluster.rng.random_bool(0.01) {
                    if partitioned {
                        cluster.heal();
                    } else {
                        let mut nodes: Vec<NodeId> = cluster.nodes.keys().copied().collect();
                        nodes.shuffle(&mut cluster.rng);
                        let (partitioned, healthy) =
                            nodes.iter().partition(|_| cluster.rng.random_bool(0.5));
                        cluster.partition(vec![partitioned, healthy]);
                    }
                    partitioned = !partitioned;
                }
            }

            let max_applied = cluster
                .applied
                .values()
                .max_by_key(|a| a.len())
                .unwrap()
                .len();
            cluster.heal();
            cluster
                .tick_until(UNSTABLE_HEAL_CONVERGE, |cluster| {
                    if cluster.leaders().len() != 1 {
                        return false;
                    }
                    let leader = cluster
                        .nodes
                        .values()
                        .find(|n| n.role == Role::Leader)
                        .unwrap();
                    // consider that the cluster could apply no-op commands to drive
                    // committing. We only assert that the last applied is _greater_ than
                    // or equal to the max that was captured prior to the healing phase.
                    cluster
                        .applied
                        .iter()
                        .all(|(_, applied)| applied.len() as u64 == leader.log.last_index())
                        && cluster
                            .nodes
                            .values()
                            .all(|n| n.last_applied_index >= max_applied as u64)
                })
                .unwrap();
        });
    }

    #[test]
    fn unstable_partition_follower_catchup() {
        run_test_matrix(CLUSTER_SIZES, SEEDS, |size, seed| {
            // We use a smaller max to minimize the large number of proposals we need
            // to send to test the boundaries of the values.
            let max_heartbeat_entries = 100;
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                HEARTBEAT_INTERVAL,
                MSG_DELAY,
                UNSTABLE_DROP_PROBABILITY,
                UNSTABLE_DUPLICATE_PROBABILITY,
                max_heartbeat_entries,
            );

            cluster
                .tick_until(UNSTABLE_INITIAL_ELECTION, |cluster| {
                    cluster.leaders().len() == 1
                })
                .unwrap();

            // Isolate a random follower
            let mut followers: Vec<_> = cluster
                .nodes
                .values()
                .filter(|n| n.role == Role::Follower)
                .map(|n| n.id)
                .collect();
            followers.shuffle(&mut cluster.rng);
            let follower = followers.first().unwrap();
            let (majority, isolated) = cluster.nodes.keys().partition(|id| *id != follower);
            cluster.partition(vec![majority, isolated]);

            let mut proposed = 0;
            // range end should be higher than max heartbeat entries to ensure we exercise chunking boundaries
            let target: usize = cluster.rng.random_range(0..max_heartbeat_entries * 2);
            while proposed < target {
                cluster.tick_all();
                cluster.deliver_due();
                let cmd = cluster.random_command();
                if cluster.propose_any(cmd).is_ok() {
                    proposed += 1;
                }
            }

            let max_applied = cluster
                .applied
                .values()
                .max_by_key(|a| a.len())
                .unwrap()
                .len();

            cluster.heal();

            // Tick until the isolated follower has applied all the entries it missed during
            // partititoning.
            cluster
                .tick_until(UNSTABLE_HEAL_CONVERGE, |cluster| {
                    cluster.applied.get(follower).unwrap().len() >= max_applied
                })
                .unwrap();
        });
    }

    #[test]
    // This test is specifically to address the problem presented in figure 8 of the raft
    // paper. An entry can not be safely commited by the leader of a given term, until the leader
    // has commited at least one entry for it's current term.
    // NOTE: if the key inviariant check in node.rs is removed, this test will fail:
    // ```
    // self.commit_index && self.log.term_at(majority) == Some(self.term)
    // ```
    fn stable_old_term_entries_not_commited_until_leader_term_entry_commit() {
        let cluster_sizes = &[5]; // The scenario specifically occurs in a 5-node cluster
        run_test_matrix(cluster_sizes, SEEDS, |size, seed| {
            // The values for this test are specifically set
            // to have finer-grained control over the behaviour
            // of the nodes to match the figure 8 scenarios.
            // For example: max heart beat entries is set to 1 and msg delay is significantly lower
            // than heartbeat_interval to ensure that we can catch s1 in step c
            // before it has sent it's no-op entry to more than one other node.
            let max_heartbeat_entries = 1;
            let heartbeat_interval = 15;
            let msg_delay = 1..2;
            let duplicate_probability = 0.0;
            let drop_probability = 0.0;
            let mut cluster = Cluster::new(
                size,
                seed,
                TIMEOUT_RANGE,
                heartbeat_interval,
                msg_delay,
                drop_probability,
                duplicate_probability,
                max_heartbeat_entries,
            );

            cluster
                .tick_until(STABLE_INITIAL_ELECTION, |cluster| {
                    // We need to wait for the first leader to apply a no-op entry at index one (step a).
                    cluster.leaders().len() == 1 && cluster.applied.values().all(|a| !a.is_empty())
                })
                .unwrap();

            let s1 = cluster
                .nodes
                .values()
                .find(|n| n.role == Role::Leader)
                .unwrap()
                .id;
            let s2 = cluster.nodes.values().find(|n| n.id != s1).unwrap().id;
            let others: Vec<NodeId> = cluster
                .nodes
                .values()
                .filter(|n| n.id != s1 && n.id != s2)
                .map(|n| n.id)
                .collect();

            cluster.partition(vec![vec![s1, s2], others.clone()]);

            let c1 = cluster.random_command();
            let l1 = cluster.propose(s1, c1).unwrap(); // index 2 of step a

            // wait until the first entry is replicated in the minority partition
            cluster
                .tick_until(STABLE_REPLICATION, |cluster| {
                    cluster.nodes.get(&s2).unwrap().log.last_index() == l1.index
                })
                .unwrap();

            // Wait until s5 is elected in the majority partition
            cluster
                .tick_until(STABLE_PARTITION_ELECTION, |cluster| {
                    cluster.leaders().iter().any(|(id, _)| others.contains(id))
                })
                .unwrap();

            // We can now detemrine who is s3/s4/s5
            let (s5, s5_term) = *cluster
                .leaders()
                .iter()
                .find(|(id, _)| others.contains(id))
                .unwrap();
            let mut remaining = others.iter().filter(|n| **n != s5);
            let s3 = *remaining.next().unwrap();
            let s4 = *remaining.next().unwrap();

            // We immediatly partition before s5 can send a no-op entry
            cluster.partition(vec![vec![s1, s2, s3], vec![s4], vec![s5]]);

            // Only s1 or s2 can become leaer (not s3), because s3 does not have i1.
            cluster
                .tick_until(STABLE_PARTITION_ELECTION, |cluster| {
                    cluster
                        .leaders()
                        .iter()
                        .any(|(id, term)| (*id == s1 || *id == s2) && *term > s5_term)
                })
                .unwrap();

            let (new_leader, new_term) = *cluster
                .leaders()
                .iter()
                .find(|(id, term)| (*id == s1 || *id == s2) && *term > s5_term)
                .unwrap();
            let other = if new_leader == s1 { s2 } else { s1 };

            // Because max heartbeat entries is 1, we can safely assume that when
            // l1 gets replicated to s3, any index beyond l1 (i.e., no-op from new leader)
            // has not yet been replicated to it. This is because it should reject the first
            // attempt by the new leader with log behind, and the new leader should send exactly l1.
            cluster
                .tick_until(STABLE_REPLICATION * 2, |cluster| {
                    *cluster
                        .nodes
                        .get(&new_leader)
                        .unwrap()
                        .match_index
                        .get(&s3)
                        .unwrap()
                        >= l1.index
                })
                .unwrap();
            // This is the exact figure-8 moment: a majority of {s1, s2, s3} holds l1, yet
            // the new_leader must not commit it yet, because l1.term < new_term
            assert!(cluster.nodes.get(&new_leader).unwrap().commit_index < l1.index);

            cluster.partition(vec![vec![new_leader, other], vec![s3, s4, s5]]);

            // Tick until the new leader is elected and commits a new no-op entry
            cluster
                .tick_until(STABLE_PARTITION_ELECTION, |cluster| {
                    cluster
                        .leaders()
                        .iter()
                        .any(|(id, term)| (*id == s3 || *id == s4 || *id == s5) && *term > new_term)
                        && cluster.nodes.get(&s5).unwrap().commit_index >= l1.index
                })
                .unwrap();

            cluster.heal();

            cluster
                .tick_until(STABLE_STABILITY_HORIZON, |cluster| {
                    if cluster.leaders().len() != 1 {
                        return false;
                    }
                    let leader = cluster
                        .nodes
                        .values()
                        .find(|n| n.role == Role::Leader)
                        .unwrap();
                    // The s5_term check at the l1 index is the final proof that
                    // c1 was overwritten.
                    cluster
                        .applied
                        .values()
                        .all(|a| a.len() as u64 == leader.log.last_index())
                        && cluster
                            .nodes
                            .values()
                            .all(|n| n.log.term_at(l1.index).unwrap() == s5_term)
                })
                .unwrap();
        });
    }

    /// Run the given test across multiple cluster sizes and seeds.
    /// Capture panics and wraps them in context of the specific test matrix
    fn run_test_matrix<F>(sizes: &[u64], seeds: Range<u64>, test: F)
    where
        F: Fn(u64, u64) + panic::RefUnwindSafe,
    {
        for size in sizes.iter() {
            for seed in seeds.clone() {
                let result = panic::catch_unwind(|| {
                    test(*size, seed);
                });
                if let Err(e) = result {
                    let cause = e
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| e.downcast_ref::<&'static str>().map(|s| s.to_string()))
                        .unwrap_or_else(|| "non-string panic".to_string());
                    panic!(
                        "test failed with size: {}, seed: {}, cause: {}",
                        size, seed, cause
                    );
                }
            }
        }
    }
}
