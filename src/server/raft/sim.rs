use std::{
    collections::{BTreeMap, HashSet},
    ops::Range,
};

use rand::{RngExt, SeedableRng, rngs::StdRng, seq::SliceRandom};
use tracing::info;

use crate::server::raft::{Message, NodeId, Output, Role, Term, Tick, node::Node};

struct Cluster {
    nodes: BTreeMap<NodeId, Node>,
    in_flight: Vec<Envelope>,
    rng: StdRng,
    timer: Tick,
    msg_delay: Range<u64>,
    partitions: Option<Vec<Vec<NodeId>>>,
}

#[derive(Debug)]
struct Envelope {
    from: NodeId,
    to: NodeId,
    msg: Message,
    deliver_at: Tick,
}

impl Cluster {
    fn new(
        n: u64,
        seed: u64,
        timeout_range: Range<u64>,
        heartbeat_interval: u64,
        msg_delay: Range<u64>,
    ) -> Self {
        let rng = StdRng::seed_from_u64(seed);
        let mut nodes = BTreeMap::new();
        for id in 0..n {
            let peers = (0..n).filter(|x| *x != id).collect();
            let node = Node::new(
                id,
                peers,
                seed + id,
                timeout_range.clone(),
                heartbeat_interval,
            );
            nodes.insert(id, node);
        }
        Self {
            nodes,
            in_flight: vec![],
            rng,
            timer: 0,
            msg_delay,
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

    fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .values()
            .filter(|n| n.role == Role::Leader)
            .map(|n| (n.id, n.term))
            .collect()
    }

    fn followers(&self) -> Vec<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.role == Role::Follower)
            .map(|n| n.id)
            .collect()
    }
}

#[cfg(test)]
mod simulation_tests {
    use super::*;
    use rstest::rstest;

    const SEED: u64 = 0;
    const TIMEOUT_RANGE: Range<u64> = 150..300;
    const HEARTBEAT_INTERVAL: u64 = 15;
    const MSG_DELAY: Range<u64> = 10..20;
    const EXPECTED_MIN_ELECTION_TICKS: usize = 250;
    const EXPECTED_REELECTION_TICKS: usize = 500;

    #[rstest]
    #[case(3)]
    #[case(5)]
    fn leader_election_simple(#[case] cluster_size: u64) {
        let mut cluster = Cluster::new(
            cluster_size,
            SEED,
            TIMEOUT_RANGE,
            HEARTBEAT_INTERVAL,
            MSG_DELAY,
        );

        let mut timeline: Vec<Vec<(NodeId, Term)>> = Vec::new();
        for _ in 0..3000 {
            cluster.tick_all();
            cluster.deliver_due();
            let leaders = cluster.leaders();
            timeline.push(leaders);
        }

        // We expect that beyond an initial minimum number of ticks,
        // we elect a single leader and that leader remains stably
        // elected for the remainder of the timeline at the first term.
        let too_many_leaders = timeline[EXPECTED_MIN_ELECTION_TICKS..]
            .iter()
            .any(|t| t.len() != 1 || t.first().unwrap().1 != 1);
        assert!(!too_many_leaders);
    }

    #[rstest]
    #[case(3)]
    #[case(5)]
    fn partition_and_heal(#[case] cluster_size: u64) {
        let mut cluster = Cluster::new(
            cluster_size,
            SEED,
            TIMEOUT_RANGE,
            HEARTBEAT_INTERVAL,
            MSG_DELAY,
        );

        for _ in 0..EXPECTED_MIN_ELECTION_TICKS {
            cluster.tick_all();
            cluster.deliver_due();
        }
        let leaders = cluster.leaders();
        assert!(leaders.len() == 1);
        let (first_leader, first_term) = leaders.first().unwrap();
        assert!(*first_term == 1);

        let followers = cluster.followers();
        assert!(followers.len() as u64 + 1 == cluster_size);

        cluster.partition(vec![vec![*first_leader], followers]);

        for _ in 0..EXPECTED_REELECTION_TICKS {
            cluster.tick_all();
            cluster.deliver_due();
        }

        // We expect a new leader to be elected at the new term
        // and the partitioned leader to remain leader for it's
        // old term.
        let leaders = cluster.leaders();
        assert!(leaders.len() == 2);
        assert!(
            leaders
                .iter()
                .any(|(id, term)| id == first_leader && *term == 1)
        );
        assert!(
            leaders
                .iter()
                .any(|(id, term)| id != first_leader && *term == 2)
        );

        cluster.heal();

        for _ in 0..250 {
            cluster.tick_all();
            cluster.deliver_due();
        }

        // We expect the old leader to re-join the cluster as a follower
        // of the higher-term leader, once it begins receiving heartbeats.
        let leaders = cluster.leaders();
        assert!(leaders.len() == 1);
        let (leader, term) = leaders.first().unwrap();
        assert!(leader != first_leader);
        assert!(*term == 2);
        assert!(cluster.followers().iter().any(|id| id == first_leader));
    }
}
