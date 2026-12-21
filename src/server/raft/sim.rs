#[cfg(test)]
mod simulation_tests {
    use std::{
        collections::{BTreeMap, HashSet},
        ops::Range,
    };

    use rand::{RngExt, SeedableRng, rngs::StdRng, seq::SliceRandom};
    use rstest::rstest;

    use crate::server::raft::{Message, NodeId, Output, Role, Term, Tick, node::Node};

    struct Cluster {
        nodes: BTreeMap<NodeId, Node>,
        in_flight: Vec<Envelope>,
        rng: StdRng,
        timer: Tick,
        msg_delay: Range<u64>,
    }

    struct Envelope {
        from: NodeId,
        to: NodeId,
        msg: Message,
        deliver_at: Tick,
    }

    impl Cluster {
        pub fn new(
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
            }
        }

        pub fn tick_all(&mut self) {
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

        pub fn deliver_due(&mut self) {
            let (mut to_send, mut remaining): (Vec<Envelope>, Vec<Envelope>) = self
                .in_flight
                .drain(..)
                .partition(|x| x.deliver_at <= self.timer);
            to_send.shuffle(&mut self.rng);
            for e in to_send {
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
    }

    const SEED: u64 = 0;

    #[rstest]
    #[case(3)]
    #[case(5)]
    // Assert that beyond an initial minimum number of ticks,
    // we elect a single leader and that leader remains stably
    // elected for the remainder of the timeline at the first term.
    fn leader_election_simple(#[case] cluster_size: u64) {
        let timeout_range = 150..300;
        let heartbeat_interval = 15;
        let msg_delay = 10..20;
        let mut cluster = Cluster::new(
            cluster_size,
            SEED,
            timeout_range,
            heartbeat_interval,
            msg_delay,
        );

        let mut timeline: Vec<Vec<(NodeId, Term)>> = Vec::new();
        for _ in 0..3000 {
            cluster.tick_all();
            cluster.deliver_due();
            let leaders = cluster.leaders();
            timeline.push(leaders);
        }

        let expected_min_ticks = 250;
        let too_many_leaders = timeline[expected_min_ticks..]
            .iter()
            .any(|t| t.len() != 1 || t.first().unwrap().1 != 1);
        assert!(!too_many_leaders);
    }
}
