use std::{
    array::from_fn,
    collections::{HashMap, HashSet},
    fmt::{Debug, Display},
    ops::Range,
};

use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{info, info_span};

use crate::{
    net::Command,
    server::raft::Role::{Candidate, Follower},
};

pub type NodeId = u64;
pub type Term = u64;
pub type Index = u64;
pub type Tick = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Leader,
    Candidate,
}

impl Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::Follower => "Follower",
            Self::Candidate => "Candidate",
            Self::Leader => "Leader",
        };
        write!(f, "{text}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub index: Index,
    pub command: Command,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term,
    pub body: Body,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Body {
    RequestVote {
        last_term: Term,
        last_index: Index,
    },
    RequestVoteResponse {
        result: Result<(), VoteReject>,
    },
    AppendEntries {
        prev_term: Term,
        prev_index: Index,
        leader_commit: Index,
        entries: Vec<Entry>,
    },
    AppendEntriesResponse {
        result: Result<Index, AppendReject>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum VoteReject {
    StaleTerm,
    LogBehind {
        // the last index of the last term
        last_index: Index,
    },
    AlreadyVoted,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum AppendReject {
    StaleTerm,
    LogBehind {
        // the last index of the last term
        last_index: Index,
    },
    ConflictingEntry {
        // the term of the conflicting entry
        // and the _first_ index of that term
        term: Term,
        first_index: Index,
    },
}

pub enum Output {
    Send(Message),
    Persist,
    Apply(Entry),
}

#[derive(Error, Debug, Serialize, Deserialize)]
pub enum ProposeError {
    #[error("The node is not the leader")]
    NotLeader,
}

pub struct RaftNode {
    id: NodeId,
    term: Term,
    role: Role,
    peers: HashSet<NodeId>,
    log: Vec<Entry>,
    /// Term of the highest log entry known to be commited.
    commit_index: Index,
    /// Index of highest log entry applied (and committed).
    last_applied_index: Index,
    /// Index of highest log entry to send to that node.
    /// Only maintained by leaders.
    next_index: Option<HashMap<NodeId, Index>>,
    /// Index of highest log entry known to be replicated on node.
    /// Only maintained by leaders.
    match_index: Option<HashMap<NodeId, Index>>,
    /// candidated id that received vote in current term
    voted_for: Option<NodeId>,
    /// Votes received from requested nodes during leader election
    received_votes: HashSet<NodeId>,
    /// Determenistic clock used for heartbeats and elections
    timer: Tick,
    /// Used for stable and deterministic reproducability in testing
    rng: ChaCha8Rng,
    /// Testers can control the range to separate nodes from
    /// having overlapping timeouts.
    /// Must not violate raft's timing requirement (5.6).
    /// Election timeout should be an order of magnatude higher than the heartbeat interval.
    timeout_range: Range<Tick>,
    /// Deadline tick for when an election will occurr on a follower/candidate.
    election_deadline: Tick,
    /// Deadline tick for when a heartbeat will occur on a leader
    heartbeat_deadline: Tick,
    /// Must not violate raft's timing requirement (5.6).
    /// Heartbeat interval should be an order of magnatude lower than the election timeout.
    heartbeat_interval: Tick,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: HashSet<NodeId>,
        seed: [u8; 32],
        timeout_range: Range<Tick>,
        heartbeat_interval: Tick,
    ) -> Self {
        let mut rng = ChaCha8Rng::from_seed(seed);
        let election_deadline = rng.random_range(timeout_range.clone());
        Self {
            id,
            term: 0,
            role: Follower,
            peers,
            log: vec![],
            commit_index: 0,
            last_applied_index: 0,
            next_index: None,
            match_index: None,
            voted_for: None,
            received_votes: HashSet::new(),
            timer: 0,
            rng,
            timeout_range,
            election_deadline,
            heartbeat_deadline: 0, // not set on followers.
            heartbeat_interval,
        }
    }

    pub fn tick(&mut self) -> Vec<Output> {
        let span = info_span!("tick", id = %self.id, term = %self.term, role = %self.role);
        let _guard = span.enter();

        let mut results = Vec::new();
        match self.role {
            Role::Leader => {
                if self.timer >= self.heartbeat_deadline {
                    let (prev_term, prev_index) = self.get_last_log_info();
                    info!("sending heartbeat at log {} {}", prev_term, prev_index);
                    self.heartbeat_deadline = self.timer + self.heartbeat_interval;
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::AppendEntries {
                                prev_term,
                                prev_index,
                                leader_commit: self.commit_index,
                                entries: vec![],
                            },
                        }))
                    }
                }
                // TODO: Catchup
                // - Do we check next indexes of followers against last applied indexes here and send missing entries?
                // TODO: Committing
                // - Do we check if anything can be commited here?
                // - Do followers always consider appends as commited?
            }
            Role::Follower | Role::Candidate => {
                if self.timer >= self.election_deadline {
                    let (last_term, last_index) = self.get_last_log_info();
                    info!(
                        "beginning election for term {} at log {} {}",
                        self.term + 1,
                        last_term,
                        last_index
                    );
                    self.term += 1;
                    self.role = Role::Candidate;
                    self.received_votes = HashSet::from([self.id]);
                    self.voted_for = None;
                    self.election_deadline =
                        self.timer + self.rng.random_range(self.timeout_range.clone());
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::RequestVote {
                                last_term,
                                last_index,
                            },
                        }))
                    }
                }
            }
        }
        self.timer += 1;
        results
    }

    pub fn step(&mut self, msg: Message) -> Vec<Output> {
        let Message {
            from,
            to,
            term: sender_term,
            body,
        } = msg;

        let span = info_span!("step", id = %self.id, role = %self.role, sender_id = %msg.from, term = %self.term, sender_term = %sender_term);
        let _guard = span.enter();

        assert!(
            to == self.id,
            "unexpected routing error: {} {}",
            to,
            self.id
        );

        let mut outputs = vec![];
        match body {
            Body::RequestVote {
                last_term: sender_last_term,
                last_index: sender_last_index,
            } => {
                if sender_term < self.term {
                    info!(
                        "received vote request from candidate with lower term {}",
                        sender_term
                    );
                    outputs.push(Output::Send(Message {
                        from: self.id,
                        to: from,
                        term: self.term,
                        body: Body::RequestVoteResponse {
                            result: Err(VoteReject::StaleTerm),
                        },
                    }));
                    return outputs;
                }
                if let Some(voted_for) = self.voted_for
                    && voted_for != from
                {
                    info!(
                        "received vote request for candidate {}, but already voted for candidate {}",
                        from, voted_for
                    );
                    outputs.push(Output::Send(Message {
                        from: self.id,
                        to: from,
                        term: self.term,
                        body: Body::RequestVoteResponse {
                            result: Err(VoteReject::AlreadyVoted),
                        },
                    }));
                    return outputs;
                }
                let (recvr_last_term, recvr_last_index) = self.get_last_log_info();
                if sender_last_term < recvr_last_term || sender_last_index < recvr_last_index {
                    info!(
                        "received vote request, but candidate log is behind. Candidate: {} {} Receiver: {} {}",
                        sender_last_term, sender_last_index, recvr_last_term, recvr_last_index
                    );
                    outputs.push(Output::Send(Message {
                        from: self.id,
                        to: from,
                        term: self.term,
                        body: Body::RequestVoteResponse {
                            result: Err(VoteReject::LogBehind {
                                last_index: self.commit_index,
                            }),
                        },
                    }));
                    // TODO: Do we send catchup entries to followers here?
                    return outputs;
                }
                self.term = sender_term;
                outputs.push(Output::Send(Message {
                    from: self.id,
                    to: from,
                    term: self.term,
                    body: Body::RequestVoteResponse { result: Ok(()) },
                }))
            }
            Body::RequestVoteResponse { result } => match (self.role, result) {
                (Role::Candidate, Ok(())) => {
                    if sender_term != self.term {
                        info!(
                            "received vote, but term is not consistent with my term: {} {}",
                            self.term, sender_term
                        );
                        return outputs;
                    }

                    info!("vote request granted");
                    self.received_votes.insert(from);

                    if self.received_votes.len() <= self.peers.len() / 2 {
                        info!(
                            "not enough votes to become leader {} / {}",
                            self.received_votes.len(),
                            self.peers.len()
                        );
                        return outputs;
                    }

                    info!(
                        "received enough votes to become leader {} / {}",
                        self.received_votes.len(),
                        self.peers.len()
                    );
                    self.role = Role::Leader;
                    self.heartbeat_deadline = self.timer; // heartbeat immediatly on next tick (or should we just heartbeat here?)
                }
                (Role::Candidate, Err(e)) => {
                    info!("vote request was rejected: {:?}", e);
                }
                (_, r) => {
                    info!("received vote response, but was not candidate: {:?}", r);
                }
            },
            Body::AppendEntries {
                prev_term,
                prev_index,
                leader_commit,
                entries,
            } => {
                todo!();
            }
            Body::AppendEntriesResponse { result } => {
                todo!();
            }
        }

        outputs
    }

    fn get_last_log_info(&mut self) -> (Term, Index) {
        let last_log_entry = self.log.last();
        let last_term = last_log_entry.map(|x| x.term).unwrap_or(0);
        let last_index = last_log_entry.map(|x| x.index).unwrap_or(0);
        (last_term, last_index)
    }

    pub fn propose(&mut self, cmd: Command) -> Result<(Index, Term, Vec<Output>), ProposeError> {
        todo!()
    }
}
