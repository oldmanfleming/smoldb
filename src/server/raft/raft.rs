use std::{array::from_fn, collections::HashSet, fmt::{Debug, Display}, ops::Range};

use rand::{rngs::ChaCha8Rng, RngExt, SeedableRng};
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
            Self::Leader => "Leader"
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
    peers: Vec<NodeId>,
    log: Vec<Entry>,
    /// Term of the highest log entry known to be commited.
    commit_term: Term,
    /// Index of highest log entry known to be committed.
    commit_index: Index,
    /// Term of highest log entry applied.
    last_applied_term: Term,
    /// Index of highest log entry applied.
    last_applied_index: Index,
    /// For each server, index of highest log entry to send to that server.
    /// Only maintained by leaders.
    next_index: Option<Vec<Index>>,
    /// For each server, index of highest log entry known to be replicated on server.
    /// Only maintained by leaders.
    match_index: Option<Vec<Index>>,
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
        peers: Vec<NodeId>,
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
            commit_term: 0,
            commit_index: 0,
            last_applied_term: 0,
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
                    self.heartbeat_deadline = self.timer + self.heartbeat_interval;
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::AppendEntries {
                                prev_term: self.last_applied_term,
                                prev_index: self.last_applied_index,
                                leader_commit: self.commit_index,
                                entries: vec![],
                            },
                        }))
                    }
                }
                // TODO: Do we check next indexes of followers against last applied indexes here and send missing entries?
                // TODO: Do we commit anything that can be commited here?
            }
            Role::Follower | Role::Candidate => {
                if self.timer >= self.election_deadline {
                    info!("beginning election for term {} at commit {} {}", self.term + 1, self.commit_term, self.commit_index);
                    self.term += 1;
                    self.role = Role::Candidate;
                    self.received_votes = HashSet::from([self.id]);
                    self.voted_for = None;
                    self.election_deadline = self.timer + self.rng.random_range(self.timeout_range.clone());
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::RequestVote {
                                last_term: self.commit_term,
                                last_index: self.commit_index,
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
            term,
            body,
        } = msg;

        let span = info_span!("step", id = %self.id, from_id = %msg.from);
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
                last_term,
                last_index,
            } => {
                if term < self.term {
                   info!("received vote request from candidate with lower term {}", term);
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
                if let Some(voted_for) = self.voted_for && voted_for != from {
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
                if last_term < self.last_applied_term || last_index < self.last_applied_index {
                    info!("received vote request, but candidate log is behind. Candidate: {} {} Receiver: {} {}", last_term, last_index, self.commit_term, self.commit_index);
                    outputs.push(Output::Send(Message {
                        from: self.id,
                        to: from,
                        term: self.term,
                        body: Body::RequestVoteResponse {
                            result: Err(VoteReject::LogBehind { last_index: self.commit_index }),
                        },
                    }));
                    // TODO: Do we send catchup entries to followers here?
                    return outputs;
                }
                self.term = term;
                outputs.push(Output::Send(Message {
                    from: self.id,
                    to: from,
                    term: self.term,
                    body: Body::RequestVoteResponse { result: Ok(()) },
                }))
            }
            Body::RequestVoteResponse { result } => match (self.role, result) {
                (Role::Candidate, Ok(())) => {
                    if term != self.term {
                        info!(
                            "received vote, but term is not consistent with my term: {} {}",
                            self.term, term
                        );
                        return outputs;
                    }
                    self.received_votes.insert(from);
                    if self.received_votes.len() > self.peers.len() / 2 {
                        self.role = Role::Leader;
                        self.heartbeat_deadline = self.timer; // if we become leader, we should try to heartbeat as quickly as possible.
                    }
                    todo!(); // ???
                }
                (Role::Candidate, Err(e)) => {
                    todo!();
                }
                (_, _) => {
                    todo!(); // do nothing?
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

    pub fn propose(&mut self, cmd: Command) -> Result<(Index, Term, Vec<Output>), ProposeError> {
        todo!()
    }
}
