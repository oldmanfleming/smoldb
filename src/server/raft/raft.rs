use std::ops::Range;

use rand::{rngs::ChaCha8Rng, RngExt, SeedableRng};
use serde::{Deserialize, Serialize};
use thiserror::Error;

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
    /// Index of highest log entry applied.
    last_applied: Index,
    /// For each server, index of highest log entry to send to that server.
    /// Only maintained by leaders.
    next_index: Option<Vec<Index>>,
    /// For each server, index of highest log entry known to be replicated on server.
    /// Only maintained by leaders.
    match_index: Option<Vec<Index>>,
    /// candidated id that received vote in current term
    voted_for: Option<NodeId>,
    /// Votes received from requested nodes during leader election
    received_votes: Vec<NodeId>,
    /// Determenistic clock used for heartbeats and elections
    timer: Tick,
    /// Used for stable and deterministic reproducability in testing
    rng: ChaCha8Rng,
    /// Testers can control the range to separate nodes from
    /// having overlapping timeouts.
    timeout_range: Range<Tick>,
    /// Deadline tick for when an election will occurr on a follower/candidate.
    election_deadline: Tick,
    /// Deadline tick for when a heartbeat will occur on a leader
    heartbeat_deadline: Tick,
    /// Must not violate raft's timing requirement (5.6).
    /// Election timeout should be an order of magnatude higher than the heartbeat interval.
    election_timeout: Tick,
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
        let election_timeout = rng.random_range(timeout_range.clone());
        Self {
            id,
            term: 0,
            role: Follower,
            peers,
            log: vec![],
            commit_term: 0,
            commit_index: 0,
            last_applied: 0,
            next_index: None,
            match_index: None,
            voted_for: None,
            received_votes: vec![],
            timer: 0,
            rng,
            timeout_range,
            election_deadline: election_timeout.clone(),
            heartbeat_deadline: 0, // not set on followers.
            election_timeout,
            heartbeat_interval,
        }
    }

    pub fn tick(&mut self) -> Vec<Output> {
        let mut results = Vec::new();
        match self.role {
            Role::Leader => {
                if self.timer >= self.heartbeat_deadline {
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::AppendEntries {
                                prev_term: self.commit_term,
                                prev_index: self.commit_index,
                                leader_commit: self.commit_index,
                                entries: vec![],
                            },
                        }))
                    }
                }
            }
            Role::Follower | Role::Candidate => {
                if self.timer >= self.election_deadline {
                    self.term += 1;
                    self.role = Role::Candidate;
                    self.received_votes.push(self.id);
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
        let result = vec![];
        let Message {
            from,
            to,
            term,
            body,
        } = msg;

        assert!(
            to == self.id,
            "msg id does not match my own id: {} {}",
            to,
            self.id
        );

        match body {
            Body::RequestVote {
                last_term,
                last_index,
            } => {
                todo!();
            }
            Body::RequestVoteResponse { result } => match (self.role, result) {
                (Role::Candidate, Ok(())) => {
                    self.received_votes.push(from);
                    if self.received_votes.len() > self.peers.len() / 2 {
                        todo!();
                    }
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

        result
    }

    pub fn propose(&mut self, cmd: Command) -> Result<(Index, Term, Vec<Output>), ProposeError> {
        todo!()
    }
}
