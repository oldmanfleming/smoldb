use std::{
    collections::{HashMap, HashSet},
    fmt::{Debug, Display},
    ops::Range,
};

use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{info, instrument};

use crate::net::Command;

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
        last_id: Option<LogId>,
    },
    RequestVoteResponse {
        result: Result<(), VoteReject>,
    },
    AppendEntries {
        previous_id: Option<LogId>,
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

pub struct Node {
    id: NodeId,
    term: Term,
    role: Role,
    peers: HashSet<NodeId>,
    log: Log,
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

impl Node {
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
            role: Role::Follower,
            peers,
            log: Log::new(),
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

    #[instrument(skip_all, fields(id = self.id, role = %self.role, term = self.term))]
    pub fn tick(&mut self) -> Vec<Output> {
        let mut results = Vec::new();
        match self.role {
            Role::Leader => {
                if self.timer >= self.heartbeat_deadline {
                    let previous_id = self.log.last_id();
                    info!("sending heartbeat at log {:?}", previous_id);
                    self.heartbeat_deadline = self.timer + self.heartbeat_interval;
                    for peer in self.peers.iter() {
                        results.push(Output::Send(Message {
                            from: self.id,
                            to: *peer,
                            term: self.term,
                            body: Body::AppendEntries {
                                previous_id,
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
                    let last_id = self.log.last_id();
                    info!(
                        "beginning election for term {} at log {:?}",
                        self.term + 1,
                        last_id,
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
                            body: Body::RequestVote { last_id },
                        }))
                    }
                }
            }
        }
        self.timer += 1;
        results
    }

    #[instrument(skip_all, fields(id = self.id, role = %self.role, term = self.term, sender_id = msg.from, sender_term = msg.term))]
    pub fn step(&mut self, msg: Message) -> Vec<Output> {
        let Message {
            from: sender_id,
            to,
            term: sender_term,
            body,
        } = msg;

        assert!(
            to == self.id,
            "unexpected routing error: {} {}",
            to,
            self.id
        );

        let mut outputs = vec![];
        match body {
            Body::RequestVote {
                last_id: sender_last_id,
            } => self.handle_vote_request(&mut outputs, sender_id, sender_term, sender_last_id),
            Body::RequestVoteResponse { result } => {
                self.handle_vote_response(sender_id, sender_term, result)
            }
            Body::AppendEntries {
                previous_id,
                leader_commit,
                entries,
            } => self.handle_append_request(
                &mut outputs,
                sender_id,
                sender_term,
                previous_id,
                leader_commit,
                entries,
            ),
            Body::AppendEntriesResponse { result } => {
                self.handle_append_response(sender_id, sender_term, result)
            }
        }

        outputs
    }

    pub fn propose(&mut self, cmd: Command) -> Result<(Index, Term, Vec<Output>), ProposeError> {
        todo!()
    }

    fn handle_vote_request(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        sender_last_id: Option<LogId>,
    ) {
        if sender_term < self.term {
            info!(
                "received vote request from candidate with lower term {}",
                sender_term
            );
            outputs.push(Output::Send(Message {
                from: self.id,
                to: sender_id,
                term: self.term,
                body: Body::RequestVoteResponse {
                    result: Err(VoteReject::StaleTerm),
                },
            }));
            return;
        }
        if let Some(voted_for) = self.voted_for
            && voted_for != sender_id
        {
            info!(
                "received vote request for candidate {}, but already voted for candidate {}",
                sender_id, voted_for
            );
            outputs.push(Output::Send(Message {
                from: self.id,
                to: sender_id,
                term: self.term,
                body: Body::RequestVoteResponse {
                    result: Err(VoteReject::AlreadyVoted),
                },
            }));
            return;
        }
        let recvr_last_id = self.log.last_id();
        if sender_last_id < recvr_last_id {
            info!(
                "received vote request, but candidate log is behind. Candidate: {:?} Receiver: {:?}",
                sender_last_id, recvr_last_id
            );
            outputs.push(Output::Send(Message {
                from: self.id,
                to: sender_id,
                term: self.term,
                body: Body::RequestVoteResponse {
                    result: Err(VoteReject::LogBehind {
                        last_index: self.commit_index,
                    }),
                },
            }));
            // TODO: Do we send catchup entries to followers here?
            return;
        }
        self.term = sender_term;
        outputs.push(Output::Send(Message {
            from: self.id,
            to: sender_id,
            term: self.term,
            body: Body::RequestVoteResponse { result: Ok(()) },
        }));
    }

    fn handle_vote_response(
        &mut self,
        sender_id: NodeId,
        sender_term: Term,
        result: Result<(), VoteReject>,
    ) {
        match (self.role, result) {
            (Role::Candidate, Ok(())) => {
                if sender_term != self.term {
                    info!(
                        "received vote, but term is not consistent with my term: {} {}",
                        self.term, sender_term
                    );
                    return;
                }

                info!("vote request granted");
                self.received_votes.insert(sender_id);

                if self.received_votes.len() <= self.peers.len() / 2 {
                    info!(
                        "not enough votes to become leader {} / {}",
                        self.received_votes.len(),
                        self.peers.len()
                    );
                    return;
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
        }
    }

    fn handle_append_request(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        previous_id: Option<LogId>,
        leader_commit: Index,
        entries: Vec<Entry>,
    ) {
        todo!()
    }

    fn handle_append_response(
        &mut self,
        sender_id: NodeId,
        sender_term: Term,
        result: Result<Index, AppendReject>,
    ) {
        todo!()
    }
}

pub struct Log {
    entries: Vec<Entry>,
}

impl Log {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn term_at(&self, index: Index) -> Option<Term> {
        let i = self.pos(index)?;
        let entry = self.entries.get(i)?;
        Some(entry.term)
    }

    pub fn last_id(&self) -> Option<LogId> {
        let entry = self.entries.last()?;
        Some(LogId {
            term: entry.term,
            index: entry.index,
        })
    }

    fn pos(&self, index: Index) -> Option<usize> {
        usize::try_from(index).ok()
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogId {
    term: Term,
    index: Index,
}

impl Display for LogId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.term, self.index)
    }
}

impl LogId {}
