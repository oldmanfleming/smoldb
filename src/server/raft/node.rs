#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng};
use tracing::{info, instrument};

use crate::{
    net::Command,
    server::raft::{
        AppendReject, Body, Entry, Index, LogId, Message, NodeId, Output, ProposeError, Role, Term,
        Tick, VoteReject, log::Log,
    },
};

#[derive(Debug)]
pub struct Node {
    pub(crate) id: NodeId,
    pub(crate) term: Term,
    pub(crate) role: Role,
    pub(crate) peers: BTreeSet<NodeId>,
    pub(crate) log: Log,
    /// Term of the highest log entry known to be commited.
    pub(crate) commit_index: Index,
    /// Index of highest log entry applied (and committed).
    pub(crate) last_applied_index: Index,
    /// Index of highest log entry to send to that node.
    /// Only maintained by leaders.
    pub(crate) next_index: BTreeMap<NodeId, Index>,
    /// Index of highest log entry known to be replicated on node.
    /// Only maintained by leaders.
    pub(crate) match_index: BTreeMap<NodeId, Index>,
    /// candidated id that received vote in current term
    pub(crate) voted_for: Option<NodeId>,
    /// Votes received from requested nodes during leader election
    pub(crate) received_votes: BTreeSet<NodeId>,
    /// Determenistic clock used for heartbeats and elections
    pub(crate) timer: Tick,
    /// Used for stable and deterministic reproducability in testing
    pub(crate) rng: ChaCha8Rng,
    /// Testers can control the range to separate nodes from
    /// having overlapping timeouts.
    /// Must not violate raft's timing requirement (5.6).
    /// Election timeout should be an order of magnatude higher than the heartbeat interval.
    pub(crate) timeout_range: Range<Tick>,
    /// Deadline tick for when an election will occurr on a follower/candidate.
    pub(crate) election_deadline: Tick,
    /// Deadline tick for when a heartbeat will occur on a leader
    pub(crate) heartbeat_deadline: Tick,
    /// Must not violate raft's timing requirement (5.6).
    /// Heartbeat interval should be an order of magnatude lower than the election timeout.
    pub(crate) heartbeat_interval: Tick,
    pub(crate) max_heartbeat_entries: usize,
}

impl Node {
    pub fn new(
        id: NodeId,
        peers: BTreeSet<NodeId>,
        seed: u64,
        timeout_range: Range<Tick>,
        heartbeat_interval: Tick,
        max_heartbeat_entries: usize,
    ) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let election_deadline = rng.random_range(timeout_range.clone());
        Self {
            id,
            term: 0,
            role: Role::Follower,
            peers,
            log: Log::new(),
            commit_index: 0,
            last_applied_index: 0,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            voted_for: None,
            received_votes: BTreeSet::new(),
            timer: 0,
            rng,
            timeout_range,
            election_deadline,
            heartbeat_deadline: 0, // not set on followers.
            heartbeat_interval,
            max_heartbeat_entries,
        }
    }

    #[instrument(skip_all, fields(id = self.id, role = %self.role, term = self.term))]
    pub fn tick(&mut self) -> Vec<Output> {
        let mut results = Vec::new();
        match self.role {
            Role::Leader => {
                if self.timer >= self.heartbeat_deadline {
                    self.send_append_entries(&mut results);
                }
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
                    self.received_votes = BTreeSet::from([self.id]);
                    self.voted_for = Some(self.id);
                    self.reset_election_deadline();
                    for peer in self.peers.iter() {
                        self.send_msg(&mut results, *peer, Body::RequestVote { last_id });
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

        // All Servers - rule 2
        if self.term < sender_term {
            self.term = sender_term;
            // This is an optimization to avoid triggering an election when
            // stepping down from being leader of an old term.
            if self.role == Role::Leader {
                self.reset_election_deadline();
            }
            self.role = Role::Follower;
            self.voted_for = None;
        }

        let mut outputs = vec![];
        match body {
            Body::RequestVote {
                last_id: sender_last_id,
            } => self.handle_vote_request(&mut outputs, sender_id, sender_term, sender_last_id),
            Body::RequestVoteResponse { result } => {
                self.handle_vote_response(&mut outputs, sender_id, sender_term, result)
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
                self.handle_append_response(&mut outputs, sender_id, sender_term, result)
            }
        }

        if self.commit_index > self.last_applied_index {
            let count = self.commit_index - self.last_applied_index;
            let entries = self
                .log
                .entries(self.last_applied_index + 1, count as usize);
            for entry in entries {
                outputs.push(Output::Apply(entry));
            }
            self.last_applied_index = self.commit_index;
        }

        outputs
    }

    pub fn propose(&mut self, cmd: Command) -> Result<(LogId, Vec<Output>), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        let id = self.log.append(self.term, Some(cmd));
        let mut outputs = vec![];
        self.send_append_entries(&mut outputs);
        Ok((id, outputs))
    }

    #[instrument(skip_all, fields(sender_id, sender_term, sender_last_id))]
    fn handle_vote_request(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        sender_last_id: LogId,
    ) {
        if sender_term < self.term {
            info!(
                "received vote request from candidate with lower term {}",
                sender_term
            );
            return self.send_msg(
                outputs,
                sender_id,
                Body::RequestVoteResponse {
                    result: Err(VoteReject::StaleTerm),
                },
            );
        }

        if let Some(voted_for) = self.voted_for
            && voted_for != sender_id
        {
            info!(
                "received vote request for candidate {}, but already voted for different candidate {}",
                sender_id, voted_for
            );
            return self.send_msg(
                outputs,
                sender_id,
                Body::RequestVoteResponse {
                    result: Err(VoteReject::AlreadyVoted),
                },
            );
        }

        let recvr_last_id = self.log.last_id();
        if sender_last_id < recvr_last_id {
            info!(
                "received vote request, but candidate log is behind. Candidate: {:?} Receiver: {:?}",
                sender_last_id, recvr_last_id
            );
            return self.send_msg(
                outputs,
                sender_id,
                Body::RequestVoteResponse {
                    result: Err(VoteReject::LogBehind {
                        last_index: self.commit_index,
                    }),
                },
            );
        }

        info!("granting vote to {}", sender_id);

        self.voted_for = Some(sender_id);
        self.reset_election_deadline();

        self.send_msg(
            outputs,
            sender_id,
            Body::RequestVoteResponse { result: Ok(()) },
        );
    }

    #[instrument(skip_all, fields(sender_id, sender_term, result))]
    fn handle_vote_response(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        result: Result<(), VoteReject>,
    ) {
        if self.role != Role::Candidate {
            info!(
                "received vote response, but was not candidate: {:?}",
                self.role
            );
            return;
        }

        // TODO: Do we need to handle the log behind result specially?
        if let Err(e) = result {
            info!("vote request was rejected: {:?}", e);
            return;
        }

        if sender_term != self.term {
            info!(
                "received vote, but term is not consistent with my term: {} {}",
                self.term, sender_term
            );
            return;
        }

        info!("received vote from {} ", sender_id);
        self.received_votes.insert(sender_id);

        // Note: peers is one less than cluster size.
        let majority = self.peers.len().div_ceil(2) + 1;
        if self.received_votes.len() < majority {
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
        self.next_index = BTreeMap::new();
        let last_index = self.log.last_index();
        for peer in self.peers.iter() {
            self.next_index.insert(*peer, last_index + 1);
        }
        self.match_index = BTreeMap::new();
        for peer in self.peers.iter() {
            self.match_index.insert(*peer, 0);
        }
        // Append a no-op command to the log to ensure
        // we send at least one "entry" after becoming a leader
        // that will allow followers to update their commit index
        // when recovering from a crash. Without this, an uncommitted
        // entry may sit in follower logs for a long time until a client
        // command is received.
        self.log.append(self.term, None);
        self.send_append_entries(outputs);
    }

    #[instrument(skip_all, fields(sender_id, sender_term, previous_id, leader_commit))]
    fn handle_append_request(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        previous_id: LogId,
        leader_commit: Index,
        entries: Vec<Entry>,
    ) {
        // Rule 1: check if our term is ahead of leader
        if sender_term < self.term {
            return self.send_msg(
                outputs,
                sender_id,
                Body::AppendEntriesResponse {
                    result: Err(AppendReject::StaleTerm),
                },
            );
        }

        // We should reset the election deadline, even if we have a stale or
        // inconsistent log to ensure we don't trigger an election for ourselves.
        self.reset_election_deadline();
        self.role = Role::Follower;

        // Rule 2a: Check if our log is behind.
        // We cannot append new entries as that would create a gap in the log.
        // We send the top of our log as a hint, so that the leader can re-send
        // missing log entries from that point onwards.
        if self.log.term_at(previous_id.index).is_none() {
            return self.send_msg(
                outputs,
                sender_id,
                Body::AppendEntriesResponse {
                    result: Err(AppendReject::LogBehind {
                        last_id: self.log.last_id(),
                    }),
                },
            );
        }

        // Rule 2b: Check if our log conflicts with the leader.
        // We send them back our first index of the conflicting term as a hint,
        // so that the leader can re-send the log from that point to us.
        if let Some(term_at) = self.log.term_at(previous_id.index)
            && previous_id.term != term_at
        {
            return self.send_msg(
                outputs,
                sender_id,
                Body::AppendEntriesResponse {
                    result: Err(AppendReject::ConflictingEntry {
                        first_id: LogId {
                            term: term_at,
                            index: self.log.first_index_of_term(term_at),
                        },
                    }),
                },
            );
        }

        let len = previous_id.index + (entries.len() as u64);

        // Seek the correct position to append new entries by checking existing
        // entries along the way. If we find a conflict or an empty slot, we append
        // from there.
        for i in 0..entries.len() {
            let entry = entries.get(i).unwrap();
            match self.log.term_at(entry.index) {
                Some(t) if t == entry.term => {
                    // We already have this entry.
                    continue;
                }
                Some(_) => {
                    // Rule 3: We found an entry with a conflicting term, so we truncate everything we have
                    // from that point onward and extend the remaining entries.
                    self.log.truncate_from(entry.index);
                    self.log.extend(&mut entries[i..].to_vec());
                    break;
                }
                None => {
                    // Rule 4: We found an empty position, we extend everything received from there.
                    self.log.extend(&mut entries[i..].to_vec());
                    break;
                }
            }
        }

        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(len);
        }

        self.send_msg(
            outputs,
            sender_id,
            Body::AppendEntriesResponse { result: Ok(len) },
        );
    }

    #[instrument(skip_all, fields(sender_id, sender_term, result))]
    fn handle_append_response(
        &mut self,
        outputs: &mut Vec<Output>,
        sender_id: NodeId,
        sender_term: Term,
        result: Result<Index, AppendReject>,
    ) {
        if self.role != Role::Leader {
            info!("Append response received, but no longer leader");
            return;
        }

        if sender_term < self.term {
            info!("Append response received, for older term");
            return;
        }

        // If successful: update nextIndex and matchIndex for
        // follower (§5.3)
        // If AppendEntries fails because of log inconsistency:
        // decrement nextIndex and retry (§5.3)
        match result {
            Ok(index) => {
                match self.next_index.get(&sender_id) {
                    Some(i) if *i <= index => {
                        self.next_index.insert(sender_id, index + 1);
                    }
                    Some(i) => info!(
                        "Received append entries response, but index is lower than current next {} {}",
                        index, i
                    ),
                    None => {
                        self.next_index.insert(sender_id, index + 1);
                    }
                };
                match self.match_index.get(&sender_id) {
                    Some(i) if *i < index => {
                        self.match_index.insert(sender_id, index);
                    }
                    Some(i) => info!(
                        "Received append entries response, but index is lower than current next: {} {}",
                        index, i
                    ),
                    None => {
                        self.match_index.insert(sender_id, index);
                    }
                };

                // If there exists an index N such that N > commitIndex, a majority
                // of matchIndex[i] ≥ N, and log[N].term == currentTerm:
                // set commitIndex = N (§5.3, §5.4).
                let mut values: Vec<Index> = self.match_index.values().copied().collect();
                values.push(self.log.last_index());
                values.sort_unstable_by(|a, b| b.cmp(a));
                let majority = values[values.len() / 2];
                // the term portion of this check is the critical check described in figure 8
                // that ensures an entry is not commited in a previous term until we have commited
                // an entry at the current term
                if majority > self.commit_index && self.log.term_at(majority) == Some(self.term) {
                    self.commit_index = majority;
                }
            }
            Err(AppendReject::ConflictingEntry { first_id }) => {
                info!("Append was rejected from conflicting entry: {}", first_id);
                let next_index = *self
                    .next_index
                    .get(&sender_id)
                    .unwrap_or_else(|| panic!("missing next index for {sender_id}"));
                if first_id.index < next_index {
                    self.next_index.insert(sender_id, first_id.index);
                    self.send_append_entries_to(outputs, sender_id);
                } else {
                    info!(
                        "Index of conflicting entry is higher than current next {} {}",
                        first_id.index, next_index
                    );
                }
            }
            Err(AppendReject::LogBehind { last_id }) => {
                info!("Append was rejected because log is behind: {}", last_id);
                let next_index = *self
                    .next_index
                    .get(&sender_id)
                    .unwrap_or_else(|| panic!("missing next index for {sender_id}"));
                if last_id.index + 1 < next_index {
                    self.next_index.insert(sender_id, last_id.index + 1);
                    self.send_append_entries_to(outputs, sender_id);
                } else {
                    info!(
                        "Index of conflicting entry is higher than current next {} {}",
                        last_id.index, next_index
                    )
                }
            }
            Err(AppendReject::StaleTerm) => {
                info!("Append was rejected from stale term");
            }
        }
    }

    fn send_append_entries(&mut self, outputs: &mut Vec<Output>) {
        let peers: Vec<_> = self.peers.iter().cloned().collect();
        for peer in peers {
            self.send_append_entries_to(outputs, peer);
        }
        self.heartbeat_deadline = self.timer + self.heartbeat_interval;
    }

    fn send_append_entries_to(&mut self, outputs: &mut Vec<Output>, to: NodeId) {
        let next_index = self
            .next_index
            .get(&to)
            .unwrap_or_else(|| panic!("missing next index for node: {to}"));
        let entries = self.log.entries(*next_index, self.max_heartbeat_entries);
        let prev_index = next_index - 1;
        // TODO: unwrap should be handled when snapshotting is implemented and the follower
        // is further behind than the tail of our active log entries.
        let prev_term = self
            .log
            .term_at(prev_index)
            .unwrap_or_else(|| panic!("missing term for previous index: {prev_index}"));
        let previous_id = LogId {
            index: prev_index,
            term: prev_term,
        };
        info!(
            "sending {} heartbeat entries at log {:?}",
            entries.len(),
            previous_id
        );
        self.send_msg(
            outputs,
            to,
            Body::AppendEntries {
                previous_id,
                leader_commit: self.commit_index,
                entries,
            },
        );
    }

    fn reset_election_deadline(&mut self) {
        self.election_deadline = self.timer + self.rng.random_range(self.timeout_range.clone());
    }

    fn send_msg(&self, outputs: &mut Vec<Output>, to: NodeId, body: Body) {
        outputs.push(Output::Send(Message {
            from: self.id,
            to,
            term: self.term,
            body,
        }));
    }
}
