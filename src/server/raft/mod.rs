#![allow(dead_code)]

use std::fmt::Display;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::net::Command;

mod log;
mod node;
mod sim;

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
    pub command: Option<Command>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term,
    pub body: Body,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Body {
    RequestVote {
        last_id: LogId,
    },
    RequestVoteResponse {
        result: Result<(), VoteReject>,
    },
    AppendEntries {
        previous_id: LogId,
        leader_commit: Index,
        entries: Vec<Entry>,
    },
    AppendEntriesResponse {
        result: Result<Index, AppendReject>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum VoteReject {
    StaleTerm,
    LogBehind {
        // the last index of the last term
        last_index: Index,
    },
    AlreadyVoted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AppendReject {
    StaleTerm,
    LogBehind {
        /// The last id of the node's log
        last_id: LogId,
    },
    ConflictingEntry {
        /// the first id of the node's log at the conflicting term
        first_id: LogId,
    },
}

#[derive(Debug, Clone)]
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

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogId {
    // Field order is critical here. Term _must_ be compared,
    // before index is compared.
    term: Term,
    index: Index,
}

impl Display for LogId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.term, self.index)
    }
}
