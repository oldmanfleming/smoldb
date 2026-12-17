#![allow(dead_code)]

use crate::{
    net::Command,
    server::raft::{Entry, Index, LogId, Term},
};

pub struct Log {
    // Log uses a "boundary" with 1-based indexing
    // This is an alternative to some less-desirable alternatives:
    // Alternatives considered:
    // - 1-indexed log: complex and fights the type-system
    // - Sentinal log entry: Nice, but presents challengs with snapshotting
    // - Option<Index>: Creates a lot of challenges with index math.

    // the LogId of the position just before:
    // - entries[0] for a fresh log
    // - last included entry of a snapshot after compaction
    boundary: LogId,
    entries: Vec<Entry>,
}

impl Log {
    pub fn new() -> Self {
        Self {
            boundary: LogId { term: 0, index: 0 },
            entries: Vec::new(),
        }
    }

    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.boundary.index {
            return Some(self.boundary.term);
        }
        let i = self.pos(index)?;
        let entry = self.entries.get(i)?;
        Some(entry.term)
    }

    /// The first index holding an entry of the provided term.
    /// Expects term to exist in the log
    pub fn first_index_of_term(&self, term: Term) -> Index {
        let mut found_start = false;
        for (i, e) in self.entries.iter().rev().enumerate() {
            if e.term == term {
                found_start = true;
            }
            if found_start && e.term != term {
                return (i + 1) as u64;
            }
        }
        if term == self.boundary.term {
            return self.boundary.index;
        }
        panic!("unexpected missing term");
    }

    /// The log id of the last entry, or boundary if there
    /// are no entries.
    pub fn last_id(&self) -> LogId {
        if self.entries.is_empty() {
            return self.boundary;
        }
        let entry = self
            .entries
            .last()
            .expect("unexpected panic when accessing log");
        LogId {
            term: entry.term,
            index: entry.index,
        }
    }

    /// The log index of the last entry, or boundary if there
    /// are no entries.
    pub fn last_index(&self) -> Index {
        self.last_id().index
    }

    /// Remove index and everything after it
    pub fn truncate_from(&mut self, start_index: Index) {
        let Some(start) = self.pos(start_index) else {
            return;
        };
        self.entries.drain(start..);
    }

    /// For leaders to append a new entry for a given command in a given term,
    /// assigning the next index.
    pub fn append(&mut self, term: Term, command: Command) -> LogId {
        let index = (self.entries.len() + 1) as u64;
        let entry = Entry {
            index,
            term,
            command,
        };
        self.entries.push(entry);
        LogId { index, term }
    }

    /// For followers to append entries received from the leader.
    /// Deciding whether appending is valid is node's job.
    pub fn extend(&mut self, mut entries: Vec<Entry>) {
        self.entries.append(&mut entries);
    }

    /// Convers raft index to entries vector position.
    fn pos(&self, index: Index) -> Option<usize> {
        let log_index = index.checked_sub(self.boundary.index)?.checked_sub(1)?;
        usize::try_from(log_index).ok()
    }
}
