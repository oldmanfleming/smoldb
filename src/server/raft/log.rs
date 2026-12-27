#![allow(dead_code)]

use crate::{
    net::Command,
    server::raft::{Entry, Index, LogId, Term},
};

#[derive(Debug)]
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
        for e in self.entries.iter().rev() {
            if e.term == term {
                found_start = true;
            }
            if found_start && e.term != term {
                return e.index + 1;
            }
        }
        if found_start && term != self.boundary.term {
            return self.boundary.index + 1;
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

    /// Retrieve a clone of entries from the provide index up to the max.
    /// Max is clamped to the last entry of the log.
    pub fn entries(&self, from: Index, max: usize) -> Vec<Entry> {
        let Some(pos_start) = self.pos(from) else {
            return vec![];
        };
        if pos_start >= self.entries.len() {
            return vec![];
        }
        let pos_end = pos_start.saturating_add(max).min(self.entries.len());
        let Some(entries) = self.entries.get(pos_start..pos_end) else {
            return vec![];
        };
        entries.to_vec()
    }

    /// For leaders to append a new entry for a given command in a given term,
    /// assigning the next index.
    pub fn append(&mut self, term: Term, command: Option<Command>) -> LogId {
        let index = self.last_index() + 1;
        let entry = Entry {
            index,
            term,
            command,
        };
        self.entries.push(entry);
        LogId { index, term }
    }

    /// For followers to add entries received from the leader.
    pub fn extend(&mut self, entries: &mut Vec<Entry>) {
        self.entries.append(entries);
    }

    /// Convers raft index to entries vector position.
    fn pos(&self, index: Index) -> Option<usize> {
        let log_index = index.checked_sub(self.boundary.index)?.checked_sub(1)?;
        usize::try_from(log_index).ok()
    }
}
