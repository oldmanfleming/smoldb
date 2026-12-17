#![allow(dead_code)]

use crate::server::raft::{Entry, Index, LogId, Term};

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

    /// Delete everything from start_index to the head of the log
    /// and from start_index up until the previous term.
    /// Provide the first log id for the conflicting term as a hint
    pub fn delete_from_term(&mut self, conflict_term: Term, start_index: Index) -> Option<LogId> {
        let start = self.pos(start_index)?;
        for i in (0..start).rev() {
            if self.entries.get(i)?.term != conflict_term {
                self.entries.drain(i + 1..);
                return Some(LogId {
                    term: conflict_term,
                    index: (i + 1) as u64,
                });
            }
        }
        None
    }

    fn pos(&self, index: Index) -> Option<usize> {
        usize::try_from(index).ok()
    }
}
