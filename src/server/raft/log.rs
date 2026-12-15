#![allow(dead_code, unused)]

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

    fn pos(&self, index: Index) -> Option<usize> {
        usize::try_from(index).ok()
    }
}
