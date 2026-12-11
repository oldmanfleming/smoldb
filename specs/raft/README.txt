RAFT FOR SMOLDB
===============

A learning plan for adding Raft consensus to smoldb, so that several nodes run
at once, replicate every write, and survive the loss of a minority of nodes.

    Ground rule: these specs describe what to build and why. They contain
    interfaces and the occasional pseudocode sketch, but never complete
    implementations. Working out the bodies from the paper is the exercise.

Goals
-----

- Understand consensus well enough to implement it from the paper, not from a
  library.
- Run a 3- or 5-node smoldb cluster locally, kill any minority of nodes, and
  keep serving correct reads and writes.
- Build a deterministic simulator that finds bugs before you run real
  processes.
- Reuse what smoldb already has: the Storage trait as the state machine, the
  NetRead/NetWrite framing, thread-per-connection serving, and tracing spans.

Non-goals (for now)
-------------------

- Using an existing Raft crate. Reading their code is encouraged; depending on
  them is not.
- Raw performance. Correctness first. Batching and pipelining are an extension
  in phase 7.
- Cross-datacenter deployment or Byzantine faults.

Why Raft and not Paxos
----------------------

- Raft is specified end to end. Figure 2 of the paper lists every piece of
  state and every rule for election, replication and commitment. Basic Paxos
  only agrees on a single value. Multi-Paxos, which is what a replicated log
  needs, is described loosely, so a first implementation means designing a
  protocol as well as learning one.
- It maps directly onto smoldb. Raft replicates a log of commands to a state
  machine. Request::Set/Remove are those commands, and Storage is the state
  machine.
- The learning resources are excellent. See resources.txt.

Paxos comes back in phase 7, as a comparative reading exercise once Raft makes
sense.

Documents
---------

resources.txt
    Papers, courses, talks, reference implementations and testing tools
architecture.txt
    The pure-core/I-O-shell split, threading model, module layout and core
    interfaces
phase-0-reading.txt
    What to read before writing code
phase-1-election.txt
    Terms, RequestVote, roles, and the deterministic simulator
phase-2-replication.txt
    AppendEntries, the log, and the commit rule
phase-3-persistence.txt
    Durable term, vote and log; crash/restart
phase-4-integration.txt
    Wiring the core into smoldb processes over TCP
phase-5-clients.txt
    Leader redirects, linearizable reads, deduplication
phase-6-fault-testing.txt
    Linearizability checking, Maelstrom, chaos testing
phase-7-extensions.txt
    Snapshots, PreVote, membership changes, batching, Paxos

How to use each phase
---------------------

Each phase file has the same sections:

1. Goal: what exists at the end.
2. Read first: the specific sections that matter for this phase.
3. Build: tasks and interfaces.
4. Done when: tests that must pass before moving on. Don't skip these. Raft
   bugs found later cost far more to track down.
5. Pitfalls: mistakes nearly everyone makes.
6. Check your understanding: questions to answer in your own words. If you
   can't, reread before coding.

Progress
--------

[ ] Phase 0: Reading
[ ] Phase 1: Leader election + simulator
[ ] Phase 2: Log replication
[ ] Phase 3: Persistence
[ ] Phase 4: smoldb integration
[ ] Phase 5: Client semantics
[ ] Phase 6: Fault testing
[ ] Phase 7: Extensions (pick any)
