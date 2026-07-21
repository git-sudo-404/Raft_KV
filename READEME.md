### RAFT Consensus Key-Value Store :

- Leader Election
- Log Replication
- Safety Properties
- Persistence & Crash Recovery
- Log Compaction & Snapshotting
- Cluster Membership Changes
- Client Interaction & Read Optimizations

```
                  ┌────────────────────────────────────────┐
                  │          Raft Consensus Engine         │
                  └───────────────────┬────────────────────┘
                                      │
     ┌────────────────────────────────┼────────────────────────────────┐
     │                                │                                │
┌────┴──────────────┐      ┌──────────┴───────────┐      ┌─────────────┴─────────────┐
│  Core Consensus   │      │  System Resilience   │      │   External Operations     │
├───────────────────┤      ├──────────────────────┤      ├───────────────────────────┤
│ • Leader Election │      │ • State Persistence  │      │ • Cluster Membership      │
│ • Log Replication │      │ • Log Compaction     │      │ • Linearizable Client     │
│ • Safety Invariants│     │   (Snapshotting)     │      │   Reads/Writes            │
└───────────────────┘      └──────────────────────┘      └───────────────────────────┘
```

```
┌─────────────────────────────────────────────────────────────────┐
│ Phase 1: Leader Election & Heartbeats                           │
│ • State transitions (Follower → Candidate → Leader)             │
│ • RequestVote RPC & Election Timers                             │
│ • Empty AppendEntries (Heartbeats) to maintain leadership       │
└────────────────────────────────┬────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ Phase 2: Log Replication & Basic KV State Machine              │
│ • Log-backed AppendEntries RPC                                  │
│ • Log matching invariants & commitIndex advancement             │
│ • Applying committed entries to an in-memory Key-Value store    │
│ • Basic client write interface (`Put` / `Delete`)               │
└────────────────────────────────┬────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ Phase 3: State Persistence & Crash Recovery                     │
│ • Writing `currentTerm`, `votedFor`, and `log[]` to disk        │
│ • Recovery logic on reboot before rejoining the cluster         │
│ • Chaos testing (killing nodes randomly mid-write)              │
└────────────────────────────────┬────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ Phase 4: Log Compaction & Snapshotting                          │
│ • In-memory state machine snapshots to disk                     │
│ • Log truncation up to `lastIncludedIndex`                      │
│ • `InstallSnapshot` RPC for extremely slow followers            │
└────────────────────────────────┬────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ Phase 5: Client Read Optimizations & Linearizability            │
│ • ReadIndex / Lease Reads (serving reads without log writes)    │
│ • Client request deduplication (handling retried requests)      │
└────────────────────────────────┬────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ Phase 6: Cluster Membership Changes (The Boss Level)            │
│ • Single-Server Membership Changes or Joint Consensus           │
│ • Catching up new nodes as non-voting learners first            │
└─────────────────────────────────────────────────────────────────┘
```
