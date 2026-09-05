# RaftKV

RaftKV is a fault-tolerant, replicated key-value store built on the Raft consensus algorithm. It exists to demonstrate real distributed-consensus guarantees — leader election, majority-quorum replication, durable persistence, and ordered execution — in a system small enough to fully understand.

## Overview

RaftKV replicates key-value data across a cluster of nodes so that the store keeps serving correct results even as individual nodes fail, restart, or become unreachable. The primary deployment and validation shape is a **3-node cluster**, the configuration the architecture is designed and tested around.

## Key Features

- Raft-based leader election and automatic failover
- Full log replication with majority-quorum commit
- Crash-safe persistence and recovery via a write-ahead log (WAL)
- Key-value operations: `PUT` / `GET` / `DELETE`
- CLI client for interacting with a running cluster
- Fault-injection tooling (crash, restart, drop, delay, partition, heal)
- Read-only observability dashboard

## Design Goals

- **Small and understandable** — every component is simple enough to reason about in full, rather than optimized for scale.
- **Correctness and consistency** — Raft's safety properties are treated as non-negotiable, not best-effort.
- **Durable state** — no acknowledged write can be silently lost.
- **Fault tolerance** — the cluster keeps operating, and recovers cleanly, as long as a majority of nodes are healthy.
- **Explicit separation of concerns** — consensus, storage, the state machine, transport, observability, and fault injection are distinct components with clear boundaries, not intermingled responsibilities.

## High-Level Architecture

A client operation is routed to the current leader, durably logged, replicated to a majority of the cluster, and only then applied to the key-value state:

```text
Client / CLI
     │
     ▼
HTTP API  (PUT / GET / DELETE)
     │
     ▼
Raft Core  (Follower ⇄ Candidate ⇄ Leader)
     │
     ├──► Log ──► Storage (WAL, fsync)
     │
     ▼
Replication ──► Raft Core on each follower node
     │
     ▼
State Machine (key-value store)
```

Observability and fault injection are deliberately outside this path — one watches it, the other perturbs it:

```text
Observability (/status, /events)     Fault Injector (crash / restart / drop / delay / partition / heal)
              │                                        │
              └──────────── attach around Transport and the node process,
                             never inside the write path above ───────────┘
```

## Consistency, Durability, and Fault-Tolerance Model

RaftKV's guarantees apply to committed operations:

- **Majority-quorum commit** — a write is committed only once it has been replicated to and durably persisted by a majority of nodes, including the leader itself.
- **Durable persistence** — log entries are persisted through the WAL, while required Raft metadata is persisted atomically before the corresponding operation is acknowledged.
- **Ordered application** — committed entries are applied to the key-value state machine in the same order on every node.
- **Crash / restart behavior** — a restarted node rebuilds its state by replaying its persisted log and rejoins the cluster as a follower.
All client operations are served by the current leader. The cluster remains available for reads and writes as long as a majority of nodes can reach each other; a minority partition cannot commit new writes.

## Technology Stack

| Layer | Choice |
| --- | --- |
| Core | Go |
| Transport | HTTP + JSON |
| Persistence | Hand-written WAL |
| Dashboard | Next.js (read-only) |

## Repository Structure

```text
raftkv/
├── cmd/               # node and CLI entrypoints
├── internal/
│   ├── raft/          # election, replication, client-write handling
│   ├── log/           # in-memory log, commit-index computation
│   ├── storage/       # write-ahead log (WAL), crash recovery
│   ├── statemachine/  # key-value state, applies committed commands
│   ├── transport/     # HTTP RPC client/server
│   ├── api/           # client-facing HTTP API
│   ├── faultinjector/ # fault-injection primitives
│   └── observability/ # structured logging, /status, /events
├── client/cli/        # command-line client
├── dashboard/         # read-only Next.js observability UI
├── tests/             # integration and fault-injection tests
├── docs/              # architecture, contracts, and build documentation
└── scripts/
```

## Project Scope

- **Primary target:** a 3-node cluster — the shape the design is built and validated around.
- **5-node extension:** supported as a configuration-only change; cluster size is never hardcoded, and quorum is derived from the live peer count.
- **Explicitly out of scope:** sharding or multiple Raft groups, log compaction and snapshots, runtime cluster membership changes, and production-grade security (TLS, authentication, rate limiting).
