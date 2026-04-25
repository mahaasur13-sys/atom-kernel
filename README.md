# atom-kernel

> Deterministic execution core — event-sourced kernel с гарантией `Replay(T) == Execution(T)`.

[![Go](https://img.shields.io/badge/Go-1.23+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License](https://img.shields.io/badge/License-MIT-gray)](LICENSE)
[![Deterministic](https://img.shields.io/badge/Deterministic-100%25-00FF88)](#)
[![Replayable](https://img.shields.io/badge/Replay-Guaranteed-00FF88)](#)

## Overview

**atom-kernel** — центральное детерминированное ядро ATOMFederationOS v10.
Отвечает за хранение событий, детерминированное планирование и полную воспроизводимость выполнения.

**Главная теорема:** `∀T: Replay(T) == Execution(T)`

## Architecture

```mermaid
flowchart TD
    subgraph "DESC — Deterministic Event-Sourced Core"
        ES[EventStore<br/>append-only log]
        WAL[WAL<br/>Write-Ahead Log]
        Snap[SnapshotEngine]
        HC[HashChain<br/>SHA-256 continuity]
    end

    subgraph "DRL — Distributed Runtime Layer"
        DS[DeterministicScheduler<br/>Lockstep tick execution]
        GEB[GlobalExecutionBarrier<br/>Node sync before tick]
        RE[ReplayEngine<br/>Bit-exact replay]
    end

    ES --> WAL
    WAL --> Snap
    ES --> HC
    ES --> DS
    DS --> GEB
    DS --> RE
    RE -.-> ES
```

## Five Core Layers

| Layer | Component | Responsibility |
|-------|-----------|----------------|
| **SBS** | Sandboxed Binary Scheduler | cgroups, namespaces, seccomp, binary verification |
| **DESC** | EventStore + HashChain | Append-only event log, SHA-256 continuity |
| **F2** | Quorum + Gossip | Fault-tolerant node coordination |
| **CCL** | Orchestration | Workflow scheduling, retry, healing |
| **DRL** | DeterministicScheduler + GEB | Tick-based execution, node sync |

## Quick Start

```bash
git clone https://github.com/mahaasur13-sys/atom-kernel.git
cd atom-kernel

make build
make test           # unit tests
make test-replay    # determinism verification
make bench          # performance benchmarks

# Run
make run            # in-memory (dev mode)
make run-persistent # with WAL + snapshots
```

## Key Components

### EventStore

```go
type EventStore struct {
    mu    sync.Mutex
    log   []Event        // append-only
    index map[string]int // eventID → position
    chain HashChain      // SHA-256 continuity
}

func (s *EventStore) Append(ctx context.Context, events ...Event) error {
    for _, e := range events {
        if !s.chain.Verify(e) {
            return ErrHashChainBroken
        }
        s.log = append(s.log, e)
        s.index[e.ID] = len(s.log) - 1
        s.chain.Append(e.Hash())
    }
    return nil
}
```

### DeterministicScheduler + GlobalExecutionBarrier

```go
// Tick lifecycle:
//  1. GEB.WaitAll(N)   — sync all nodes, block until quorum
//  2. Collect(N)        — gather events for this tick
//  3. Sort(events)      — deterministic order (order_key)
//  4. Execute(events)    — run tasks, emit new events
//  5. GEB.Commit(N)     — mark tick N complete
//  6. GEB.Proceed(N+1)  — allow next tick
```

### ReplayEngine

```go
// Replay from tick N produces bit-identical execution because:
//  1. order_key = {tick}-{nodeID}-{eventID} — no ties
//  2. No time.Now() in control flow
//  3. No random UUIDs in identity
//  4. Same binary + same inputs → same outputs
func (re *ReplayEngine) Replay(fromTick uint64) error {
    events := re.store.GetEvents(fromTick, math.MaxUint64)
    sort.Slice(events, func(i, j int) bool {
        return events[i].OrderKey < events[j].OrderKey
    })
    return re.executeAll(events)
}
```

## Project Layout

```
atom-kernel/
├── cmd/kernel/              # Entry point
├── pkg/
│   ├── eventstore/          # Append-only log + indexing
│   ├── scheduler/           # DeterministicScheduler
│   ├── barrier/             # GlobalExecutionBarrier
│   ├── wal/                 # Write-Ahead Log
│   ├── snapshot/            # SnapshotEngine
│   ├── replay/              # ReplayEngine
│   └── hashchain/           # SHA-256 continuity chain
├── tests/
│   ├── determinism/         # Determinism tests
│   ├── chaos/               # Fault injection
│   └── integration/         # E2E tests
├── Makefile
├── go.mod
└── go.sum
```

## Determinism Constraints (HARD LIMITS)

| # | Constraint | Violation |
|---|-------------|-----------|
| C1 | No `time.Now()` / `time.time()` in control flow | Breaks tick determinism |
| C2 | No `uuid.uuid4()` for identity | Breaks replay determinism |
| C3 | No `math/rand` in scheduling | Breaks ordering |
| C4 | All FS ops via `AtomicFileWrite` | Non-atomic state |
| C5 | All tick boundaries via GEB | Node desync |
| C6 | No probabilistic scheduling | Non-deterministic outcomes |

## Contributing

```bash
make lint    # go fmt + go vet
make test    # unit tests
make test-replay  # determinism verification (REQUIRED)
make test-chaos   # fault injection
```

All PRs must pass `make test-replay` before merge.

## License

MIT © mahaasur13-sys
