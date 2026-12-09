# Android Offline Sync Engine

Modular, offline-first synchronization engine for modern Android applications built with Kotlin Coroutines, StateFlow, and exponential backoff retry policies.

## Features
- **Offline-First Synchronization**: Queues operations locally when offline and drains sequentially upon reconnection.
- **Exponential Backoff with Jitter**: Robust retry policy preventing thundering herd problems on mobile networks.
- **Reactive State Flow**: Observable `SyncState` (`Idle`, `Syncing`, `Offline`, `Error`) exposed via Kotlin `StateFlow`.
- **Pluggable Conflict Resolution**: Supports Client-Wins, Server-Wins, and Timestamp-based resolution strategies.
- **Zero Android SDK Coupling in Core**: Pure Kotlin JVM / KMP compatible design for instant test execution in CI/CD without an emulator.
- **100% Test Coverage**: Comprehensive unit test suite covering network transitions, retries, and race conditions.

## Architecture
```
+-------------------------------------------------------------+
|                        UI / ViewModels                      |
+-------------------------------------------------------------+
                               |
                        observes StateFlow
                               v
+-------------------------------------------------------------+
|                         SyncManager                         |
|  - Manages sync lifecycle and network status triggers       |
|  - Dispatches operations through ConflictResolver           |
+-------------------------------------------------------------+
          |                                      |
          v                                      v
+-----------------------+              +----------------------+
|       SyncQueue       |              |      RetryPolicy     |
| (Local Mutation Log)  |              | (Exponential Jitter) |
+-----------------------+              +----------------------+
```

## Build & Test
```bash
./gradlew test
./gradlew check
```

## Reactive Mobile State Store & Optimistic Reconciler

`MobileStateStore` extends `SyncQueue` and `ConflictResolver` with Redux/MobX-style optimistic slice mutations (`StateMutation`), bounded pending queues, transactional pre-mutation snapshots, and rollback on permanent REST/transport failures.

- **Measured benchmark (`StateSyncBenchmark.evaluate()`):** across 12 state convergence scenarios (clean commits, server-wins conflicts, transient timeouts, permanent rejections, and dropped sockets), the unguarded optimistic baseline passes `3/12` (`0.25`) while `MobileStateStore` reaches `12/12` (`1.0`).
- **Run test & benchmark suite:**
```bash
./gradlew test --tests "io.github.itsoumyad.sync.MobileStateStoreTest"
```
- **Limits:** Stores in-memory `StateFlow` slice maps keyed by `entityType:entityId` rather than generating SQLite/Room schemas or binding directly to platform UI toolkits.
