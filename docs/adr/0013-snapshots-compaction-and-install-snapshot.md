# ADR 0013: Snapshots, log compaction and InstallSnapshot

- Status: Accepted (2026-12-20, v0.4). Amends ADR 0008 (restart strategy) and completes the v0.4 part of ADR 0002.

## Context
Without snapshots, the Raft log grows without bound and every restart replays all of it. A follower that falls behind also needs entries that, once compaction exists, no longer exist anywhere. The specification asks for:
- a consistent state-machine image that includes the dedup table;
- atomic publication, and deleting a log prefix only after its replacement snapshot is safely published;
- a bounded, chunked InstallSnapshot;
- tests of interrupted publication and interrupted installation.

## Decision
**Snapshot contents.**
- `RaftNode` treats a snapshot as opaque bytes plus `(lastIncludedIndex, lastIncludedTerm)`.
- `KvStateMachine.snapshot()` encodes all keys, values and versions, the whole dedup table (fingerprints and stored results) and `lastApplied`.
- Keys and request ids are sorted, so equal states produce equal bytes.
- `restore()` decodes and validates everything before changing any state.

**When.** The node snapshots on its event loop every `--snapshot-every` applied entries (default 10 000; `QUORUMDB_SNAPSHOT_EVERY`).
- The image is taken at `lastApplied`, so it holds only committed state.
- Invariant: `snapshotIndex <= lastApplied <= commitIndex`.

**On disk (`DurableRaftStorage`).**
1. Publish `SNAPSHOT` as a single file: `"QDSN" | ver | lastIndex | lastTerm | len | data | crc32c`. It is written to a temp file, forced, renamed with `ATOMIC_MOVE`, and the directory is forced.
2. Rewrite `raft.log` atomically, the same way, so it holds only entries after `lastIndex`.

Rules:
- The log keeps its suffix only if it has `lastIndex` with `lastTerm`. Otherwise the whole log is discarded, because a conflicting suffix is uncommitted.
- A non-empty log's base comes from its first frame. An empty log's base is the snapshot index.

**Recovery on open.** The node validates IDENTITY, HARDSTATE, SNAPSHOT and the log against each other:
- a log whose base is behind the snapshot is the leftover of a crash between steps 1 and 2, and open finishes step 2;
- a log that starts after the snapshot is a gap and is fatal;
- a corrupt SNAPSHOT is fatal;
- a SNAPSHOT without HARDSTATE is fatal.

The node then restores the snapshot and starts with `commitIndex = lastApplied = snapshotIndex`. The snapshot is the durable commit lower bound that ADR 0008 deferred. Entries after it are still applied only after a leader re-establishes commitment.

**InstallSnapshot (Raft extended paper, Figure 13).**
- When a follower's `nextIndex` is at or below the leader's snapshot index, the leader streams the snapshot one chunk at a time. A chunk is at most `maxBytesPerAppend` (512 KiB).
- Each chunk carries `offset`, `done`, the CRC32C of the whole snapshot and the replication `seq`.
- The follower accepts only the chunk at the offset it expects, keyed by `(leader term, leader, index, term)`. Otherwise it replies with the offset it wants.
- On `done`, the follower:
  1. verifies the checksum;
  2. restores the state machine, so data that cannot be decoded fails before anything is persisted;
  3. saves the snapshot durably;
  4. only then replies `installed`.
- A snapshot at or below the follower's `commitIndex` is answered `installed` without restoring it, so applied state never moves backwards.
- Partial chunks live only in memory. A crash, a new leader term or a newer leader snapshot restarts the transfer from offset 0.

**AppendEntries below the snapshot.** A follower treats a `prevLogIndex` below its snapshot as matching and skips entries at or below the snapshot. Those entries are committed on this follower. By Leader Completeness, the leader of an equal or later term holds the same entries.

## Deviation from the specification text
The specification suggests immutable snapshot generation files, a separate manifest or pointer, and deletion of log segments. v1 uses one `SNAPSHOT` file and one `raft.log` file:
- **The atomic rename of `SNAPSHOT` is the pointer swap.** Until the rename, the previous snapshot is intact and selected; after it, the new one is. Only one generation is retained.
- **No log prefix is removed before the new snapshot is durable.** Step 2 runs only after step 1 returns, and recovery completes step 2 idempotently.
- **The cost is that compaction rewrites the retained suffix,** O(bytes after `lastApplied`), where segment deletion would be O(1). That suffix is normally just the uncommitted tail. The rewrite is buffered in memory (a `shortcut:` comment in `DurableLog.compactTo`).

Segments, multiple retained generations and a manifest become worthwhile when snapshots are taken far behind `lastIndex`, or when older generations are kept for backup. Revisit then.

## Alternatives considered
- **Generations plus a manifest (spec text):** more files and a second atomic metadata update, with no added safety for a single retained generation.
- **One unbounded InstallSnapshot message:** simpler, but limited by the gRPC message size (8 MiB here) and unbounded in memory.
- **Snapshot on a background thread, copy-on-write:** avoids stalling the loop, but needs immutable or versioned state. Deferred, with a `shortcut:` comment in `NodeServer.maybeSnapshot`.
- **Keeping some log entries behind the snapshot:** avoids sending a whole snapshot to a slightly lagging follower. Not needed at the default interval of 10 000 entries.

## Consequences
- Restart cost is the snapshot load plus the tail after it, not the whole history. This has not been measured yet (v0.6).
- The leader keeps its latest snapshot in memory to stream it, and the KV map is also in memory, so peak memory is about twice the dataset. Max snapshot size is 1 GiB.
- Snapshotting stalls the event loop for serialization plus two fsyncs and two renames. If that stall approaches the election timeout (500–1000 ms with 50 ms ticks), followers start an election.
- Disk format: v0.3 data directories (no SNAPSHOT, log base 0) open unchanged. A directory that has a SNAPSHOT cannot be read by v0.3 code, which would see a log starting after index 1 and fail closed.
- Wire format: `raft.proto` adds `InstallSnapshotMsg` and `InstallSnapshotResponseMsg`, and `kv.proto` adds `NodeStatus.snapshot_index`. Older peers would ignore the new message bodies as an unset oneof and reject them as an empty envelope. Mixed-version clusters are not supported.
- A follower that receives a snapshot it cannot decode exits through the fail-closed path. Its previous on-disk state is untouched, because the restore happens before the save.
