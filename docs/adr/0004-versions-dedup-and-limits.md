# ADR 0004 — Versions, request deduplication and deterministic limits

- Status: Accepted (2026-12-18, v0.1)

## Decision
- **Version = log index** of the command that last wrote the key. Versions are unique and monotonic, so a delete followed by a recreate gets a new version and CAS has no ABA problem. Versions are always ≥ 1.
- **CAS expectation**: `OptionalLong`. Empty means the key must be absent; a value means the version must be equal. There is no sentinel `0` or `null`.
- **Dedup** keys on `(clientId, sequence)` and stores `(SHA-256 of canonical command bytes, original Result)`:
  - Same id and same payload returns the stored result without re-executing.
  - Same id with a different payload returns `RequestConflict` and changes nothing.
  - Covers all client commands, GET included (one logical read keeps its original result on retry). NOOP is not deduplicated.
  - Evaluated inside `apply()`, so it is replicated state: rebuilt by replay now, captured in snapshots in v0.4.
- **Limits** are part of the replicated semantics and must be equal on every replica:
  - key ≤ 256 UTF-8 bytes, value ≤ 64 KiB, clientId ≤ 64 bytes;
  - maxKeys 100 000 and maxDedupEntries 100 000. Exceeding them gives a deterministic `Rejected` result. Dedup records are never evicted in v1, because unsafe eviction would allow a retry to execute twice.

## Consequences
- A `Rejected(KEY_LIMIT)` result is itself deduplicated. A client must use a new request id after space is freed.
- After 100 000 request ids, every new request is rejected until a reset. Session expiry and garbage collection are out of scope for v1.
- Duplicates and conflicts still occupy a log index, because they are logged commands.
- Not exactly-once delivery in general: dedup only prevents a logical request from taking effect twice inside this database.
