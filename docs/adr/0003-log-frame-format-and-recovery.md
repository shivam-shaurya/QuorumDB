# ADR 0003 — Log frame format and fail-closed recovery rule

- Status: Accepted (2026-12-18, v0.1)

## Frame (big-endian)
`u32 magic "QDB1" | u8 version=1 | u32 payloadLen | i64 index | i64 term | u32 headerCrc32c | payload | u32 payloadCrc32c`

Overhead is 33 bytes per record. The header has its own checksum so that a corrupted length field is detected as corruption. Otherwise a length pointing past end-of-file would look like a torn tail and recovery would silently drop the following committed records. The first draft of this ADR had a single trailing CRC; the header CRC was added before any data existed.

## Recovery rule
Recovery truncates only a *demonstrably incomplete tail*:
1. a final fragment shorter than a header,
2. a final frame with a valid header checksum whose declared length runs past EOF,
3. a tail made entirely of zero bytes. Some filesystems persist a size extension before the data. A forced record never starts with zero bytes, because its magic is non-zero.

Everything else is fatal (`CorruptLogException`) and the file is left untouched: bad magic followed by non-zero bytes, a header or payload checksum mismatch in a complete frame, an unknown version, a length out of range, an index gap or a decreasing term.

## Durability barriers
- `append`: positional write loop, then `FileChannel.force(true)`. The caller may acknowledge only after it returns.
- `truncateSuffix` and tail truncation: `truncate`, then `force(true)`.
- Creating a new file: force the parent directory. `IDENTITY` uses temp + force + `ATOMIC_MOVE` + directory force.
- Any I/O error during a write poisons the log object. Only reopening, and so recovery, makes it usable again.
- `force(true)` rather than `force(false)`: Java only promises that `force(false)` flushes *content*. The file size is metadata that must be durable before appended records can be read back. An fdatasync-based optimization can be measured later.

## Trade-off accepted
A power cut can tear a multi-sector record so that the header and trailer survive but middle bytes do not. That shows up as a payload checksum mismatch, which this rule treats as fatal. We prefer to fail closed and need an operator over risking truncation of a committed record. In a cluster (v0.3+), the affected node stays down and the other two keep a majority.

## Assumptions (not verified on hardware)
- A successful `force` means the data survives power loss. On macOS, plain `fsync` may not flush the drive cache (`F_FULLFSYNC`). We have not verified which call the JDK makes there.
- Only process crashes are tested (SIGKILL). No power-cut testing has been done.
- Single file, at most 2^31-1 entries in the in-memory offset index. Segmentation arrives with compaction in v0.4.
