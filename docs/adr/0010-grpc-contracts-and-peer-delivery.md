# ADR 0010 — gRPC/Protobuf contracts, one-way peer delivery, pinned versions

- Status: Accepted (2026-12-19, v0.3)

## Decision
- **Module `contracts`:** `raft.proto` (private peer protocol) and `kv.proto` (public client protocol v1), plus `KvProto`, the single place where KV domain types are mapped to and from the wire format. Generated code is excluded from `-Werror`.
- **Peer protocol:** one RPC, `RaftPeer.Deliver(Envelope) → Ack`, carrying any of RequestVote, RequestVoteResponse, AppendEntries and AppendEntriesResponse. Responses travel as separate Deliver calls, because `RaftNode` already models one-way messages (ADR 0007). `Ack` means "enqueued", not "processed".
- **Receiver checks:**
  - uint64 fields above `Long.MAX_VALUE` are rejected;
  - the record constructors validate contiguity and term bounds;
  - the `to` field must equal the receiver's id, otherwise INVALID_ARGUMENT;
  - unknown senders are ignored by `RaftNode`.
- **Pinned versions** (`gradle/libs.versions.toml`): gRPC 1.86.0, protobuf-java and protoc 3.25.9 (the protobuf version gRPC 1.86 itself declares), protobuf-gradle-plugin 0.10.1.

## Alternatives
- **Unary RequestVote/AppendEntries RPCs returning the response:** natural, but needs request/response correlation glue around the one-way core, and a slow follower would hold a call open.
- **Protobuf 4.x runtime:** newer, but gRPC 1.86 is built and tested against 3.25.x.

## Consequences
- Plaintext, unauthenticated peer traffic. It must stay on a private network (Compose network; not published). mTLS is future work.
- The `to` check turned a real misrouting bug (stale IP after a container restart) into safe, visible rejections. See ADR 0011.
