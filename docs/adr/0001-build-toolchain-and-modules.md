# ADR 0001 — Build toolchain and module boundaries

- Status: Accepted (2026-12-18, project setup)

## Context
The spec requires Java 21 and the Gradle Wrapper and asks for no empty modules. The dev machine has JDK 25 and 27 but not JDK 21. Gradle 9.9.3 is cached locally.

## Decision
- Gradle Wrapper 9.9.3, Kotlin DSL, one root `subprojects {}` block. No convention plugins yet.
- Compile with `options.release = 21`, so bytecode and the JDK API are checked against Java 21 whichever JDK runs Gradle. `-Xlint:all,-try -Werror`.
- CI runs on Temurin 21, so tests there run on an actual Java 21 runtime.
- Modules exist only once they hold code:
  - `kv`: pure deterministic state machine plus command codec. No dependencies, no I/O.
  - `storage`: custom log, directory lock and atomic file publication. Depends on nothing.
  - `standalone`: single-node DB and CLI. Depends on `kv` and `storage`.
  - Planned later: `raft-core` (v0.2), `node`/`contracts` (v0.3), `client`, `gateway`, `web` (v0.5).
- `storage` stores opaque payload bytes and knows nothing about KV commands, so Raft can reuse the same log in v0.2.
- JUnit 6.1.3 (Jupiter) through its BOM.

## Consequences
- Local tests ran on JDK 25, not 21. `--release 21` stops use of post-21 APIs, but runtime differences on 21 are covered only by CI, which has not run yet because nothing has been pushed.
- No Spring, gRPC or Protobuf until a module needs them (v0.3).
