# ADR 0014: Gateway, real telemetry and a constrained fault lab without the Docker socket

- Status: Accepted (2026-12-20, v0.5).

## Context
v0.5 asks for:
- a working developer console whose numbers come from the running cluster;
- a REST gateway;
- telemetry;
- guided failure experiments that run against real processes, with expected-versus-observed results.

The spec forbids certain things for public use:
- mounting the Docker socket;
- arbitrary commands;
- privileged networking or filesystem access from web processes.

It also asks for:
- a constrained controller with hardcoded node ids and commands;
- an authenticated admin;
- exclusive experiment leases;
- automatic heal and restart;
- reset.

Two things in v0.4 blocked this:
- the nodes exposed only `Status`;
- the only way to kill a node was `docker compose kill`, a host-level action.

## Decision

**1. Read-only telemetry on the node (`observe.proto`, client port).**
- `Observe.Telemetry` returns, from the node's event loop:
  - its own `NodeStatus`;
  - a boot id (random per process) and the start time;
  - `StorageStats`: log bytes and first index, snapshot index, term and size, appends, fsync count with avg/max/last time measured around every `FileChannel.force` in `DurableLog`, hard-state writes, conflict truncations, snapshots taken and installed, recovery figures, keys, dedup records;
  - the leader's per-peer `matchIndex`/`nextIndex`;
  - new events from a 500-entry ring (ROLE, LEADERSHIP_LOST, STARTED, SNAPSHOT, SNAPSHOT_RESTORED, SNAPSHOT_INSTALLED, TRUNCATE, ISOLATION).
- `Observe.Log` returns at most 200 entries starting at an index: term, type, key, request id and value **length**. Values are never exposed.
- These reads are cheap and run on the loop, so they are consistent with the Raft state at that instant.
- It is still each node's own view; nothing is aggregated or claimed as cluster truth.

**2. A private, token-guarded admin service on the node (`admin.proto`, admin port 7201).**
- It has exactly one operation: `SetIsolation(isolated, ttl 1..300 s)`.
- While on, the node drops every outgoing peer message and answers incoming peer RPCs with UNAVAILABLE. Client RPCs still work.
- It is an **application-level partition**, not an iptables or network fault. The TTL is enforced inside the node, so isolation heals itself even if the gateway dies.
- The server is not started unless `QUORUMDB_ADMIN_TOKEN` is set: at least 16 characters, environment only, never logged.
- A gRPC interceptor compares `authorization: Bearer <token>` in constant time.

**3. A supervisor as PID 1 in each node container (`io.quorumdb.node.Supervisor`, port 7301).**
- It launches the node as a child process and offers three routes:
  - `GET /health`;
  - `POST /v1/kill`: a real SIGKILL via `Process.destroyForcibly`, with no shutdown hooks;
  - `POST /v1/start`.
- Both POST routes need the same token. They return 403 when no token is configured and 401 when it is wrong.
- A watchdog restarts a child that exits by itself (e.g. fail-closed code 70) after 1 s.
- It also starts a child that an operator left stopped longer than `QUORUMDB_MAX_DOWN_SECONDS` (default 120). This is the "automatic heal" for a forgotten or abandoned experiment.
- Node ids and commands are fixed by container configuration. The API takes no arguments, so it cannot run anything else.
- No Docker socket, host access or privileged mode is needed.
- Compose's `restart: unless-stopped` still covers a crashed supervisor.

**4. Gateway (`gateway` module, JDK `HttpServer` + Gson; no web framework).**
- REST v1 (see API.md): commands map onto `QuorumClient` with explicit outcomes:
  - COMMITTED → 200 (request conflict 409);
  - UNKNOWN → 504 with "retry with the same id";
  - NOT_EXECUTED → 503 (400 for invalid);
  - over the rate limit → 429, and nothing is sent.
- Demo limits:
  - key regex `[A-Za-z0-9_.:-]{1,128}`, values ≤ 1 KiB, body ≤ 16 KiB;
  - a global token-bucket rate limit (default 50/s, burst 100).
- A telemetry poller calls every node's `Observe.Telemetry` (400 ms deadline) and its supervisor's `/health` every 500 ms. It merges events into one ring and adds gateway-observed events (REACHABLE, UNREACHABLE, RESTART_OBSERVED when the boot id changes).
- A failed poll calls `resetConnectBackoff()` so a restarted node is seen within one poll. Without that, gRPC's exponential backoff delayed it by seconds.
- Metrics are labelled **gateway-observed**: ops/s over 10 s, outcome counts, and committed-latency p50/p95/p99 (nearest rank) over 60 s. They cover only commands sent through `/api/v1/commands`. Lab commands are not counted.

**5. Lab (experiment runner inside the gateway).**
- Six fixed scenarios matching the spec's guided experiments. Each step records expected, observed and ok; ok is null for informational steps. Verdicts come from what the cluster actually returned.
- Exclusive lease: one run at a time (`AtomicReference`); a second start returns 409.
- Heal in `finally`: clear isolation, start every node, wait for a leader. The run's final status is published **after** heal and lease release. This fixed a race found in testing, where a client saw PASSED while heal still ran and got 409 on its next start.
- Every lab key is prefixed `lab:<runId>:`, so runs never touch other data.
- The last 20 runs are kept in memory.
- Disabled unless the gateway has the token and admin and supervisor addresses for every node.

**6. Web console (`web/`, React 19 + Vite 8 + TypeScript 7).**
- Served by the gateway from `QUORUMDB_WEB_DIR` on the same origin, so CORS is not needed. Responses carry a strict CSP, nosniff, `frame-ancestors 'none'` and no-referrer.
- Path traversal is rejected; unknown paths fall back to the SPA.
- Polling only, 1–2 s. Every value shown comes from an API response or carries a label (e.g. Benchmarks says none have been run).
- The token is typed into the Experiments page and kept only in component state, not in storage.

## Deviations from the spec text, recorded rather than hidden
- **No Prometheus or OpenTelemetry endpoint.** Telemetry is a purpose-built gRPC service plus gateway JSON. A `/metrics` exporter can be added in v0.6 if benchmarks need it.
- **No separate frontend container.** The gateway serves the static bundle, which leaves one less public surface.
- **Experiment 3 isolation is application-level.** Real packet loss, asymmetric partitions and latency injection are not covered.
- **Process kill, not container kill.** SIGKILL hits the node JVM. The container and its supervisor stay, which is also how the watchdog heals.
- The lab is **local-only**, as Compose binds `127.0.0.1:8080`. Public hosting would additionally need quotas per visitor, TLS, a prestarted isolated sandbox and reset. That needs the user's approval and is not done.

## Alternatives considered
- Mounting the Docker socket into the gateway to call `docker kill`: rejected. It grants root-equivalent host control, which the spec explicitly forbids.
- iptables or `tc` partitions: would need `NET_ADMIN` capabilities, and the result would differ across Docker Desktop and Linux.
- A full metrics stack (Prometheus + Grafana): heavier and adds containers, and the console needs only these figures.
- WebSocket or SSE push: polling at 500 ms–2 s is simpler, and the event-ring cursor (`after=`) already avoids duplicates.

## Consequences and risks
- The admin token is shared by nodes, supervisors and the gateway, with no per-user identity or rotation. It travels in plaintext on the Compose network and over localhost in the browser.
- Supervisor HTTP is a tiny hand-written JDK server; only the three routes exist.
- Telemetry polling costs about 2 RPCs per node per second on the loop thread. That is cheap but unmeasured under load.
- The console's view is up to one poll interval old, and every card shows "observed N ms ago".
- The gateway is a single process with no HA. If it dies, the cluster keeps working, but the console and lab stop.
