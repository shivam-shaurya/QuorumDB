# syntax=docker/dockerfile:1
# Multi-stage build with two runtime targets (compose picks them):
#   node    - a QuorumDB node under its supervisor (PID 1)
#   gateway - REST API, telemetry, experiment runner and the web console
# Both run on a JRE 21 as a non-root user. Base images are pinned by multi-arch index digest (resolved 2026-12-20);
# to update: docker buildx imagetools inspect <image:tag>, replace the digest, rebuild and rerun the smoke tests.

FROM node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM eclipse-temurin:21-jdk@sha256:a23dfdaf46f0fed2a5332565fe504fc02cfe0149ca68f6a58722ab96020cf68d AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
COPY kv kv
COPY storage storage
COPY raft-core raft-core
COPY contracts contracts
COPY node node
COPY client client
COPY gateway gateway
COPY standalone standalone
COPY benchmarks benchmarks
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon --console=plain :node:installDist :client:installDist :gateway:installDist

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b AS runtime-base
RUN useradd --system --uid 10001 --home-dir /nonexistent quorumdb && mkdir /data && chown quorumdb /data

FROM runtime-base AS node
COPY --from=build /src/node/build/install/quorumdb-node /opt/quorumdb-node
COPY --from=build /src/client/build/install/quorumdb /opt/quorumdb
USER quorumdb
VOLUME /data
EXPOSE 7001 7101 7201 7301
# The supervisor starts the node as a child process and can SIGKILL/start it (ADR 0014); no Docker socket needed.
ENTRYPOINT ["java", "-Xmx48m", "-cp", "/opt/quorumdb-node/lib/*", "io.quorumdb.node.Supervisor", "/opt/quorumdb-node/bin/quorumdb-node"]

FROM runtime-base AS gateway
COPY --from=build /src/gateway/build/install/quorumdb-gateway /opt/quorumdb-gateway
COPY --from=web /web/dist /opt/quorumdb-gateway/web
USER quorumdb
EXPOSE 8080
ENTRYPOINT ["/opt/quorumdb-gateway/bin/quorumdb-gateway"]
