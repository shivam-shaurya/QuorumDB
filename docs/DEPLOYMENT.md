# Deployment guide

> **Status:** the local Docker Compose path is verified on macOS (Docker Desktop, linux/arm64). The cloud VM steps below are a **guide that has not been executed**: QuorumDB is not deployed anywhere and has no public URL. Public hosting needs the owner's explicit approval first.

## 1. Local (verified)
Requirements: Docker with Compose v2. Nothing else; the images build the Java and web code.

```sh
git clone <your repo> quorumdb && cd quorumdb
cp .env.example .env
echo "QUORUMDB_ADMIN_TOKEN=$(openssl rand -hex 16)" >> .env    # optional; enables experiments
docker compose up -d --build --wait                           # 3 nodes + gateway, all healthy
open http://127.0.0.1:8080                                    # console
scripts/compose-smoke.sh                                      # put/get, leader SIGKILL, restart, convergence
set -a; . ./.env; set +a; scripts/lab-smoke.sh                # the six guided experiments
```

| Stop or clean up | Effect |
|---|---|
| `docker compose down` | stops and removes containers; **data volumes are kept** |
| `docker compose up -d` | starts again on the same data (recovery runs on each node) |
| `docker compose down -v` | **DESTRUCTIVE**: also deletes `quorumdb_n1-data`, `quorumdb_n2-data` and `quorumdb_n3-data` |

## 2. Single cloud VM (guide, not executed)
This gives a demo with three containers on one host. It provides **no** hardware or zone independence: if the VM or its disk is lost, all three replicas are lost.

1. **VM:** Ubuntu 24.04 LTS, 2 vCPU, 4 GiB RAM, 20 GiB SSD. Open inbound 22 (from your IP only) and 443. Leave 8080 and 7001–7301 closed.
2. **Docker:** install Docker Engine and the compose plugin from Docker's apt repository. Add your user to the `docker` group, or use `sudo`.
3. **Code and config:** clone the repository. Create `.env` with a fresh token (`openssl rand -hex 32`) and `chmod 600 .env`. Never commit it.
4. **Remove direct node ports:** for a public host, delete the `ports:` lines of `n1`–`n3` in `docker-compose.yml` (or use an override file). Only the gateway should be reachable, through the proxy.
5. **Start:** `docker compose up -d --build --wait`, then run `scripts/compose-smoke.sh` on the VM.
6. **TLS reverse proxy** (Caddy as an example; it obtains certificates automatically for a DNS name pointing at the VM):
   ```
   demo.example.org {
       encode gzip
       basic_auth /api/v1/demo/* {
           # caddy hash-password; keep experiments behind a second credential
           admin <bcrypt-hash>
       }
       reverse_proxy 127.0.0.1:8080
   }
   ```
   `demo.example.org` is a placeholder, not a real deployment.
7. **Verify through the public route:** `curl https://<name>/api/v1/ready`, one PUT/GET through `/api/v1/commands`, one experiment, and the console in a browser.

Before exposing anything publicly, decide on the gaps listed in [SECURITY.md](SECURITY.md):
- the rate limit is global, not per visitor;
- there is one shared admin token;
- every visitor sees the same cluster.

The spec's prestarted, isolated sandbox per visitor, with automatic reset, is **not implemented**.

## 3. Operations
- **Health:** container health checks cover process health only. Quorum readiness is `GET /api/v1/ready` (observed, not a guarantee).
- **Logs:** `docker compose logs -f n1 gateway`. `FATAL:` means the node failed closed. Follow [RUNBOOK.md](RUNBOOK.md).
- **Backups:** there is no backup tool. Copying a volume while its node runs is not consistent. Never restore one node's volume under another node id (vote safety).
- **Upgrade:** `git pull && docker compose up -d --build --wait`. v0.5/v0.6 images read v0.4 volumes unchanged; rollback by checking out the previous version and rebuilding. Mixed-version clusters are unsupported, so upgrade all nodes together.
- **Tuning knobs** (in `.env`):
  - `QUORUMDB_SNAPSHOT_EVERY` (default 200 in Compose);
  - `QUORUMDB_MAX_BATCH` (group commit, default 256; 1 disables batching);
  - `QUORUMDB_RATE_LIMIT` (default 50/s).

## 4. Demo fallback
If no live deployment is available, the console can be shown locally with `docker compose up`. `scripts/lab-smoke.sh` prints every experiment step with its observed values. There is no recorded demo video yet.
