# StepForge

**StepForge** is a headless, multi-tenant durable task orchestration, AI agent runtime, and sandboxed execution engine built in TypeScript (Node.js, Hono, PostgreSQL, Redis, Docker).

It guarantees reliable workflow completion, idempotent step-level retries across ungraceful worker crashes (`SIGKILL` / OOM), multi-tenant concurrency fairness, Human-in-the-Loop (`WAITING_HUMAN`) suspend/resume with zero lease blocking, structured LLM/tool checkpointing, and secure, isolated step execution inside resource-capped ephemeral Docker containers.

---

## Architecture Overview

```
                                +-------------------+
                                |    HTTP Clients   |
                                +---------+---------+
                                          |
                                          v
                               +---------------------+
                               |  Hono HTTP Engine   |
                               | (/runs, /approve,   |
                               |  /reject, /tenants) |
                               +----------+----------+
                                          |
                       (Atomic Write: Run + Outbox Event)
                                          |
                                          v
                         +--------------------------------+
                         |     PostgreSQL (State Store)   |
                         |  - runs                        |
                         |  - step_checkpoints            |
                         |  - run_approvals               |
                         |  - outbox_events               |
                         |  - tenants                     |
                         +---------------+----------------+
                                         |
                             (Poller / SKIP LOCKED)
                                         |
                                         v
                           +---------------------------+
                           |   Transactional Outbox    |
                           |         Publisher         |
                           +-------------+-------------+
                                         |
                                 (XADD Stream Events)
                                         v
                           +-----------------------------+
                           |    Redis Stream & State     |
                           |  - Stream: stepforge:tasks  |
                           |  - DelayQueue: delayed_tasks|
                           |  - Lua Concurrency Engine   |
                           |  - Tenant Lease Sets        |
                           +-------------+---------------+
                                         |
                             (XREADGROUP / Worker Loop)
                                         |
                                         v
                    +----------------------------------------+
                    |              Worker Pool               |
                    |  - Lua Lease Acquisition & Heartbeat   |
                    |  - Step Runner (run/llm/tool/sandbox)  |
                    |  - HITL Suspend/Resume (WAITING_HUMAN) |
                    |  - State Machine Transitions (Postgres)|
                    +--------------------+-------------------+
                                         |
                    +--------------------+-------------------+
                    |                                        |
                    v                                        v
       +--------------------------+             +--------------------------+
       | Internal JS/TS Executors |             | Ephemeral Docker Sandbox |
       | (LLM / Tool / HITL Gates)|             | (--cpus, --memory,       |
       |                          |             |  --network=none, tmpfs)  |
       +--------------------------+             +--------------------------+
                    ^
                    |
       +------------+---------------+
       |   Background Lease Reaper  |
       | (Crash / SIGKILL Recovery) |
       +----------------------------+
```

---

## Core Invariants & Guarantees

### 1. Transactional Outbox (Dual-Write Prevention)
- Run creation (`RUN_CREATED`), retry scheduling (`RUN_RETRY`), and HITL resumption (`RUN_RESUMED`) write state updates and outbox events inside the **exact same PostgreSQL transaction**.
- Avoids distributed transaction anomalies between PostgreSQL and Redis.
- An `OutboxPoller` continuously sweeps pending records using `SELECT ... FOR UPDATE SKIP LOCKED` where `status = 'PENDING' AND available_at <= NOW()`, publishes to Redis Streams via `XADD`, transitions ready runs to `QUEUED`, and marks the outbox event as `PUBLISHED`.

### 2. Multi-Tenant Fairness & Lua Concurrency Rate-Limiter
- Every tenant has an assigned `max_concurrency` quota.
- Workers atomically evaluate quota and acquire leases using an atomic Redis Lua script ([acquire_lease.lua](src/redis/scripts/acquire_lease.lua)):
  - Purges expired leases from the tenant's active sorted set.
  - Grants or renews a lease if active count is strictly below `max_concurrency`.
  - If quota is exceeded, returns `0`. The worker immediately `XACK`s the stream message and places the task into a delayed retry sorted set (`stepforge:delayed_tasks`) handled by `DelayQueue` with decorrelated jitter, preventing noisy-neighbor starvation.

### 3. Step Checkpoint Memoization (`step.run`)
- Workflows execute with **at-least-once step execution with transactional checkpointing and idempotency-key deduplication**:
  ```typescript
  const inventory = await step.run('reserve-inventory', async () => {
    return await api.reserveItems(run.input.items);
  });
  ```
- Before executing any step, `step_checkpoints(run_id, step_key)` is checked.
- If a `COMPLETED` checkpoint exists, its output is returned **immediately without re-executing `fn()`**.
- On cache miss, `fn()` executes and its output is atomically committed to PostgreSQL. **Crash boundary**: if a worker receives `SIGKILL` *after* `fn()` performs an external side effect and *before* the checkpoint commit completes, the step will re-execute on retry—downstream external APIs should still honor idempotency keys for end-to-end duplicate safety. Once the checkpoint commits, subsequent retries skip `fn()`.

### 4. Lease Reaping & Crash Recovery (`SIGKILL` / OOM)
- While running, workers renew an active lease heartbeat every 3 seconds (updating Redis and PostgreSQL `runs.lease_expires_at`).
- If a worker is abruptly killed by the OS kernel (`SIGKILL`, node termination, out-of-memory error), its lease will expire.
- A background `LeaseReaper` identifies runs `WHERE status = 'RUNNING' AND lease_expires_at < NOW()`.
- Reclaims the orphaned run, increments `attempt_count`, applies exponential backoff with full jitter, and emits a retry event to `outbox_events`.
- If `attempt_count >= max_attempts`, the run transitions safely to `DEAD_LETTER`.

### 5. Ephemeral Resource-Capped Docker Sandbox (`step.runSandboxed`)
- For untrusted or sandboxed tasks, `step.runSandboxed(stepKey, options)` runs tasks in ephemeral containers:
  - `--cpus="1.0"`: CPU capping.
  - `--memory="256m" --memory-swap="256m"`: Hard memory limit with swap disabled.
  - `--pids-limit=64`: Fork-bomb prevention.
  - `--network=none`: Air-gapped container with zero inbound or outbound network access.
  - `--read-only`: Read-only root filesystem.
  - `--tmpfs /tmp:rw,noexec,nosuid,size=64m`: Sandboxed scratchpad.
  - Hard timeout timer: guaranteed container termination via `docker kill` if elapsed.
  - Inherits the exact same checkpoint memoization guarantees as native steps (`step_type = 'SANDBOX'`).

### 6. Human-in-the-Loop Suspend & Resume (`step.waitForApproval`)
- Long-running agents can pause safely before high-impact actions without occupying worker threads or tenant concurrency quotas:
  ```typescript
  const approval = await step.waitForApproval('confirm-refund-write', {
    amount: plan.amount,
    orderId: order.id,
  });
  ```
- If the gate in `run_approvals` is already `APPROVED`, `waitForApproval` returns the memoized approval payload immediately.
- If `PENDING` (or absent), it atomically persists the gate in `run_approvals`, transitions `runs.status` to `WAITING_HUMAN`, clears lease fields without consuming retry attempts, invokes `onSuspend()` to stop heartbeats and release the worker's Redis concurrency lease (`active_leases` drops to `0`), and halts execution cleanly via `RunSuspendedError`.
- Calling `POST /api/v1/runs/:runId/approve` or `/reject` records the human decision and atomically inserts a `RUN_RESUMED` outbox event so a worker picks up the run and resumes from saved checkpoints. Rejected gates throw `ApprovalRejectedError` (routing uncaught rejections straight to `DEAD_LETTER`).

### 7. Agent LLM & Tool Step Helpers (`step.llm` / `step.tool`)
- **`step.llm(stepKey, fn, options?)`**: Tracks execution `latencyMs`, `model`, and `tokenUsage` (either via `helpers.recordUsage(...)` or inferred from `usage`/`tokenUsage`/`tokens` on the output) in `step_checkpoints.metadata` with `step_type = 'LLM'`.
- **`step.tool(toolName, args, fn, options?)`**: Generates a deterministic canonical-JSON SHA-256 checkpoint key (`tool:<toolName>:<hash>`) unless overridden, recording `{ toolName, args, latencyMs, executedAt }` in `step_checkpoints.metadata` with `step_type = 'TOOL'`.
- Both wrappers share the same at-least-once execution model with transactional PostgreSQL checkpoint memoization.

---

## Quickstart

### 1. Prerequisites
- Docker & Docker Compose
- Node.js 20+

### 2. Start PostgreSQL & Redis
```bash
docker compose up -d postgres redis
```

### 3. Install Dependencies
```bash
npm install
```

### 4. Start the Full Runtime (API + OutboxPoller + DelayQueue + LeaseReaper + Worker)
```bash
DATABASE_URL=postgresql://stepforge:${POSTGRES_PASSWORD}@localhost:5432/stepforge \
REDIS_URL=redis://localhost:6379 \
npm run dev
```
This runs migrations (`001_initial_schema.sql`, `002_agent_runtime.sql`), starts the Hono HTTP server, `OutboxPoller`, `DelayQueue`, `LeaseReaper`, and `Worker` (with a default echo workflow handler for unregistered workflow names), and supports graceful `SIGINT`/`SIGTERM` shutdown.

---

## Quick Inspection & HITL Walkthrough

Inspect live runs, memoized step checkpoints, and `WAITING_HUMAN` approval gates directly from your terminal with the read-only CLI:

```bash
# 1. List the 20 most recent runs
npm run inspect -- runs

# 2. Inspect a single run, ordered step_checkpoints, and run_approvals
npm run inspect -- run <runId>

# 3. List WAITING_HUMAN runs with copy-paste approve/reject curl commands
npm run inspect -- pending-approvals
```

*(Uses `DATABASE_URL` and optional `STEPFORGE_URL`, defaulting to `postgresql://postgres:postgres@localhost:5432/stepforge` and `http://localhost:3000`.)*

### 60-Second End-to-End Walkthrough

```bash
# 1. Create a tenant
curl -s -X POST http://localhost:3000/api/v1/tenants \
  -H "Content-Type: application/json" \
  -d '{"id":"acme","name":"Acme Corp","maxConcurrency":5}' | jq

# 2. Trigger a workflow run (copy the returned run.id)
curl -s -X POST http://localhost:3000/api/v1/workflows/echo-demo/runs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-run-001" \
  -d '{"tenantId":"acme","input":{"orderId":"ORD-999","amount":75}}' | jq

# 3. Inspect recent runs and step checkpoints
npm run inspect -- runs
npm run inspect -- run <runId>

# 4. For workflows paused at step.waitForApproval() (WAITING_HUMAN):
#    List pending gates and run the printed approve command
npm run inspect -- pending-approvals
curl -s -X POST http://localhost:3000/api/v1/runs/<runId>/approve \
  -H "Content-Type: application/json" \
  -d '{"gateKey":"confirm-refund-write","payload":{"approvedBy":"ops-lead"}}' | jq

# 5. Re-inspect to verify resumed completion and memoized checkpoints
npm run inspect -- run <runId>
```

---

## Production Deployment, Health Probes & Backup/Restore

Designed for running on an **Azure VM** (or any Linux cloud VM) with Docker Engine and Docker Compose v2 so `stepforge` can mount `/var/run/docker.sock` and execute `step.runSandboxed()` containers directly.

### 1. Pre-warm the Sandbox Base Image & Start the Stack
```bash
git clone https://github.com/Sanjeev-Chakaravarthy/StepForge.git && cd StepForge

# Pre-pull the ephemeral sandbox image used by step.runSandboxed()
docker pull node:20-alpine

# Match host Docker socket GID when running StepForge as non-root `node`
DOCKER_GID=$(stat -c '%g' /var/run/docker.sock 2>/dev/null || echo 0) \
STEPFORGE_API_KEY="replace-with-a-strong-unique-32plus-char-key" \
POSTGRES_PASSWORD="replace-with-strong-db-password" \
DATABASE_URL="postgresql://stepforge:replace-with-strong-db-password@postgres:5432/stepforge" \
docker compose -f docker-compose.prod.yml up -d --build
```
- **Network & container hardening**: [docker-compose.prod.yml](docker-compose.prod.yml) keeps PostgreSQL and Redis on an `internal: true` `backend` network with zero published host ports, binds `stepforge` to `127.0.0.1:${PORT:-3000}:3000`, sets CPU/memory/PID caps and `json-file` log rotation (`10m` × `3`), and runs as non-root `USER node` under `/sbin/tini` (`stop_grace_period: 30s`).
- **Auth**: Enforces `Authorization: Bearer $STEPFORGE_API_KEY` across `/api/v1/*` whenever `STEPFORGE_API_KEY` is set.

### 2. Health Probes & Graceful `SIGTERM` Drain
- **`GET /health`** *(public liveness)*: Returns `200 OK` (`{ status: "ok", uptimeSeconds, timestamp }`) with no DB/Redis I/O so transient dependency blips do not cause container restart loops.
- **`GET /ready`** *(public readiness)*: Queries PostgreSQL (`SELECT 1`) and Redis (`PING`) in parallel with a `1500ms` fail-fast timeout. Returns `200 OK` when healthy, `503 not_ready` if a dependency fails, and `503 shutting_down` immediately upon `SIGTERM`/`SIGINT` while HTTP sockets drain (`<= 5s`) and `Worker.stop()` finishes the active step and defers unstarted stream batch items back to `DelayQueue`.

### 3. PostgreSQL Backup & Restore
```bash
# Dump PostgreSQL from docker-compose.prod.yml into backups/stepforge-<UTC>.sql
./scripts/backup.sh

# Restore from a dump file (fails fast via ON_ERROR_STOP=1)
./scripts/restore.sh backups/stepforge-<UTC>.sql
```

### 4. Automatic HTTPS Reverse Proxy with Caddy + `sslip.io`
Point an `sslip.io` hostname derived from your Azure VM public IP (e.g., `20.244.3.220` → `20-244-3-220.sslip.io`) to `localhost:3000` in `/etc/caddy/Caddyfile`:

```caddyfile
20-244-3-220.sslip.io {
    reverse_proxy localhost:3000
}
```
Reload Caddy to provision Let's Encrypt TLS automatically:
```bash
sudo systemctl reload caddy
curl -s https://20-244-3-220.sslip.io/health
curl -s https://20-244-3-220.sslip.io/ready
```

### 5. Cost-Saving Deallocation & IP Change Recovery
- On Azure, **Stop (Deallocate)** the VM from the Azure Portal / CLI when idle so compute charges pause and cloud credits last longer.
- Docker containers restart automatically (`restart: unless-stopped`) when the VM boots back up. If the VM receives a new dynamic public IP after deallocation, update `/etc/caddy/Caddyfile` with the new `https://<dashed-ip>.sslip.io` hostname and reload Caddy:
  ```bash
  sudo nano /etc/caddy/Caddyfile
  sudo systemctl reload caddy
  ```

---

## API Reference

*(When `STEPFORGE_API_KEY` is set, include `-H "Authorization: Bearer $STEPFORGE_API_KEY"` on all `/api/v1/*` requests; `GET /health` remains public.)*

### Create Tenant
```bash
curl -s -X POST http://localhost:3000/api/v1/tenants \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $STEPFORGE_API_KEY" \
  -d '{
    "id": "tenant-corp-a",
    "name": "Acme Corp",
    "maxConcurrency": 5
  }'
```

### Submit Workflow Run (Idempotent)
```bash
curl -s -X POST http://localhost:3000/api/v1/workflows/order-fulfillment/runs \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $STEPFORGE_API_KEY" \
  -H "Idempotency-Key: order-req-12345" \
  -d '{
    "tenantId": "tenant-corp-a",
    "input": {
      "orderId": "ORD-999",
      "amount": 199.50
    }
  }'
```

### Approve or Reject a Paused (`WAITING_HUMAN`) Run
```bash
curl -s -X POST http://localhost:3000/api/v1/runs/4f3b7d1e-2c8a-4d9f-9a1b-3e5c7d8f9a0b/approve \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $STEPFORGE_API_KEY" \
  -d '{
    "gateKey": "confirm-refund-write",
    "payload": {
      "approvedBy": "ops-lead-alice",
      "note": "Verified customer receipt"
    }
  }'
```
*(Or `POST /api/v1/runs/:runId/reject` with the same body shape; `gateKey` is optional when there is a single pending gate.)*

### Query Run, Step Checkpoints & Approvals
```bash
curl -s http://localhost:3000/api/v1/runs/4f3b7d1e-2c8a-4d9f-9a1b-3e5c7d8f9a0b \
  -H "Authorization: Bearer $STEPFORGE_API_KEY"
```
Response:
```json
{
  "run": {
    "id": "4f3b7d1e-2c8a-4d9f-9a1b-3e5c7d8f9a0b",
    "tenant_id": "tenant-corp-a",
    "workflow_name": "ai-refund-agent",
    "status": "COMPLETED",
    "attempt_count": 1,
    "output": { "refunded": true }
  },
  "checkpoints": [
    {
      "step_key": "plan-refund",
      "step_type": "LLM",
      "status": "COMPLETED",
      "metadata": {
        "model": "gemini-2.5-pro",
        "tokenUsage": { "promptTokens": 180, "completionTokens": 45, "totalTokens": 225 },
        "latencyMs": 12
      },
      "output": { "action": "issue_refund", "amount": 75 }
    },
    {
      "step_key": "tool:fetch-order-status:a1b2c3d4e5f6",
      "step_type": "TOOL",
      "status": "COMPLETED",
      "metadata": {
        "toolName": "fetch-order-status",
        "args": { "orderId": "ORD-999" },
        "latencyMs": 4
      },
      "output": { "paidAmount": 75, "status": "delivered" }
    }
  ],
  "approvals": [
    {
      "gate_key": "confirm-refund-write",
      "status": "APPROVED",
      "prompt_data": { "proposedAction": "issue_refund", "amount": 75 },
      "payload": { "approvedBy": "ops-lead-alice", "note": "Verified customer receipt" },
      "resolved_at": "2026-11-25T08:12:40.000Z"
    }
  ]
}
```

---

## Test Verification Suite

All 5 slices and the full wired server runtime are validated by end-to-end integration tests using real PostgreSQL 16 and Redis 7 containers via Testcontainers:

```bash
npm run typecheck
npm test
```

### Test Suite Summary:
```
 ✓ tests/unit/auth.test.ts (3 tests)
   - Optional Bearer auth middleware (open when STEPFORGE_API_KEY unset/blank, 401 on /api/v1/*, /health & /ready public)

 ✓ tests/unit/health.test.ts (4 tests)
   - Separate /health (liveness) vs /ready (dependency + shutting_down readiness) and probe fail-fast timeout

 ✓ tests/unit/lease.test.ts (4 tests)
   - Enforces heartbeat_interval < lease_ttl invariant, scaled defaults, and LeaseReaper bounds

 ✓ tests/integration/slice1.test.ts (11 tests)
   - Schema creation, constraints, partial indexes
   - Idempotency key handling and deduplication
   - Outbox polling with FOR UPDATE SKIP LOCKED and available_at backoff delay

 ✓ tests/integration/slice2.test.ts (6 tests)
   - Atomic Redis Lua lease acquisition, renewOnly expiry protection, and automatic expiration purging
   - 500-job flood: Tenant A adheres strictly to max_concurrency = 2
   - Anti-starvation: Tenant B executes unhindered despite Tenant A flood
   - Lease reaper crash recovery and dead-letter queueing

 ✓ tests/integration/slice3.chaos.test.ts (1 test)
   - Process-level chaos test: OS child worker killed via SIGKILL mid-step
   - Lease reaper recovery by healthy worker
   - Proves already-checkpointed Steps 1 & 2 do not re-execute on post-SIGKILL recovery

 ✓ tests/integration/slice4.sandbox.test.ts (4 tests)
   - Docker sandbox stdin/stdout JSON protocol (cpus, memory, pids-limit, read-only rootfs, tmpfs)
   - Hard timeout kill enforcement (docker kill)
   - --network=none air-gap isolation
   - Durable step memoization of sandboxed outputs

 ✓ tests/integration/slice5.agent.test.ts (3 tests)
   - Idempotent 002_agent_runtime.sql migration (WAITING_HUMAN, run_approvals, checkpoint metadata)
   - Full AI agent HITL flow: step.llm -> step.tool -> step.waitForApproval -> /approve -> step.runSandboxed -> COMPLETED
   - Verifies Redis active leases drop to 0 in WAITING_HUMAN (no blocking) and already-checkpointed LLM/tool steps do not re-execute
   - /reject resumption and DEAD_LETTER handling

 ✓ tests/integration/runtime.e2e.test.ts (3 tests)
   - Wired startRuntime() executing queued runs to COMPLETED via echo handler
   - Spawning server/index.ts dev process, completing runs, and exiting 0 cleanly on SIGTERM
   - Worker.stop() draining active step while deferring unstarted batch messages to DelayQueue

 ✓ tests/integration/cli.inspect.test.ts (4 tests)
   - Read-only CLI inspection (runs table, run summary + checkpoints/approvals, pending-approvals curl output)

 Test Files  10 passed (10)
      Tests  43 passed (43)
```
*(Production stack configuration also validated via `docker compose -f docker-compose.prod.yml config`, and container runtime verified end-to-end with `stepforge:local` against PostgreSQL 16 + Redis 7.)*

---

## Load & Noisy-Neighbor Benchmarks

A reproducible `k6` noisy-neighbor benchmark is provided in [benchmarks/noisy_neighbor.js](benchmarks/noisy_neighbor.js).

### Running the Benchmark:
```bash
k6 run benchmarks/noisy_neighbor.js
```

### Performance Criteria:
- **Tenant A (Flooder)**: Flooding at 50 requests/sec with `max_concurrency = 2`.
- **Tenant B (Steady)**: 5 requests/sec with `max_concurrency = 5`.
- **Evaluated Invariants**:
  - $p95 < 250\text{ms}$ latency for Tenant B.
  - Zero dropped requests (`http_req_failed < 0.01`).
  - Tenant A actively throttles and defers to delayed queues without monopolizing worker capacity.

### Measured Benchmark Results

Results from a 30-second noisy-neighbor run against `localhost:3000` (`k6 v2.4.0`, PostgreSQL 16, Redis 7):

- **Total HTTP requests**: `1,654` (`~55.10 req/s`), `0.00%` failure rate, `1,652/1,652` checks passed (`100%`)
- **`tenant_a_flood` (50 iters/s)**: `avg 4.46ms`, `med 4.23ms`, `p90 6.12ms`, `p95 6.73ms`, `max 14.39ms`
- **`tenant_b_steady` (5 iters/s)**: `avg 3.81ms`, `med 3.70ms`, `p90 4.52ms`, `p95 4.70ms`, `p99 7.85ms`, `max 16.51ms`
- **Overall iteration duration**: `avg 4.90ms`, `p95 7.41ms`, `max 18.18ms`

| Scenario / Metric | Rate | avg | med | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| `tenant_a_flood` (`http_req_duration`) | 50 iters/s | 4.46ms | 4.23ms | 6.12ms | 6.73ms | — | 14.39ms |
| `tenant_b_steady` (`http_req_duration`) | 5 iters/s | 3.81ms | 3.70ms | 4.52ms | 4.70ms | 7.85ms | 16.51ms |
| Overall `iteration_duration` | ~55.10 req/s | 4.90ms | — | — | 7.41ms | — | 18.18ms |

---

## Level 1 Crash-Recovery Benchmark

To empirically validate lease/heartbeat safety and quantify crash-recovery latency under real OS process kills (`SIGKILL`), [experiments/level1-lease-recovery/](experiments/level1-lease-recovery/README.md) sweeps **3 lease TTLs** (`2s`, `5s`, `15s` with scaled heartbeats `500ms`, `1s`, `3s`) × **3 worker `SIGKILL` rates** (`0%`, `10%`, `25%`) across **5 independent trials per configuration** after warm-up (`45` trials, `450` total workflow runs).

```bash
npx tsx experiments/level1-lease-recovery/run.ts
```

- **Environment**: `Apple M4` (`10` cores, `16,384 MB` RAM), `darwin 27.2.0` (`arm64`), `Node v26.14.0`, `PostgreSQL 16.16` + `Redis 7.4.12` (Testcontainers)
- **Raw artifacts**: [experiments/level1-lease-recovery/results/level1-2026-12-09T09-07-50-341Z.csv](experiments/level1-lease-recovery/results/level1-2026-12-09T09-07-50-341Z.csv) and [experiments/level1-lease-recovery/results/level1-2026-12-09T09-07-50-341Z.json](experiments/level1-lease-recovery/results/level1-2026-12-09T09-07-50-341Z.json)

### 9-Configuration Summary (`5` trials / `50` runs per cell)

| `lease_ttl_ms` | `heartbeat_ms` | `reaper_ms` | `crash_rate` | Completed | DLQ Rate | Crashes / Recovered | False Positives | Post-Ckpt Duplicates | Pre-Ckpt Re-execs | Latency p50 / p95 / p99 (ms) | Reclaim Delay p50 / p95 (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2000 | 500 | 250 | 0% | 50/50 | 0.00 | 0 / 0 | 0 | 0 | 0 | 727 / 2353 / 2360 | 0 / 0 |
| 2000 | 500 | 250 | 10% | 50/50 | 0.00 | 5 / 5 | 0 | 0 | 5 | 1098 / 2692 / 3746 | 2020 / 2156 |
| 2000 | 500 | 250 | 25% | 49/50 | 0.02 | 14 / 14 | 0 | 0 | 13 | 1377 / 5318 / 6397 | 2100 / 2169 |
| 5000 | 1000 | 500 | 0% | 50/50 | 0.00 | 0 / 0 | 0 | 0 | 0 | 439 / 711 / 717 | 0 / 0 |
| 5000 | 1000 | 500 | 10% | 50/50 | 0.00 | 9 / 9 | 0 | 0 | 9 | 568 / 6309 / 11436 | 5376 / 5430 |
| 5000 | 1000 | 500 | 25% | 50/50 | 0.00 | 10 / 10 | 0 | 0 | 10 | 570 / 6226 / 6243 | 5116 / 5398 |
| 15000 | 3000 | 1000 | 0% | 50/50 | 0.00 | 0 / 0 | 0 | 0 | 0 | 435 / 717 / 721 | 0 / 0 |
| 15000 | 3000 | 1000 | 10% | 50/50 | 0.00 | 7 / 7 | 0 | 0 | 7 | 562 / 16296 / 16427 | 15548 / 16087 |
| 15000 | 3000 | 1000 | 25% | 49/50 | 0.02 | 20 / 20 | 0 | 0 | 19 | 842 / 32368 / 46479 | 15549 / 15929 |

### Key Trade-offs Observed
- **Zero false-positive reclamations**: `false_positive_reclamations = 0` across all `450` runs (`45` trials), confirming `heartbeat_interval < lease_ttl` prevents healthy workers from losing leases.
- **Zero post-checkpoint duplicates**: `post_checkpoint_duplicates = 0` across all `65` injected `SIGKILL` crashes; committed `step_checkpoints` never re-executed on recovery.
- **Pre-checkpoint crash window**: `SIGKILL` injected inside an uncommitted step caused `63` pre-checkpoint re-executions across `65` crashes (while `2` runs exhausted `max_attempts` at `25%` crash rate and landed in `DEAD_LETTER`), empirically demonstrating **at-least-once step execution** before checkpoint commit.
- **Recovery latency vs. lease TTL**: Median lease reclamation delay scaled directly with `lease_ttl_ms` (`2020–2100ms` at `2s`, `5116–5376ms` at `5s`, `15548–15549ms` at `15s`), trading off tail recovery latency (`p95` under `25%` crash rate: `5318ms` at `2s` vs. `32368ms` at `15s`) against lower heartbeat/reaper churn on longer leases.

### Future Benchmarks / Roadmap
- **Level 2 — Multi-Tenant Noisy-Neighbor Fairness Sweep (Planned)**: Multi-trial throughput/p95/p99 latency sweep across skewed `max_concurrency` allocations and burst flood ratios under active workers.
- **Level 3 — Ephemeral Sandbox Isolation & Overhead Benchmark (Planned)**: Multi-trial latency, cold-start overhead, memory/PID enforcement, and timeout-kill scaling across concurrent `step.runSandboxed()` workloads.
