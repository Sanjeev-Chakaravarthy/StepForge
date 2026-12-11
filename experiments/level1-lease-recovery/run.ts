import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { PostgreSqlContainer, StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, StartedRedisContainer } from '@testcontainers/redis';
import { Redis } from 'ioredis';
import { createDbPool, type Pool } from '../../src/db/client.js';
import { runMigrations } from '../../src/db/migrate.js';
import { OutboxPoller } from '../../src/outbox/poller.js';
import { LeaseReaper } from '../../src/reaper/lease_reaper.js';
import { deriveHeartbeatIntervalMs } from '../../src/redis/lease.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

interface MatrixCellConfig {
  leaseTtlMs: number;
  heartbeatIntervalMs: number;
  reaperIntervalMs: number;
  crashRate: number;
}

interface CrashRecord {
  runId: string;
  attempt: number;
  workerId: string;
  crashEpochMs: number;
}

interface TrialMetrics {
  trialIndex: number;
  leaseTtlMs: number;
  heartbeatIntervalMs: number;
  reaperIntervalMs: number;
  crashRate: number;
  totalRuns: number;
  completedRuns: number;
  deadLetterRuns: number;
  deadLetterRate: number;
  injectedCrashes: number;
  genuineCrashRecoveries: number;
  falsePositiveReclamations: number;
  postCheckpointDuplicates: number;
  preCheckpointReexecutions: number;
  completionLatenciesMs: number[];
  reclamationDelaysMs: number[];
  trialDurationMs: number;
}

interface SummaryStats {
  count: number;
  mean: number;
  stddev: number;
  p50: number;
  p95: number;
  p99: number;
}

interface CellSummary {
  leaseTtlMs: number;
  heartbeatIntervalMs: number;
  reaperIntervalMs: number;
  crashRate: number;
  trials: number;
  totalRuns: number;
  completedRuns: number;
  deadLetterRuns: number;
  deadLetterRate: number;
  injectedCrashes: number;
  genuineCrashRecoveries: number;
  falsePositiveReclamations: number;
  postCheckpointDuplicates: number;
  preCheckpointReexecutions: number;
  completionLatency: SummaryStats;
  reclamationDelay: SummaryStats;
}

function computeStats(values: number[]): SummaryStats {
  if (values.length === 0) {
    return { count: 0, mean: 0, stddev: 0, p50: 0, p95: 0, p99: 0 };
  }
  const sorted = [...values].sort((a, b) => a - b);
  const mean = sorted.reduce((acc, v) => acc + v, 0) / sorted.length;
  const variance =
    sorted.reduce((acc, v) => acc + Math.pow(v - mean, 2), 0) / sorted.length;
  const stddev = Math.sqrt(variance);
  const percentile = (p: number): number => {
    const idx = Math.ceil((p / 100) * sorted.length) - 1;
    return sorted[Math.max(0, Math.min(sorted.length - 1, idx))] ?? 0;
  };
  return {
    count: sorted.length,
    mean: Number(mean.toFixed(2)),
    stddev: Number(stddev.toFixed(2)),
    p50: Number(percentile(50).toFixed(2)),
    p95: Number(percentile(95).toFixed(2)),
    p99: Number(percentile(99).toFixed(2)),
  };
}

class WorkerPoolSupervisor {
  private workers: Map<string, ChildProcess> = new Map();
  private stopping = false;
  private workerCounter = 0;

  constructor(
    private readonly count: number,
    private readonly envBase: Record<string, string>,
    private readonly onCrash: (crash: CrashRecord) => void
  ) {}

  public async start(): Promise<void> {
    const spawns: Promise<void>[] = [];
    for (let i = 0; i < this.count; i++) {
      spawns.push(this.spawnOne());
    }
    await Promise.all(spawns);
  }

  private spawnOne(): Promise<void> {
    const workerScript = path.resolve(__dirname, 'worker_process.ts');
    const workerId = `exp-worker-${++this.workerCounter}`;

    return new Promise<void>((resolve, reject) => {
      let ready = false;
      const child = spawn('npx', ['tsx', workerScript], {
        env: {
          ...process.env,
          ...this.envBase,
          WORKER_ID: workerId,
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      });

      this.workers.set(workerId, child);

      let stderrBuf = '';
      let stdoutBuf = '';
      child.stderr?.on('data', (chunk) => {
        stderrBuf += chunk.toString();
      });

      const startupTimeout = setTimeout(() => {
        if (!ready) {
          reject(new Error(`Worker ${workerId} startup timed out. Stderr: ${stderrBuf}`));
        }
      }, 20000);

      child.stdout?.on('data', (chunk) => {
        stdoutBuf += chunk.toString();
        const lines = stdoutBuf.split('\n');
        stdoutBuf = lines.pop() ?? '';

        for (const line of lines) {
          if (line.startsWith(`WORKER_READY:${workerId}`)) {
            ready = true;
            clearTimeout(startupTimeout);
            resolve();
          } else if (line.startsWith('CRASH_EVENT:')) {
            try {
              const parsed = JSON.parse(line.slice('CRASH_EVENT:'.length)) as CrashRecord;
              this.onCrash(parsed);
            } catch {
              // ignore malformed line
            }
          }
        }
      });

      child.on('exit', (_code, signal) => {
        clearTimeout(startupTimeout);
        this.workers.delete(workerId);
        if (!ready && !this.stopping) {
          reject(new Error(`Worker ${workerId} exited before ready (signal=${signal}): ${stderrBuf}`));
          return;
        }
        if (!this.stopping) {
          // Respawn replacement worker immediately after SIGKILL
          void this.spawnOne().catch((err) => {
            if (!this.stopping) {
              console.error('Failed to respawn worker:', err);
            }
          });
        }
      });
    });
  }

  public async stop(): Promise<void> {
    this.stopping = true;
    const exits = Array.from(this.workers.values()).map(
      (child) =>
        new Promise<void>((resolve) => {
          if (child.exitCode !== null || child.signalCode !== null) {
            return resolve();
          }
          const killTimer = setTimeout(() => {
            try {
              child.kill('SIGKILL');
            } catch {}
            resolve();
          }, 3000);
          child.once('exit', () => {
            clearTimeout(killTimer);
            resolve();
          });
          child.kill('SIGTERM');
        })
    );
    await Promise.all(exits);
    this.workers.clear();
  }
}

async function runSingleTrial(
  pool: Pool,
  redis: Redis,
  databaseUrl: string,
  redisUrl: string,
  cell: MatrixCellConfig,
  trialIndex: number,
  runsPerTrial: number
): Promise<TrialMetrics> {
  const suffix = `${cell.leaseTtlMs}-${Math.round(cell.crashRate * 100)}-t${trialIndex}-${Date.now()}`;
  const tenantId = `exp-tenant-${suffix}`;
  const streamKey = `stepforge:stream:exp:${suffix}`;
  const groupName = `stepforge:group:exp:${suffix}`;

  await pool.query(
    `INSERT INTO tenants (id, name, max_concurrency) VALUES ($1, $2, 4)`,
    [tenantId, `Experiment Tenant ${suffix}`]
  );

  const crashesByRunAttempt = new Map<string, CrashRecord>();
  const allCrashes: CrashRecord[] = [];
  const supervisor = new WorkerPoolSupervisor(
    2,
    {
      DATABASE_URL: databaseUrl,
      REDIS_URL: redisUrl,
      STREAM_KEY: streamKey,
      GROUP_NAME: groupName,
      LEASE_TTL_MS: String(cell.leaseTtlMs),
      HEARTBEAT_INTERVAL_MS: String(cell.heartbeatIntervalMs),
      CRASH_RATE: String(cell.crashRate),
    },
    (crash) => {
      crashesByRunAttempt.set(`${crash.runId}:${crash.attempt}`, crash);
      allCrashes.push(crash);
    }
  );

  const poller = new OutboxPoller(pool, redis, {
    streamKey,
    pollIntervalMs: 30,
    batchSize: 25,
  });

  const reaper = new LeaseReaper(pool, redis, {
    reaperIntervalMs: cell.reaperIntervalMs,
    batchSize: 25,
    baseDelayMs: 50,
    maxDelayMs: 250,
  });

  await supervisor.start();
  poller.start();
  reaper.start();

  const trialStartMs = Date.now();
  const runIds: string[] = [];

  try {
    // Submit runs; include one longer run (> leaseTtlMs on 2s TTL) to stress heartbeat renewal
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      for (let i = 0; i < runsPerTrial; i++) {
        const workDurationMs = i === 0 && cell.leaseTtlMs <= 2000 ? 2300 : 120;
        const { rows } = await client.query<{ id: string }>(
          `INSERT INTO runs (tenant_id, workflow_name, idempotency_key, input, status, max_attempts)
           VALUES ($1, 'level1-recovery-bench', $2, $3::jsonb, 'PENDING', 3)
           RETURNING id`,
          [tenantId, `run-${suffix}-${i}`, JSON.stringify({ workDurationMs })]
        );
        const runId = rows[0]!.id;
        runIds.push(runId);

        await client.query(
          `INSERT INTO outbox_events (tenant_id, event_type, payload, status, available_at)
           VALUES ($1, 'RUN_CREATED', $2::jsonb, 'PENDING', NOW())`,
          [
            tenantId,
            JSON.stringify({
              run_id: runId,
              tenant_id: tenantId,
              workflow_name: 'level1-recovery-bench',
              idempotency_key: `run-${suffix}-${i}`,
              input: { workDurationMs },
            }),
          ]
        );
      }
      await client.query('COMMIT');
    } finally {
      client.release();
    }

    // Track lease reclamation timestamps by polling run status / outbox transitions
    const seenReapedAttempts = new Set<string>();
    const reclamationDelaysMs: number[] = [];
    let falsePositiveReclamations = 0;
    let genuineCrashRecoveries = 0;

    const maxTrialWaitMs = Math.max(45000, cell.leaseTtlMs * 8);
    const deadline = Date.now() + maxTrialWaitMs;

    let completedRuns = 0;
    let deadLetterRuns = 0;

    while (Date.now() < deadline) {
      const { rows: runStates } = await pool.query<{
        id: string;
        status: string;
        attempt_count: number;
        created_at: Date;
        updated_at: Date;
        error: Record<string, unknown> | null;
      }>(
        `SELECT id, status, attempt_count, created_at, updated_at, error
         FROM runs
         WHERE tenant_id = $1`,
        [tenantId]
      );

      // Check RUN_RETRY events or LeaseReaper DEAD_LETTER transitions
      const { rows: retryEvents } = await pool.query<{
        id: number;
        payload: { run_id: string };
        created_at: Date;
      }>(
        `SELECT id, payload, created_at
         FROM outbox_events
         WHERE tenant_id = $1 AND event_type = 'RUN_RETRY'`,
        [tenantId]
      );

      for (const evt of retryEvents) {
        const key = `retry:${evt.id}`;
        if (seenReapedAttempts.has(key)) continue;
        seenReapedAttempts.add(key);

        const rId = evt.payload.run_id;
        // Find matching crash for this run
        const matchingCrash = allCrashes
          .filter((c) => c.runId === rId && c.crashEpochMs <= evt.created_at.getTime())
          .sort((a, b) => b.crashEpochMs - a.crashEpochMs)[0];

        if (matchingCrash) {
          genuineCrashRecoveries++;
          reclamationDelaysMs.push(
            Math.max(0, evt.created_at.getTime() - matchingCrash.crashEpochMs)
          );
        } else {
          falsePositiveReclamations++;
        }
      }

      completedRuns = runStates.filter((r) => r.status === 'COMPLETED').length;
      deadLetterRuns = runStates.filter((r) => r.status === 'DEAD_LETTER').length;

      if (completedRuns + deadLetterRuns === runsPerTrial) {
        // Check if any DEAD_LETTER came from LeaseReaper after exhausting max_attempts
        for (const r of runStates) {
          if (r.status === 'DEAD_LETTER') {
            const dlqKey = `dlq:${r.id}`;
            if (!seenReapedAttempts.has(dlqKey)) {
              seenReapedAttempts.add(dlqKey);
              const matchingCrash = crashesByRunAttempt.get(`${r.id}:${r.attempt_count}`);
              if (matchingCrash) {
                genuineCrashRecoveries++;
                reclamationDelaysMs.push(
                  Math.max(0, r.updated_at.getTime() - matchingCrash.crashEpochMs)
                );
              } else {
                falsePositiveReclamations++;
              }
            }
          }
        }
        break;
      }

      await new Promise((r) => setTimeout(r, 50));
    }

    const { rows: finalRuns } = await pool.query<{
      id: string;
      status: string;
      created_at: Date;
      updated_at: Date;
    }>(
      `SELECT id, status, created_at, updated_at FROM runs WHERE tenant_id = $1`,
      [tenantId]
    );

    const completionLatenciesMs = finalRuns
      .filter((r) => r.status === 'COMPLETED')
      .map((r) => Math.max(0, r.updated_at.getTime() - r.created_at.getTime()));

    // Measure post-checkpoint duplicates vs pre-checkpoint at-least-once re-executions
    const { rows: sideEffectStats } = await pool.query<{
      phase: string;
      extra_executions: string;
    }>(
      `SELECT phase, COALESCE(SUM(cnt - 1), 0) AS extra_executions
       FROM (
         SELECT run_id, phase, COUNT(*)::int AS cnt
         FROM exp_side_effects
         WHERE run_id = ANY($1::uuid[])
         GROUP BY run_id, phase
       ) sub
       GROUP BY phase`,
      [runIds]
    );

    const postCheckpointDuplicates = Number(
      sideEffectStats.find((s) => s.phase === 'post_checkpoint_step1')?.extra_executions ?? 0
    );
    const preCheckpointReexecutions = Number(
      sideEffectStats.find((s) => s.phase === 'pre_checkpoint_step2')?.extra_executions ?? 0
    );

    return {
      trialIndex,
      leaseTtlMs: cell.leaseTtlMs,
      heartbeatIntervalMs: cell.heartbeatIntervalMs,
      reaperIntervalMs: cell.reaperIntervalMs,
      crashRate: cell.crashRate,
      totalRuns: runsPerTrial,
      completedRuns,
      deadLetterRuns,
      deadLetterRate: Number((deadLetterRuns / runsPerTrial).toFixed(4)),
      injectedCrashes: allCrashes.length,
      genuineCrashRecoveries,
      falsePositiveReclamations,
      postCheckpointDuplicates,
      preCheckpointReexecutions,
      completionLatenciesMs,
      reclamationDelaysMs,
      trialDurationMs: Date.now() - trialStartMs,
    };
  } finally {
    await supervisor.stop();
    await poller.stop();
    await reaper.stop();
  }
}

async function main() {
  const trialsPerCell = Number(process.env.EXP_TRIALS ?? '5');
  const runsPerTrial = Number(process.env.EXP_RUNS_PER_TRIAL ?? '10');

  const ttls = [2000, 5000, 15000];
  const crashRates = [0, 0.1, 0.25];
  const reaperIntervalByTtl: Record<number, number> = {
    2000: 250,
    5000: 500,
    15000: 1000,
  };

  const matrix: MatrixCellConfig[] = [];
  for (const leaseTtlMs of ttls) {
    for (const crashRate of crashRates) {
      matrix.push({
        leaseTtlMs,
        heartbeatIntervalMs: deriveHeartbeatIntervalMs(leaseTtlMs),
        reaperIntervalMs: reaperIntervalByTtl[leaseTtlMs] ?? 500,
        crashRate,
      });
    }
  }

  console.log('[Level 1] Starting isolated PostgreSQL 16 & Redis 7 containers...');
  let pgContainer: StartedPostgreSqlContainer | null = null;
  let redisContainer: StartedRedisContainer | null = null;
  let pool: Pool | null = null;
  let redis: Redis | null = null;

  try {
    pgContainer = await new PostgreSqlContainer('postgres:16-alpine').start();
    redisContainer = await new RedisContainer('redis:7-alpine').start();

    const databaseUrl = pgContainer.getConnectionUri();
    const redisUrl = redisContainer.getConnectionUrl();

    pool = createDbPool(databaseUrl);
    redis = new Redis(redisUrl);
    await runMigrations(pool);

    await pool.query(`
      CREATE TABLE IF NOT EXISTS exp_side_effects (
        id BIGSERIAL PRIMARY KEY,
        run_id UUID NOT NULL,
        phase TEXT NOT NULL,
        attempt_number INTEGER NOT NULL,
        worker_id TEXT NOT NULL,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_exp_side_effects_run ON exp_side_effects(run_id, phase);
    `);

    const [{ rows: pgVer }, redisInfo] = await Promise.all([
      pool.query<{ version: string }>('SELECT version()'),
      redis.info('server'),
    ]);
    const redisVersionMatch = redisInfo.match(/redis_version:([^\r\n]+)/);

    // Warm-up trial (discarded from measured stats)
    console.log('[Level 1] Running warm-up trial...');
    await runSingleTrial(
      pool,
      redis,
      databaseUrl,
      redisUrl,
      {
        leaseTtlMs: 2000,
        heartbeatIntervalMs: deriveHeartbeatIntervalMs(2000),
        reaperIntervalMs: 250,
        crashRate: 0,
      },
      0,
      4
    );

    const allTrials: TrialMetrics[] = [];
    const cellSummaries: CellSummary[] = [];

    for (const cell of matrix) {
      console.log(
        `\n[Level 1] Cell: TTL=${cell.leaseTtlMs}ms | HB=${cell.heartbeatIntervalMs}ms | Reaper=${cell.reaperIntervalMs}ms | CrashRate=${Math.round(cell.crashRate * 100)}%`
      );
      const cellTrials: TrialMetrics[] = [];

      for (let t = 1; t <= trialsPerCell; t++) {
        const metrics = await runSingleTrial(
          pool,
          redis,
          databaseUrl,
          redisUrl,
          cell,
          t,
          runsPerTrial
        );
        cellTrials.push(metrics);
        allTrials.push(metrics);
        console.log(
          `  Trial ${t}/${trialsPerCell}: completed=${metrics.completedRuns}/${metrics.totalRuns}, dlq=${metrics.deadLetterRuns}, crashes=${metrics.injectedCrashes}, recovered=${metrics.genuineCrashRecoveries}, falsePos=${metrics.falsePositiveReclamations}, postDup=${metrics.postCheckpointDuplicates}, preReexec=${metrics.preCheckpointReexecutions} (${metrics.trialDurationMs}ms)`
        );
      }

      const totalRuns = cellTrials.reduce((s, t) => s + t.totalRuns, 0);
      const completedRuns = cellTrials.reduce((s, t) => s + t.completedRuns, 0);
      const deadLetterRuns = cellTrials.reduce((s, t) => s + t.deadLetterRuns, 0);
      const injectedCrashes = cellTrials.reduce((s, t) => s + t.injectedCrashes, 0);
      const genuineCrashRecoveries = cellTrials.reduce((s, t) => s + t.genuineCrashRecoveries, 0);
      const falsePositiveReclamations = cellTrials.reduce(
        (s, t) => s + t.falsePositiveReclamations,
        0
      );
      const postCheckpointDuplicates = cellTrials.reduce(
        (s, t) => s + t.postCheckpointDuplicates,
        0
      );
      const preCheckpointReexecutions = cellTrials.reduce(
        (s, t) => s + t.preCheckpointReexecutions,
        0
      );

      const allLatencies = cellTrials.flatMap((t) => t.completionLatenciesMs);
      const allReclaimDelays = cellTrials.flatMap((t) => t.reclamationDelaysMs);

      cellSummaries.push({
        leaseTtlMs: cell.leaseTtlMs,
        heartbeatIntervalMs: cell.heartbeatIntervalMs,
        reaperIntervalMs: cell.reaperIntervalMs,
        crashRate: cell.crashRate,
        trials: trialsPerCell,
        totalRuns,
        completedRuns,
        deadLetterRuns,
        deadLetterRate: Number((deadLetterRuns / totalRuns).toFixed(4)),
        injectedCrashes,
        genuineCrashRecoveries,
        falsePositiveReclamations,
        postCheckpointDuplicates,
        preCheckpointReexecutions,
        completionLatency: computeStats(allLatencies),
        reclamationDelay: computeStats(allReclaimDelays),
      });
    }

    const cpus = os.cpus();
    const environment = {
      timestamp: new Date().toISOString(),
      hostname: os.hostname(),
      platform: os.platform(),
      release: os.release(),
      arch: os.arch(),
      cpuModel: cpus[0]?.model ?? 'unknown',
      cpuCores: cpus.length,
      totalMemoryMb: Math.round(os.totalmem() / (1024 * 1024)),
      nodeVersion: process.version,
      postgresVersion: pgVer[0]?.version ?? 'unknown',
      redisVersion: redisVersionMatch?.[1] ?? 'unknown',
    };

    const resultsDir = path.join(__dirname, 'results');
    fs.mkdirSync(resultsDir, { recursive: true });
    const stamp = new Date().toISOString().replace(/[:.]/g, '-');
    const jsonPath = path.join(resultsDir, `level1-${stamp}.json`);
    const csvPath = path.join(resultsDir, `level1-${stamp}.csv`);

    fs.writeFileSync(
      jsonPath,
      JSON.stringify(
        {
          experiment: 'level1-lease-recovery',
          config: { trialsPerCell, runsPerTrial, matrix },
          environment,
          summary: cellSummaries,
          trials: allTrials,
        },
        null,
        2
      )
    );

    const csvHeader = [
      'lease_ttl_ms',
      'heartbeat_ms',
      'reaper_ms',
      'crash_rate',
      'trials',
      'total_runs',
      'completed_runs',
      'dead_letter_runs',
      'dead_letter_rate',
      'injected_crashes',
      'genuine_recoveries',
      'false_positive_reclamations',
      'post_checkpoint_duplicates',
      'pre_checkpoint_reexecutions',
      'latency_mean_ms',
      'latency_stddev_ms',
      'latency_p50_ms',
      'latency_p95_ms',
      'latency_p99_ms',
      'reclaim_delay_mean_ms',
      'reclaim_delay_stddev_ms',
      'reclaim_delay_p50_ms',
      'reclaim_delay_p95_ms',
    ].join(',');

    const csvRows = cellSummaries.map((c) =>
      [
        c.leaseTtlMs,
        c.heartbeatIntervalMs,
        c.reaperIntervalMs,
        c.crashRate,
        c.trials,
        c.totalRuns,
        c.completedRuns,
        c.deadLetterRuns,
        c.deadLetterRate,
        c.injectedCrashes,
        c.genuineCrashRecoveries,
        c.falsePositiveReclamations,
        c.postCheckpointDuplicates,
        c.preCheckpointReexecutions,
        c.completionLatency.mean,
        c.completionLatency.stddev,
        c.completionLatency.p50,
        c.completionLatency.p95,
        c.completionLatency.p99,
        c.reclamationDelay.mean,
        c.reclamationDelay.stddev,
        c.reclamationDelay.p50,
        c.reclamationDelay.p95,
      ].join(',')
    );

    fs.writeFileSync(csvPath, [csvHeader, ...csvRows].join('\n') + '\n');

    console.log('\n=== Level 1 Summary Table ===');
    console.table(
      cellSummaries.map((c) => ({
        ttl_ms: c.leaseTtlMs,
        hb_ms: c.heartbeatIntervalMs,
        crash_pct: `${Math.round(c.crashRate * 100)}%`,
        completed: `${c.completedRuns}/${c.totalRuns}`,
        dlq_rate: c.deadLetterRate,
        crashes: c.injectedCrashes,
        recovered: c.genuineCrashRecoveries,
        false_pos: c.falsePositiveReclamations,
        post_dup: c.postCheckpointDuplicates,
        pre_reexec: c.preCheckpointReexecutions,
        lat_p50: c.completionLatency.p50,
        lat_p95: c.completionLatency.p95,
        reclaim_p50: c.reclamationDelay.p50,
        reclaim_p95: c.reclamationDelay.p95,
      }))
    );

    console.log(`\nExported JSON: ${jsonPath}`);
    console.log(`Exported CSV:  ${csvPath}`);
  } finally {
    if (pool) await pool.end();
    redis?.disconnect();
    if (pgContainer) await pgContainer.stop();
    if (redisContainer) await redisContainer.stop();
  }
}

main().catch((err) => {
  console.error('Level 1 experiment failed:', err);
  process.exit(1);
});
