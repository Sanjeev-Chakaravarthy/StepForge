import fs from 'node:fs';
import { Redis } from 'ioredis';
import { createDbPool } from '../../src/db/client.js';
import { Worker } from '../../src/worker/worker.js';
import { WorkflowRegistry } from '../../src/workflow/registry.js';
import type { Run } from '../../src/types/domain.js';
import type { StepContext } from '../../src/step/context.js';

async function main() {
  const databaseUrl = process.env.DATABASE_URL;
  const redisUrl = process.env.REDIS_URL;
  const streamKey = process.env.STREAM_KEY;
  const groupName = process.env.GROUP_NAME;
  const workerId = process.env.WORKER_ID;
  const leaseTtlMs = Number(process.env.LEASE_TTL_MS ?? '5000');
  const heartbeatIntervalMs = process.env.HEARTBEAT_INTERVAL_MS
    ? Number(process.env.HEARTBEAT_INTERVAL_MS)
    : undefined;
  const crashRate = Number(process.env.CRASH_RATE ?? '0');

  if (!databaseUrl || !redisUrl || !streamKey || !groupName || !workerId) {
    console.error('Missing required worker environment variables.');
    process.exit(1);
  }

  const pool = createDbPool(databaseUrl);
  const redis = new Redis(redisUrl);
  redis.on('error', () => {});

  const registry = new WorkflowRegistry();

  registry.register('level1-recovery-bench', async (run: Run, step: StepContext) => {
    const input = run.input as { workDurationMs?: number };
    const workDurationMs = input.workDurationMs ?? 150;

    // Step 1: Checkpointed step (must NEVER re-execute after checkpoint commits)
    const step1 = await step.run('step-1-pre', async () => {
      await pool.query(
        `INSERT INTO exp_side_effects (run_id, phase, attempt_number, worker_id)
         VALUES ($1, 'post_checkpoint_step1', $2, $3)`,
        [run.id, run.attempt_count, workerId]
      );
      return { prepared: true, attempt: run.attempt_count };
    });

    // Step 2: Work step with probabilistic OS-level SIGKILL injection BEFORE checkpoint commit
    const step2 = await step.run('step-2-work', async () => {
      await pool.query(
        `INSERT INTO exp_side_effects (run_id, phase, attempt_number, worker_id)
         VALUES ($1, 'pre_checkpoint_step2', $2, $3)`,
        [run.id, run.attempt_count, workerId]
      );

      // Simulate half the work before potential crash
      await new Promise((resolve) => setTimeout(resolve, Math.floor(workDurationMs / 2)));

      if (crashRate > 0 && Math.random() < crashRate) {
        const crashEpochMs = Date.now();
        // Flush crash event synchronously to fd 1 before kernel SIGKILL
        fs.writeSync(
          1,
          `CRASH_EVENT:${JSON.stringify({
            runId: run.id,
            attempt: run.attempt_count,
            workerId,
            crashEpochMs,
          })}\n`
        );
        // Hard OS kill: bypasses all JS cleanup, finally blocks, and Redis lease release
        process.kill(process.pid, 'SIGKILL');
      }

      await new Promise((resolve) => setTimeout(resolve, Math.ceil(workDurationMs / 2)));
      return { worked: true, workDurationMs, attempt: run.attempt_count };
    });

    return { step1, step2 };
  });

  const worker = new Worker(pool, redis, {
    workerId,
    streamKey,
    groupName,
    leaseTtlMs,
    ...(heartbeatIntervalMs !== undefined ? { heartbeatIntervalMs } : {}),
    batchSize: 1, // 1 active run per OS worker so SIGKILL isolates a single run
    blockTimeoutMs: 100,
    registry,
  });

  await worker.initGroup();
  await worker.start();
  process.stdout.write(`WORKER_READY:${workerId}\n`);

  const shutdown = async () => {
    await worker.stop();
    await pool.end();
    redis.disconnect();
    process.exit(0);
  };

  process.once('SIGTERM', () => void shutdown());
  process.once('SIGINT', () => void shutdown());
}

main().catch((err) => {
  console.error('Experiment worker failed:', err);
  process.exit(1);
});
