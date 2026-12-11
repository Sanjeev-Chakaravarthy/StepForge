import { Hono } from 'hono';
import type { Pool } from '../../db/client.js';
import { Redis } from 'ioredis';

export interface ReadinessOptions {
  isShuttingDown?: () => boolean;
  probeTimeoutMs?: number;
}

async function checkWithTimeout(
  probe: () => Promise<boolean>,
  timeoutMs: number
): Promise<boolean> {
  let timer: NodeJS.Timeout | null = null;
  try {
    return await Promise.race([
      probe().catch(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => resolve(false), timeoutMs);
        timer.unref?.();
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

/**
 * Fast process liveness probe (`/health`). Does not query external dependencies
 * so transient DB/Redis blips fail readiness without triggering container restart loops.
 */
export function createHealthRoutes() {
  const router = new Hono();

  router.get('/', (c) => {
    return c.json(
      {
        status: 'ok',
        uptimeSeconds: Math.floor(process.uptime()),
        timestamp: new Date().toISOString(),
      },
      200
    );
  });

  return router;
}

/**
 * Dependency + shutdown readiness probe (`/ready`). Returns 503 during shutdown
 * drain or when PostgreSQL / Redis fails or times out.
 */
export function createReadinessRoutes(
  pool: Pool,
  redis: Redis,
  options?: ReadinessOptions
) {
  const router = new Hono();
  const probeTimeoutMs = options?.probeTimeoutMs ?? 1500;

  router.get('/', async (c) => {
    const timestamp = new Date().toISOString();

    if (options?.isShuttingDown?.()) {
      return c.json(
        {
          status: 'shutting_down',
          ready: false,
          postgres: false,
          redis: false,
          timestamp,
        },
        503
      );
    }

    const [postgresOk, redisOk] = await Promise.all([
      checkWithTimeout(async () => {
        await pool.query('SELECT 1');
        return true;
      }, probeTimeoutMs),
      checkWithTimeout(async () => {
        const pong = await redis.ping();
        return pong === 'PONG';
      }, probeTimeoutMs),
    ]);

    const isReady = postgresOk && redisOk;
    return c.json(
      {
        status: isReady ? 'ready' : 'not_ready',
        ready: isReady,
        postgres: postgresOk,
        redis: redisOk,
        timestamp,
      },
      isReady ? 200 : 503
    );
  });

  return router;
}
