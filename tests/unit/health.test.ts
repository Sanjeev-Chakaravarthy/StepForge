import { describe, it, expect, afterEach } from 'vitest';
import type { Redis } from 'ioredis';
import type { Pool } from '../../src/db/client.js';
import { createApp } from '../../src/server/app.js';

describe('StepForge - Liveness (/health) vs Readiness (/ready)', () => {
  const originalApiKey = process.env.STEPFORGE_API_KEY;

  afterEach(() => {
    if (originalApiKey === undefined) {
      delete process.env.STEPFORGE_API_KEY;
    } else {
      process.env.STEPFORGE_API_KEY = originalApiKey;
    }
  });

  it('should return 200 on /health even when Postgres and Redis fail, while returning 503 on /ready', async () => {
    const failingPool = {
      query: async () => {
        throw new Error('pg down');
      },
    } as unknown as Pool;

    const failingRedis = {
      ping: async () => {
        throw new Error('redis down');
      },
    } as unknown as Redis;

    const app = createApp({ pool: failingPool, redis: failingRedis });

    const healthRes = await app.request('/health');
    expect(healthRes.status).toBe(200);
    const healthBody = (await healthRes.json()) as any;
    expect(healthBody.status).toBe('ok');
    expect(typeof healthBody.uptimeSeconds).toBe('number');

    const readyRes = await app.request('/ready');
    expect(readyRes.status).toBe(503);
    const readyBody = (await readyRes.json()) as any;
    expect(readyBody.status).toBe('not_ready');
    expect(readyBody.ready).toBe(false);
    expect(readyBody.postgres).toBe(false);
    expect(readyBody.redis).toBe(false);
  });

  it('should return 503 shutting_down on /ready during shutdown drain while keeping /health 200', async () => {
    let draining = false;
    const okPool = {
      query: async () => ({ rows: [{ '?column?': 1 }] }),
    } as unknown as Pool;
    const okRedis = {
      ping: async () => 'PONG',
    } as unknown as Redis;

    const app = createApp({
      pool: okPool,
      redis: okRedis,
      isShuttingDown: () => draining,
    });

    expect((await app.request('/ready')).status).toBe(200);

    draining = true;

    const healthRes = await app.request('/health');
    expect(healthRes.status).toBe(200);

    const readyRes = await app.request('/ready');
    expect(readyRes.status).toBe(503);
    const readyBody = (await readyRes.json()) as any;
    expect(readyBody.status).toBe('shutting_down');
    expect(readyBody.ready).toBe(false);
  });

  it('should fail fast on /ready when a dependency probe times out', async () => {
    const hangingPool = {
      query: () => new Promise(() => {}),
    } as unknown as Pool;
    const okRedis = {
      ping: async () => 'PONG',
    } as unknown as Redis;

    const app = createApp({
      pool: hangingPool,
      redis: okRedis,
      readinessTimeoutMs: 50,
    });

    const start = Date.now();
    const readyRes = await app.request('/ready');
    const elapsedMs = Date.now() - start;

    expect(readyRes.status).toBe(503);
    expect(elapsedMs).toBeLessThan(1000);
    const body = (await readyRes.json()) as any;
    expect(body.postgres).toBe(false);
    expect(body.redis).toBe(true);
  });

  it('should keep /ready public even when STEPFORGE_API_KEY is configured', async () => {
    process.env.STEPFORGE_API_KEY = 'secret-token';
    const okPool = {
      query: async () => ({ rows: [] }),
    } as unknown as Pool;
    const okRedis = {
      ping: async () => 'PONG',
    } as unknown as Redis;

    const app = createApp({ pool: okPool, redis: okRedis });
    const readyRes = await app.request('/ready');
    expect(readyRes.status).toBe(200);
  });
});
