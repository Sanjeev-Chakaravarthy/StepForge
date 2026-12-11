import { describe, it, expect } from 'vitest';
import type { Redis } from 'ioredis';
import type { Pool } from '../../src/db/client.js';
import { loadEnv } from '../../src/config/env.js';
import { deriveHeartbeatIntervalMs } from '../../src/redis/lease.js';
import { Worker } from '../../src/worker/worker.js';
import { LeaseReaper } from '../../src/reaper/lease_reaper.js';

const mockPool = {} as Pool;
const mockRedis = {} as Redis;

describe('StepForge - Lease, Heartbeat & Reaper Invariants', () => {
  it('should derive safe heartbeat intervals strictly below lease TTL', () => {
    expect(deriveHeartbeatIntervalMs(2000)).toBe(500);
    expect(deriveHeartbeatIntervalMs(5000)).toBe(1000);
    expect(deriveHeartbeatIntervalMs(10000)).toBe(2000);
    expect(deriveHeartbeatIntervalMs(15000)).toBe(3000);
    expect(() => deriveHeartbeatIntervalMs(1)).toThrow(RangeError);
  });

  it('should auto-derive WORKER_HEARTBEAT_INTERVAL_MS and reject >= WORKER_LEASE_TTL_MS in loadEnv', () => {
    const prevDb = process.env.DATABASE_URL;
    const prevTtl = process.env.WORKER_LEASE_TTL_MS;
    const prevHb = process.env.WORKER_HEARTBEAT_INTERVAL_MS;
    const testDbUrl = 'postgresql://stepforge:test@localhost:5432/stepforge';

    try {
      delete process.env.WORKER_LEASE_TTL_MS;
      delete process.env.WORKER_HEARTBEAT_INTERVAL_MS;

      const env2s = loadEnv({ DATABASE_URL: testDbUrl, WORKER_LEASE_TTL_MS: 2000 });
      expect(env2s.WORKER_HEARTBEAT_INTERVAL_MS).toBe(500);

      const env15s = loadEnv({ DATABASE_URL: testDbUrl, WORKER_LEASE_TTL_MS: 15000 });
      expect(env15s.WORKER_HEARTBEAT_INTERVAL_MS).toBe(3000);

      expect(() =>
        loadEnv({
          DATABASE_URL: testDbUrl,
          WORKER_LEASE_TTL_MS: 2000,
          WORKER_HEARTBEAT_INTERVAL_MS: 2000,
        })
      ).toThrow();
      expect(() =>
        loadEnv({
          DATABASE_URL: testDbUrl,
          WORKER_LEASE_TTL_MS: 2000,
          WORKER_HEARTBEAT_INTERVAL_MS: 3000,
        })
      ).toThrow();
    } finally {
      if (prevDb === undefined) delete process.env.DATABASE_URL;
      else process.env.DATABASE_URL = prevDb;

      if (prevTtl === undefined) delete process.env.WORKER_LEASE_TTL_MS;
      else process.env.WORKER_LEASE_TTL_MS = prevTtl;

      if (prevHb === undefined) delete process.env.WORKER_HEARTBEAT_INTERVAL_MS;
      else process.env.WORKER_HEARTBEAT_INTERVAL_MS = prevHb;
    }
  });

  it('should validate heartbeatIntervalMs < leaseTtlMs in Worker constructor', () => {
    const worker2s = new Worker(mockPool, mockRedis, { leaseTtlMs: 2000 });
    expect(worker2s.heartbeatIntervalMs).toBe(500);

    const worker5s = new Worker(mockPool, mockRedis, { leaseTtlMs: 5000 });
    expect(worker5s.heartbeatIntervalMs).toBe(1000);

    expect(() => new Worker(mockPool, mockRedis, { leaseTtlMs: 1 })).toThrow(RangeError);
    expect(
      () => new Worker(mockPool, mockRedis, { leaseTtlMs: 2000, heartbeatIntervalMs: 2000 })
    ).toThrow(RangeError);
    expect(
      () => new Worker(mockPool, mockRedis, { leaseTtlMs: 2000, heartbeatIntervalMs: 2500 })
    ).toThrow(RangeError);
  });

  it('should validate LeaseReaper interval and backoff options', () => {
    expect(() => new LeaseReaper(mockPool, mockRedis, { reaperIntervalMs: 0 })).toThrow(RangeError);
    expect(() => new LeaseReaper(mockPool, mockRedis, { baseDelayMs: -1 })).toThrow(RangeError);
    expect(
      () => new LeaseReaper(mockPool, mockRedis, { baseDelayMs: 5000, maxDelayMs: 1000 })
    ).toThrow(RangeError);
  });
});
