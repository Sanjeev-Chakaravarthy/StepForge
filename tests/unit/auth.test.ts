import { describe, it, expect, afterEach } from 'vitest';
import type { Redis } from 'ioredis';
import type { Pool } from '../../src/db/client.js';
import { createApp } from '../../src/server/app.js';

function createMockDeps() {
  const pool = {
    query: async () => ({ rows: [] }),
  } as unknown as Pool;

  const redis = {
    ping: async () => 'PONG',
  } as unknown as Redis;

  return { pool, redis };
}

describe('StepForge - Optional Bearer Auth Middleware', () => {
  const originalApiKey = process.env.STEPFORGE_API_KEY;

  afterEach(() => {
    if (originalApiKey === undefined) {
      delete process.env.STEPFORGE_API_KEY;
    } else {
      process.env.STEPFORGE_API_KEY = originalApiKey;
    }
  });

  it('should allow /api/v1/* requests when STEPFORGE_API_KEY is unset', async () => {
    delete process.env.STEPFORGE_API_KEY;
    const app = createApp(createMockDeps());

    const res = await app.request('/api/v1/tenants/missing-tenant');
    expect(res.status).toBe(404);
  });

  it('should enforce Bearer auth on /api/v1/* while keeping /health public when STEPFORGE_API_KEY is set', async () => {
    process.env.STEPFORGE_API_KEY = 'super-secret-vps-token';
    const app = createApp(createMockDeps());

    // /health stays public without auth header
    const healthRes = await app.request('/health');
    expect(healthRes.status).toBe(200);

    // Missing auth header -> 401
    const missingRes = await app.request('/api/v1/tenants/missing-tenant');
    expect(missingRes.status).toBe(401);
    expect(missingRes.headers.get('WWW-Authenticate')).toBe('Bearer');

    // Wrong scheme or token -> 401
    const basicRes = await app.request('/api/v1/tenants/missing-tenant', {
      headers: { Authorization: 'Basic dXNlcjpwYXNz' },
    });
    expect(basicRes.status).toBe(401);

    const wrongTokenRes = await app.request('/api/v1/tenants/missing-tenant', {
      headers: { Authorization: 'Bearer wrong-token' },
    });
    expect(wrongTokenRes.status).toBe(401);

    // Valid Bearer token -> proceeds to route handler
    const validRes = await app.request('/api/v1/tenants/missing-tenant', {
      headers: { Authorization: 'Bearer super-secret-vps-token' },
    });
    expect(validRes.status).toBe(404);
  });

  it('should treat blank STEPFORGE_API_KEY as unset', async () => {
    process.env.STEPFORGE_API_KEY = '   ';
    const app = createApp(createMockDeps());

    const res = await app.request('/api/v1/tenants/missing-tenant');
    expect(res.status).toBe(404);
  });
});
