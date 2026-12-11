import crypto from 'node:crypto';
import { Hono } from 'hono';
import type { Pool } from '../db/client.js';
import { Redis } from 'ioredis';
import { createTenantRoutes } from './routes/tenants.js';
import { createRunRoutes } from './routes/runs.js';
import { createHealthRoutes, createReadinessRoutes } from './routes/health.js';

export interface AppDependencies {
  pool: Pool;
  redis: Redis;
  apiKey?: string;
  isShuttingDown?: () => boolean;
  readinessTimeoutMs?: number;
}

function constantTimeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

export function createApp(deps: AppDependencies): Hono {
  const app = new Hono();

  // Public liveness & readiness probes (exempt from Bearer auth)
  app.route('/health', createHealthRoutes());
  app.route(
    '/ready',
    createReadinessRoutes(deps.pool, deps.redis, {
      ...(deps.isShuttingDown ? { isShuttingDown: deps.isShuttingDown } : {}),
      ...(deps.readinessTimeoutMs ? { probeTimeoutMs: deps.readinessTimeoutMs } : {}),
    })
  );

  // API v1
  const apiV1 = new Hono();

  // Optional Bearer auth middleware when STEPFORGE_API_KEY is configured
  apiV1.use('*', async (c, next) => {
    const configuredKey = (deps.apiKey ?? process.env.STEPFORGE_API_KEY)?.trim();
    if (!configuredKey) {
      return next();
    }

    const authHeader = c.req.header('authorization') ?? c.req.header('Authorization');
    const match = authHeader?.match(/^Bearer\s+(.+)$/i);
    const providedToken = match?.[1]?.trim();

    if (!providedToken || !constantTimeEqual(providedToken, configuredKey)) {
      c.header('WWW-Authenticate', 'Bearer');
      return c.json({ error: 'Unauthorized' }, 401);
    }

    return next();
  });

  apiV1.route('/tenants', createTenantRoutes(deps.pool));
  apiV1.route('/', createRunRoutes(deps.pool));

  app.route('/api/v1', apiV1);

  // Global Error Handler
  app.onError((err, c) => {
    console.error('Unhandled server error:', err);
    return c.json(
      {
        error: 'Internal Server Error',
        message: err.message,
      },
      500
    );
  });

  return app;
}
