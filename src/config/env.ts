import { z } from 'zod';
import dotenv from 'dotenv';
import { deriveHeartbeatIntervalMs } from '../redis/lease.js';

dotenv.config();

const rawEnvSchema = z.object({
  DATABASE_URL: z.string().min(1, 'DATABASE_URL is required'),
  REDIS_URL: z.string().default('redis://localhost:6379'),
  PORT: z.coerce.number().default(3000),
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  OUTBOX_POLL_INTERVAL_MS: z.coerce.number().default(100),
  OUTBOX_BATCH_SIZE: z.coerce.number().default(50),
  REDIS_STREAM_KEY: z.string().default('stepforge:stream:tasks'),
  WORKER_GROUP_NAME: z.string().default('stepforge:workers'),
  WORKER_LEASE_TTL_MS: z.coerce.number().int().min(2).default(10000),
  WORKER_HEARTBEAT_INTERVAL_MS: z.coerce.number().int().positive().optional(),
  REAPER_INTERVAL_MS: z.coerce.number().int().positive().default(1000),
  DELAY_QUEUE_POLL_INTERVAL_MS: z.coerce.number().int().positive().default(100),
  SHUTDOWN_TIMEOUT_MS: z.coerce.number().int().positive().default(15000),
  STEPFORGE_API_KEY: z.string().min(32, 'STEPFORGE_API_KEY must be at least 32 characters').optional(),
});

const envSchema = rawEnvSchema
  .transform((data) => ({
    ...data,
    WORKER_HEARTBEAT_INTERVAL_MS:
      data.WORKER_HEARTBEAT_INTERVAL_MS ?? deriveHeartbeatIntervalMs(data.WORKER_LEASE_TTL_MS),
  }))
  .superRefine((data, ctx) => {
    if (data.WORKER_HEARTBEAT_INTERVAL_MS >= data.WORKER_LEASE_TTL_MS) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['WORKER_HEARTBEAT_INTERVAL_MS'],
        message: `WORKER_HEARTBEAT_INTERVAL_MS (${data.WORKER_HEARTBEAT_INTERVAL_MS}) must be strictly less than WORKER_LEASE_TTL_MS (${data.WORKER_LEASE_TTL_MS})`,
      });
    }
  });

export type EnvConfig = z.infer<typeof envSchema>;

export function loadEnv(override?: Partial<EnvConfig>): EnvConfig {
  const config = envSchema.parse({
    DATABASE_URL: process.env.DATABASE_URL,
    REDIS_URL: process.env.REDIS_URL,
    PORT: process.env.PORT,
    NODE_ENV: process.env.NODE_ENV,
    OUTBOX_POLL_INTERVAL_MS: process.env.OUTBOX_POLL_INTERVAL_MS,
    OUTBOX_BATCH_SIZE: process.env.OUTBOX_BATCH_SIZE,
    REDIS_STREAM_KEY: process.env.REDIS_STREAM_KEY,
    WORKER_GROUP_NAME: process.env.WORKER_GROUP_NAME,
    WORKER_LEASE_TTL_MS: process.env.WORKER_LEASE_TTL_MS,
    WORKER_HEARTBEAT_INTERVAL_MS: process.env.WORKER_HEARTBEAT_INTERVAL_MS,
    REAPER_INTERVAL_MS: process.env.REAPER_INTERVAL_MS,
    DELAY_QUEUE_POLL_INTERVAL_MS: process.env.DELAY_QUEUE_POLL_INTERVAL_MS,
    SHUTDOWN_TIMEOUT_MS: process.env.SHUTDOWN_TIMEOUT_MS,
    STEPFORGE_API_KEY: process.env.STEPFORGE_API_KEY,
    ...override,
  });

  if (config.NODE_ENV === 'production' && !config.STEPFORGE_API_KEY) {
    throw new Error('STEPFORGE_API_KEY is required in production');
  }

  return config;
}
