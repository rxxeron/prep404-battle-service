import Fastify, { FastifyInstance } from 'fastify';
import cors from '@fastify/cors';
import jwt from '@fastify/jwt';
import helmet from '@fastify/helmet';
import rateLimit from '@fastify/rate-limit';
import crypto from 'crypto';
import dotenv from 'dotenv';
import fs from 'fs';
import path from 'path';
import { Pool } from 'pg';
import { RedisService } from './redis/redis.service';
import { sendInternalError } from './services/http_errors';
import { WebSocketServer } from 'ws';
import { RealBattleGateway } from './battle/real_battle.gateway';
import { battleModerationRoutes } from './routes/battle_moderation.routes';
import { leaderboardRoutes } from './routes/leaderboard.routes';

for (const p of [path.resolve(process.cwd(), '.env'), path.resolve(__dirname, '../.env')]) {
  if (fs.existsSync(p)) {
    dotenv.config({ path: p });
    break;
  }
}

const SERVICE_NAME = 'prep404-battle-service';
const PORT = parseInt(process.env.PORT || '4043', 10);
const HOST = process.env.HOST || '0.0.0.0';
const DATABASE_URL = process.env.DATABASE_URL || 'postgres://postgres:postgrespassword@localhost:5432/prep404';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
if (process.env.NODE_ENV === 'production' && !process.env.JWT_SECRET) {
  throw new Error('JWT_SECRET must be configured in production');
}
const JWT_SECRET = process.env.JWT_SECRET || 'prep404_local_development_secret';

const getSslConfig = () => {
  if (process.env.DATABASE_SSL_CA) {
    return { ca: process.env.DATABASE_SSL_CA, rejectUnauthorized: true };
  }
  if (process.env.DATABASE_SSL_REJECT_UNAUTHORIZED === 'true') {
    return { rejectUnauthorized: true };
  }
  if (process.env.DATABASE_SSL_REJECT_UNAUTHORIZED === 'false') return { rejectUnauthorized: false };
  if (process.env.NODE_ENV === 'production' && DATABASE_URL.includes('supabase.com')) return { rejectUnauthorized: true };
  return DATABASE_URL.includes('supabase.com') ? { rejectUnauthorized: false } : undefined;
};

export const db = new Pool({
  connectionString: DATABASE_URL,
  ssl: getSslConfig(),
  max: parseInt(process.env.DATABASE_POOL_MAX || (process.env.NODE_ENV === 'production' ? '15' : '8'), 10),
  idleTimeoutMillis: 15000,
  connectionTimeoutMillis: 10000,
  statement_timeout: 10000,
});

export const redisService = new RedisService(REDIS_URL);

export async function buildApp(): Promise<FastifyInstance> {
  const app = Fastify({
    logger: true,
    genReqId: (req) => (req.headers['x-request-id'] as string) || crypto.randomUUID(),
    requestIdHeader: 'x-request-id',
    trustProxy: process.env.TRUST_PROXY === 'true' ? true : (process.env.TRUST_PROXY && !Number.isNaN(parseInt(process.env.TRUST_PROXY, 10)) ? parseInt(process.env.TRUST_PROXY, 10) : false),
  });

  app.addContentTypeParser('application/json', { parseAs: 'string' }, (_req, body, done) => {
    if (!body || (typeof body === 'string' && body.trim().length === 0)) {
      done(null, {});
      return;
    }
    try {
      done(null, JSON.parse(body as string));
    } catch (err) {
      done(err as Error, undefined);
    }
  });

  app.setErrorHandler((error, _request, reply) => {
    const status = error.statusCode && error.statusCode >= 400 && error.statusCode < 500 ? error.statusCode : 500;
    if (status === 500) return sendInternalError(reply, error);
    return reply.status(status).send({ error: error.message });
  });

  await app.register(helmet, { contentSecurityPolicy: false, crossOriginEmbedderPolicy: false });
  await app.register(rateLimit, {
    max: parseInt(process.env.RATE_LIMIT_MAX || '600', 10),
    timeWindow: '1 minute',
    allowList: process.env.NODE_ENV === 'production' ? [] : ['127.0.0.1', '::1'],
  });

  const allowedOrigins = (process.env.CORS_ALLOWED_ORIGINS || '')
    .split(',')
    .map((o) => o.trim().replace(/\/+$/, ''))
    .filter(Boolean);
  const isLocalDev = (origin: string) =>
    process.env.NODE_ENV !== 'production' && /^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin);

  await app.register(cors, {
    origin: (origin, cb) => {
      if (!origin || allowedOrigins.includes(origin) || isLocalDev(origin)) return cb(null, true);
      return cb(null, false);
    },
    methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
  });

  await app.register(jwt, { secret: JWT_SECRET });

  const realBattleGateway = new RealBattleGateway(db, redisService);
  app.addHook('onClose', async () => realBattleGateway.dispose());
  const wss = new WebSocketServer({ server: app.server, path: '/ws/battle', maxPayload: 8 * 1024 });
  wss.on('connection', (socket) => {
    realBattleGateway.handleConnection(socket);
  });

  app.get('/health', async () => ({
    status: 'online',
    service: SERVICE_NAME,
    timestamp: new Date().toISOString(),
  }));

  app.get('/api/v1/battle/university-programs', async (_req, reply) => {
    try {
      const unis = await db.query(
        `SELECT u.id, u.code, u.short_name, u.full_name,
                COALESCE(json_agg(
                  json_build_object(
                    'id', p.id,
                    'name', p.pattern_name,
                    'slug', p.slug,
                    'sections', p.sections
                  )
                ) FILTER (WHERE p.id IS NOT NULL), '[]') as patterns
         FROM universities u
         LEFT JOIN admission_test_patterns p ON p.university_id = u.id
         WHERE u.is_active = true
         GROUP BY u.id, u.code, u.short_name, u.full_name
         ORDER BY u.code`
      );
      return reply.send({ success: true, data: unis.rows });
    } catch (err: any) {
      return sendInternalError(reply, err);
    }
  });

  const routeOptions = { db, redis: redisService };
  app.decorate('db', db);
  app.decorate('redisService', redisService);
  await app.register(battleModerationRoutes, routeOptions);
  await app.register(leaderboardRoutes, routeOptions);

  return app;
}

if (require.main === module || !process.env.TEST_MODE) {
  (async () => {
    try {
      await redisService.connect();
      const app = await buildApp();
      await app.listen({ port: PORT, host: HOST });
      console.log(`[${SERVICE_NAME}] Running on http://${HOST}:${PORT}`);
    } catch (err) {
      console.error(`[${SERVICE_NAME}] Failed to start:`, err);
      process.exit(1);
    }
  })();
}
