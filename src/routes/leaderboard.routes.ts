import { createHash, timingSafeEqual } from 'node:crypto';
import { FastifyInstance, FastifyPluginAsync, FastifyReply, FastifyRequest } from 'fastify';
import { Pool } from 'pg';
import { RedisService } from '../redis/redis.service';
import { sendInternalError } from '../services/http_errors';
export type ExamRouteOptions = { db: Pool; redis: RedisService };

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Load ranked (non-practice) submissions for an exam from Postgres into the
 * Redis ZSET. ZADD NX keeps it idempotent: members already ranked live are
 * left untouched, missing ones are filled in. Returns rows considered.
 */
export async function hydrateExamLeaderboard(db: Pool, redis: RedisService, examId: string, limit = 200): Promise<number> {
  const rows = await db.query(
    `SELECT s.user_id AS "userId",
            COALESCE(s.candidate_name, u.full_name, 'Candidate') AS "candidateName",
            NULLIF(COALESCE(s.candidate_institution, u.institution_name, ''), '') AS "institution",
            s.score,
            COALESCE(s.time_taken_seconds, 0) AS "timeTakenSeconds"
     FROM public.exam_submissions s
     LEFT JOIN public.users u ON u.id = s.user_id
     WHERE s.exam_id = $1::uuid AND s.is_practice = false AND s.user_id IS NOT NULL
     ORDER BY s.score DESC, s.time_taken_seconds ASC
     LIMIT $2`,
    [examId, limit],
  );
  for (const row of rows.rows) {
    const displayName = row.institution
      ? `${row.candidateName} (${row.institution})`
      : row.candidateName;
    await redis.submitExamScore(
      examId,
      `user:${row.userId}`,
      displayName,
      Number(row.score || 0),
      Number(row.timeTakenSeconds || 0),
    );
  }
  return rows.rowCount ?? rows.rows.length;
}

function internalSecretMatches(provided: unknown): boolean {
  const expected = process.env.LEADERBOARD_REFRESH_SECRET?.trim();
  if (!expected || typeof provided !== 'string' || !provided) return false;
  const a = createHash('sha256').update(provided).digest();
  const b = createHash('sha256').update(expected).digest();
  return timingSafeEqual(a, b);
}

/** Live per-exam leaderboard (Redis) and the overall national leaderboard (Postgres). */
export const leaderboardRoutes: FastifyPluginAsync<ExamRouteOptions> = async (
  app: FastifyInstance,
  opts: ExamRouteOptions,
) => {
  const { db, redis } = opts;

  // 4. Live Exam Leaderboard from Redis (with cold-start Postgres hydration & stampede lock)
  app.get('/api/v1/exam/:id/leaderboard', async (req: FastifyRequest<{ Params: { id: string }; Querystring: { limit?: string } }>, reply) => {
    const { id: examId } = req.params;
    if (!db) return reply.status(503).send({ error: 'Database service unavailable' });
    const parsedLimit = Number.parseInt(req.query.limit || '50', 10);
    const limit = Number.isFinite(parsedLimit) ? Math.min(100, Math.max(1, parsedLimit)) : 50;
    try {
      const availability = await db.query(
        `SELECT 1 FROM public.exams
         WHERE id=$1::uuid AND is_active=true AND COALESCE(is_draft, false) = false
           AND (starts_at IS NULL OR starts_at<=now()) AND (ends_at IS NULL OR ends_at>now())`,
        [examId],
      );
      if (!availability.rowCount) return reply.status(404).send({ error: 'Exam not found' });
    } catch (err: any) {
      if (err.code === '22P02') return reply.status(400).send({ error: 'Invalid exam identifier' });
      req.log.error({ err }, 'Exam leaderboard availability check failed');
      return reply.status(503).send({ error: 'Exam leaderboard is temporarily unavailable' });
    }

    let topRankers = await redis.getTopExamRankers(examId, limit);
    if (topRankers.length === 0) {
      const lockKey = `leaderboard:hydrate:${examId}`;
      let locked = false;
      try {
        locked = await redis.acquireLock(lockKey, 10);
        if (locked) {
          await hydrateExamLeaderboard(db, redis, examId, 200);
        } else {
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
      } catch (err) {
        req.log.warn({ err, examId }, 'Exam leaderboard cold-start hydration failed');
      } finally {
        if (locked) await redis.releaseLock(lockKey).catch(() => undefined);
      }
      topRankers = await redis.getTopExamRankers(examId, limit);
    }

    reply.header('Cache-Control', 'public, max-age=5, stale-while-revalidate=15');
    return { success: true, examId, topRankers };
  });

  // Internal (not routed by the gateway): n8n calls this after an exam
  // submission so the live ZSET is re-hydrated from Postgres and the cached
  // overall leaderboard is invalidated. Protected by LEADERBOARD_REFRESH_SECRET.
  app.post('/internal/v1/leaderboard/exam/:id/refresh', async (
    req: FastifyRequest<{ Params: { id: string } }>,
    reply: FastifyReply,
  ) => {
    if (!process.env.LEADERBOARD_REFRESH_SECRET?.trim()) {
      return reply.status(503).send({ error: 'Leaderboard refresh is not configured.' });
    }
    if (!internalSecretMatches(req.headers['x-prep404-internal-secret'])) {
      return reply.status(401).send({ error: 'Unauthorized' });
    }
    const examId = req.params.id;
    if (!UUID_RE.test(examId)) return reply.status(400).send({ error: 'Invalid exam identifier' });
    if (!db) return reply.status(503).send({ error: 'Database service unavailable' });

    const lockKey = `leaderboard:hydrate:${examId}`;
    let locked = false;
    try {
      locked = await redis.acquireLock(lockKey, 30);
      if (!locked) return reply.status(202).send({ success: true, examId, status: 'refresh_in_progress' });
      const hydrated = await hydrateExamLeaderboard(db, redis, examId, 5000);
      await redis.del('leaderboard:overall:v1').catch(() => false);
      const totalCandidates = await redis.getExamTotalParticipants(examId).catch(() => null);
      return reply.send({ success: true, examId, hydrated, totalCandidates, refreshedAt: new Date().toISOString() });
    } catch (err: any) {
      req.log.error({ err, examId }, 'Exam leaderboard refresh failed');
      return reply.status(503).send({ error: 'Leaderboard refresh failed' });
    } finally {
      if (locked) await redis.releaseLock(lockKey).catch(() => undefined);
    }
  });

  // =========================================================================
  // OVERALL NATIONAL LEADERBOARD (ACROSS ALL UNIVERSITIES)
  // Overall preparation index, model test performance & metrics
  // =========================================================================
  app.get('/api/v1/leaderboard/overall', async (req, reply: FastifyReply) => {
    if (!db) return reply.status(503).send({ error: 'Database service unavailable' });

    const cacheKey = 'leaderboard:overall:v1';
    try {
      const cached = await redis.get(cacheKey);
      if (cached) {
        reply.header('Cache-Control', 'public, max-age=15, stale-while-revalidate=45');
        return reply.send(JSON.parse(cached));
      }
    } catch (_) {}

    const lockKey = 'leaderboard:overall:lock';
    let locked = false;
    try {
      locked = await redis.acquireLock(lockKey, 10);
      if (!locked) {
        await new Promise((resolve) => setTimeout(resolve, 120));
        try {
          const cached = await redis.get(cacheKey);
          if (cached) {
            reply.header('Cache-Control', 'public, max-age=15, stale-while-revalidate=45');
            return reply.send(JSON.parse(cached));
          }
        } catch (_) {}
      }

      const query = `
        SELECT 
          s.user_id AS "userId",
          COALESCE(s.candidate_name, u.full_name, 'Candidate') AS "name",
          COALESCE(s.candidate_institution, u.institution_name, 'HSC Batch') AS "badge",
          COALESCE(s.university_code, 'NATIONAL') AS "targetUni",
          COUNT(DISTINCT s.exam_id) AS "testsTaken",
          ROUND(AVG(s.score)::numeric, 1) AS "avgScore",
          ROUND(SUM(s.score)::numeric, 1) AS "totalScore",
          ROUND(
            COALESCE(SUM(s.correct_count) * 100.0 / NULLIF(SUM(s.correct_count + s.wrong_count), 0), 0)::numeric, 
            1
          ) AS "accuracyPct",
          ROUND(
            (SUM(s.score) * 1.5 + AVG(s.score) * 5 + COUNT(DISTINCT s.exam_id) * 20)::numeric,
            0
          ) AS "prepRating"
        FROM exam_submissions s
        LEFT JOIN users u ON u.id = s.user_id
        WHERE s.is_practice = false
        GROUP BY s.user_id, s.candidate_name, u.full_name, s.candidate_institution, u.institution_name, s.university_code
        ORDER BY "prepRating" DESC, "avgScore" DESC, "totalScore" DESC
        LIMIT 25;
      `;
      const res = await db.query(query);

      const rankings = res.rows.map((row, idx) => ({
        rank: idx === 0 ? '🥇' : idx === 1 ? '🥈' : idx === 2 ? '🥉' : `#${idx + 1}`,
        name: row.name,
        badge: row.badge,
        targetUni: row.targetUni,
        testsTaken: parseInt(row.testsTaken || '0', 10),
        avgScore: parseFloat(row.avgScore || '0'),
        accuracyPct: parseFloat(row.accuracyPct || '0'),
        prepRating: parseInt(row.prepRating || '0', 10),
        score: `${row.avgScore} avg (${row.accuracyPct}% Acc)`,
      }));

      const payload = {
        success: true,
        rankings,
        available: rankings.length > 0,
        generatedAt: new Date().toISOString(),
      };

      await redis.set(cacheKey, JSON.stringify(payload), 60).catch((err) => {
        req.log.warn({ err }, 'Unable to cache overall leaderboard payload');
      });

      reply.header('Cache-Control', 'public, max-age=15, stale-while-revalidate=45');
      return payload;
    } catch (err: any) {
      return sendInternalError(reply, err);
    } finally {
      if (locked) await redis.releaseLock(lockKey).catch(() => undefined);
    }
  });
};
