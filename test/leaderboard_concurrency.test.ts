import assert from 'assert';
import { RedisService } from '../src/redis/redis.service';

async function runTests() {
  console.log('Running leaderboard_concurrency.test.ts...');
  const prevEnv = process.env.NODE_ENV;
  process.env.NODE_ENV = 'development';

  try {
    const redis = new RedisService('redis://127.0.0.1:1');
    await redis.connect();
    const examId = 'exam-concurrency-1';

    // 1. Concurrent submitExamScoreAndGetRank for the same member enforces first-write-wins (NX)
    const [first, second, third] = await Promise.all([
      redis.submitExamScoreAndGetRank(examId, 'user:same', 'Ayesha (NDC)', 42.5, 300),
      redis.submitExamScoreAndGetRank(examId, 'user:same', 'Ayesha (NDC)', 99.0, 10),
      redis.submitExamScoreAndGetRank(examId, 'user:same', 'Ayesha (NDC)', 10.0, 900),
    ]);
    assert.strictEqual(first.inserted, true, 'First write must insert');
    assert.strictEqual(second.inserted, false, 'Second concurrent write must not overwrite');
    assert.strictEqual(third.inserted, false, 'Third concurrent write must not overwrite');
    assert.strictEqual(first.totalCandidates, 1);

    const topSingle = await redis.getTopExamRankers(examId, 10);
    assert.strictEqual(topSingle.length, 1);
    assert.strictEqual(topSingle[0].score, 42.5, 'Original score must be preserved under NX');

    // 2. 20 concurrent distinct learners get valid ranks 1..20 sorted by score desc, time asc
    const examBulk = 'exam-concurrency-20';
    const inputs = Array.from({ length: 20 }, (_, i) => ({
      member: `user:bulk-${i}`,
      name: `Candidate ${i}`,
      score: i < 2 ? 50 : 30 + (i % 10),
      timeTaken: 100 + i * 5,
    }));

    const results = await Promise.all(
      inputs.map((item) =>
        redis.submitExamScoreAndGetRank(examBulk, item.member, item.name, item.score, item.timeTaken),
      ),
    );
    assert.strictEqual(results.length, 20);
    for (const r of results) {
      assert.strictEqual(r.inserted, true);
      assert.ok(r.rank >= 1 && r.rank <= r.totalCandidates, 'Rank must stay within 1..totalCandidates');
      assert.ok(r.totalCandidates <= 20);
    }

    const top20 = await redis.getTopExamRankers(examBulk, 20);
    assert.strictEqual(top20.length, 20, 'All 20 concurrent learners must appear on leaderboard');
    assert.strictEqual(top20[0].score, 50);
    assert.strictEqual(top20[1].score, 50);
    assert.strictEqual(top20[0].name, 'Candidate 0', 'Faster time (100s) must outrank slower time (105s) on tie');
    for (let i = 1; i < top20.length; i++) {
      assert.ok(top20[i - 1].score >= top20[i].score, 'Leaderboard must be descending by score');
      assert.strictEqual(top20[i].rank, i + 1, 'Ranks must be sequential 1..20');
    }

    // 3. enqueueForBattle never self-matches on repeated calls and matches distinct users
    const m1 = await redis.enqueueForBattle('bracu', '1v1', 'player-1');
    const m1Repeat = await redis.enqueueForBattle('bracu', '1v1', 'player-1');
    assert.strictEqual(m1, null, 'First queued player waits for opponent');
    assert.strictEqual(m1Repeat, null, 'Repeated queue attempt by same player must never self-match');

    const m2 = await redis.enqueueForBattle('bracu', '1v1', 'player-2');
    assert.strictEqual(m2, 'player-1', 'Second distinct player must match waiting player-1');

    const m3 = await redis.enqueueForBattle('bracu', '1v1', 'player-3');
    assert.strictEqual(m3, null, 'Queue must be empty after match so player-3 waits cleanly');

    console.log('✓ PASS: leaderboard_concurrency.test.ts');
  } finally {
    if (prevEnv === undefined) delete process.env.NODE_ENV;
    else process.env.NODE_ENV = prevEnv;
  }
}

runTests().catch((err) => {
  console.error('leaderboard_concurrency.test.ts failed:', err);
  process.exit(1);
});
