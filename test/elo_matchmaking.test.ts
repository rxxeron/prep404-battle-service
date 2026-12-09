import assert from 'assert';
import {
  BASE_MATCH_WINDOW,
  DEFAULT_RATING,
  canMatch,
  expectedScore,
  matchWindow,
  pairQueue,
  pickOpponentIndex,
  updateElo,
} from '../src/battle/elo';

function run() {
  console.log('Running elo_matchmaking.test.ts...');

  // 1. Expected score is symmetric and 0.5 for equal ratings
  assert.strictEqual(expectedScore(1200, 1200), 0.5);
  assert.ok(Math.abs(expectedScore(1400, 1200) + expectedScore(1200, 1400) - 1) < 1e-12);
  // 400-point gap => ~10:1 odds
  assert.ok(Math.abs(expectedScore(1600, 1200) - 10 / 11) < 1e-9);

  // 2. Standard K=32 updates
  const even = updateElo(DEFAULT_RATING, DEFAULT_RATING, 1);
  assert.deepStrictEqual(even, { ratingA: 1216, ratingB: 1184, deltaA: 16, deltaB: -16 });

  const draw = updateElo(1200, 1200, 0.5);
  assert.strictEqual(draw.deltaA, 0);
  assert.strictEqual(draw.deltaB, 0);

  // Underdog win gains more than a favourite win
  const upset = updateElo(1200, 1400, 1);
  const favourite = updateElo(1400, 1200, 1);
  assert.ok(upset.deltaA > favourite.deltaA, 'upset must gain more');
  assert.strictEqual(upset.deltaA, 24); // 32 * (1 - 0.2403) = 24.3 -> 24
  assert.strictEqual(favourite.deltaA, 8); // 32 * (1 - 0.7597) = 7.7 -> 8
  // Draw between unequal players moves ratings toward each other
  const unevenDraw = updateElo(1400, 1200, 0.5);
  assert.ok(unevenDraw.deltaA < 0 && unevenDraw.deltaB > 0);
  // Zero-sum for equal-rated players
  assert.strictEqual(even.deltaA + even.deltaB, 0);
  // Floor
  assert.ok(updateElo(100, 2000, 0).ratingA >= 100);

  // 3. Window widening: ±150 base, +100 per full 5s
  assert.strictEqual(matchWindow(0), BASE_MATCH_WINDOW);
  assert.strictEqual(matchWindow(4_999), 150);
  assert.strictEqual(matchWindow(5_000), 250);
  assert.strictEqual(matchWindow(9_999), 250);
  assert.strictEqual(matchWindow(10_000), 350);
  assert.strictEqual(matchWindow(30_000), 750);
  assert.strictEqual(matchWindow(-50), 150);

  // 4. canMatch respects the window and uses the longer waiter's window
  const now = 1_000_000;
  const a = { userId: 'a', rating: 1200, queuedAt: now };
  const b = { userId: 'b', rating: 1350, queuedAt: now };
  const c = { userId: 'c', rating: 1351, queuedAt: now };
  assert.strictEqual(canMatch(a, b, now), true, 'gap 150 is inside ±150');
  assert.strictEqual(canMatch(a, c, now), false, 'gap 151 is outside ±150');
  assert.strictEqual(canMatch(a, { ...c, queuedAt: now - 5_000 }, now), true, 'after 5s window is ±250');
  assert.strictEqual(canMatch(a, { ...a }, now), false, 'never match self');
  const far = { userId: 'far', rating: 1700, queuedAt: now - 15_000 }; // window 450 -> gap 500 no
  assert.strictEqual(canMatch(a, far, now), false);
  assert.strictEqual(canMatch(a, far, now + 5_000), true, 'window keeps widening (550)');

  // 5. pickOpponentIndex chooses the closest rating, ties -> longest wait
  const queue = [
    { userId: 'q1', rating: 1320, queuedAt: now - 1000 },
    { userId: 'q2', rating: 1180, queuedAt: now - 500 },
    { userId: 'q3', rating: 1220, queuedAt: now - 2000 },
    { userId: 'q4', rating: 1600, queuedAt: now - 100 },
  ];
  assert.strictEqual(pickOpponentIndex(a, queue, now), 2, 'q3 (gap 20, waited longer than q2) wins');
  assert.strictEqual(pickOpponentIndex({ userId: 'z', rating: 2000, queuedAt: now }, queue, now), -1);

  // 6. pairQueue pairs compatible learners and leaves the rest waiting
  const { pairs, remaining } = pairQueue([
    { userId: 'p1', rating: 1200, queuedAt: now - 3000 },
    { userId: 'p2', rating: 1900, queuedAt: now - 2000 },
    { userId: 'p3', rating: 1290, queuedAt: now - 1000 },
    { userId: 'p4', rating: 1950, queuedAt: now },
  ], now);
  assert.deepStrictEqual(pairs.map(([x, y]) => [x.userId, y.userId]), [['p1', 'p3'], ['p2', 'p4']]);
  assert.strictEqual(remaining.length, 0);

  const lonely = pairQueue([
    { userId: 'l1', rating: 1000, queuedAt: now },
    { userId: 'l2', rating: 1500, queuedAt: now },
  ], now);
  assert.strictEqual(lonely.pairs.length, 0);
  assert.strictEqual(lonely.remaining.length, 2);
  // 500-point gap pairs once the longer waiter's window reaches 550 (20s)
  const later = pairQueue([
    { userId: 'l1', rating: 1000, queuedAt: now - 20_000 },
    { userId: 'l2', rating: 1500, queuedAt: now },
  ], now);
  assert.strictEqual(later.pairs.length, 1);

  console.log('elo_matchmaking.test.ts passed');
}

run();
