/**
 * Pure Elo rating + matchmaking-window helpers for ranked 1v1 battles.
 * Kept free of I/O so the math can be unit tested in isolation.
 */

export const DEFAULT_RATING = 1200;
export const ELO_K_FACTOR = 32;
/** Initial acceptable rating gap when a learner enters the queue. */
export const BASE_MATCH_WINDOW = 150;
/** The window widens by this many rating points... */
export const MATCH_WINDOW_STEP = 100;
/** ...for every full interval of waiting. */
export const MATCH_WINDOW_STEP_MS = 5_000;
export const MIN_RATING = 100;

/** Probability that a player rated `ratingA` beats a player rated `ratingB`. */
export function expectedScore(ratingA: number, ratingB: number): number {
  return 1 / (1 + Math.pow(10, (ratingB - ratingA) / 400));
}

/**
 * Standard Elo update. `scoreA` is 1 for an A win, 0.5 for a draw, 0 for a loss.
 * Ratings are rounded to integers and floored at MIN_RATING.
 */
export function updateElo(
  ratingA: number,
  ratingB: number,
  scoreA: 0 | 0.5 | 1,
  k = ELO_K_FACTOR,
): { ratingA: number; ratingB: number; deltaA: number; deltaB: number } {
  const expectedA = expectedScore(ratingA, ratingB);
  const scoreB = 1 - scoreA;
  const expectedB = 1 - expectedA;
  const nextA = Math.max(MIN_RATING, Math.round(ratingA + k * (scoreA - expectedA)));
  const nextB = Math.max(MIN_RATING, Math.round(ratingB + k * (scoreB - expectedB)));
  return { ratingA: nextA, ratingB: nextB, deltaA: nextA - ratingA, deltaB: nextB - ratingB };
}

/** Acceptable rating gap after waiting `waitedMs`: ±150, then +100 every 5s. */
export function matchWindow(waitedMs: number): number {
  const steps = Math.max(0, Math.floor(waitedMs / MATCH_WINDOW_STEP_MS));
  return BASE_MATCH_WINDOW + steps * MATCH_WINDOW_STEP;
}

export interface QueuedRating {
  userId: string;
  rating: number;
  queuedAt: number;
}

/**
 * Two queued learners may be paired when their rating gap fits inside the
 * wider of their two windows, so a long-waiting learner eventually finds
 * someone even if the newcomer's own window is still narrow.
 */
export function canMatch(a: QueuedRating, b: QueuedRating, now: number): boolean {
  if (a.userId === b.userId) return false;
  const window = Math.max(matchWindow(now - a.queuedAt), matchWindow(now - b.queuedAt));
  return Math.abs(a.rating - b.rating) <= window;
}

/**
 * Pick the best opponent for `seeker` among `candidates`: smallest rating gap
 * within the window, ties broken by longest wait. Returns the index or -1.
 */
export function pickOpponentIndex<T extends QueuedRating>(seeker: QueuedRating, candidates: T[], now: number): number {
  let best = -1;
  for (let i = 0; i < candidates.length; i++) {
    const c = candidates[i];
    if (!canMatch(seeker, c, now)) continue;
    if (best === -1) { best = i; continue; }
    const gap = Math.abs(c.rating - seeker.rating);
    const bestGap = Math.abs(candidates[best].rating - seeker.rating);
    if (gap < bestGap || (gap === bestGap && c.queuedAt < candidates[best].queuedAt)) best = i;
  }
  return best;
}

/**
 * Greedily pair everyone in a queue that can currently be matched, longest
 * waiters first. Returns the pairs and the learners left waiting.
 */
export function pairQueue<T extends QueuedRating>(queue: T[], now: number): { pairs: Array<[T, T]>; remaining: T[] } {
  const pending = [...queue].sort((a, b) => a.queuedAt - b.queuedAt);
  const pairs: Array<[T, T]> = [];
  const remaining: T[] = [];
  while (pending.length > 0) {
    const seeker = pending.shift()!;
    const idx = pickOpponentIndex(seeker, pending, now);
    if (idx === -1) {
      remaining.push(seeker);
      continue;
    }
    const [opponent] = pending.splice(idx, 1);
    pairs.push([seeker, opponent]);
  }
  return { pairs, remaining };
}
