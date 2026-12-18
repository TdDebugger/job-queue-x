export interface BackoffOptions {
    attempt: number;
    baseDelayMs: number;
    maxDelayMs?: number;
    jitterRatio?: number;
}

/**
 * Calculates exponential backoff delay: baseDelayMs * 2^(attempt - 1),
 * capped at maxDelayMs, with optional random jitter.
 */
export function calculateBackoffMs({
    attempt,
    baseDelayMs,
    maxDelayMs = 30_000,
    jitterRatio = 0,
}: BackoffOptions): number {
    const safeAttempt = Math.max(1, Math.floor(attempt));
    const safeBase = Math.max(0, baseDelayMs);
    const safeMax = Math.max(safeBase, maxDelayMs);

    const exponential = safeBase * 2 ** (safeAttempt - 1);
    const capped = Math.min(exponential, safeMax);

    if (jitterRatio <= 0) {
        return Math.round(capped);
    }

    const clampedJitter = Math.min(jitterRatio, 1);
    const offset = capped * clampedJitter * Math.random();
    return Math.round(Math.min(capped + offset, safeMax));
}