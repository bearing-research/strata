import { formatDuration } from './cacheBadge.ts';
/** From a cell's output frame. A hit that took longer to load than the run did saved nothing. */
export function lastGotOf(cacheHit, savedMs, durationMs) {
    if (!cacheHit)
        return { cacheHit: false, ms: durationMs ?? 0 };
    return { cacheHit: true, ms: savedMs && savedMs >= (durationMs ?? 0) ? savedMs : 0 };
}
function howGot(got) {
    if (!got.cacheHit)
        return `took ${formatDuration(got.ms)}`;
    return got.ms ? `from cache, saved ${formatDuration(got.ms)}` : 'from cache';
}
/** The quiet line under an output in the app view; empty for a cell nothing is known about. */
export function provenanceLine(computedAt, got, formatTime) {
    const parts = [];
    if (computedAt !== undefined)
        parts.push(`Computed ${formatTime(computedAt)}`);
    if (got)
        parts.push(howGot(got));
    return parts.join(' · ');
}
