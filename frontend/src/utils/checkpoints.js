/** A cell's checkpoints as `GET /cells/{id}/checkpoints` lists them, and how the panel words them. */
const STATUSES = new Set(['running', 'interrupted', 'finished', 'failed']);
function nullable(value, convert) {
    return value === null || value === undefined ? null : convert(value);
}
export function parseCheckpointRuns(runs) {
    return runs.map((run) => ({
        buildId: String(run.build_id),
        status: STATUSES.has(String(run.status)) ? run.status : null,
        variant: nullable(run.variant, String),
        init: nullable(run.init, String),
        startedAt: nullable(run.started_at, Number),
        checkpoints: run.checkpoints.map((checkpoint) => ({
            releaseId: String(checkpoint.release_id),
            sequence: Number(checkpoint.sequence),
            createdAt: Number(checkpoint.created_at),
            parts: checkpoint.parts.map(String),
            files: Number(checkpoint.files),
            step: nullable(checkpoint.step, Number),
            byteSize: Number(checkpoint.byte_size),
            heads: checkpoint.heads.map(String),
        })),
    }));
}
/** What a checkpoint holds: its parts by name, and its files by count. */
export function checkpointContents(checkpoint) {
    const held = [...checkpoint.parts];
    if (checkpoint.files > 0) {
        held.push(`${checkpoint.files} ${checkpoint.files === 1 ? 'file' : 'files'}`);
    }
    return held.join(', ');
}
/**
 * The checkpoint a branch started from, when it is still listed. Prune may have
 * collected it since: the branch stays, and its origin is then not shown.
 */
export function branchOrigin(run, runs) {
    if (run.init === null)
        return null;
    for (const other of runs) {
        const checkpoint = other.checkpoints.find((c) => c.releaseId === run.init);
        if (checkpoint)
            return { run: other, checkpoint };
    }
    return null;
}
