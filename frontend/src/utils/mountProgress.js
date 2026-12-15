import { formatBytes } from './inputWeights.ts';
/** A cell's mounts being hashed after one ``cell_mount_progress`` frame; ``done`` drops one. */
export function applyMountProgress(current, frame) {
    const next = { ...current };
    if (frame.done) {
        delete next[frame.mount];
    }
    else {
        next[frame.mount] = { bytesDone: frame.bytes_done, bytes: frame.bytes };
    }
    return Object.keys(next).length ? next : undefined;
}
export function mountProgressLabel(mount, progress) {
    return `hashing ${mount} · ${formatBytes(progress.bytesDone)} of ${formatBytes(progress.bytes)}`;
}
