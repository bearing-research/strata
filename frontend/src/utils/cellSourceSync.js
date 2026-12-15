/**
 * Whether a backend snapshot's cell source may replace the local one.
 *
 * Edits are local-first, but a cell can also change outside this tab (an agent
 * over the CLI or MCP) and the editor must follow. Rule: unflushed keystrokes
 * win, everything else yields to the backend.
 *
 * Don't also hold off while a flush is in flight: holding drops the update
 * rather than deferring it, so with no later snapshot the cell stops following
 * remote edits. The race is benign; the next snapshot brings the text back.
 */
export function shouldAdoptRemoteSource(params) {
    const { remote, local, isDirty } = params;
    if (typeof remote !== 'string')
        return false;
    if (isDirty)
        return false;
    return local !== remote;
}
/**
 * Put unsent typing back into cells rebuilt from a backend payload: a reopen
 * after the server lost the session, or a snapshot that added or removed cells.
 */
export function keepUnsentSources(previous, next, isDirty) {
    const unsent = new Map(previous.filter((c) => isDirty(c.id)).map((c) => [c.id, c.source]));
    for (const cell of next) {
        const source = unsent.get(cell.id);
        if (source !== undefined)
            cell.source = source;
    }
}
/**
 * Cells whose editor text the backend has not taken yet.
 *
 * A cell stays dirty until its `cell_source_update` actually goes out, so text
 * typed while the socket is down is sent on reconnect and no snapshot replaces
 * it meanwhile. An edit refused with `cell_busy` (the cell was running) comes
 * back dirty and is resent once the cell's run settles.
 */
export class DirtySources {
    dirty = new Set();
    heldForRun = new Set();
    send;
    /** `send` sends the cell's current text and says whether the frame went out. */
    constructor(send) {
        this.send = send;
    }
    mark(cellId) {
        this.dirty.add(cellId);
    }
    has(cellId) {
        return this.dirty.has(cellId);
    }
    /** Whether any cell has text the backend has not taken. */
    get pending() {
        return this.dirty.size > 0;
    }
    flush(cellId) {
        if (this.dirty.has(cellId) && this.send(cellId))
            this.dirty.delete(cellId);
    }
    flushAll() {
        for (const cellId of [...this.dirty])
            this.flush(cellId);
    }
    refusedWhileRunning(cellId) {
        this.dirty.add(cellId);
        this.heldForRun.add(cellId);
    }
    /** A `cell_status` arrived: a held edit goes out once the cell stops running. */
    statusChanged(cellId, status) {
        if (status !== 'running' && this.heldForRun.delete(cellId))
            this.flush(cellId);
    }
}
