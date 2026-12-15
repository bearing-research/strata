// The console contract (docs/reference/websocket.md): `cell_status: running`
// without `remote_build_state` clears it, `cell_console` appends per stream, and `cell_output` /
// `cell_error` replace it with their `stdout` / `stderr` strings.
// A cell's console after one `cell_console` frame. Chunk 0 of a remote run's
// stream starts it afresh, so the last run's text does not stay above the new
// run's; every other frame appends.
export function applyConsoleChunk(existing, text, chunkSeq) {
    return (chunkSeq === 0 ? '' : (existing ?? '')) + text;
}
// `cell_console`: one frame of `text` on its `stream`.
export function appendConsole(cell, payload) {
    const text = typeof payload.text === 'string' ? payload.text : '';
    if (!text)
        return;
    if (payload.stream === 'stderr') {
        cell.consoleStderr = applyConsoleChunk(cell.consoleStderr, text, payload.chunk_seq);
    }
    else {
        cell.consoleStdout = applyConsoleChunk(cell.consoleStdout, text, payload.chunk_seq);
    }
}
// Whether a `cell_status` frame starts a run. A `running` frame carrying
// `remote_build_state` only moves a remote cell's badge mid-run.
export function startsRun(payload) {
    return payload.status === 'running' && payload.remote_build_state === undefined;
}
// `cell_status: running`: the run starts with an empty console.
export function startConsoleRun(cell) {
    cell.consoleStdout = '';
    cell.consoleStderr = '';
}
// `cell_output` / `cell_error`: their `stdout` / `stderr` are the run's whole
// console. An absent stream keeps what was shown.
export function replaceConsole(cell, payload) {
    if (typeof payload.stdout === 'string')
        cell.consoleStdout = payload.stdout;
    if (typeof payload.stderr === 'string')
        cell.consoleStderr = payload.stderr;
}
