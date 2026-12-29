// The console contract (docs/reference/websocket.md): `cell_status: running`
// without `remote_build_state` clears it, `cell_console` appends per stream, and `cell_output` /
// `cell_error` replace it with their `stdout` / `stderr` strings. `notebook_state` holds what a
// running cell has shown so far, or a finished one's whole console.

export interface CellConsole {
  consoleStdout?: string
  consoleStderr?: string
}

// A cell's console after one `cell_console` frame. Chunk 0 of a run's
// stream starts it afresh, so the last run's text does not stay above the new
// run's; every other frame appends.
export function applyConsoleChunk(
  existing: string | undefined,
  text: string,
  chunkSeq: unknown,
): string {
  return (chunkSeq === 0 ? '' : (existing ?? '')) + text
}

// `cell_console`: one frame of `text` on its `stream`.
export function appendConsole(cell: CellConsole, payload: Record<string, unknown>): void {
  const text = typeof payload.text === 'string' ? payload.text : ''
  if (!text) return
  if (payload.stream === 'stderr') {
    cell.consoleStderr = applyConsoleChunk(cell.consoleStderr, text, payload.chunk_seq)
  } else {
    cell.consoleStdout = applyConsoleChunk(cell.consoleStdout, text, payload.chunk_seq)
  }
}

// Whether a `cell_status` frame starts a run. A `running` frame carrying
// `remote_build_state` only moves a remote cell's badge mid-run.
export function startsRun(payload: Record<string, unknown>): boolean {
  return payload.status === 'running' && payload.remote_build_state === undefined
}

// When a running cell's run began on this browser's clock, from the server's `running_ms`.
export function runningSince(cell: Record<string, unknown>, now: number): number | undefined {
  return cell.status === 'running' && typeof cell.running_ms === 'number'
    ? now - cell.running_ms
    : undefined
}

// The end of a running cell's stream, which is the part that moves.
export function lastLines(text: string, count: number): string {
  return text.replace(/\n$/, '').split('\n').slice(-count).join('\n')
}

// A stream as a terminal shows it: what follows a carriage return is written over the line,
// so a progress bar is its last state and not every one it had.
export function overwritten(text: string): string {
  if (!text.includes('\r')) return text
  return text.replace(/\r+$/gm, '').replace(/^.*\r/gm, '')
}

// `cell_status: running`: the run starts with an empty console.
export function startConsoleRun(cell: CellConsole): void {
  cell.consoleStdout = ''
  cell.consoleStderr = ''
}

// `cell_output` / `cell_error`: their `stdout` / `stderr` are the run's whole
// console. An absent stream keeps what was shown.
export function replaceConsole(
  cell: CellConsole,
  payload: { stdout?: unknown; stderr?: unknown },
): void {
  if (typeof payload.stdout === 'string') cell.consoleStdout = payload.stdout
  if (typeof payload.stderr === 'string') cell.consoleStderr = payload.stderr
}

// The server keeps only this much of a running stream's end (`_TAIL_CHARS` in console_relay.py).
const LIVE_TAIL_CHARS = 64 * 1024

// `notebook_state`: brings back what was printed while no socket was listening. A tail cut to
// the limit does not shorten a longer console that already ends with it.
export function syncConsole(cell: CellConsole, serverCell: Record<string, unknown>): void {
  const synced = (local: string | undefined, remote: unknown): string | undefined => {
    if (typeof remote !== 'string') return local
    const cut = serverCell.status === 'running' && remote.length >= LIVE_TAIL_CHARS
    return cut && local?.endsWith(remote) ? local : remote
  }
  cell.consoleStdout = synced(cell.consoleStdout, serverCell.console_stdout)
  cell.consoleStderr = synced(cell.consoleStderr, serverCell.console_stderr)
}
