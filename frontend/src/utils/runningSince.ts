// When a running cell's run started, on this browser's clock. The server sends how long it has
// run rather than a time, so a clock that differs from the server's does not matter.
export function runningSince(
  serverCell: { status?: unknown; running_for_ms?: unknown },
  now = Date.now(),
): number | undefined {
  if (serverCell.status !== 'running' || typeof serverCell.running_for_ms !== 'number') {
    return undefined
  }
  return now - serverCell.running_for_ms
}
