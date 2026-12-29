import assert from 'node:assert/strict'
import test from 'node:test'

import {
  appendConsole,
  applyConsoleChunk,
  type CellConsole,
  lastLines,
  overwritten,
  replaceConsole,
  runningSince,
  startConsoleRun,
  startsRun,
  syncConsole,
} from './consoleChunk.ts'

test("a run's first chunk replaces the last run's console", () => {
  assert.equal(applyConsoleChunk('epoch 9 of the last run\n', 'epoch 1\n', 0), 'epoch 1\n')
})

test("a run this page did not see start began the server's running_ms ago", () => {
  assert.equal(runningSince({ status: 'running', running_ms: 90_000 }, 100_000), 10_000)
  assert.equal(runningSince({ status: 'running' }, 100_000), undefined)
  assert.equal(runningSince({ status: 'ready', running_ms: 90_000 }, 100_000), undefined)
})

test("a running cell's console folds to its last lines", () => {
  assert.equal(lastLines('1\n2\n3\n4\n', 2), '3\n4')
  assert.equal(lastLines('1\n', 2), '1')
})

test('a progress bar shows its last state', () => {
  assert.equal(overwritten('start\n 1%\r 2%\r 3%'), 'start\n 3%')
  assert.equal(overwritten('\r 99%\r100%\ndone\n'), '100%\ndone\n')
  assert.equal(overwritten(' 1%\r 2%\r'), ' 2%')
  assert.equal(overwritten('one\r\ntwo\r\n'), 'one\ntwo\n')
})

test('later chunks append', () => {
  assert.equal(applyConsoleChunk('epoch 1\n', 'epoch 2\n', 1), 'epoch 1\nepoch 2\n')
})

test('console sent when the cell finishes appends', () => {
  assert.equal(applyConsoleChunk('epoch 1\n', 'done\n', null), 'epoch 1\ndone\n')
  assert.equal(applyConsoleChunk(undefined, 'done\n', undefined), 'done\n')
})

// Frames as the store's handlers apply them; a local run sends `running`, one
// `chunk_seq: null` frame per stream that printed, then the result.
type Frame = [string, Record<string, unknown>]

function apply(cell: CellConsole, frames: Frame[]): void {
  for (const [type, payload] of frames) {
    if (type === 'cell_status' && startsRun(payload)) startConsoleRun(cell)
    else if (type === 'cell_console') appendConsole(cell, payload)
    else if (type === 'notebook_state') syncConsole(cell, payload)
    else if (type === 'cell_output' || type === 'cell_error') replaceConsole(cell, payload)
  }
}

function localRun(result: 'cell_output' | 'cell_error', stdout: string, stderr = ''): Frame[] {
  const frames: Frame[] = [['cell_status', { cell_id: 'a', status: 'running' }]]
  if (stdout) frames.push(['cell_console', { stream: 'stdout', text: stdout, chunk_seq: null }])
  if (stderr) frames.push(['cell_console', { stream: 'stderr', text: stderr, chunk_seq: null }])
  frames.push([result, { cell_id: 'a', stdout, stderr }])
  return frames
}

test("a failing local cell run three times shows only the last run's console", () => {
  const cell: CellConsole = {}
  for (let i = 0; i < 3; i++) apply(cell, localRun('cell_error', 'world\n', 'Traceback\n'))
  assert.equal(cell.consoleStdout, 'world\n')
  assert.equal(cell.consoleStderr, 'Traceback\n')
})

test("a failure that never reaches the harness drops the last run's console", () => {
  const cell: CellConsole = {}
  apply(cell, localRun('cell_output', 'hello\n'))
  apply(cell, [
    ['cell_status', { cell_id: 'a', status: 'running' }],
    ['cell_error', { cell_id: 'a', error: 'worker unreachable' }],
  ])
  assert.equal(cell.consoleStdout, '')
})

test('the result replaces the console streamed during the run', () => {
  const cell: CellConsole = {}
  apply(cell, [
    ['cell_status', { cell_id: 'a', status: 'running' }],
    ['cell_console', { stream: 'stdout', text: 'epoch 1\n', chunk_seq: 0 }],
    ['cell_output', { cell_id: 'a', stdout: 'epoch 1\nepoch 2\n', stderr: '' }],
  ])
  assert.equal(cell.consoleStdout, 'epoch 1\nepoch 2\n')
})

test("a remote cell's phase frames keep the console streamed so far", () => {
  const cell: CellConsole = {}
  apply(cell, [
    ['cell_status', { cell_id: 'a', status: 'running', remote_worker: 'pool' }],
    ['cell_status', { cell_id: 'a', status: 'running', remote_build_state: 'starting' }],
    ['cell_console', { stream: 'stdout', text: 'epoch 1\n', chunk_seq: 0 }],
    ['cell_status', { cell_id: 'a', status: 'running', remote_build_state: 'running' }],
    ['cell_console', { stream: 'stdout', text: 'epoch 2\n', chunk_seq: 1 }],
  ])
  assert.equal(cell.consoleStdout, 'epoch 1\nepoch 2\n')
})

test('a reconnect mid-run brings back what was printed while the socket was down', () => {
  const cell: CellConsole = {}
  apply(cell, [
    ['cell_status', { cell_id: 'a', status: 'running' }],
    ['cell_console', { stream: 'stdout', text: 'step 0\n', chunk_seq: 0 }],
    // The socket was down for chunk 1.
    [
      'notebook_state',
      { status: 'running', console_stdout: 'step 0\nstep 1\n', console_stderr: '' },
    ],
    ['cell_console', { stream: 'stdout', text: 'step 2\n', chunk_seq: 2 }],
  ])
  assert.equal(cell.consoleStdout, 'step 0\nstep 1\nstep 2\n')
})

test("a run started while the socket was down drops the last run's console", () => {
  const cell: CellConsole = { consoleStdout: 'old\n', consoleStderr: 'old\n' }
  syncConsole(cell, { status: 'running', console_stdout: '', console_stderr: '' })
  assert.deepEqual(cell, { consoleStdout: '', consoleStderr: '' })
})

test('a sync does not shorten a long console to the tail the server keeps', () => {
  const tail = 'x'.repeat(64 * 1024)
  const cell: CellConsole = { consoleStdout: 'epoch 1\n' + tail }
  syncConsole(cell, { status: 'running', console_stdout: tail })
  assert.equal(cell.consoleStdout, 'epoch 1\n' + tail)

  // Output was missed: the tail is all there is of it.
  syncConsole(cell, { status: 'running', console_stdout: tail.slice(1) + 'y' })
  assert.equal(cell.consoleStdout, tail.slice(1) + 'y')
})
