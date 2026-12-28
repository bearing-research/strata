import assert from 'node:assert/strict'
import test from 'node:test'

import { runningSince } from './runningSince.ts'

test('a page opened during a run counts from the start of the run', () => {
  assert.equal(runningSince({ status: 'running', running_for_ms: 90_000 }, 100_000), 10_000)
})

test('a cell that is not running, or whose start the server did not see, has no start', () => {
  assert.equal(runningSince({ status: 'ready', running_for_ms: 5 }, 100), undefined)
  assert.equal(runningSince({ status: 'running' }, 100), undefined)
})
