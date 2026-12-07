import assert from 'node:assert/strict'
import test from 'node:test'

import { mountChoices, toggled } from './connectionLake.ts'

test('the declared mounts come first, each once', () => {
  assert.deepEqual(mountChoices(['raw', 'ref', 'raw'], []), ['raw', 'ref'])
})

test('a listed mount nothing declares is still offered, after the declared ones', () => {
  // A cell's own `-- @mount` the page has not seen yet, or a typo to clear.
  assert.deepEqual(mountChoices(['raw'], ['cooked', 'raw']), ['raw', 'cooked'])
})

test('a toggle adds a mount it lacks and removes one it has', () => {
  assert.deepEqual(toggled(['raw'], 'ref'), ['raw', 'ref'])
  assert.deepEqual(toggled(['raw', 'ref'], 'raw'), ['ref'])
})
