import assert from 'node:assert/strict'
import { test } from 'node:test'
import { gutterSlots, splitGutter } from './gutterActions.ts'

const actions = ['run', 'rerun', 'up', 'down', 'add', 'delete', 'duplicate']

test('a tall cell fits more buttons; a short one, Run and the menu', () => {
  assert.equal(gutterSlots(22 + 7 * 22 - 2), 7)
  assert.equal(gutterSlots(22 + 7 * 22 - 3), 6)
  // A one-line Python cell's gutter is 56 px; a folded cell's less.
  assert.equal(gutterSlots(56), 2)
  assert.equal(gutterSlots(10), 2)
})

test('what does not fit goes in the menu, which takes the last slot', () => {
  assert.deepEqual(splitGutter(actions, 2), { shown: ['run'], more: actions.slice(1) })
  assert.deepEqual(splitGutter(actions, 1), { shown: [], more: actions })
})

test('a cell with room for every button has no menu', () => {
  assert.deepEqual(splitGutter(actions, 7), { shown: actions, more: [] })
  assert.deepEqual(splitGutter(actions, 20), { shown: actions, more: [] })
})
