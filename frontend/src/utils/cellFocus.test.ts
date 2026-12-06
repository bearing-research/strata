import assert from 'node:assert/strict'
import { test } from 'node:test'
import { editCell, neighborCell, registerCellFocus, selectCell } from './cellFocus.ts'

function recorder(shows = true) {
  const calls: string[] = []
  return {
    calls,
    handle: {
      edit: (at: string) => {
        calls.push(`edit:${at}`)
        return shows
      },
      select: () => calls.push('select'),
    },
  }
}

test('a neighbor is the next or previous cell, none past either end', () => {
  const ids = ['a', 'b', 'c']
  assert.equal(neighborCell(ids, 'b', 1), 'c')
  assert.equal(neighborCell(ids, 'b', -1), 'a')
  assert.equal(neighborCell(ids, 'c', 1), null)
  assert.equal(neighborCell(ids, 'a', -1), null)
  assert.equal(neighborCell(ids, 'gone', 1), null)
})

test('a cell with no editor showing is selected instead', () => {
  const folded = recorder(false)
  const off = registerCellFocus('folded', folded.handle)
  editCell('folded', 'end')
  off()
  assert.deepEqual(folded.calls, ['edit:end', 'select'])
})

test('a cell added before it mounts is edited when it does', () => {
  editCell('new', 'start')
  const added = recorder()
  const off = registerCellFocus('new', added.handle)
  assert.deepEqual(added.calls, ['edit:start'])
  // Once: a later remount does not take the cursor again.
  off()
  const again = recorder()
  registerCellFocus('new', again.handle)()
  assert.deepEqual(again.calls, [])
})

test('a request for a cell that does not mount by the next task lapses', async () => {
  editCell('hidden', 'start')
  await new Promise((resolve) => setTimeout(resolve, 0))
  const later = recorder()
  registerCellFocus('hidden', later.handle)()
  assert.deepEqual(later.calls, [])
})

test('moving on drops a request for a cell not yet mounted', () => {
  editCell('slow', 'start')
  const other = recorder()
  const offOther = registerCellFocus('other', other.handle)
  selectCell('other')
  const slow = recorder()
  registerCellFocus('slow', slow.handle)()
  offOther()
  assert.deepEqual(slow.calls, [])
})

test('an unmounted cell lets go of its handle, but not of a newer one', () => {
  const first = recorder()
  const offFirst = registerCellFocus('x', first.handle)
  const second = recorder()
  const offSecond = registerCellFocus('x', second.handle)
  offFirst()
  selectCell('x')
  offSecond()
  assert.deepEqual(first.calls, [])
  assert.deepEqual(second.calls, ['select'])
})
