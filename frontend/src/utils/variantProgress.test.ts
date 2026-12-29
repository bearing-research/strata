import assert from 'node:assert/strict'
import test from 'node:test'

import { addVariantProgress, fanoutSummary, parseVariantProgress } from './variantProgress.ts'

const frame = (index: number, success = true) =>
  parseVariantProgress({
    variant: `seed=${index}`,
    index,
    total: 10,
    success,
    duration_ms: 1500,
    error: success ? null : 'boom',
  })

test('a page opened mid-run counts the runs it did not see', () => {
  const summary = fanoutSummary([frame(1, false), frame(6)])
  assert.equal(summary?.label, '7 of 10 done')
  assert.deepEqual(
    summary?.failed.map((e) => e.variant),
    ['seed=1'],
  )
  assert.equal(summary?.complete, false)
  assert.equal(summary?.title, '7 of 10 runs done, 1 failed. Latest:\nseed=6: 1.5s')
})

test('the last run completes it, and the first of the next starts over', () => {
  const all = Array.from({ length: 10 }, (_, i) => frame(i)).reduce(addVariantProgress, [])
  assert.equal(fanoutSummary(all)?.complete, true)
  assert.equal(fanoutSummary(addVariantProgress(all, frame(0)))?.label, '1 of 10 done')
})

test('a cell that ran nothing has no summary', () => {
  assert.equal(fanoutSummary(undefined), null)
  assert.equal(fanoutSummary([]), null)
})
