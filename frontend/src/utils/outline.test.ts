import assert from 'node:assert/strict'
import test from 'node:test'

import { LAYER_PX, outlineRows } from './outline.ts'

type Input = Parameters<typeof outlineRows>[0][number]

function cell(over: Partial<Input>): Input {
  return { id: 'a', language: 'python', source: '', status: 'ready', defines: [], ...over } as Input
}

test('a layer is as thick as its share of the run time', () => {
  const [slow, quick, none] = outlineRows([
    cell({ durationMs: 9000 }),
    cell({ durationMs: 1000 }),
    cell({ durationMs: null, status: 'idle' }),
  ])
  assert.equal(slow.height - LAYER_PX, 9 * (quick.height - LAYER_PX))
  assert.equal(none.height, LAYER_PX)
})

test('a notebook with nothing slow in it draws no thick layer', () => {
  const [row] = outlineRows([cell({ durationMs: 20 })])
  assert.ok(row.height - LAYER_PX < 5)
})

test('a cache hit keeps the thickness of the run it saved', () => {
  const [ran] = outlineRows([cell({ durationMs: 2000 })])
  const [hit] = outlineRows([
    cell({ durationMs: 3, output: { cacheHit: true, cacheSavedMs: 2000 } as Input['output'] }),
  ])
  assert.equal(hit.height, ran.height)
  assert.equal(hit.runMs, 2000)
})

test('a hit whose saving is unknown claims no time', () => {
  const [hit] = outlineRows([
    cell({ durationMs: 3, output: { cacheHit: true } as Input['output'] }),
  ])
  assert.equal(hit.runMs, null)
})

test('a cell is named by its annotation, then what it defines, then its code', () => {
  const labels = outlineRows([
    cell({ annotations: { name: 'Load' } as Input['annotations'], defines: ['df'] }),
    cell({ defines: ['df', 'n'] }),
    cell({ source: '# a comment\n\nprint(1)' }),
    cell({ source: '-- @sql connection=db\nSELECT 1', language: 'sql' }),
    cell({ source: '# @model x\n# Summarize {{ df }}', language: 'prompt' }),
    cell({ source: '\n# df = load()' }),
    cell({ source: '\n' }),
  ]).map((row) => row.label)
  assert.deepEqual(labels, [
    'Load',
    'df, n',
    'print(1)',
    'SELECT 1',
    '# Summarize {{ df }}',
    '# df = load()',
    'Empty cell',
  ])
})

test('markdown is named by its heading and takes no time', () => {
  const [row] = outlineRows([
    cell({ language: 'markdown', source: '## Step 1\n\nRun it.', durationMs: 5000 }),
  ])
  assert.deepEqual([row.label, row.prose, row.height], ['Step 1', true, LAYER_PX])
})
