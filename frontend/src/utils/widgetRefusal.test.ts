import assert from 'node:assert/strict'
import { test } from 'node:test'
import { restoreRefusedWidget } from './widgetRefusal.ts'

const cells = () => [
  { id: 'w', widget: { descriptors: ['start'], values: { start: 2000 } } },
  { id: 'other', widget: { values: { start: 1 } } },
]

test('a refused update puts the controls back to the kept values', () => {
  const all = cells()
  restoreRefusedWidget(all, { code: 'notebook_busy', cell_id: 'w', widget_values: { start: 1995 } })
  assert.deepEqual(all[0].widget, { descriptors: ['start'], values: { start: 1995 } })
  assert.deepEqual(all[1].widget.values, { start: 1 })
})

test('kept values that are all defaults clear the controls', () => {
  const all = cells()
  restoreRefusedWidget(all, { code: 'notebook_busy', cell_id: 'w', widget_values: {} })
  assert.deepEqual(all[0].widget.values, {})
})

test('a refusal without kept values, or another error, changes nothing', () => {
  const all = cells()
  restoreRefusedWidget(all, { code: 'notebook_busy', cell_id: 'w' })
  restoreRefusedWidget(all, { code: 'cell_busy', cell_id: 'w', widget_values: { start: 1 } })
  assert.deepEqual(all[0].widget.values, { start: 2000 })
})

test('a dropped waiting move puts the controls back too', () => {
  const all = cells()
  restoreRefusedWidget(all, {
    code: 'widget_not_applied',
    cell_id: 'w',
    widget_values: { start: 1995 },
  })
  assert.deepEqual(all[0].widget.values, { start: 1995 })
})
