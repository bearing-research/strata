import assert from 'node:assert/strict'
import test from 'node:test'

import { historyKeymap, redo, undo } from '@codemirror/commands'
import { EditorSelection, EditorState } from '@codemirror/state'
import { keymap, type KeyBinding } from '@codemirror/view'

import { editorKeymaps, historyShortcuts } from './editorKeymaps.ts'

/** The binding CodeMirror consults first for a Shift+Enter keypress. */
function firstShiftEnter(bindings: readonly KeyBinding[]): KeyBinding | undefined {
  return bindings.find((b) => b.key === 'Shift-Enter' || (b.key === 'Enter' && b.shift))
}

test('Shift+Enter runs the cell rather than inserting a newline', () => {
  let ran = 0
  const state = EditorState.create({ extensions: editorKeymaps({ onRun: () => ran++ }) })
  const binding = firstShiftEnter(state.facet(keymap).flat())

  assert.equal(binding?.key, 'Shift-Enter')
  binding?.run?.(undefined as never)
  assert.equal(ran, 1)
})

test('Mod+Shift+Enter reruns the cell', () => {
  let reran = 0
  const state = EditorState.create({ extensions: editorKeymaps({ onRerun: () => reran++ }) })
  const binding = state
    .facet(keymap)
    .flat()
    .find((b) => b.key === 'Mod-Shift-Enter')

  binding?.run?.(undefined as never)
  assert.equal(reran, 1)
})

/** CodeMirror's key names for a command on a platform, as the modal spells them. */
function boundKeys(command: unknown, platform: 'mac' | 'win'): string[] {
  return historyKeymap
    .filter((b) => b.run === command)
    .map((b) => b[platform] ?? b.key)
    .filter((key): key is string => key !== undefined)
    .map((key) =>
      key
        .split('-')
        .map((part) => (part.length === 1 ? part.toUpperCase() : part))
        .join(' + '),
    )
}

test('the shortcuts modal names the undo and redo keys the editor binds', () => {
  for (const [platform, mac] of [
    ['mac', true],
    ['win', false],
  ] as const) {
    const shown = historyShortcuts(mac)
    assert.ok(boundKeys(undo, platform).includes(shown.undo), `${platform} undo: ${shown.undo}`)
    assert.ok(boundKeys(redo, platform).includes(shown.redo), `${platform} redo: ${shown.redo}`)
  }
})

function binding(state: EditorState, key: string): KeyBinding {
  const found = state
    .facet(keymap)
    .flat()
    .find((b) => b.key === key)
  assert.ok(found, key)
  return found
}

/** Enough of a view for the bindings: its state, and a dispatch that applies transactions. */
function viewOf(doc: string, cursor: number, handlers: Parameters<typeof editorKeymaps>[0]) {
  const view = {
    state: EditorState.create({
      doc,
      selection: { anchor: cursor },
      extensions: editorKeymaps(handlers),
    }),
    dispatch(tr: { state: EditorState }) {
      view.state = tr.state
    },
  }
  return view
}

test('Alt+Enter runs and inserts a cell below', () => {
  let inserted = 0
  const view = viewOf('x = 1', 0, { onRunInsert: () => inserted++ })
  binding(view.state, 'Alt-Enter').run?.(view as never)
  assert.equal(inserted, 1)
})

test('an arrow leaves the cell only from its first or last line', () => {
  const steps: number[] = []
  const doc = 'a = 1\nb = 2'
  for (const [cursor, key, leaves] of [
    [0, 'ArrowUp', true],
    [0, 'ArrowDown', false],
    [doc.length, 'ArrowDown', true],
    [doc.length, 'ArrowUp', false],
  ] as const) {
    const view = viewOf(doc, cursor, { onEdge: (step) => steps.push(step) > 0 })
    assert.equal(binding(view.state, key).run?.(view as never), leaves, `${key} at ${cursor}`)
  }
  assert.deepEqual(steps, [-1, 1])
})

test('with no cell past the edge, the editor keeps the arrow', () => {
  const view = viewOf('a = 1', 3, { onEdge: () => false })
  assert.equal(binding(view.state, 'ArrowUp').run?.(view as never), false)
})

test('Esc clears a selection before it leaves the editor', () => {
  let left = 0
  const view = viewOf('a\nb', 0, { onLeave: () => left++ })
  view.state = view.state.update({ selection: EditorSelection.single(0, 3) }).state
  const escape = binding(view.state, 'Escape')

  escape.run?.(view as never)
  assert.equal(left, 0)
  assert.ok(view.state.selection.main.empty)
  escape.run?.(view as never)
  assert.equal(left, 1)
})
