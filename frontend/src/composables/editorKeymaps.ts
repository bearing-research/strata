import { Prec, type Extension } from '@codemirror/state'
import { keymap, type EditorView } from '@codemirror/view'
import { defaultKeymap, historyKeymap, simplifySelection } from '@codemirror/commands'

export interface RunHandlers {
  onRun?: () => void
  onRerun?: () => void
  /** Alt+Enter: run, then a new cell below. */
  onRunInsert?: () => void
  /** An arrow key past the editor's first or last line. */
  /** The cursor left the editor's first or last line; false when there is no cell there. */
  onEdge?: (step: -1 | 1) => boolean
  /** Esc with nothing left to undo in the selection: out of the editor, to the cell. */
  onLeave?: () => void
}

/** True when the cursor is on the line an arrow would leave the editor from. */
function atEdge(view: EditorView, step: -1 | 1): boolean {
  const { main, ranges } = view.state.selection
  if (ranges.length > 1 || !main.empty) return false
  const line = view.state.doc.lineAt(main.head).number
  return step < 0 ? line === 1 : line === view.state.doc.lines
}

/**
 * The cell editor's key bindings: run and move between cells, then CodeMirror's defaults.
 *
 * These need high precedence: the default keymap binds Shift+Enter to insert a newline,
 * the arrows to move the cursor and Esc to simplify the selection, and at equal
 * precedence the earlier keymap wins.
 */
export function editorKeymaps(handlers: RunHandlers): Extension[] {
  const edge = (step: -1 | 1) => (view: EditorView) => {
    if (!handlers.onEdge || !atEdge(view, step)) return false
    return handlers.onEdge(step)
  }
  return [
    Prec.high(
      keymap.of([
        {
          key: 'Shift-Enter',
          run: () => {
            handlers.onRun?.()
            return true
          },
        },
        {
          key: 'Mod-Shift-Enter',
          run: () => {
            handlers.onRerun?.()
            return true
          },
        },
        {
          key: 'Alt-Enter',
          run: () => {
            handlers.onRunInsert?.()
            return true
          },
        },
        { key: 'ArrowUp', run: edge(-1) },
        { key: 'ArrowDown', run: edge(1) },
        {
          key: 'Escape',
          run: (view) => {
            if (simplifySelection(view)) return true
            if (!handlers.onLeave) return false
            handlers.onLeave()
            return true
          },
        },
      ]),
    ),
    keymap.of([...defaultKeymap, ...historyKeymap]),
  ]
}

/**
 * Undo and redo as the shortcuts modal names them. CodeMirror's history keymap
 * binds redo to Mod+Shift+Z on a Mac and Mod+Y elsewhere.
 */
export function historyShortcuts(mac: boolean): { undo: string; redo: string } {
  return { undo: 'Mod + Z', redo: mac ? 'Mod + Shift + Z' : 'Mod + Y' }
}
