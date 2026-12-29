# Keyboard shortcuts

Press **?** anywhere in the notebook (outside a code editor or text field) to
show the shortcuts modal.

On macOS, read ++ctrl++ as ++cmd++ in the shortcuts below.

## Editor shortcuts

| Shortcut | Action |
|----------|--------|
| ++shift+enter++ | Run the cell, then go to the next one (adding a Python cell after the last) |
| ++alt+enter++ | Run the cell, then insert a cell below it |
| ++ctrl+shift+enter++ | Rerun the cell, bypassing the cache; the cursor stays |
| ++arrow-up++ / ++arrow-down++ | On the first or last line: the end of the previous cell, or the start of the next |
| ++escape++ | Leave the editor, selecting the cell (a selection is cleared first) |
| ++ctrl+z++ | Undo |
| ++ctrl+y++ (++cmd+shift+z++ on macOS) | Redo |
| ++ctrl+a++ | Select all |

The editor also carries CodeMirror's default keymap: ++ctrl+slash++ toggles a
comment, ++ctrl+bracket-left++ / ++ctrl+bracket-right++ change indentation,
and ++alt+arrow-up++ / ++alt+arrow-down++ move the current line.

## A selected cell

After ++escape++ the cell is selected (outlined) and keys act on cells, as in
Jupyter's command mode; the arrows below keep a cell selected. A click on a cell's
output does not select it, so the arrows there still scroll the page:

| Shortcut | Action |
|----------|--------|
| ++enter++ | Edit the cell |
| ++shift+enter++ | Run the cell, then go to the next one |
| ++a++ / ++b++ | Insert a cell above / below, and edit it |
| ++arrow-up++ / ++arrow-down++ (or ++k++ / ++j++) | Select the previous / next cell |

A folded cell, or a widget showing no source, is selected rather than edited.

## Notebook shortcuts

| Shortcut | Action |
|----------|--------|
| ++question++ | Show or hide the keyboard shortcuts modal |
| ++escape++ | Close the shortcuts modal, or an open menu |

## Panel shortcuts

| Shortcut | Where | Action |
|----------|-------|--------|
| ++enter++ | Inspect panel input | Evaluate the expression |
| ++ctrl+enter++ | Tests panel | Run the cell's tests |

## Cell actions (buttons)

These are icons in the cell gutter, visible on hover. Each one's tooltip gives
its name. The gutter shows the ones its cell is tall enough for, in this order;
the rest are in **More actions** (`⋯`), which is tinted while one of them (a
collapsed cell, an open panel) is on:

| Button | Action |
|--------|--------|
| **Run** | Run cell |
| **Rerun** | Rerun cell, bypassing the cache |
| **Run this only** | Run the cell on what the cells above last stored, without running them again; there while one of them is out of date |
| **Cancel running cell** | Cancel the running cell (replaces **Run** and **Rerun** while it runs) |
| **Move up** / **Move down** | Move cell up / down |
| **Add cell below** | Add cell below, with the cursor in it |
| **Delete cell** | Delete cell |
| **Duplicate cell** | Duplicate cell |
| **Collapse cell** / **Expand cell** | Collapse / expand cell |
| **Inspect inputs** | Inspect cell inputs (REPL) |
| **Unit tests** | Unit tests (Python cells) |
| **Checkpoints** | Branch a run from a checkpoint (Python cells) |

!!! tip
    The status icon at the top of the gutter shows the cell's current state
    (idle, queued, running, ready, stale, error); hover it for details.

## Not yet bound to keyboard

These operations exist in the UI but don't have dedicated keyboard shortcuts
yet. Use the buttons:

- **Run all / rerun all cells** (**▶ Run All** and **↻ Rerun All** in the header)
- **Add a cell of another kind** (**Add cell** in the header appends a cell of
  the kind you pick; the keys add Python cells)
- **Delete cell** (use `×` in the cell gutter; it deletes immediately, with no
  confirmation, and does nothing when only one cell is left)
- **Reorder cells** (use `▲` / `▼` in the gutter; there is no drag to reorder)

This list is intentionally explicit so you know what's wired up
versus what's still UI-only. Missing bindings are usually a one-line
addition to the keymap in `frontend/src/composables/editorKeymaps.ts` (or the
global handler in `frontend/src/views/NotebookPage.vue`), plus a row in
`frontend/src/components/KeyboardShortcutsModal.vue`. Open an issue if a
specific shortcut is high-friction for you.
