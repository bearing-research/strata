// Moving the cursor between cells: each cell registers how to edit and select it.

export type Edge = 'start' | 'end'

export interface CellFocusHandle {
  /** Put the cursor in the cell's editor; false when the cell shows none. */
  edit: (at: Edge) => boolean
  /** Select the cell itself, out of its editor. */
  select: () => void
}

const handles = new Map<string, CellFocusHandle>()
// A cell just added has no handle until it mounts.
let pending: { id: string; at: Edge } | null = null

export function registerCellFocus(id: string, handle: CellFocusHandle): () => void {
  handles.set(id, handle)
  if (pending?.id === id) {
    const { at } = pending
    pending = null
    editCell(id, at)
  }
  return () => {
    if (handles.get(id) === handle) handles.delete(id)
  }
}

/** Edit the cell, or select it when it shows no editor (a folded cell, a widget). */
export function editCell(id: string, at: Edge = 'start'): void {
  const handle = handles.get(id)
  if (!handle) {
    const request = { id, at }
    pending = request
    // A cell added mounts on Vue's next flush, a microtask; one that has not by
    // then (hidden, or gone) must not take the cursor whenever it shows.
    setTimeout(() => {
      if (pending === request) pending = null
    }, 0)
    return
  }
  pending = null
  if (!handle.edit(at)) handle.select()
}

export function selectCell(id: string): void {
  pending = null
  handles.get(id)?.select()
}

/** The cell *step* places from *id* in *ids*, or null past either end. */
export function neighborCell(ids: readonly string[], id: string, step: -1 | 1): string | null {
  const index = ids.indexOf(id)
  if (index < 0) return null
  return ids[index + step] ?? null
}
