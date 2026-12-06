// Which of a cell's gutter buttons fit beside it; the rest go in its "more" menu.

// From .cell-actions in CellEditor.vue: where the buttons start, each button and the gap.
const ACTIONS_TOP_PX = 22
const BUTTON_PX = 20
const GAP_PX = 2

/** How many buttons fit beside a cell this tall. At least Run and the menu: on a
 * one-line cell those reach a few pixels past it, as the actions always could. */
export function gutterSlots(cellHeight: number): number {
  return Math.max(2, Math.floor((cellHeight - ACTIONS_TOP_PX + GAP_PX) / (BUTTON_PX + GAP_PX)))
}

/** The first actions that fit in *slots*, keeping one for the menu when any do not. */
export function splitGutter<T>(actions: readonly T[], slots: number): { shown: T[]; more: T[] } {
  if (actions.length <= slots) return { shown: [...actions], more: [] }
  const keep = Math.max(0, slots - 1)
  return { shown: actions.slice(0, keep), more: actions.slice(keep) }
}
