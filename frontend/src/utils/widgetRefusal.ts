// A refused or dropped widget update: the server kept other values than the control shows.

const KEPT = new Set(['notebook_busy', 'widget_not_applied'])

interface WidgetCell {
  id: string
  widget?: { values: Record<string, unknown> } | null
}

/** Put a refused (or dropped) widget update's controls back to the values the server kept. */
export function restoreRefusedWidget(cells: WidgetCell[], payload: Record<string, unknown>): void {
  const values = payload.widget_values
  if (!KEPT.has(String(payload.code)) || !values || typeof values !== 'object') return
  const cell = cells.find((c) => c.id === payload.cell_id)
  if (cell?.widget) cell.widget = { ...cell.widget, values: { ...values } }
}
