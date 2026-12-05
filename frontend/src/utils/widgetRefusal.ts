// A refused widget update: the server kept other values than the control shows.

interface WidgetCell {
  id: string
  widget?: { values: Record<string, unknown> } | null
}

/** Put a refused widget's controls back to the values the server kept. */
export function restoreRefusedWidget(cells: WidgetCell[], payload: Record<string, unknown>): void {
  const values = payload.widget_values
  if (payload.code !== 'notebook_busy' || !values || typeof values !== 'object') return
  const cell = cells.find((c) => c.id === payload.cell_id)
  if (cell?.widget) cell.widget = { ...cell.widget, values: { ...values } }
}
