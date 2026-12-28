import type { CellId } from '../types/notebook'

/** Bring a cell into view and flash it, from a panel beside the cells. */
export function scrollToCell(cellId: CellId): void {
  // Queried directly: the editor list is a sibling tree of whatever calls this.
  const el = document.querySelector(`[data-testid="notebook-cell"][data-cell-id="${cellId}"]`)
  if (!el) return
  const still = window.matchMedia('(prefers-reduced-motion: reduce)').matches
  // Centered, a cell taller than its panel would lose its top, where its name and code are.
  const panel = el.closest('.cells-panel') ?? document.documentElement
  const block = el.clientHeight > panel.clientHeight * 0.8 ? 'start' : 'center'
  el.scrollIntoView({ behavior: still ? 'auto' : 'smooth', block })
  el.classList.add('dag-jump-highlight')
  setTimeout(() => el.classList.remove('dag-jump-highlight'), 1500)
}
