// The outline beside the cells: a core through the notebook, one layer per cell that runs.
import type { Cell, CellId } from '../types/notebook'
import { cellState, type CellState } from './cellState.ts'
import { noteHeading, notePreview } from './notePreview.ts'

/** A layer's height before its run time adds to it, tall enough for its name. */
export const LAYER_PX = 28
/** What the whole notebook's run time adds, shared out by who took it. */
const TIME_PX = 120
/** Under this total no cell is slow, so none is drawn as if it were. */
const SHORT_TOTAL_MS = 1000

export interface OutlineRow {
  id: CellId
  label: string
  /** Markdown: it never runs, so it has no layer of its own. */
  prose: boolean
  state: CellState
  /** What its result took to compute. On a cache hit that is what the hit saved. */
  runMs: number | null
  height: number
}

type OutlineCell = Pick<
  Cell,
  'id' | 'language' | 'source' | 'status' | 'defines' | 'durationMs' | 'output' | 'annotations'
> &
  Partial<Pick<Cell, 'annotationDiagnostics' | 'remoteWorkerName'>>

function label(cell: OutlineCell): string {
  if (cell.annotations?.name) return cell.annotations.name
  if (cell.language === 'markdown') {
    return noteHeading(cell.source) || notePreview(cell.source) || 'Empty note'
  }
  if (cell.defines.length) return cell.defines.join(', ')
  const line = cell.source.split('\n').find((text) => text.trim() && !/^\s*(#|--)/.test(text))
  return line?.trim() || 'Empty cell'
}

function runMs(cell: OutlineCell): number | null {
  if (cell.output?.cacheHit) return cell.output.cacheSavedMs ?? null
  return cell.durationMs ?? null
}

export function outlineRows(cells: readonly OutlineCell[]): OutlineRow[] {
  const times = cells.map((cell) => (cell.language === 'markdown' ? null : runMs(cell)))
  const total = Math.max(
    SHORT_TOTAL_MS,
    times.reduce<number>((sum, ms) => sum + (ms ?? 0), 0),
  )
  return cells.map((cell, i) => ({
    id: cell.id,
    label: label(cell),
    prose: cell.language === 'markdown',
    state: cellState(cell),
    runMs: times[i],
    height: LAYER_PX + Math.round((TIME_PX * (times[i] ?? 0)) / total),
  }))
}
