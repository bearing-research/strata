// How far a fan-out (`@per_variant`, `@each`) has come. An instance's index is how many ended
// before it, so the latest one's says how many are done, also in a page opened mid-run, which
// the server tells only of the failed ones and the latest.
import type { VariantProgress } from '../types/notebook'

export function parseVariantProgress(raw: Record<string, unknown>): VariantProgress {
  return {
    variant: String(raw.variant),
    index: Number(raw.index),
    total: Number(raw.total),
    success: Boolean(raw.success),
    durationMs: Number(raw.duration_ms) || undefined,
    error: typeof raw.error === 'string' ? raw.error : undefined,
  }
}

/** The run so far with one more instance; index 0 begins a run. */
export function addVariantProgress(
  existing: VariantProgress[] | undefined,
  entry: VariantProgress,
): VariantProgress[] {
  const kept = entry.index === 0 ? [] : (existing ?? [])
  return [...kept.filter((e) => e.index !== entry.index), entry]
}

/** `notebook_state`: the run under way as the server has it, or a finished one seen to its end. */
export function syncedVariantProgress(
  existing: VariantProgress[] | undefined,
  serverCell: { status?: unknown; variant_progress?: unknown },
): VariantProgress[] | undefined {
  if (Array.isArray(serverCell.variant_progress)) {
    return serverCell.variant_progress.map(parseVariantProgress)
  }
  if (serverCell.status === 'running') return undefined
  return fanoutSummary(existing)?.complete ? existing : undefined
}

export interface FanoutSummary {
  /** "3 of 10 done" */
  label: string
  title: string
  complete: boolean
  failed: VariantProgress[]
}

const TITLE_LINES = 12

export function fanoutSummary(entries: VariantProgress[] | undefined): FanoutSummary | null {
  if (!entries?.length) return null
  const total = entries[0].total
  const done = Math.max(...entries.map((e) => e.index)) + 1
  const failed = entries.filter((e) => !e.success)
  const lines = entries
    .filter((e) => e.success)
    .slice(-TITLE_LINES)
    .map((e) => (e.durationMs ? `${e.variant}: ${formatSeconds(e.durationMs)}` : e.variant))
  const heading = failed.length
    ? `${done} of ${total} runs done, ${failed.length} failed.`
    : `${done} of ${total} runs done.`
  return {
    label: `${done} of ${total} done`,
    title: lines.length ? `${heading} Latest:\n${lines.join('\n')}` : heading,
    complete: done >= total,
    failed,
  }
}

function formatSeconds(ms: number): string {
  return ms < 1000 ? `${Math.round(ms)}ms` : `${(ms / 1000).toFixed(1)}s`
}
