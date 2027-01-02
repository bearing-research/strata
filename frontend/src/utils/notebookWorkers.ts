import type { CellAnnotations, WorkerCatalogEntry, WorkerHealth } from '../types/notebook'

const LOCAL_WORKER_ENTRY: WorkerCatalogEntry = {
  name: 'local',
  backend: 'local',
  runtimeId: null,
  config: {},
  source: 'builtin',
  health: 'healthy',
  allowed: true,
  enabled: true,
  transport: 'local',
}

export function effectiveWorkerNameForCell(cell: {
  annotations?: CellAnnotations
  worker: string | null
}): string {
  return cell.annotations?.worker || cell.worker || 'local'
}

/**
 * Whether a cell's header names its worker: when the cell chose one, or the notebook's default
 * is remote. Running where every cell runs says nothing, and a markdown cell does not run.
 */
export function showsWorkerBadge(
  cell: { language: string; annotations?: CellAnnotations; worker: string | null },
  notebookWorker: string | null | undefined,
): boolean {
  if (cell.language === 'markdown') return false
  const notebookDefault = notebookWorker || 'local'
  if (cell.annotations?.worker || notebookDefault !== 'local') return true
  // ``cell.worker`` is resolved on the server, so it differs only for a cell's own choice.
  return (cell.worker || 'local') !== notebookDefault
}

export function resolveEffectiveWorkerEntry(
  availableWorkers: WorkerCatalogEntry[],
  workerName: string | null | undefined,
): WorkerCatalogEntry | null {
  const effectiveName = workerName || 'local'
  if (effectiveName === 'local') {
    return { ...LOCAL_WORKER_ENTRY }
  }
  return availableWorkers.find((worker) => worker.name === effectiveName) ?? null
}

// Mirrors SIGNED_TRANSPORTS in workers.py: aliases of the signed-URL pull path.
const SIGNED_TRANSPORTS = new Set(['signed', 'manifest', 'build'])

export function editorWorkerTransport(transport: unknown): 'direct' | 'signed' {
  return SIGNED_TRANSPORTS.has(
    String(transport || 'direct')
      .trim()
      .toLowerCase(),
  )
    ? 'signed'
    : 'direct'
}

export function workerTransportLabel(
  worker: Pick<WorkerCatalogEntry, 'backend' | 'config' | 'transport'>,
): string {
  if (worker.transport) return worker.transport
  if (worker.backend === 'local') return 'local'
  const url = String(worker.config?.url || '')
  const transport = String(worker.config?.transport || 'direct')
    .trim()
    .toLowerCase()
  if (url.startsWith('embedded://')) return 'embedded'
  if (SIGNED_TRANSPORTS.has(transport)) return 'signed'
  if (url.startsWith('http://') || url.startsWith('https://')) return 'direct'
  return 'executor'
}

export interface WorkerCatalogSummary {
  total: number
  healthy: number
  unavailable: number
  unknown: number
  disabled: number
  blocked: number
  attention: number
}

export function workerNeedsAttention(worker: WorkerCatalogEntry): boolean {
  return Boolean(
    worker.enabled === false ||
    worker.allowed === false ||
    worker.health === 'unavailable' ||
    (worker.consecutiveFailures ?? 0) > 0 ||
    worker.lastError,
  )
}

export function workerAttentionReason(worker: WorkerCatalogEntry): string | null {
  if (worker.enabled === false) return 'Disabled by server policy'
  if (worker.allowed === false) return 'Blocked by server policy'
  if (worker.health === 'unavailable') return 'Worker is currently unreachable'
  if ((worker.consecutiveFailures ?? 0) > 0) {
    const failures = worker.consecutiveFailures ?? 0
    return failures === 1 ? '1 consecutive failure' : `${failures} consecutive failures`
  }
  if (worker.lastError) return worker.lastError
  return null
}

export function summarizeWorkerCatalog(workers: WorkerCatalogEntry[]): WorkerCatalogSummary {
  return workers.reduce<WorkerCatalogSummary>(
    (summary, worker) => {
      summary.total += 1

      if (worker.health === 'healthy') summary.healthy += 1
      else if (worker.health === 'unavailable') summary.unavailable += 1
      else summary.unknown += 1

      if (worker.enabled === false) summary.disabled += 1
      if (worker.allowed === false) summary.blocked += 1
      if (workerNeedsAttention(worker)) summary.attention += 1

      return summary
    },
    {
      total: 0,
      healthy: 0,
      unavailable: 0,
      unknown: 0,
      disabled: 0,
      blocked: 0,
      attention: 0,
    },
  )
}

export function workerWarningForEntry(
  entry: WorkerCatalogEntry | null,
  workerLabel: string,
): string | null {
  if (!entry) return `Worker "${workerLabel}" is unresolved`
  if (entry.enabled === false) return `Worker "${entry.name}" is disabled by server policy`
  if (entry.allowed === false) return `Worker "${entry.name}" is blocked by server policy`
  if (entry.backend === 'executor' && entry.health === 'unavailable') {
    return `Worker "${entry.name}" is currently unreachable`
  }
  return null
}

/**
 * The badge on a remote cell in flight: where it is dispatched, and the
 * dispatcher's own sentence, or while it queues the cell, its place in line.
 */
export function remoteDispatchBadge(params: {
  status: string
  remoteWorkerName?: string | null
  remoteBuildState?: string | null
  remoteQueuePosition?: number | null
  remoteQueueDetail?: string | null
}): { label: string; title: string } | null {
  const { status, remoteWorkerName: worker, remoteBuildState } = params
  if (status !== 'running' || !worker) return null
  if (remoteBuildState === 'starting') {
    const { remoteQueuePosition: position, remoteQueueDetail: detail } = params
    if (detail) {
      return { label: detail, title: `Queued for "${worker}"` }
    }
    if (position) {
      return { label: `queued #${position} → ${worker}`, title: `Queued for "${worker}"` }
    }
    return { label: `starting → ${worker}`, title: 'Cell is executing on a remote worker' }
  }
  if (remoteBuildState === 'running' && params.remoteQueueDetail) {
    return { label: params.remoteQueueDetail, title: `Running on "${worker}"` }
  }
  return { label: `dispatching → ${worker}`, title: 'Cell is executing on a remote worker' }
}

export function applyWorkerHealth(
  availableWorkers: WorkerCatalogEntry[],
  workerName: string,
  health: WorkerHealth,
): WorkerCatalogEntry[] {
  if (!workerName || workerName === 'local') return availableWorkers
  return availableWorkers.map((worker) =>
    worker.name === workerName ? { ...worker, health } : worker,
  )
}
