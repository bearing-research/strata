import { reactive, computed, ref, watch } from 'vue'
import type {
  AnnotationDiagnostic,
  Cell,
  CellId,
  CellOutput,
  CellStatus,
  CellTestResult,
  CellTestStatus,
  ConnectionSpec,
  DagEdge,
  DependencyInfo,
  EnvironmentImportPreview,
  LoopProgress,
  VariantProgress,
  Notebook,
  WsMessage,
  ImpactPreview,
  ProfilingSummary,
  MountSpec,
  CellAnnotations,
  EnvironmentActionSummary,
  EnvironmentJobAction,
  EnvironmentOperation,
  EditableWorkerSpec,
  ManagedWorkerSpec,
  NotebookEnvironment,
  NotebookRuntimeConfig,
  RNotebookEnvironment,
  VariantGroup,
  VariantMember,
  WorkerCatalogEntry,
  WorkerHealth,
  WorkerHealthHistoryEntry,
  WorkerSpec,
  WidgetSpec,
} from '../types/notebook'
import {
  cachedAgainFields,
  cacheFieldsAfterSync,
  isCachedAgain,
  restoredTimes,
} from '../utils/cacheBadge'
import { type AiSettingsRequest, parseAiSettings } from '../utils/aiDraft'
import { parseCatalogs } from '../utils/catalogDraft'
import { storedErrorOutput, storedInstallOffer } from '../utils/storedError'
import { lastGotOf } from '../utils/provenanceLine'
import { applyMountProgress } from '../utils/mountProgress'
import { useStrata } from '../composables/useStrata'
import type {
  AliasMoveResult,
  AuditEntry,
  PendingChange,
  PromotionResult,
  PublishedArtifact,
  RegistryName,
} from '../composables/useStrata'
import { useWebSocket } from '../composables/useWebSocket'
import type {
  CellErrorPayload,
  CellInputsPayload,
  CellOutputPayload,
  InspectResultPayload,
  PresenceEntryModel,
  PresencePayload,
  ReadConfirmPromptPayload,
  SessionClosedPayload,
} from '../types/ws-payloads.generated'
import { parseArtifactRef, parseArtifactUris } from '../utils/artifactRef'
import type { CheckpointRunInfo } from '../utils/checkpoints'
import type { DatasetReader } from '../utils/datasetReaders'
import { DirtySources, keepUnsentSources, shouldAdoptRemoteSource } from '../utils/cellSourceSync'
import { OptimisticRuns } from '../utils/optimisticRun'
import {
  appendConsole,
  replaceConsole,
  startConsoleRun,
  runningSince,
  startsRun,
  syncConsole,
} from '../utils/consoleChunk'
import { packageNames } from '../utils/packageNames'
import { nameOf, peopleFromMessage, type PeopleNames } from '../utils/people'
import { othersOnCell as othersOnCellIn } from '../utils/presence'
import { flattenLineage, lineageToTree, type LineageTreeNode } from '../utils/lineage'
import { refusalNotice } from '../utils/refusal'
import { clearInstalledSuggestions } from '../utils/installSuggestion'
import { restoreRefusedWidget } from '../utils/widgetRefusal'
import { markNotebookPerf, measureNotebookPerf } from '../utils/perf'
import { consumePrefetchedNotebookSession } from '../utils/notebookSessionPrefetch'
import {
  applyWorkerHealth,
  effectiveWorkerNameForCell,
  isRemoteExecutorLikelyUnreachable,
} from '../utils/notebookWorkers'

let nextOrder = 0
const FALLBACK_NOTEBOOK_PARENT_PATH = '/tmp/strata-notebooks'

const connected = ref(false)
// The notebook could not be loaded at all: the page shows this instead of it.
const connectError = ref<string | null>(null)
// Loaded, but the live channel's first connect failed: the socket keeps retrying, and
// the page shows this above the cells until it connects.
const socketError = ref<string | null>(null)
// Set when the server closes this session (idle, limits, memory); the page offers to reopen.
const sessionClosed = ref<SessionClosedPayload | null>(null)
// Set when the server no longer has this session (it restarted); the page reopens by path.
const sessionGone = ref(false)
// The open notebook's directory, from the session payload: what a reopen opens.
const notebookPath = ref<string | null>(null)

// --- Store -----------------------------------------------------------------

const notebook = reactive<Notebook>({
  id: '',
  name: 'Untitled Notebook',
  worker: null,
  timeout: null,
  env: {},
  envSources: {},
  envFetchError: null,
  envFetchedAt: null,
  secretManagerConfig: {},
  workers: [],
  mounts: [],
  connections: [],
  catalogs: {},
  ai: parseAiSettings(undefined),
  cells: [],
  variantGroups: [],
  environment: {
    pythonVersion: '',
    requestedPythonVersion: '',
    runtimePythonVersion: '',
    lockfileHash: '',
    packageCount: 0,
    declaredPackageCount: 0,
    resolvedPackageCount: 0,
    syncState: 'unknown',
    syncError: null,
    syncNotice: null,
    lastSyncedAt: null,
    lastSyncDurationMs: null,
    hasLockfile: false,
    venvPython: null,
    interpreterSource: 'unknown',
  },
  rEnvironment: {
    hasLockfile: false,
    currentLockHash: '',
    lockHash: '',
    rVersion: '',
    systemRVersion: '',
    lastSyncedAt: 0,
    syncState: 'absent',
    syncError: null,
    // `unknown` renders "loading", not a misleading "no packages installed",
    // until the env panel fetches the list on mount.
    packages: [],
    packagesStatus: 'unknown',
    packagesError: null,
  },
  createdAt: Date.now(),
  updatedAt: Date.now(),
})

// --- Derived state ---------------------------------------------------------

const cellMap = computed(() => {
  const m = new Map<CellId, Cell>()
  for (const c of notebook.cells) m.set(c.id, c)
  return m
})

const orderedCells = computed(() => [...notebook.cells].sort((a, b) => a.order - b.order))

/**
 * DAG edges from the backend. Not recomputed locally: a "last define wins"
 * map drops edges when a cell both defines and references a variable
 * (e.g. a loop cell rebinding its carry).
 */
const backendDagEdges = ref<DagEdge[]>([])

const dagEdges = computed<DagEdge[]>(() => backendDagEdges.value)

function sessionId(): string | undefined {
  return (notebook as any).sessionId
}

// --- Cell mutations (always go through backend when connected) -------------

/** Add a cell after *afterId* (else at the end); its id, or undefined when that failed. */
async function addCell(
  afterId?: CellId,
  language?: string,
  beforeId?: CellId,
): Promise<CellId | undefined> {
  const sid = sessionId()
  if (!sid) return undefined
  const strata = useStrata()
  try {
    const data = await strata.addCell(sid, afterId, language, beforeId)
    // The POST broadcasts `notebook_state` to this tab too, possibly before
    // it returns, so the frame may have inserted the cell already.
    if (notebook.cells.some((c) => c.id === data.id)) return data.id
    const newCell: Cell = {
      id: data.id,
      source: data.source || '',
      language: data.language || 'python',
      order: data.order ?? nextOrder++,
      status: 'idle',
      worker: data.worker ?? notebook.worker ?? null,
      workerOverride: data.worker_override ?? null,
      timeout: data.timeout ?? notebook.timeout ?? null,
      timeoutOverride: data.timeout_override ?? null,
      env: parseEnvMap(data.env),
      envOverrides: parseEnvMap(data.env_overrides),
      mounts: Array.isArray(data.mounts) ? data.mounts.map(parseMountSpec) : [...notebook.mounts],
      mountOverrides: Array.isArray(data.mount_overrides)
        ? data.mount_overrides.map(parseMountSpec)
        : [],
      annotations: parseBackendAnnotations(data.annotations) || {
        worker: null,
        timeout: null,
        env: {},
        mounts: [],
      },
      upstreamIds: [],
      downstreamIds: [],
      defines: [],
      references: [],
      inputs: [],
      isLeaf: false,
    }
    const idx = beforeId
      ? notebook.cells.findIndex((c) => c.id === beforeId)
      : afterId
        ? notebook.cells.findIndex((c) => c.id === afterId) + 1
        : notebook.cells.length
    notebook.cells.splice(idx, 0, newCell)
    notebook.updatedAt = Date.now()
    return data.id
  } catch (err) {
    console.error('Failed to add cell:', err)
    return undefined
  }
}

function removeCell(id: CellId) {
  if (notebook.cells.length <= 1) return
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  strata
    .removeCell(sid, id)
    .then((response: any) => {
      const idx = notebook.cells.findIndex((c) => c.id === id)
      if (idx >= 0) {
        notebook.cells.splice(idx, 1)
        notebook.updatedAt = Date.now()
      }
      // Deleting a variant may promote a sibling or dissolve the group;
      // sync from the response so tabs, flags and edges update now.
      if (response && typeof response === 'object') {
        if (Array.isArray(response.variant_groups)) {
          notebook.variantGroups = parseBackendVariantGroups(response.variant_groups)
          syncCellVariantFlagsFromGroups()
        }
        if (Array.isArray(response.cells)) {
          for (const sc of response.cells) {
            const cell = cellMap.value.get(sc.id as CellId)
            if (!cell) continue
            if (Array.isArray(sc.upstream_ids)) cell.upstreamIds = sc.upstream_ids
            if (Array.isArray(sc.downstream_ids)) cell.downstreamIds = sc.downstream_ids
          }
        }
        if (response.dag && typeof response.dag === 'object') {
          applyBackendDag(response.dag)
        }
      }
    })
    .catch((err) => {
      console.error('Failed to remove cell:', err)
      pushToast(err instanceof Error ? err.message : 'Failed to remove cell', 'error', 6000)
    })
}

// --- Local-first source editing ------------------------------------------------
// Edits are local; dirty cells sync over WS and the backend answers with
// dag_update + cell_status. The editor never waits on a round-trip.

const dirtyCells = new DirtySources((cellId) => {
  const cell = cellMap.value.get(cellId)
  // A deleted cell has nothing left to send.
  return cell ? updateSourceWebSocket(cellId, cell.source) : true
})
let idleFlushTimer: ReturnType<typeof setTimeout> | null = null
const IDLE_FLUSH_MS = 2000

function updateSource(id: CellId, source: string) {
  const cell = cellMap.value.get(id)
  if (!cell) return
  cell.source = source

  // The tests ran against the old source.
  if (cell.testResult && !cell.testResult.stale) {
    cell.testResult = { ...cell.testResult, stale: true }
  }

  // No local define/reference extraction: mid-typing partial words would
  // produce bogus references. The backend sends them after the flush.
  dirtyCells.mark(id)
  scheduleIdleFlush()

  notebook.updatedAt = Date.now()
}

function scheduleIdleFlush() {
  if (idleFlushTimer) clearTimeout(idleFlushTimer)
  idleFlushTimer = setTimeout(() => {
    idleFlushTimer = null
    flushDirtyCells()
  }, IDLE_FLUSH_MS)
}

function flushDirtyCells() {
  if (idleFlushTimer) {
    clearTimeout(idleFlushTimer)
    idleFlushTimer = null
  }
  dirtyCells.flushAll()
}

function flushCellSource(cellId: CellId) {
  dirtyCells.flush(cellId)
}

function setCellStatus(id: CellId, status: CellStatus) {
  const cell = cellMap.value.get(id)
  if (cell) cell.status = status
}

function setCellOutput(id: CellId, output: CellOutput, displayOutputs?: CellOutput[]) {
  const cell = cellMap.value.get(id)
  if (cell) {
    cell.displayOutputs = displayOutputs ?? (output.error ? [] : [output])
    cell.output = output
    cell.status = output.error ? 'error' : 'ready'
    cell.lastRunAt = Date.now()
  }
}

function parseBackendCausality(raw: any): Cell['causality'] | undefined {
  if (!raw) return undefined
  return {
    reason: raw.reason,
    incomplete: raw.incomplete,
    details: (raw.details || []).map((d: Record<string, any>) => ({
      type: d.type,
      cellId: d.cell_id,
      cellName: d.cell_name,
      inputKind: d.input_kind,
      inputName: d.input_name,
      package: d.package,
    })),
  }
}

function supportsStalenessDetail(status: CellStatus | undefined): boolean {
  return status === 'idle' || status === 'stale'
}

function parseMountSpec(raw: any): MountSpec {
  return {
    name: raw.name,
    uri: raw.uri,
    mode: raw.mode || 'ro',
    pin: raw.pin ?? null,
    options: raw.options ?? {},
    credential: raw.credential ?? null,
    doi: raw.doi ?? null,
  }
}

function parseBackendEnvironment(raw: any): NotebookEnvironment {
  const declaredPackageCount = Number(
    raw?.declared_package_count ??
      raw?.declaredPackageCount ??
      raw?.package_count ??
      raw?.packageCount ??
      0,
  )
  const runtimePythonVersion = String(
    raw?.runtime_python_version ??
      raw?.runtimePythonVersion ??
      raw?.python_version ??
      raw?.pythonVersion ??
      '',
  )
  const requestedPythonVersion = String(
    raw?.requested_python_version ?? raw?.requestedPythonVersion ?? runtimePythonVersion,
  )
  return {
    pythonVersion: runtimePythonVersion,
    requestedPythonVersion,
    runtimePythonVersion,
    lockfileHash: String(raw?.lockfile_hash ?? raw?.lockfileHash ?? ''),
    packageCount: declaredPackageCount,
    declaredPackageCount,
    resolvedPackageCount: Number(raw?.resolved_package_count ?? raw?.resolvedPackageCount ?? 0),
    syncState: ['ready', 'fallback', 'failed', 'pending', 'unknown'].includes(raw?.sync_state)
      ? raw.sync_state
      : 'unknown',
    syncError: typeof raw?.sync_error === 'string' ? raw.sync_error : null,
    syncNotice: typeof raw?.sync_notice === 'string' ? raw.sync_notice : null,
    lastSyncedAt:
      typeof raw?.last_synced_at === 'number'
        ? raw.last_synced_at
        : typeof raw?.lastSyncedAt === 'number'
          ? raw.lastSyncedAt
          : null,
    lastSyncDurationMs:
      typeof raw?.last_sync_duration_ms === 'number'
        ? raw.last_sync_duration_ms
        : typeof raw?.lastSyncDurationMs === 'number'
          ? raw.lastSyncDurationMs
          : null,
    hasLockfile: raw?.has_lockfile === true || raw?.hasLockfile === true,
    venvPython:
      typeof raw?.venv_python === 'string'
        ? raw.venv_python
        : typeof raw?.venvPython === 'string'
          ? raw.venvPython
          : null,
    interpreterSource:
      raw?.interpreter_source === 'venv' || raw?.interpreterSource === 'venv'
        ? 'venv'
        : raw?.interpreter_source === 'path' || raw?.interpreterSource === 'path'
          ? 'path'
          : 'unknown',
  }
}

function parseDependencyInfo(raw: any): DependencyInfo {
  return {
    name: String(raw?.name || ''),
    version: String(raw?.version || ''),
    specifier: String(raw?.specifier || ''),
  }
}

function parseEnvironmentOperation(raw: any): EnvironmentOperation | null {
  if (!raw || typeof raw !== 'object') return null
  // Must mirror the backend's ``EnvironmentJobRequest`` valid_actions; a
  // missing action parses as ``null`` and wipes the running-job panel.
  const action =
    raw.action === 'add' ||
    raw.action === 'remove' ||
    raw.action === 'sync' ||
    raw.action === 'import' ||
    raw.action === 'r_init' ||
    raw.action === 'r_add' ||
    raw.action === 'change_python'
      ? raw.action
      : null
  if (!action) return null
  const status = raw.status === 'completed' || raw.status === 'failed' ? raw.status : 'running'
  return {
    id: typeof raw.id === 'string' ? raw.id : `${action}-${Date.now()}`,
    action,
    status,
    packageName: typeof raw.package === 'string' ? raw.package : null,
    phase: typeof raw.phase === 'string' ? raw.phase : null,
    command: typeof raw.command === 'string' ? raw.command : '',
    durationMs: typeof raw.duration_ms === 'number' ? raw.duration_ms : null,
    stdout: typeof raw.stdout === 'string' ? raw.stdout : '',
    stderr: typeof raw.stderr === 'string' ? raw.stderr : '',
    stdoutTruncated: raw.stdout_truncated === true,
    stderrTruncated: raw.stderr_truncated === true,
    startedAt: typeof raw.started_at === 'number' ? raw.started_at : Date.now(),
    finishedAt: typeof raw.finished_at === 'number' ? raw.finished_at : null,
    lockfileChanged: raw.lockfile_changed === true,
    staleCellCount: typeof raw.stale_cell_count === 'number' ? raw.stale_cell_count : 0,
    staleCellIds: Array.isArray(raw.stale_cell_ids)
      ? raw.stale_cell_ids
          .map((value: unknown) => String(value || '').trim())
          .filter((value: string) => value.length > 0)
      : [],
    error: typeof raw.error === 'string' ? raw.error : null,
  }
}

// The finished install whose offers were cleared: payloads repeat the last job.
let installClearedFor: string | null = null

function syncEnvironmentOperationFromBackend(raw: any) {
  const parsed = parseEnvironmentOperation(raw)
  if (!parsed) {
    environmentOperation.value = null
    return
  }
  environmentOperation.value = parsed
  // Here, not on the finished frame alone: a socket that missed it reconnects to this.
  if (parsed.status === 'completed' && parsed.id !== installClearedFor) {
    installClearedFor = parsed.id
    clearInstalledSuggestions(notebook.cells, parsed.action, parsed.packageName)
  }
  const isRunning = parsed.status === 'running'
  dependencyLoading.value = isRunning
  environmentLoading.value = isRunning
}

function syncEnvironmentJobHistoryFromBackend(raw: any) {
  environmentJobHistory.value = Array.isArray(raw)
    ? raw
        .map((entry: any) => parseEnvironmentOperation(entry))
        .filter(
          (entry: EnvironmentOperation | null): entry is EnvironmentOperation => entry !== null,
        )
    : []
}

function syncResolvedDependenciesFromBackend(raw: any) {
  resolvedDependencies.value = Array.isArray(raw)
    ? raw.map((dep: any) => parseDependencyInfo(dep)).filter((dep) => dep.name)
    : []
}

function parseBackendREnvironment(
  raw: any,
): Omit<RNotebookEnvironment, 'packages' | 'packagesStatus' | 'packagesError'> {
  // The package list comes from ``GET /r-packages`` (``fetchRPackagesAction``)
  // so open and state sync don't pay for an Rscript spawn.
  const syncStateRaw = String(raw?.sync_state ?? raw?.syncState ?? 'absent')
  const syncState = (
    ['absent', 'never', 'ok', 'outdated', 'failed'].includes(syncStateRaw) ? syncStateRaw : 'absent'
  ) as RNotebookEnvironment['syncState']
  const errRaw = raw?.sync_error ?? raw?.syncError
  return {
    hasLockfile: raw?.has_lockfile === true || raw?.hasLockfile === true,
    currentLockHash: String(raw?.current_lock_hash ?? raw?.currentLockHash ?? ''),
    lockHash: String(raw?.lock_hash ?? raw?.lockHash ?? ''),
    rVersion: String(raw?.r_version ?? raw?.rVersion ?? ''),
    systemRVersion: String(raw?.system_r_version ?? raw?.systemRVersion ?? ''),
    lastSyncedAt: Number(raw?.last_synced_at ?? raw?.lastSyncedAt ?? 0),
    syncState,
    syncError: typeof errRaw === 'string' && errRaw.length > 0 ? errRaw : null,
  }
}

function syncNotebookREnvironmentFromBackend(raw: any) {
  // Keep the existing package fields so a state sync doesn't clobber them.
  notebook.rEnvironment = {
    ...notebook.rEnvironment,
    ...parseBackendREnvironment(raw),
  }
}

async function fetchRPackagesAction(): Promise<void> {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  try {
    const data = await strata.getRPackages(sid)
    const packagesRaw = Array.isArray(data?.packages) ? data.packages : []
    const packages = packagesRaw
      .map((p: any) => ({
        name: String(p?.name ?? ''),
        version: String(p?.version ?? ''),
      }))
      .filter((p: { name: string }) => p.name.length > 0)
    const statusRaw = String(data?.packages_status ?? 'unknown')
    const status = (
      ['absent', 'ok', 'rscript_missing', 'renv_not_active', 'failed'].includes(statusRaw)
        ? statusRaw
        : 'unknown'
    ) as RNotebookEnvironment['packagesStatus']
    const errRaw = data?.packages_error
    notebook.rEnvironment = {
      ...notebook.rEnvironment,
      packages,
      packagesStatus: status,
      packagesError: typeof errRaw === 'string' && errRaw.length > 0 ? errRaw : null,
    }
  } catch (err) {
    notebook.rEnvironment = {
      ...notebook.rEnvironment,
      packages: [],
      packagesStatus: 'failed',
      packagesError: (err as Error).message || 'Failed to fetch R packages',
    }
  }
}

function syncEnvironmentPayloadFromBackend(data: any) {
  if (data?.environment) {
    syncNotebookEnvironmentFromBackend(data.environment)
  }
  if (data?.r_environment) {
    syncNotebookREnvironmentFromBackend(data.r_environment)
  }
  if ('environment_job' in (data || {})) {
    syncEnvironmentOperationFromBackend(data.environment_job)
  }
  if ('environment_job_history' in (data || {})) {
    syncEnvironmentJobHistoryFromBackend(data.environment_job_history)
  }
  if (Array.isArray(data?.dependencies)) {
    dependencies.value = data.dependencies.map((dep: any) => parseDependencyInfo(dep))
  }
  if (Array.isArray(data?.resolved_dependencies)) {
    syncResolvedDependenciesFromBackend(data.resolved_dependencies)
  }
}

function parseWorkerSpec(raw: any): WorkerSpec {
  return {
    name: String(raw?.name || ''),
    backend: raw?.backend === 'executor' ? 'executor' : 'local',
    runtimeId: raw?.runtime_id ?? raw?.runtimeId ?? null,
    config: raw?.config && typeof raw.config === 'object' ? raw.config : {},
  }
}

function parseManagedWorkerSpec(raw: any): ManagedWorkerSpec {
  return {
    ...parseWorkerSpec(raw),
    enabled: raw?.enabled !== false,
  }
}

function parseWorkerTransport(raw: unknown): WorkerCatalogEntry['transport'] | undefined {
  return raw === 'local' ||
    raw === 'embedded' ||
    raw === 'direct' ||
    raw === 'signed' ||
    raw === 'executor'
    ? raw
    : undefined
}

function parseWorkerCatalogEntry(raw: any): WorkerCatalogEntry {
  const transport = parseWorkerTransport(raw?.transport)
  const healthHistory: WorkerHealthHistoryEntry[] = Array.isArray(raw?.health_history)
    ? raw.health_history
        .map((entry: Record<string, unknown>): WorkerHealthHistoryEntry => ({
          checkedAt:
            typeof entry?.checked_at === 'number' && Number.isFinite(entry.checked_at)
              ? entry.checked_at
              : 0,
          health:
            entry?.health === 'healthy' || entry?.health === 'unavailable'
              ? entry.health
              : 'unknown',
          error:
            typeof entry?.error === 'string' && entry.error.trim() ? String(entry.error) : null,
          durationMs:
            typeof entry?.duration_ms === 'number' && Number.isFinite(entry.duration_ms)
              ? entry.duration_ms
              : null,
        }))
        .filter((entry: WorkerHealthHistoryEntry) => entry.checkedAt > 0)
    : []

  return {
    ...parseWorkerSpec(raw),
    health: raw?.health === 'healthy' || raw?.health === 'unavailable' ? raw.health : 'unknown',
    source:
      raw?.source === 'builtin' ||
      raw?.source === 'notebook' ||
      raw?.source === 'server' ||
      raw?.source === 'referenced'
        ? raw.source
        : undefined,
    allowed: raw?.allowed !== false,
    enabled: typeof raw?.enabled === 'boolean' ? raw.enabled : undefined,
    transport,
    healthUrl: typeof raw?.health_url === 'string' ? raw.health_url : null,
    healthCheckedAt:
      typeof raw?.health_checked_at === 'number' && Number.isFinite(raw.health_checked_at)
        ? raw.health_checked_at
        : null,
    lastError: typeof raw?.last_error === 'string' && raw.last_error.trim() ? raw.last_error : null,
    healthHistory,
    probeCount:
      typeof raw?.probe_count === 'number' && Number.isFinite(raw.probe_count)
        ? raw.probe_count
        : 0,
    healthyProbeCount:
      typeof raw?.healthy_probe_count === 'number' && Number.isFinite(raw.healthy_probe_count)
        ? raw.healthy_probe_count
        : 0,
    unavailableProbeCount:
      typeof raw?.unavailable_probe_count === 'number' &&
      Number.isFinite(raw.unavailable_probe_count)
        ? raw.unavailable_probe_count
        : 0,
    unknownProbeCount:
      typeof raw?.unknown_probe_count === 'number' && Number.isFinite(raw.unknown_probe_count)
        ? raw.unknown_probe_count
        : 0,
    consecutiveFailures:
      typeof raw?.consecutive_failures === 'number' && Number.isFinite(raw.consecutive_failures)
        ? raw.consecutive_failures
        : 0,
    lastHealthyAt:
      typeof raw?.last_healthy_at === 'number' && Number.isFinite(raw.last_healthy_at)
        ? raw.last_healthy_at
        : null,
    lastUnavailableAt:
      typeof raw?.last_unavailable_at === 'number' && Number.isFinite(raw.last_unavailable_at)
        ? raw.last_unavailable_at
        : null,
    lastUnknownAt:
      typeof raw?.last_unknown_at === 'number' && Number.isFinite(raw.last_unknown_at)
        ? raw.last_unknown_at
        : null,
    lastStatusChangeAt:
      typeof raw?.last_status_change_at === 'number' && Number.isFinite(raw.last_status_change_at)
        ? raw.last_status_change_at
        : null,
    lastProbeDurationMs:
      typeof raw?.last_probe_duration_ms === 'number' && Number.isFinite(raw.last_probe_duration_ms)
        ? raw.last_probe_duration_ms
        : null,
  }
}

function applyRemoteExecutionMetadata(cell: Cell, raw: Record<string, any>) {
  const remoteWorker =
    typeof raw.remote_worker === 'string' && raw.remote_worker.trim() ? raw.remote_worker : null
  const remoteTransport = parseWorkerTransport(raw.remote_transport) ?? null
  const remoteBuildId =
    typeof raw.remote_build_id === 'string' && raw.remote_build_id.trim()
      ? raw.remote_build_id
      : null
  const remoteBuildState =
    typeof raw.remote_build_state === 'string' && raw.remote_build_state.trim()
      ? raw.remote_build_state
      : null
  const remoteErrorCode =
    typeof raw.remote_error_code === 'string' && raw.remote_error_code.trim()
      ? raw.remote_error_code
      : null

  if (remoteWorker || remoteTransport || remoteBuildId || remoteBuildState || remoteErrorCode) {
    cell.remoteWorkerName = remoteWorker ?? undefined
    cell.remoteTransport = remoteTransport
    cell.remoteBuildId = remoteBuildId
    cell.remoteBuildState = remoteBuildState
    cell.remoteErrorCode = remoteErrorCode
    // Every frame restates the queue, so a frame without it clears the last one.
    cell.remoteQueuePosition =
      typeof raw.remote_queue_position === 'number' ? raw.remote_queue_position : null
    cell.remoteQueueDetail =
      typeof raw.remote_queue_detail === 'string' && raw.remote_queue_detail.trim()
        ? raw.remote_queue_detail
        : null
    return
  }

  if (raw.execution_method !== 'cached') {
    cell.remoteWorkerName = undefined
    cell.remoteTransport = null
    cell.remoteBuildId = null
    cell.remoteBuildState = null
    cell.remoteErrorCode = null
  }
}

function applySerializedExecutionMetadata(cell: Cell, raw: Record<string, any>) {
  cell.executorName =
    typeof raw.execution_method === 'string' && raw.execution_method.trim()
      ? raw.execution_method
      : undefined
  cell.remoteWorkerName =
    typeof raw.remote_worker === 'string' && raw.remote_worker.trim()
      ? raw.remote_worker
      : undefined
  cell.remoteTransport = parseWorkerTransport(raw.remote_transport) ?? null
  cell.remoteBuildId =
    typeof raw.remote_build_id === 'string' && raw.remote_build_id.trim()
      ? raw.remote_build_id
      : null
  cell.remoteBuildState =
    typeof raw.remote_build_state === 'string' && raw.remote_build_state.trim()
      ? raw.remote_build_state
      : null
  cell.remoteErrorCode =
    typeof raw.remote_error_code === 'string' && raw.remote_error_code.trim()
      ? raw.remote_error_code
      : null
}

function parseDiagnostics(raw: any[]): AnnotationDiagnostic[] {
  return raw
    .filter((d: any) => d && typeof d.code === 'string')
    .map((d: any) => ({
      severity: d.severity === 'info' || d.severity === 'error' ? d.severity : 'warn',
      code: String(d.code),
      message: String(d.message ?? ''),
      line: typeof d.line === 'number' ? d.line : null,
    }))
}

function parseBackendAnnotations(raw: any): CellAnnotations | undefined {
  if (!raw) return undefined
  return {
    name: typeof raw.name === 'string' && raw.name.trim() ? raw.name : null,
    worker: raw.worker ?? null,
    timeout: raw.timeout ?? null,
    env: raw.env || {},
    mounts: Array.isArray(raw.mounts) ? raw.mounts.map(parseMountSpec) : [],
    loop: parseBackendLoopAnnotation(raw.loop),
    variant: parseBackendVariantAnnotation(raw.variant),
    appHidden: Boolean(raw.app_hidden),
  }
}

function parseBackendVariantAnnotation(raw: any): CellAnnotations['variant'] {
  if (!raw || typeof raw !== 'object') return null
  const group = typeof raw.group === 'string' ? raw.group : ''
  const name = typeof raw.name === 'string' ? raw.name : ''
  if (!group || !name) return null
  return { group, name }
}

function parseBackendVariantGroups(raw: any): VariantGroup[] {
  if (!Array.isArray(raw)) return []
  const out: VariantGroup[] = []
  for (const entry of raw) {
    if (!entry || typeof entry !== 'object') continue
    const group = typeof entry.group === 'string' ? entry.group : ''
    const activeName = typeof entry.active_name === 'string' ? entry.active_name : ''
    const activeCellId = typeof entry.active_cell_id === 'string' ? entry.active_cell_id : ''
    if (!group || !activeName || !activeCellId) continue
    const mode = entry.mode === 'sweep' ? 'sweep' : 'switch'
    const members: VariantMember[] = []
    if (Array.isArray(entry.members)) {
      for (const m of entry.members) {
        if (!m || typeof m !== 'object') continue
        const cellId = typeof m.cell_id === 'string' ? m.cell_id : ''
        const name = typeof m.name === 'string' ? m.name : ''
        if (!cellId || !name) continue
        members.push({ cellId, name, isActive: Boolean(m.is_active) })
      }
    }
    out.push({ group, activeName, activeCellId, mode, members })
  }
  return out
}

function parseBackendLoopAnnotation(raw: any): CellAnnotations['loop'] {
  if (!raw || typeof raw !== 'object') return null
  const maxIter = Number(raw.max_iter ?? raw.maxIter ?? 0)
  const carry = typeof raw.carry === 'string' ? raw.carry : ''
  if (!maxIter || !carry) return null
  return {
    maxIter,
    carry,
    untilExpr:
      typeof raw.until_expr === 'string'
        ? raw.until_expr
        : typeof raw.untilExpr === 'string'
          ? raw.untilExpr
          : null,
    startFromCell:
      typeof raw.start_from_cell === 'string'
        ? raw.start_from_cell
        : typeof raw.startFromCell === 'string'
          ? raw.startFromCell
          : null,
    startFromIter:
      raw.start_from_iter !== undefined && raw.start_from_iter !== null
        ? Number(raw.start_from_iter)
        : raw.startFromIter !== undefined && raw.startFromIter !== null
          ? Number(raw.startFromIter)
          : null,
  }
}

function parseEnvMap(raw: any): Record<string, string> {
  if (!raw || typeof raw !== 'object') return {}
  return Object.fromEntries(Object.entries(raw).map(([key, value]) => [key, String(value)]))
}

function parseDisplayOutputPayload(
  raw: any,
  fallbackArtifactUri: string | null = null,
): CellOutput | undefined {
  if (!raw || typeof raw !== 'object') return undefined

  const contentType = String(
    raw.content_type || raw.contentType || 'json/object',
  ) as CellOutput['contentType']
  const output: CellOutput = {
    contentType,
    artifactUri:
      typeof raw.artifact_uri === 'string' && raw.artifact_uri.trim()
        ? raw.artifact_uri
        : fallbackArtifactUri || undefined,
    computedAt: typeof raw.computed_at === 'number' ? raw.computed_at : undefined,
    variant: typeof raw.variant === 'string' && raw.variant ? raw.variant : undefined,
    item: typeof raw.item === 'string' && raw.item ? raw.item : undefined,
  }

  if (contentType === 'arrow/ipc') {
    const columns = Array.isArray(raw.columns)
      ? raw.columns.map((value: unknown) => String(value))
      : undefined
    const rowCount =
      typeof raw.rows === 'number'
        ? raw.rows
        : typeof raw.row_count === 'number'
          ? raw.row_count
          : typeof raw.rowCount === 'number'
            ? raw.rowCount
            : undefined
    output.columns = columns
    output.rowCount = rowCount

    const preview = raw.preview
    if (Array.isArray(preview) && columns) {
      output.rows = preview.map((row: unknown) => {
        const values = Array.isArray(row) ? row : []
        const obj: Record<string, unknown> = {}
        columns.forEach((col: string, i: number) => {
          obj[col] = values[i]
        })
        return obj
      })
    }
    return output
  }

  if (contentType === 'image/png') {
    output.inlineDataUrl =
      typeof raw.inline_data_url === 'string' && raw.inline_data_url.trim()
        ? raw.inline_data_url
        : null
    output.width = typeof raw.width === 'number' ? raw.width : null
    output.height = typeof raw.height === 'number' ? raw.height : null
    return output
  }

  if (contentType === 'text/markdown') {
    output.markdownText =
      typeof raw.markdown_text === 'string'
        ? raw.markdown_text
        : typeof raw.preview === 'string'
          ? raw.preview
          : null
    return output
  }

  const scalar = raw.data ?? raw.preview
  if (scalar !== undefined) {
    output.scalar = scalar
  }
  return output
}

function parseDisplayOutputPayloads(
  raw: any,
  fallbackArtifactUri: string | null = null,
): CellOutput[] {
  if (!Array.isArray(raw)) return []
  return raw
    .map((entry) => parseDisplayOutputPayload(entry, fallbackArtifactUri))
    .filter((entry): entry is CellOutput => Boolean(entry))
}

function parseLastGot(raw: any): Cell['lastGot'] {
  if (!raw || typeof raw.ms !== 'number') return undefined
  return { cacheHit: Boolean(raw.cache_hit), ms: raw.ms }
}

function applyDisplayOutputsToCell(
  cell: Cell,
  rawDisplays: any,
  rawDisplay: any,
  fallbackArtifactUri: string | null = null,
) {
  const displayOutputs = parseDisplayOutputPayloads(rawDisplays, fallbackArtifactUri)
  if (!displayOutputs.length) {
    const fallbackOutput = parseDisplayOutputPayload(rawDisplay, fallbackArtifactUri)
    if (fallbackOutput) {
      displayOutputs.push(fallbackOutput)
    }
  }
  cell.displayOutputs = displayOutputs
  cell.output = displayOutputs.at(-1)
}

function adoptBackendSource(localCell: Cell, remote: unknown) {
  // Follow source edits made outside this tab (an agent over the CLI or MCP),
  // or the editor shows old text next to updated staleness and DAG.
  if (
    shouldAdoptRemoteSource({
      remote,
      local: localCell.source,
      isDirty: dirtyCells.has(localCell.id),
    })
  ) {
    localCell.source = remote as string
  }
}

function applyBackendCellState(localCell: Cell, serverCell: any) {
  const previousOutput = localCell.output
  adoptBackendSource(localCell, serverCell.source)
  localCell.defines = serverCell.defines || []
  localCell.references = serverCell.references || []
  localCell.upstreamIds = serverCell.upstream_ids || []
  localCell.downstreamIds = serverCell.downstream_ids || []
  localCell.isLeaf = serverCell.is_leaf || false
  localCell.createdBy = typeof serverCell.created_by === 'string' ? serverCell.created_by : null
  localCell.updatedBy = typeof serverCell.updated_by === 'string' ? serverCell.updated_by : null
  localCell.runningSinceMs = runningSince(serverCell, Date.now())
  localCell.status = serverCell.status || 'idle'
  localCell.worker = serverCell.worker ?? null
  localCell.workerOverride = serverCell.worker_override ?? null
  localCell.timeout = serverCell.timeout ?? null
  localCell.timeoutOverride = serverCell.timeout_override ?? null
  localCell.env = parseEnvMap(serverCell.env)
  localCell.envOverrides = parseEnvMap(serverCell.env_overrides)
  localCell.mounts = Array.isArray(serverCell.mounts) ? serverCell.mounts.map(parseMountSpec) : []
  localCell.mountOverrides = Array.isArray(serverCell.mount_overrides)
    ? serverCell.mount_overrides.map(parseMountSpec)
    : []
  localCell.isModuleCell = Boolean(serverCell.is_module_cell)
  localCell.moduleExports = Array.isArray(serverCell.module_exports)
    ? serverCell.module_exports
        .filter((e: any) => e && typeof e.name === 'string')
        .map((e: any) => ({ name: String(e.name), kind: String(e.kind ?? '') }))
    : undefined
  localCell.annotations = parseBackendAnnotations(serverCell.annotations)
  localCell.annotationDiagnostics = Array.isArray(serverCell.annotation_diagnostics)
    ? parseDiagnostics(serverCell.annotation_diagnostics)
    : undefined
  if (Array.isArray(serverCell.run_diagnostics)) {
    localCell.runDiagnostics = parseDiagnostics(serverCell.run_diagnostics)
  }
  localCell.stalenessReasons = supportsStalenessDetail(localCell.status)
    ? serverCell.staleness_reasons || serverCell.staleness?.reasons || []
    : []
  localCell.causality = supportsStalenessDetail(localCell.status)
    ? parseBackendCausality(serverCell.causality)
    : undefined
  localCell.changedReads = serverCell.changed_reads || []
  localCell.shadowWarnings = Array.isArray(serverCell.shadow_warnings)
    ? serverCell.shadow_warnings
    : undefined
  localCell.widget = parseWidgetSpec(serverCell.widget)
  localCell.artifactUris = parseArtifactUris(serverCell.artifact_uris)
  applyDisplayOutputsToCell(
    localCell,
    serverCell.display_outputs,
    serverCell.display_output,
    typeof serverCell.artifact_uri === 'string' ? serverCell.artifact_uri : null,
  )
  localCell.output = storedErrorOutput(serverCell) ?? localCell.output
  // Not once the package is in: the stored error still names it.
  if (!localCell.installedPackage) Object.assign(localCell, storedInstallOffer(serverCell))
  localCell.lastGot = parseLastGot(serverCell.last_got) ?? localCell.lastGot
  const restored = restoredTimes(serverCell)
  localCell.durationMs ??= restored.runMs
  const cacheFields = cacheFieldsAfterSync(
    serverCell.cache_hit,
    localCell.status,
    previousOutput,
    // Not durationMs: after a page load that is gone, and on a hit it is the load time.
    localCell.lastGot?.ms,
    restored.loadMs,
  )
  if (cacheFields.cacheHit) {
    // A cell that displays nothing still has a result, as in `cell_output`.
    localCell.output ??= { contentType: 'json/object', artifactUri: serverCell.artifact_uri }
    Object.assign(localCell.output, cacheFields)
  }
  applySerializedExecutionMetadata(localCell, serverCell)
}

function syncCellsFromBackend(serverCells: any[]) {
  for (const serverCell of serverCells) {
    const localCell = cellMap.value.get(serverCell.id)
    if (!localCell) continue
    applyBackendCellState(localCell, serverCell)
  }
}

function syncNotebookMountsFromBackend(serverMounts: any[]) {
  notebook.mounts = Array.isArray(serverMounts) ? serverMounts.map(parseMountSpec) : []
}

function syncNotebookWorkerFromBackend(serverWorker: any) {
  notebook.worker = typeof serverWorker === 'string' && serverWorker.trim() ? serverWorker : null
}

function syncNotebookWorkersFromBackend(serverWorkers: any[]) {
  notebook.workers = Array.isArray(serverWorkers)
    ? serverWorkers.map(parseWorkerSpec).filter((worker) => worker.name)
    : []
}

function syncWorkerCatalogFromBackend(serverWorkers: any[]) {
  availableWorkers.value = Array.isArray(serverWorkers)
    ? serverWorkers.map(parseWorkerCatalogEntry).filter((worker) => worker.name)
    : []
  workerCatalogLoaded.value = true
}

function syncWorkerHealthCheckedAtFromBackend(rawCheckedAt: unknown) {
  if (typeof rawCheckedAt === 'number' && Number.isFinite(rawCheckedAt)) {
    workerHealthCheckedAt.value = rawCheckedAt
  }
}

function updateWorkerHealth(workerName: string, health: WorkerHealth) {
  availableWorkers.value = applyWorkerHealth(availableWorkers.value, workerName, health)
}

function syncWorkerDefinitionsEditableFromBackend(value: any) {
  // Fail closed: editable only when the backend explicitly says so.
  workerDefinitionsEditable.value = value === true
  workerModeKnown.value = true
}

function syncServerManagedWorkersFromBackend(serverWorkers: any[]) {
  serverManagedWorkers.value = Array.isArray(serverWorkers)
    ? serverWorkers.map(parseManagedWorkerSpec).filter((worker) => worker.name)
    : []
}

function clearServerWorkerRegistryState() {
  serverManagedWorkers.value = []
  serverWorkerRegistryAvailable.value = false
  serverWorkerRegistryLoading.value = false
  serverWorkerActionLoading.value = {}
  serverWorkerRegistryError.value = null
}

function resetWorkerCatalogState() {
  availableWorkers.value = []
  workerCatalogLoaded.value = false
  // Fail closed; the backend re-syncs personal mode if applicable.
  workerDefinitionsEditable.value = false
  workerModeKnown.value = false
  workerHealthLoading.value = false
  workerHealthCheckedAt.value = null
  notebookWorkerError.value = null
  workerRegistryError.value = null
  clearServerWorkerRegistryState()
}

function syncNotebookTimeoutFromBackend(serverTimeout: any) {
  notebook.timeout = typeof serverTimeout === 'number' ? serverTimeout : null
}

function syncNotebookEnvFromBackend(serverEnv: any) {
  notebook.env = parseEnvMap(serverEnv)
}

/** Merge env sources, fetch status and secret-manager config into the store.
 * The env PUT, both secret-manager routes and open share this shape. */
function applyEnvSources(payload: any) {
  notebook.envSources =
    payload && typeof payload.env_sources === 'object'
      ? Object.fromEntries(
          Object.entries(payload.env_sources as Record<string, unknown>)
            .filter(([, v]) => typeof v === 'string')
            .map(([k, v]) => [k, String(v)]),
        )
      : {}
  notebook.envFetchError =
    typeof payload?.env_fetch_error === 'string' ? payload.env_fetch_error : null
  notebook.envFetchedAt =
    typeof payload?.env_fetched_at === 'string' ? payload.env_fetched_at : null
  notebook.secretManagerConfig =
    payload && typeof payload.secret_manager_config === 'object' && payload.secret_manager_config
      ? Object.fromEntries(
          Object.entries(payload.secret_manager_config as Record<string, unknown>)
            .filter(([, v]) => typeof v === 'string')
            .map(([k, v]) => [k, String(v)]),
        )
      : {}
}

function syncNotebookEnvironmentFromBackend(serverEnvironment: any) {
  notebook.environment = parseBackendEnvironment(serverEnvironment)
}

function parseBackendNotebookRuntimeConfig(raw: any): NotebookRuntimeConfig {
  const availablePythonVersions = Array.isArray(raw?.available_python_versions)
    ? raw.available_python_versions
        .map((value: unknown) => String(value || '').trim())
        .filter((value: string) => value.length > 0)
    : []
  const defaultPythonVersion =
    typeof raw?.default_python_version === 'string' && raw.default_python_version.trim()
      ? raw.default_python_version
      : availablePythonVersions[0] || ''
  return {
    // Fail closed: personal only when the backend explicitly says so.
    deploymentMode: raw?.deployment_mode === 'personal' ? 'personal' : 'service',
    defaultParentPath:
      typeof raw?.default_parent_path === 'string' && raw.default_parent_path.trim()
        ? raw.default_parent_path
        : FALLBACK_NOTEBOOK_PARENT_PATH,
    availablePythonVersions,
    defaultPythonVersion,
    pythonSelectionFixed:
      raw?.python_selection_fixed === true || availablePythonVersions.length <= 1,
    registryEnabled: raw?.registry_enabled === true,
    teamStoreConfigured: raw?.team_store_configured === true,
  }
}

function setEnvironmentActionSummary(raw: {
  action: EnvironmentJobAction
  packageName?: string | null
  lockfileChanged?: boolean
  staleCellCount?: number
}) {
  environmentLastAction.value = {
    action: raw.action,
    packageName: raw.packageName ?? null,
    lockfileChanged: raw.lockfileChanged === true,
    staleCellCount: raw.staleCellCount ?? 0,
    timestamp: Date.now(),
  }
}

function extractOperationLogPayload(raw: any): any | null {
  if (raw && typeof raw === 'object') {
    if (raw.operation_log && typeof raw.operation_log === 'object') {
      return raw.operation_log
    }
    if (raw.detail && typeof raw.detail === 'object') {
      const nested = (raw.detail as Record<string, unknown>).operation_log
      if (nested && typeof nested === 'object') {
        return nested
      }
    }
  }
  return null
}

function beginEnvironmentOperation(
  action: EnvironmentOperation['action'],
  command: string,
  packageName: string | null = null,
) {
  environmentOperation.value = {
    id: `${action}-${Date.now()}`,
    action,
    packageName,
    status: 'running',
    phase: 'starting',
    command,
    durationMs: null,
    stdout: '',
    stderr: '',
    stdoutTruncated: false,
    stderrTruncated: false,
    startedAt: Date.now(),
    finishedAt: null,
    lockfileChanged: false,
    staleCellCount: 0,
    staleCellIds: [],
    error: null,
  }
}

function finishEnvironmentOperation(
  action: EnvironmentOperation['action'],
  status: EnvironmentOperation['status'],
  raw: any,
  fallbackCommand: string,
) {
  const previous = environmentOperation.value
  environmentOperation.value = {
    id: previous?.id || `${action}-${Date.now()}`,
    action,
    packageName: previous?.packageName ?? null,
    status,
    phase: status === 'running' ? previous?.phase || 'running' : status,
    command: typeof raw?.command === 'string' && raw.command.trim() ? raw.command : fallbackCommand,
    durationMs:
      typeof raw?.duration_ms === 'number'
        ? raw.duration_ms
        : action === 'sync'
          ? notebook.environment.lastSyncDurationMs
          : null,
    stdout: typeof raw?.stdout === 'string' ? raw.stdout : '',
    stderr: typeof raw?.stderr === 'string' ? raw.stderr : '',
    stdoutTruncated: raw?.stdout_truncated === true,
    stderrTruncated: raw?.stderr_truncated === true,
    startedAt: previous?.action === action ? previous.startedAt : Date.now(),
    finishedAt: status === 'running' ? null : Date.now(),
    lockfileChanged: previous?.lockfileChanged === true,
    staleCellCount: previous?.staleCellCount ?? 0,
    staleCellIds: previous?.staleCellIds ?? [],
    error: status === 'failed' ? (typeof raw?.error === 'string' ? raw.error : null) : null,
  }
}

function parseWidgetSpec(raw: any): WidgetSpec | undefined {
  if (!raw || !Array.isArray(raw.descriptors)) return undefined
  return {
    descriptors: raw.descriptors.map((d: any) => ({
      name: String(d.name),
      kind: d.kind,
      params: d.params && typeof d.params === 'object' ? d.params : {},
      default: d.default,
    })),
    values: raw.values && typeof raw.values === 'object' ? raw.values : {},
  }
}

function parseBackendCellPayload(raw: any): Cell {
  const cell: Cell = {
    id: raw.id,
    source: raw.source || '',
    language: raw.language || 'python',
    order: raw.order ?? 0,
    status: (raw.status || 'idle') as CellStatus,
    runningSinceMs: runningSince(raw, Date.now()),
    worker: raw.worker ?? null,
    workerOverride: raw.worker_override ?? null,
    timeout: raw.timeout ?? null,
    timeoutOverride: raw.timeout_override ?? null,
    env: parseEnvMap(raw.env),
    envOverrides: parseEnvMap(raw.env_overrides),
    mounts: Array.isArray(raw.mounts) ? raw.mounts.map(parseMountSpec) : [],
    mountOverrides: Array.isArray(raw.mount_overrides)
      ? raw.mount_overrides.map(parseMountSpec)
      : [],
    annotations: parseBackendAnnotations(raw.annotations),
    upstreamIds: raw.upstream_ids || [],
    downstreamIds: raw.downstream_ids || [],
    defines: raw.defines || [],
    references: raw.references || [],
    lastGot: parseLastGot(raw.last_got),
    inputs: [],
    isLeaf: raw.is_leaf || false,
    stalenessReasons: supportsStalenessDetail(raw.status)
      ? raw.staleness_reasons || raw.staleness?.reasons || []
      : [],
    causality: supportsStalenessDetail(raw.status)
      ? parseBackendCausality(raw.causality)
      : undefined,
    changedReads: raw.changed_reads || [],
    output: undefined,
    displayOutputs: [],
    variantGroup: typeof raw.variant_group === 'string' ? raw.variant_group : null,
    variantName: typeof raw.variant_name === 'string' ? raw.variant_name : null,
    variantActive: raw.variant_active !== false,
    widget: parseWidgetSpec(raw.widget),
    artifactUris: parseArtifactUris(raw.artifact_uris),
  }

  applyDisplayOutputsToCell(
    cell,
    raw.display_outputs,
    raw.display_output,
    typeof raw.artifact_uri === 'string' ? raw.artifact_uri : null,
  )

  cell.output = storedErrorOutput(raw) ?? cell.output
  Object.assign(cell, storedInstallOffer(raw))
  applySerializedExecutionMetadata(cell, raw)

  // Console lives on the Cell, not in the output, so @output_schema cells
  // keep a clean display value.
  cell.consoleStdout = typeof raw.console_stdout === 'string' ? raw.console_stdout : ''
  cell.consoleStderr = typeof raw.console_stderr === 'string' ? raw.console_stderr : ''

  cell.testSource = typeof raw.test_source === 'string' ? raw.test_source : ''
  cell.testResult = raw.test_result ? parseBackendTestResult(raw.test_result) : undefined
  cell.inputWeights = Array.isArray(raw.inputs) ? raw.inputs : []
  cell.inputsMachine = typeof raw.inputs_machine === 'string' ? raw.inputs_machine : undefined

  return cell
}

function loadNotebookStateFromBackend(data: any) {
  const previousId = notebook.id
  notebook.id = data.id
  notebook.name = data.name
  notebook.worker = data.worker ?? null
  notebook.timeout = data.timeout ?? null
  notebook.env = parseEnvMap(data.env)
  registryEnabled.value = data?.registry_enabled === true
  teamStoreConfigured.value = data?.team_store_configured === true
  workersPanelShown.value = data?.workers_panel !== 'hidden'
  serviceMode.value = data?.deployment_mode !== 'personal'
  readOnly.value = data?.read_only === true
  scheduleRegistryRefresh()
  applyEnvSources(data)
  notebook.workers = Array.isArray(data.workers) ? data.workers.map(parseWorkerSpec) : []
  notebook.mounts = Array.isArray(data.mounts) ? data.mounts.map(parseMountSpec) : []
  notebook.connections = Array.isArray(data.connections)
    ? (data.connections as ConnectionSpec[])
    : []
  notebook.catalogs = parseCatalogs(data.catalogs)
  notebook.ai = parseAiSettings(data.ai)
  syncEnvironmentPayloadFromBackend(data)
  notebook.createdAt = data.created_at ? new Date(data.created_at).getTime() : Date.now()
  notebook.updatedAt = data.updated_at ? new Date(data.updated_at).getTime() : Date.now()
  ;(notebook as any).sessionId = data.session_id
  notebookPath.value = typeof data.path === 'string' ? data.path : null

  const previousCells = data.id === previousId ? notebook.cells : []
  notebook.cells = (data.cells || []).map(parseBackendCellPayload)
  // The same notebook reopened as a new session: typing the old one never got survives.
  keepUnsentSources(previousCells, notebook.cells, (id) => dirtyCells.has(id))
  notebook.cells.sort((a, b) => a.order - b.order)
  notebook.variantGroups = parseBackendVariantGroups(data.variant_groups)
  if (data.dag) {
    applyBackendDag(data.dag)
  }
}

async function moveCell(id: CellId, direction: 'up' | 'down') {
  const sorted = orderedCells.value
  const idx = sorted.findIndex((c) => c.id === id)
  const swapIdx = direction === 'up' ? idx - 1 : idx + 1
  if (swapIdx < 0 || swapIdx >= sorted.length) return

  const tmp = sorted[idx].order
  sorted[idx].order = sorted[swapIdx].order
  sorted[swapIdx].order = tmp
  notebook.updatedAt = Date.now()

  const sid = sessionId()
  if (!sid) return
  try {
    const newOrder = orderedCells.value.map((c) => c.id)
    await useStrata().reorderCells(sid, newOrder)
  } catch (err) {
    const revertTmp = sorted[idx].order
    sorted[idx].order = sorted[swapIdx].order
    sorted[swapIdx].order = revertTmp
    console.error('Failed to reorder cells:', err)
  }
}

async function duplicateCell(id: CellId) {
  const cell = cellMap.value.get(id)
  if (!cell) return
  const source = cell.source
  await addCell(id)
  const sorted = orderedCells.value
  const idx = sorted.findIndex((c) => c.id === id)
  const newCell = sorted[idx + 1]
  if (newCell && source) {
    await updateSource(newCell.id, source)
  }
}

function applyBackendDag(backendDag: any) {
  for (const cell of notebook.cells) {
    cell.upstreamIds = []
    cell.downstreamIds = []
    cell.isLeaf = backendDag.leaves?.includes(cell.id) || false
  }
  const edges: DagEdge[] = []
  if (backendDag.edges && Array.isArray(backendDag.edges)) {
    for (const edge of backendDag.edges) {
      const fromCell = cellMap.value.get(edge.from_cell_id)
      const toCell = cellMap.value.get(edge.to_cell_id)
      if (fromCell && toCell) {
        if (!toCell.upstreamIds.includes(edge.from_cell_id)) {
          toCell.upstreamIds.push(edge.from_cell_id)
        }
        if (!fromCell.downstreamIds.includes(edge.to_cell_id)) {
          fromCell.downstreamIds.push(edge.to_cell_id)
        }
        edges.push({
          from_cell_id: edge.from_cell_id,
          to_cell_id: edge.to_cell_id,
          variable: typeof edge.variable === 'string' ? edge.variable : '',
        })
      }
    }
  }
  backendDagEdges.value = edges
  if (backendDag.variant_groups !== undefined) {
    notebook.variantGroups = parseBackendVariantGroups(backendDag.variant_groups)
    syncCellVariantFlagsFromGroups()
  }
}

/** Re-derive cell.variantActive from notebook.variantGroups so they never drift. */
function syncCellVariantFlagsFromGroups() {
  const activeIds = new Set<CellId>()
  for (const group of notebook.variantGroups) {
    activeIds.add(group.activeCellId)
  }
  const groupedIds = new Set<CellId>()
  for (const group of notebook.variantGroups) {
    for (const member of group.members) {
      groupedIds.add(member.cellId)
    }
  }
  for (const cell of notebook.cells) {
    if (!groupedIds.has(cell.id)) continue
    cell.variantActive = activeIds.has(cell.id)
  }
}

// --- API Integration -------------------------------------------------------

/** Create a scratch notebook with one empty cell and connect the WebSocket. */
async function boot(): Promise<void> {
  const strata = useStrata()
  try {
    markNotebookPerf('boot_request_start')
    connectError.value = null
    socketError.value = null
    dependencyError.value = null
    environmentError.value = null
    environmentWarnings.value = []
    environmentLastAction.value = null
    environmentOperation.value = null
    environmentJobHistory.value = []
    resetWorkerCatalogState()
    const runtimeConfig = parseBackendNotebookRuntimeConfig(await strata.getNotebookRuntimeConfig())

    const data = await strata.createNotebook(runtimeConfig.defaultParentPath, 'scratch', null, true)
    markNotebookPerf('boot_response')
    measureNotebookPerf('boot_request_ms', 'boot_request_start', 'boot_response')
    loadNotebookStateFromBackend(data)
    markNotebookPerf('boot_hydrated')
    measureNotebookPerf('boot_hydrate_ms', 'boot_response', 'boot_hydrated')

    // Not awaited: rendering doesn't need the live channel while execution
    // stays disabled.
    initializeWebSocket()
    connected.value = false
    void waitForWebSocket()
      .then(() => {
        markNotebookPerf('boot_ws_ready')
        measureNotebookPerf('boot_ws_connect_ms', 'boot_hydrated', 'boot_ws_ready')
        measureNotebookPerf('boot_total_ms', 'boot_request_start', 'boot_ws_ready')
        socketError.value = null
        connected.value = true
      })
      .catch((e: any) => {
        socketError.value = e?.message || 'Failed to connect to server'
        connected.value = false
      })
  } catch (e: any) {
    console.error('Failed to boot notebook:', e)
    connectError.value = e.message || 'Failed to connect to server'
    connected.value = false
  }
}

async function openNotebook(path: string): Promise<any> {
  const strata = useStrata()
  markNotebookPerf('store_open_request_start')
  cleanupWebSocket()
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentLastAction.value = null
  environmentOperation.value = null
  environmentJobHistory.value = []
  resetWorkerCatalogState()

  const data = await strata.openNotebook(path)
  markNotebookPerf('store_open_response')
  measureNotebookPerf('store_open_request_ms', 'store_open_request_start', 'store_open_response')
  loadNotebookStateFromBackend(data)
  markNotebookPerf('store_open_hydrated')
  measureNotebookPerf('store_open_hydrate_ms', 'store_open_response', 'store_open_hydrated')

  initializeWebSocket()
  connected.value = false
  void waitForWebSocket()
    .then(() => {
      markNotebookPerf('store_open_ws_ready')
      measureNotebookPerf('store_open_ws_connect_ms', 'store_open_hydrated', 'store_open_ws_ready')
      measureNotebookPerf('store_open_total_ms', 'store_open_request_start', 'store_open_ws_ready')
      socketError.value = null
      connected.value = true
    })
    .catch((e: any) => {
      socketError.value = e?.message || 'Failed to connect to server'
      connected.value = false
    })

  return data
}

/**
 * Reconnect to an existing session (e.g. a refresh of /notebook/:sessionId).
 * Returns session data including path/name for recent-notebooks tracking.
 */
async function openBySessionId(sessionId: string): Promise<any> {
  const strata = useStrata()
  markNotebookPerf('store_session_request_start')
  cleanupWebSocket()
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentLastAction.value = null
  environmentOperation.value = null
  environmentJobHistory.value = []
  resetWorkerCatalogState()

  const data = consumePrefetchedNotebookSession(sessionId) ?? (await strata.getSession(sessionId))
  markNotebookPerf('store_session_response')
  measureNotebookPerf(
    'store_session_request_ms',
    'store_session_request_start',
    'store_session_response',
  )
  if (!data.session_id) {
    data.session_id = sessionId
  }
  loadNotebookStateFromBackend(data)
  markNotebookPerf('store_session_hydrated')
  measureNotebookPerf(
    'store_session_hydrate_ms',
    'store_session_response',
    'store_session_hydrated',
  )

  initializeWebSocket()
  connected.value = false
  void waitForWebSocket()
    .then(() => {
      markNotebookPerf('store_session_ws_ready')
      measureNotebookPerf(
        'store_session_ws_connect_ms',
        'store_session_hydrated',
        'store_session_ws_ready',
      )
      measureNotebookPerf(
        'store_session_total_ms',
        'store_session_request_start',
        'store_session_ws_ready',
      )
      socketError.value = null
      connected.value = true
    })
    .catch((e: any) => {
      socketError.value = e?.message || 'Failed to connect to server'
      connected.value = false
    })

  return data
}

async function deleteNotebookAction(): Promise<any> {
  const sid = sessionId()
  if (!sid) {
    throw new Error('Notebook is not open')
  }

  const strata = useStrata()
  const data = await strata.deleteNotebook(sid)

  cleanupWebSocket()
  connected.value = false
  connectError.value = null
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentLastAction.value = null
  environmentOperation.value = null
  environmentJobHistory.value = []
  resetWorkerCatalogState()
  ;(notebook as any).sessionId = undefined

  return data
}

async function updateNotebookNameAction(name: string): Promise<any> {
  const sid = sessionId()
  if (!sid) {
    throw new Error('Notebook is not open')
  }

  const strata = useStrata()
  const data = await strata.renameNotebook(sid, name)
  if (typeof data?.name === 'string' && data.name.trim()) {
    notebook.name = data.name
  }
  return data
}

// --- WebSocket integration -------------------------------------------------

const currentImpactPreview = ref<ImpactPreview | null>(null)
const profilingSummary = ref<ProfilingSummary | null>(null)

const dependencies = ref<DependencyInfo[]>([])
const resolvedDependencies = ref<DependencyInfo[]>([])
const dependencyLoading = ref(false)
const dependencyError = ref<string | null>(null)
const environmentLoading = ref(false)
const environmentError = ref<string | null>(null)
// Session presence, this tab's identity, and cells whose last edit from here
// was refused (cell id -> holder).
const presence = ref<PresenceEntryModel[]>([])
const presenceYou = ref<string | null>(null)
const cellLocks = ref<Record<string, string>>({})
const environmentWarnings = ref<string[]>([])
const environmentLastAction = ref<EnvironmentActionSummary | null>(null)
const environmentOperation = ref<EnvironmentOperation | null>(null)
const environmentJobHistory = ref<EnvironmentOperation[]>([])
const environmentImportPreview = ref<EnvironmentImportPreview | null>(null)
const environmentMutationActive = computed(() => environmentOperation.value?.status === 'running')
const availableWorkers = ref<WorkerCatalogEntry[]>([])
// One retry, far enough out to clear a rate-limiter bucket refill.
const WORKER_FETCH_RETRIES = 1
const WORKER_FETCH_RETRY_MS = 1500
const workerCatalogLoaded = ref(false)
// Fail closed (service mode) until the backend confirms personal mode.
const workerDefinitionsEditable = ref(false)
// Failing closed is right for permissions but is not an answer about the
// deployment mode (a failed /workers fetch would claim "Service mode").
// Anything that describes the deployment must wait for this.
const workerModeKnown = ref(false)
// The deployment mode, apart from whether worker definitions are editable: a personal
// server can keep them to its registry too (notebook_workers_editable).
const serviceMode = ref(true)
// Fail closed: the dashboard stays hidden until the backend enables it.
const registryEnabled = ref(false)
const teamStoreConfigured = ref(false)
// A host that offers its own machine choice hides the Workers panel.
const workersPanelShown = ref(true)
// The caller may read this notebook and not change or run it.
const readOnly = ref(false)
const workerHealthLoading = ref(false)
const workerHealthCheckedAt = ref<number | null>(null)

// Registry state, loaded lazily via the server registry routes.
const registryArtifactsByCell = ref<Record<string, PublishedArtifact[]>>({})
const registryNames = ref<RegistryName[]>([])
// Per name, this notebook's cells that read it, from the notebook's own store.
const registryLocalReaders = ref<Record<string, DatasetReader[]>>({})
const registryPending = ref<PendingChange[]>([])
const registryAudit = ref<AuditEntry[]>([])
const registryLoading = ref(false)
const registryError = ref<string | null>(null)

interface Toast {
  id: number
  kind: 'success' | 'error' | 'info'
  message: string
}
const toasts = ref<Toast[]>([])
let _toastSeq = 0
function pushToast(message: string, kind: Toast['kind'] = 'success', durationMs = 3500) {
  const id = ++_toastSeq
  toasts.value.push({ id, kind, message })
  if (durationMs > 0) {
    setTimeout(() => {
      toasts.value = toasts.value.filter((t) => t.id !== id)
    }, durationMs)
  }
}
function dismissToast(id: number) {
  toasts.value = toasts.value.filter((t) => t.id !== id)
}

async function refreshRegistryAction() {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  registryLoading.value = true
  registryError.value = null
  try {
    const [arts, summary, pending] = await Promise.all([
      strata.getNotebookArtifacts(sid),
      strata.getRegistrySummary(),
      strata.getPendingChanges(),
    ])
    registryArtifactsByCell.value = arts.cells || {}
    registryLocalReaders.value = arts.readers || {}
    registryNames.value = summary.names || []
    registryPending.value = pending.pending || []
  } catch (err) {
    registryError.value = err instanceof Error ? err.message : 'Failed to load registry'
  } finally {
    registryLoading.value = false
  }
  // Every put, alias, tag or approval adds an audit entry.
  await fetchRegistryAuditAction()
}

// Debounced so a finishing cell doesn't refresh per output. No-op when the
// registry is disabled.
let _registryRefreshTimer: ReturnType<typeof setTimeout> | null = null
function scheduleRegistryRefresh() {
  if (!registryEnabled.value) return
  if (_registryRefreshTimer) clearTimeout(_registryRefreshTimer)
  _registryRefreshTimer = setTimeout(() => {
    _registryRefreshTimer = null
    void refreshRegistryAction()
  }, 600)
}

async function fetchRegistryAuditAction(name?: string) {
  try {
    registryAudit.value = (await useStrata().getRegistryAudit(name)).entries || []
  } catch (err) {
    registryError.value = err instanceof Error ? err.message : 'Failed to load audit'
  }
}

// Mutations rethrow so the component can toast.
async function setAliasAction(
  name: string,
  alias: string,
  artifactId: string,
  version: number,
): Promise<AliasMoveResult> {
  const result = await useStrata().setAlias(name, alias, artifactId, version)
  await refreshRegistryAction()
  return result
}

// Promote a cell output and its chain to the team store. Stamped with the
// cell so the strip lists it like a result the cell published itself.
async function promoteToTeamAction(
  cellId: CellId,
  artifactUri: string,
  name: string,
): Promise<PromotionResult> {
  const sid = sessionId()
  const ref = parseArtifactRef(artifactUri)
  if (!sid || !ref) throw new Error(`Cannot promote ${artifactUri}`)
  const result = await useStrata().promoteArtifact(sid, ref.id, ref.version, {
    name,
    tags: { nb_cell: cellId },
  })
  await refreshRegistryAction()
  return result
}

async function approvePendingAction(change: PendingChange) {
  try {
    await useStrata().approvePending(change)
  } finally {
    // Refused as replaced, the list shows the request that replaced it.
    await refreshRegistryAction()
  }
}

async function rejectPendingAction(change: PendingChange) {
  try {
    await useStrata().rejectPending(change)
  } finally {
    await refreshRegistryAction()
  }
}

function fetchLineageAction(artifactId: string, version: number) {
  return useStrata().getLineage(artifactId, version)
}

const lineageOpen = ref(false)
const lineageTitle = ref('')
const lineageRows = ref<Array<LineageTreeNode & { depth: number }>>([])
const lineageLoading = ref(false)
const lineageError = ref<string | null>(null)

/** With a session, reads that notebook's own store, where a cell's outputs are. */
async function openLineageAction(
  artifactId: string,
  version: number,
  title: string,
  sessionId?: string,
) {
  lineageOpen.value = true
  lineageTitle.value = title
  lineageRows.value = []
  lineageError.value = null
  lineageLoading.value = true
  try {
    const graph = sessionId
      ? await useStrata().getNotebookLineage(sessionId, artifactId, version)
      : await useStrata().getLineage(artifactId, version)
    lineageRows.value = flattenLineage(
      lineageToTree(graph, graph.artifact_uri, (id) => cellMap.value.get(id)?.annotations?.name),
    )
  } catch (err) {
    lineageError.value = err instanceof Error ? err.message : 'Failed to load lineage'
  } finally {
    lineageLoading.value = false
  }
}

function closeLineage() {
  lineageOpen.value = false
}
const notebookWorkerError = ref<string | null>(null)
const workerRegistryError = ref<string | null>(null)
const serverManagedWorkers = ref<ManagedWorkerSpec[]>([])
const serverWorkerRegistryAvailable = ref(false)
const serverWorkerRegistryLoading = ref(false)
const serverWorkerActionLoading = ref<Record<string, boolean>>({})
const serverWorkerRegistryError = ref<string | null>(null)

interface InspectEntry {
  expr: string
  result?: string
  error?: string
  type?: string
  stdout?: string
}
// Inspect state is per-cell. Visible panels are capped by maxInspectPanels;
// at the cap, opening another asks to close the oldest (pendingInspectRequest).
const inspectOpenOrder = ref<CellId[]>([])
const inspectReadyMap = ref(new Map<CellId, boolean>())
const inspectHistoryMap = ref(new Map<CellId, InspectEntry[]>())
// Opens awaiting 'inspect_result'. They count against the cap, or two quick
// clicks could both pass the check and exceed it.
const inspectPendingOpens = ref(new Set<CellId>())
const pendingInspectRequest = ref<{ newCellId: CellId; evictCellId: CellId } | null>(null)

function inspectActiveCount(): number {
  return inspectOpenOrder.value.length + inspectPendingOpens.value.size
}

function readInspectLimit(): number {
  let raw: number
  try {
    raw = Number.parseInt(localStorage.getItem('strata.inspect.maxPanels') || '1', 10)
  } catch {
    // Blocked site data throws on the getter; this runs at module load.
    return 1
  }
  if (!Number.isFinite(raw) || raw < 1) return 1
  return Math.min(raw, 8)
}
const maxInspectPanels = ref(readInspectLimit())
function setMaxInspectPanels(n: number) {
  const clamped = Math.max(1, Math.min(8, Math.floor(n)))
  maxInspectPanels.value = clamped
  try {
    localStorage.setItem('strata.inspect.maxPanels', String(clamped))
  } catch {
    // Persisting is best-effort; the in-memory limit still applies.
  }
}

// Single-inspect aliases (first open cell). Remove once nothing reads them.
const inspectCellId = computed<CellId | null>(() => inspectOpenOrder.value[0] ?? null)
const inspectReady = computed(() => {
  const id = inspectCellId.value
  return id ? inspectReadyMap.value.get(id) === true : false
})
const inspectHistory = computed<InspectEntry[]>(() => {
  const id = inspectCellId.value
  return id ? (inspectHistoryMap.value.get(id) ?? []) : []
})

function isInspecting(cellId: CellId): boolean {
  return inspectOpenOrder.value.includes(cellId)
}
function inspectReadyFor(cellId: CellId): boolean {
  return inspectReadyMap.value.get(cellId) === true
}
function inspectHistoryFor(cellId: CellId): InspectEntry[] {
  return inspectHistoryMap.value.get(cellId) ?? []
}

// --- Cell unit-test panels -------------------------------------------------
// Client-side only; test source, result and status live on the Cell.
const testOpenCells = ref<Set<CellId>>(new Set())

function isTesting(cellId: CellId): boolean {
  return testOpenCells.value.has(cellId)
}
function toggleTests(cellId: CellId) {
  const next = new Set(testOpenCells.value)
  if (next.has(cellId)) next.delete(cellId)
  else next.add(cellId)
  testOpenCells.value = next
}
function closeTests(cellId: CellId) {
  if (!testOpenCells.value.has(cellId)) return
  const next = new Set(testOpenCells.value)
  next.delete(cellId)
  testOpenCells.value = next
}
function updateTestSource(cellId: CellId, source: string) {
  const cell = cellMap.value.get(cellId)
  if (!cell) return
  cell.testSource = source
  if (cell.testResult && !cell.testResult.stale) {
    cell.testResult = { ...cell.testResult, stale: true }
  }
}
function runCellTests(cellId: CellId) {
  const cell = cellMap.value.get(cellId)
  if (!cell || !wsInstance || !wsInstance.connected()) return
  cell.testStatus = 'running'
  wsInstance.runCellTests(cellId, cell.testSource ?? '')
}

function parseBackendTestResult(raw: any): CellTestResult {
  return {
    passed: raw.passed ?? 0,
    failed: raw.failed ?? 0,
    errored: raw.errored ?? 0,
    skipped: raw.skipped ?? 0,
    tests: Array.isArray(raw.tests)
      ? raw.tests.map((t: any) => ({
          name: t.name ?? '',
          nodeid: t.nodeid ?? '',
          outcome: t.outcome ?? 'error',
          message: t.message ?? '',
        }))
      : [],
    // The server computes `stale` for a persisted result; a local edit sets it too.
    stale: raw.stale === true,
    pytestUnavailable: raw.pytest_unavailable === true,
    ranAt: raw.ran_at ?? 0,
  }
}

let wsInstance: ReturnType<typeof useWebSocket> | null = null
// A run the server held back because it reads more than the host allows unasked.
const pendingReadConfirm = ref<ReadConfirmPromptPayload | null>(null)
let stopConnectedWatch: (() => void) | null = null
const optimisticRuns = new OptimisticRuns<CellStatus>()

// Shows `running` on a Run click, before the server answers.
function showRunStarted(cellId: CellId) {
  const cell = cellMap.value.get(cellId)
  if (cell) {
    optimisticRuns.start(cellId, cell.status)
    cell.runningSinceMs = undefined
  }
  setCellStatus(cellId, 'running')
}

// App view: the WS connects with `?role=viewer` so the server rejects
// mutations. Set before opening the session.
const viewerMode = ref(false)

function setViewerMode(on: boolean) {
  viewerMode.value = on
}

// Editor framed by a platform (`?framed=1`): the focused cell is posted to its page,
// which can answer with what the people here are called.
const peopleNames = ref<PeopleNames>({})
const framed = ref(false)

function setFramed(on: boolean) {
  if (on && !framed.value && window.parent !== window) {
    window.addEventListener('message', (e) => {
      if (e.source !== window.parent) return
      const people = peopleFromMessage(e.data)
      if (people) peopleNames.value = people
    })
    // The page cannot tell when the frame listens. Nothing here is secret, as with focus.
    window.parent.postMessage({ type: 'strata:frame:ready' }, '*')
  }
  framed.value = on
}

function initializeWebSocket() {
  if (!wsInstance) {
    const notebookId = (notebook as any).sessionId
    if (!notebookId) return

    wsInstance = useWebSocket(notebookId, {
      role: viewerMode.value ? 'viewer' : undefined,
      framed: framed.value,
    })

    // The header and the run buttons follow the socket through drops and reconnects.
    stopConnectedWatch = watch(wsInstance.state, (state) => {
      connected.value = state === 'connected'
      if (state === 'connected') socketError.value = null
    })
    // Edits typed while the socket was down go out before the sync, which would
    // otherwise bring back the server's older text.
    wsInstance.onOpen(flushDirtyCells)
    // A hash's finished frame may have gone out while the socket was down; one still
    // running reports again within its next batch.
    wsInstance.onOpen(() => {
      for (const cell of notebook.cells) cell.mountProgress = undefined
    })

    wsInstance.onMessage('cell_status', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cellId = p.cell_id as CellId
      const status = p.status as CellStatus
      const previousStatus = cellMap.value.get(cellId)?.status
      setCellStatus(cellId, status)
      optimisticRuns.settle(cellId)
      dirtyCells.statusChanged(cellId, status)

      const cell = cellMap.value.get(cellId)

      if (cell?.output && !cell.output.error && isCachedAgain(previousStatus, status)) {
        Object.assign(cell.output, cachedAgainFields(cell.output, cell.lastGot?.ms))
      }

      // A new run: drop the previous run's stream buffer. Run-all, cascade
      // and force paths skip the local execute* helpers that clear it.
      if (cell && startsRun(p)) {
        cell.streamBuffer = undefined
        cell.streamAttempt = undefined
        cell.installedPackage = undefined
        cell.runningSinceMs = undefined
        // Its last failure is not this run's: what it prints now shows in its place.
        if (cell.output?.error) {
          cell.displayOutputs = []
          cell.output = undefined
        }
        startConsoleRun(cell)
      }

      if (cell && status !== 'error' && cell.suggestInstall) {
        cell.suggestInstall = undefined
        cell.suggestInstallLanguage = undefined
        if (cell.output?.error) {
          cell.displayOutputs = []
          cell.output = undefined
        }
      }

      // Remote-worker runs carry remote_worker + remote_transport for the
      // "dispatching" badge; local cells omit them.
      if (cell && status === 'running' && typeof p.remote_worker === 'string') {
        applyRemoteExecutionMetadata(cell, p)
      }

      if (cell && p.causality && supportsStalenessDetail(status)) {
        cell.causality = parseBackendCausality(p.causality)
      } else if (cell) {
        cell.causality = undefined
      }

      if (cell && supportsStalenessDetail(status) && p.staleness_reasons) {
        cell.stalenessReasons = p.staleness_reasons
      } else if (cell && !supportsStalenessDetail(status)) {
        cell.stalenessReasons = []
      }
      // Every status frame says it; absent means none.
      if (cell) cell.changedReads = p.changed_reads ?? []
    })

    wsInstance.onMessage('cell_output', (msg: WsMessage) => {
      const p = msg.payload as CellOutputPayload
      const cellId = p.cell_id as CellId
      const outputs = p.outputs
      // A finished cell may have published to the registry.
      scheduleRegistryRefresh()
      scheduleProfilingRefresh()

      const displayOutputs =
        parseDisplayOutputPayloads(
          p.displays,
          typeof p.artifact_uri === 'string' ? p.artifact_uri : null,
        ) || []
      if (!displayOutputs.length) {
        const displayPayload =
          p.display ?? (outputs && typeof outputs === 'object' ? outputs['_'] : null)
        const fallbackOutput = parseDisplayOutputPayload(
          displayPayload,
          typeof p.artifact_uri === 'string' ? p.artifact_uri : null,
        )
        if (fallbackOutput) {
          displayOutputs.push(fallbackOutput)
        }
      }

      let output: CellOutput = displayOutputs.at(-1) ?? {
        contentType: 'json/object',
        artifactUri: p.artifact_uri ?? undefined,
      }
      output.cacheHit = p.cache_hit || false
      output.cacheLoadMs = p.duration_ms
      output.cacheSavedMs = p.saved_ms ?? undefined

      const cell = cellMap.value.get(cellId)
      if (cell) {
        cell.streamBuffer = undefined
        cell.streamAttempt = undefined
        cell.durationMs = p.duration_ms
        cell.lastGot = lastGotOf(p.cache_hit, p.saved_ms, p.duration_ms)
        cell.displayOutputs = displayOutputs
        if (p.artifact_uris !== undefined) cell.artifactUris = parseArtifactUris(p.artifact_uris)
        // Console lives on the Cell, not output.scalar, to keep the display
        // value clean.
        replaceConsole(cell, p)
        if (p.execution_method) {
          cell.executorName = p.execution_method
        }
        applyRemoteExecutionMetadata(cell, p)
        if (p.execution_method === 'executor') {
          updateWorkerHealth(effectiveWorkerNameForCell(cell), 'healthy')
        }
        // Only a failure suggests an install.
        cell.suggestInstall = undefined
        cell.suggestInstallLanguage = undefined
        if (p.run_diagnostics) cell.runDiagnostics = parseDiagnostics(p.run_diagnostics)
      }

      setCellOutput(cellId, output, displayOutputs)
    })

    wsInstance.onMessage('cell_output_delta', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cellId = p.cell_id as CellId
      const cell = cellMap.value.get(cellId)
      if (!cell) return
      const text = typeof p.text === 'string' ? p.text : ''
      const attempt = Number(p.attempt) || 1
      if (p.kind === 'retry') {
        // Schema retry: clear so the failed attempt's JSON doesn't fuse with
        // the next attempt's.
        cell.streamBuffer = ''
        cell.streamAttempt = attempt
        return
      }
      if (cell.streamAttempt !== attempt) {
        cell.streamBuffer = ''
        cell.streamAttempt = attempt
      }
      cell.streamBuffer = (cell.streamBuffer ?? '') + text
    })

    wsInstance.onMessage('cell_inputs', (msg: WsMessage) => {
      const p = msg.payload as CellInputsPayload
      const cell = cellMap.value.get(p.cell_id as CellId)
      if (!cell) return
      cell.inputWeights = p.inputs
      cell.inputsMachine = p.machine
    })

    wsInstance.onMessage('cell_iteration_progress', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cellId = p.cell_id as CellId
      const cell = cellMap.value.get(cellId)
      if (!cell) return
      const progress: LoopProgress = {
        iteration: Number(p.iteration),
        maxIter: Number(p.max_iter),
        artifactUri: typeof p.artifact_uri === 'string' ? p.artifact_uri : undefined,
        contentType: typeof p.content_type === 'string' ? p.content_type : undefined,
        untilReached: Boolean(p.until_reached),
        iterDurationMs:
          typeof p.duration_ms === 'number' ? p.duration_ms : Number(p.duration_ms) || undefined,
      }
      cell.loopProgress = progress
    })

    wsInstance.onMessage('cell_mount_progress', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cell = cellMap.value.get(p.cell_id as CellId)
      if (!cell) return
      cell.mountProgress = applyMountProgress(cell.mountProgress, {
        mount: String(p.mount),
        bytes_done: Number(p.bytes_done),
        bytes: Number(p.bytes),
        done: Boolean(p.done),
      })
    })

    wsInstance.onMessage('cell_variant_progress', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cellId = p.cell_id as CellId
      const cell = cellMap.value.get(cellId)
      if (!cell) return
      const entry: VariantProgress = {
        variant: String(p.variant),
        index: Number(p.index),
        total: Number(p.total),
        success: Boolean(p.success),
        durationMs:
          typeof p.duration_ms === 'number' ? p.duration_ms : Number(p.duration_ms) || undefined,
        error: typeof p.error === 'string' ? p.error : undefined,
      }
      // index 0 begins a fresh fan-out run; later frames accumulate.
      const existing = entry.index === 0 ? [] : (cell.variantProgress ?? [])
      cell.variantProgress = [...existing.filter((e) => e.variant !== entry.variant), entry]
    })

    wsInstance.onMessage('cell_console', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cell = cellMap.value.get(p.cell_id as CellId)
      if (cell) appendConsole(cell, p)
    })

    wsInstance.onMessage('cell_error', (msg: WsMessage) => {
      const p = msg.payload as CellErrorPayload
      const cellId = p.cell_id as CellId
      const error = p.error ?? ''
      const cell = cellMap.value.get(cellId)
      if (cell) {
        cell.status = 'error'
        cell.streamBuffer = undefined
        cell.streamAttempt = undefined
        cell.displayOutputs = []
        replaceConsole(cell, p)
        applyRemoteExecutionMetadata(cell, p)
        if (p.run_diagnostics) cell.runDiagnostics = parseDiagnostics(p.run_diagnostics)
        const workerName = effectiveWorkerNameForCell(cell)
        const workerEntry = availableWorkers.value.find((worker) => worker.name === workerName)
        if (workerEntry?.backend === 'executor' || error.includes('Remote executor')) {
          cell.executorName = 'executor'
          if (isRemoteExecutorLikelyUnreachable(error)) {
            updateWorkerHealth(workerName, 'unavailable')
          } else if (workerEntry?.backend === 'executor') {
            updateWorkerHealth(workerName, 'healthy')
          }
        }
        cell.output = {
          contentType: 'json/object',
          error,
          traceback: p.traceback || undefined,
          tracebackFull: p.traceback_full || undefined,
        }
        cell.suggestInstall = p.suggest_install || undefined
        cell.installedPackage = undefined
        cell.suggestInstallLanguage =
          p.suggest_install_language === 'r'
            ? 'r'
            : p.suggest_install_language === 'python'
              ? 'python'
              : undefined
      }
    })

    wsInstance.onMessage('cell_test_status', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cell = cellMap.value.get(p.cell_id as CellId)
      if (cell) cell.testStatus = p.status as CellTestStatus
    })

    wsInstance.onMessage('cell_test_results', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cell = cellMap.value.get(p.cell_id as CellId)
      if (cell) cell.testResult = parseBackendTestResult(p)
    })

    wsInstance.onMessage('dag_update', (msg: WsMessage) => {
      const dagData = msg.payload as Record<string, any>
      if (dagData.edges) {
        applyBackendDag({
          edges: dagData.edges,
          leaves: dagData.leaves,
          roots: dagData.roots,
          topological_order: dagData.topological_order,
          variant_groups: dagData.variant_groups,
        })
      }
      // Authoritative defines/references/edges, sent after cell_source_update.
      if (dagData.cells && Array.isArray(dagData.cells)) {
        for (const sc of dagData.cells) {
          const cell = cellMap.value.get(sc.id as CellId)
          if (!cell) continue
          // Another tab's edit carries its text; unflushed typing here still wins.
          if (typeof sc.source === 'string' && sc.source !== cell.source) {
            const by = typeof sc.updated_by === 'string' ? sc.updated_by : null
            if (dirtyCells.has(cell.id) && by && presenceYou.value && by !== presenceYou.value) {
              holdForChoice(cell.id, by)
            } else if (dirtyCells.has(cell.id)) {
              const notice =
                'Another tab changed a cell you are editing; your edit here will replace that change.'
              if (!toasts.value.some((t) => t.message === notice)) pushToast(notice, 'info', 6000)
            } else {
              adoptBackendSource(cell, sc.source)
            }
          }
          if (Array.isArray(sc.defines)) cell.defines = sc.defines
          if (Array.isArray(sc.references)) cell.references = sc.references
          if (Array.isArray(sc.upstream_ids)) cell.upstreamIds = sc.upstream_ids
          if (Array.isArray(sc.downstream_ids)) cell.downstreamIds = sc.downstream_ids
          if (typeof sc.is_leaf === 'boolean') cell.isLeaf = sc.is_leaf
          // The only frame after an edit, so it must carry the new author.
          if (sc.created_by !== undefined) {
            cell.createdBy = typeof sc.created_by === 'string' ? sc.created_by : null
          }
          if (sc.updated_by !== undefined) {
            cell.updatedBy = typeof sc.updated_by === 'string' ? sc.updated_by : null
          }
          if (Array.isArray(sc.annotation_diagnostics)) {
            cell.annotationDiagnostics = parseDiagnostics(sc.annotation_diagnostics)
          }
          if (typeof sc.is_module_cell === 'boolean') {
            cell.isModuleCell = sc.is_module_cell
            cell.moduleExports = Array.isArray(sc.module_exports)
              ? sc.module_exports
                  .filter((e: any) => e && typeof e.name === 'string')
                  .map((e: any) => ({ name: String(e.name), kind: String(e.kind ?? '') }))
              : undefined
          }
          if (sc.variant_group !== undefined) {
            cell.variantGroup = typeof sc.variant_group === 'string' ? sc.variant_group : null
          }
          if (sc.variant_name !== undefined) {
            cell.variantName = typeof sc.variant_name === 'string' ? sc.variant_name : null
          }
          if (typeof sc.variant_active === 'boolean') {
            cell.variantActive = sc.variant_active
          }
          // An edit can add or remove ``@app hide``, which a live app view follows.
          if (sc.annotations) cell.annotations = parseBackendAnnotations(sc.annotations)
        }
      }
    })

    wsInstance.onMessage('cascade_prompt', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      const cellId = p.cell_id as CellId
      const planId = p.plan_id as string

      // Always auto-accept, by decision: running a cell means running it
      // against current inputs. A duration-based confirmation gate was
      // rejected; cost is rarely why someone wouldn't want a rerun.
      if (planId) {
        executeCascadeWebSocket(cellId, planId)
      }
    })

    wsInstance.onMessage('read_confirm_prompt', (msg: WsMessage) => {
      // Nothing started: the clicked cells go back to what they showed.
      for (const run of optimisticRuns.takeAll()) setCellStatus(run.cellId, run.status)
      pendingReadConfirm.value = msg.payload as ReadConfirmPromptPayload
    })

    wsInstance.onMessage('notebook_state', (msg: WsMessage) => {
      const state = msg.payload as Record<string, any>
      syncEnvironmentPayloadFromBackend(state)
      if ('worker' in state) {
        syncNotebookWorkerFromBackend(state.worker)
      }
      if ('workers' in state) {
        syncNotebookWorkersFromBackend(state.workers)
      }
      if ('timeout' in state) {
        syncNotebookTimeoutFromBackend(state.timeout)
      }
      if ('env' in state) {
        syncNotebookEnvFromBackend(state.env)
      }
      if ('mounts' in state) {
        syncNotebookMountsFromBackend(state.mounts)
      }
      if (state.cells && Array.isArray(state.cells)) {
        const localIds = new Set(notebook.cells.map((c) => c.id))
        const serverIds = new Set(state.cells.map((c: any) => c.id))
        const cellsAdded = state.cells.some((c: any) => !localIds.has(c.id))
        const cellsRemoved = notebook.cells.some((c) => !serverIds.has(c.id))

        if (cellsAdded || cellsRemoved) {
          // Cells were added or removed (e.g. by an agent). Unflushed typing survives.
          const previousCells = notebook.cells
          notebook.cells = state.cells.map(parseBackendCellPayload)
          keepUnsentSources(previousCells, notebook.cells, (id) => dirtyCells.has(id))
          notebook.cells.sort((a, b) => a.order - b.order)
        } else {
          syncCellsFromBackend(state.cells)
          // Here only: a REST response can be older than the chunks already shown.
          for (const serverCell of state.cells) {
            const cell = cellMap.value.get(serverCell.id)
            if (cell) syncConsole(cell, serverCell)
          }
        }
      }
      if (state.dag) {
        applyBackendDag(state.dag)
      }
    })

    wsInstance.onMessage('impact_preview', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      currentImpactPreview.value = {
        targetCellId: p.target_cell_id,
        upstream: (p.upstream || []).map((s: any) => ({
          cellId: s.cell_id,
          cellName: s.cell_name,
          skip: s.skip,
          reason: s.reason,
          estimatedMs: s.estimated_ms,
        })),
        downstream: (p.downstream || []).map((d: any) => ({
          cellId: d.cell_id,
          cellName: d.cell_name,
          currentStatus: d.current_status,
          newStatus: d.new_status,
        })),
        estimatedMs: p.estimated_ms || 0,
      }
    })

    wsInstance.onMessage('profiling_summary', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      profilingSummary.value = {
        totalExecutionMs: p.total_execution_ms || 0,
        cacheHits: p.cache_hits || 0,
        cacheMisses: p.cache_misses || 0,
        cacheSavingsMs: p.cache_savings_ms || 0,
        teamCacheSavingsMs: p.team_cache_savings_ms || 0,
        teamCacheHits: p.team_cache_hits || 0,
        teamContributors: p.team_contributors || [],
        teamPromotions: p.team_promotions || [],
        totalArtifactBytes: p.total_artifact_bytes || 0,
        cellProfiles: (p.cell_profiles || []).map((cp: any) => ({
          cellId: cp.cell_id,
          cellName: cellMap.value.get(cp.cell_id)?.annotations?.name ?? cp.cell_name,
          status: cp.status,
          durationMs: cp.duration_ms ?? null,
          cacheHit: cp.cache_hit,
          artifactUri: cp.artifact_uri,
          executionCount: cp.execution_count,
        })),
      }
    })

    wsInstance.onMessage('inspect_result', (msg: WsMessage) => {
      const p = msg.payload as InspectResultPayload
      const action = p.action
      const cellId = p.cell_id as CellId

      if (action === 'open') {
        if (inspectPendingOpens.value.has(cellId)) {
          const next = new Set(inspectPendingOpens.value)
          next.delete(cellId)
          inspectPendingOpens.value = next
        }
        if (!inspectOpenOrder.value.includes(cellId)) {
          inspectOpenOrder.value = [...inspectOpenOrder.value, cellId]
        }
        const ready = p.ok === true
        const nextReady = new Map(inspectReadyMap.value)
        nextReady.set(cellId, ready)
        inspectReadyMap.value = nextReady
        const nextHistory = new Map(inspectHistoryMap.value)
        const entries: InspectEntry[] = []
        if (!ready) {
          entries.push({
            expr: '(open)',
            error: p.error || p.result || 'Failed to open inspect session',
          })
        }
        nextHistory.set(cellId, entries)
        inspectHistoryMap.value = nextHistory
      } else if (action === 'eval') {
        const nextHistory = new Map(inspectHistoryMap.value)
        const entries = [...(nextHistory.get(cellId) ?? [])]
        entries.push({
          expr: p.expr || '',
          result: p.ok ? (p.result ?? undefined) : undefined,
          error: p.ok ? undefined : (p.error ?? undefined),
          type: p.type ?? undefined,
          stdout: p.stdout ?? undefined,
        })
        nextHistory.set(cellId, entries)
        inspectHistoryMap.value = nextHistory
      } else if (action === 'close') {
        inspectOpenOrder.value = inspectOpenOrder.value.filter((id) => id !== cellId)
        const nextReady = new Map(inspectReadyMap.value)
        nextReady.delete(cellId)
        inspectReadyMap.value = nextReady
        const nextHistory = new Map(inspectHistoryMap.value)
        nextHistory.delete(cellId)
        inspectHistoryMap.value = nextHistory
      }
    })

    function handleEnvironmentJobMessage(payload: Record<string, any>) {
      syncEnvironmentPayloadFromBackend(payload)
      if (payload.cells && Array.isArray(payload.cells)) {
        syncCellsFromBackend(payload.cells)
      }

      const job = parseEnvironmentOperation(payload.environment_job)
      if (!job) return

      if (job.status === 'running') {
        dependencyError.value = null
        environmentError.value = null
        environmentWarnings.value = []
        return
      }

      dependencyLoading.value = false
      environmentLoading.value = false

      if (job.status === 'completed') {
        setEnvironmentActionSummary({
          action: job.action,
          packageName: job.packageName,
          lockfileChanged: payload.lockfile_changed === true || job.lockfileChanged,
          staleCellCount:
            typeof payload.stale_cell_count === 'number'
              ? payload.stale_cell_count
              : job.staleCellCount,
        })
        dependencyError.value = null
        environmentError.value = null
        environmentWarnings.value = Array.isArray(payload.warnings)
          ? payload.warnings.filter(
              (warning: unknown): warning is string => typeof warning === 'string',
            )
          : []
        if (job.action === 'import') {
          environmentImportPreview.value = null
        }
        // The finished payload omits the package list; refetch it now.
        if (job.action === 'r_init' || job.action === 'r_add') {
          void fetchRPackagesAction()
        }
      } else {
        const message = job.error || 'Environment update failed'
        environmentWarnings.value = Array.isArray(payload.warnings)
          ? payload.warnings.filter(
              (warning: unknown): warning is string => typeof warning === 'string',
            )
          : []
        if (job.action === 'add' || job.action === 'remove') {
          dependencyError.value = message
        } else {
          environmentError.value = message
        }
      }
    }

    wsInstance.onMessage('environment_job_started', (msg: WsMessage) => {
      handleEnvironmentJobMessage(msg.payload as Record<string, any>)
    })

    wsInstance.onMessage('environment_job_progress', (msg: WsMessage) => {
      handleEnvironmentJobMessage(msg.payload as Record<string, any>)
    })

    wsInstance.onMessage('environment_job_finished', (msg: WsMessage) => {
      handleEnvironmentJobMessage(msg.payload as Record<string, any>)
    })

    wsInstance.onMessage('error', (msg: WsMessage) => {
      const p = msg.payload as Record<string, any>
      if (p.code === 'ENVIRONMENT_BUSY' && typeof p.error === 'string') {
        environmentError.value = p.error
      }
      if (p.code === 'cell_locked' && typeof p.cell_id === 'string') {
        holdForChoice(p.cell_id as CellId, typeof p.held_by === 'string' ? p.held_by : 'someone')
      }
      if (p.code === 'cell_busy' && typeof p.cell_id === 'string') {
        dirtyCells.refusedWhileRunning(p.cell_id)
      }
      restoreRefusedWidget(notebook.cells, p)
      const refusedRun = optimisticRuns.refused(p)
      if (refusedRun) setCellStatus(refusedRun.cellId, refusedRun.status)
      // A refused run or edit says why, once, rather than doing nothing.
      const refused =
        refusalNotice(p) ??
        ((p.code === 'notebook_busy' || p.code === 'widget_not_applied') &&
        typeof p.error === 'string'
          ? p.error
          : null)
      if (refused && !toasts.value.some((t) => t.message === refused)) {
        pushToast(refused, 'error', 6000)
      }
    })

    wsInstance.onMessage('presence', (msg: WsMessage) => {
      const p = msg.payload as PresencePayload
      presence.value = p.principals
      presenceYou.value = p.you
    })

    wsInstance.onMessage('session_closed', (msg: WsMessage) => {
      const closed = msg.payload as SessionClosedPayload
      connected.value = false
      if (closed.reason === 'shutdown') {
        // Keep retrying: once the server is back the session is found gone and
        // the page reopens the notebook, unsent typing included.
        pushToast(`${closed.message} The notebook reopens when it is back.`, 'info', 10000)
        return
      }
      sessionClosed.value = closed
      // The session is gone, so reconnecting would only be refused.
      wsInstance?.disconnect()
    })

    wsInstance.onSessionGone(() => {
      socketError.value = null // nothing is retrying now: the page offers to reopen
      connected.value = false
      sessionGone.value = true
    })

    // Each step's own cell_status already shows a cascade here; this frame is
    // for viewers without per-cell state (the terminal viewer's banner).
    wsInstance.onMessage('cascade_progress', () => {})
    // MCP tool actions and agent notes; the terminal viewer's Agent tab shows them.
    wsInstance.onMessage('agent_note', () => {})

    wsInstance.connect()
  }
}

async function waitForWebSocket(timeoutMs: number = 5000): Promise<void> {
  if (wsInstance && wsInstance.connected()) return
  if (wsInstance) {
    await wsInstance.waitForConnection(timeoutMs)
  }
}

/** Try the live channel again now rather than at its next backoff step. */
function retryConnection(): void {
  wsInstance?.retryNow()
}

function cleanupWebSocket() {
  socketError.value = null
  sessionClosed.value = null
  sessionGone.value = false
  stopConnectedWatch?.()
  stopConnectedWatch = null
  if (wsInstance) {
    wsInstance.cleanup()
    wsInstance = null
  }
}

// Sweep groups only (group -> cellId): every member is active, so this picks
// whose source fills the collapsed editor slot. Session-only.
const variantDisplaySelection = ref<Record<string, string>>({})

function variantDisplayCellId(group: VariantGroup): string {
  // Fall back when the remembered cell is no longer a member: NotebookPage's
  // sweep filter keeps only the matching cell, so a dead id hides the group.
  const remembered = variantDisplaySelection.value[group.group]
  if (remembered && group.members.some((m) => m.cellId === remembered)) {
    return remembered
  }
  return group.activeCellId
}

function selectVariantDisplay(group: string, cellId: string): void {
  variantDisplaySelection.value = { ...variantDisplaySelection.value, [group]: cellId }
}

function setVariantActive(group: string, name: string): void {
  if (!wsInstance) return
  wsInstance.setVariantActive(group, name)
}

function addVariant(group: string): void {
  if (!wsInstance) return
  wsInstance.addVariant(group)
}

function updateWidgetValues(cellId: CellId, values: Record<string, unknown>): void {
  if (!wsInstance) return
  // Optimistic; the backend broadcasts downstream staleness.
  const cell = notebook.cells.find((c) => c.id === cellId)
  if (cell?.widget) {
    cell.widget = { ...cell.widget, values: { ...cell.widget.values, ...values } }
  }
  wsInstance.sendWidgetUpdate(cellId, values)
}

/** Run a cell; with `init`, as a branch from that checkpoint's release. */
async function executeCellWebSocket(cellId: CellId, init?: string) {
  if (runWaitsForChoice(cellId)) return
  if (environmentMutationActive.value) {
    environmentError.value =
      environmentOperation.value?.error ||
      'Environment update in progress. Running cells is disabled until it finishes.'
    return
  }
  if (!wsInstance) {
    console.warn('[notebook] No WebSocket instance, cannot execute cell:', cellId)
    return
  }
  if (!wsInstance.connected()) {
    try {
      await wsInstance.waitForConnection(5000)
    } catch {
      console.warn('[notebook] WebSocket not connected, cannot execute cell:', cellId)
      return
    }
  }
  // A branch brings its upstreams up to date without a cascade prompt, so their
  // unsent edits go first too.
  if (init) flushDirtyCells()
  else flushCellSource(cellId)

  const cell = cellMap.value.get(cellId)
  if (cell?.loopProgress) {
    cell.loopProgress = undefined
  }
  if (cell) {
    cell.streamBuffer = undefined
    cell.streamAttempt = undefined
  }

  showRunStarted(cellId)
  wsInstance.executeCell(cellId, init)
}

async function executeNotebookRunAllWebSocket() {
  if (environmentMutationActive.value) {
    environmentError.value =
      environmentOperation.value?.error ||
      'Environment update in progress. Running cells is disabled until it finishes.'
    return
  }
  if (!wsInstance) {
    console.warn('[notebook] No WebSocket instance, cannot run all cells')
    return
  }
  if (!wsInstance.connected()) {
    try {
      await wsInstance.waitForConnection(5000)
    } catch {
      console.warn('[notebook] WebSocket not connected, cannot run all cells')
      return
    }
  }
  // Otherwise run-all sends the stale debounced copy of a just-edited cell.
  flushDirtyCells()
  wsInstance.executeNotebookRunAll()
}

function executeCascadeWebSocket(cellId: CellId, planId: string) {
  if (wsInstance && wsInstance.connected()) {
    wsInstance.executeCascade(cellId, planId)
  }
}

async function executeForceWebSocket(cellId: CellId) {
  if (runWaitsForChoice(cellId)) return
  if (environmentMutationActive.value) {
    environmentError.value =
      environmentOperation.value?.error ||
      'Environment update in progress. Running cells is disabled until it finishes.'
    return
  }
  if (!wsInstance) {
    console.warn('[notebook] No WebSocket instance, cannot force cell:', cellId)
    return
  }
  if (!wsInstance.connected()) {
    try {
      await wsInstance.waitForConnection(5000)
    } catch {
      console.warn('[notebook] WebSocket not connected, cannot force cell:', cellId)
      return
    }
  }
  // "Run this only" uses upstream artifacts as they are; don't flush upstreams.
  flushCellSource(cellId)
  showRunStarted(cellId)
  wsInstance.executeForce(cellId)
}

async function executeRerunWebSocket(cellId: CellId) {
  if (runWaitsForChoice(cellId)) return
  if (environmentMutationActive.value) {
    environmentError.value =
      environmentOperation.value?.error ||
      'Environment update in progress. Running cells is disabled until it finishes.'
    return
  }
  if (!wsInstance) {
    console.warn('[notebook] No WebSocket instance, cannot rerun cell:', cellId)
    return
  }
  if (!wsInstance.connected()) {
    try {
      await wsInstance.waitForConnection(5000)
    } catch {
      console.warn('[notebook] WebSocket not connected, cannot rerun cell:', cellId)
      return
    }
  }
  // All of them: a dirty upstream would look ready to the cascade planner.
  flushDirtyCells()
  const cell = cellMap.value.get(cellId)
  if (cell?.loopProgress) {
    cell.loopProgress = undefined
  }
  if (cell) {
    cell.streamBuffer = undefined
    cell.streamAttempt = undefined
  }
  showRunStarted(cellId)
  wsInstance.executeRerun(cellId)
}

async function executeNotebookRerunAllWebSocket() {
  if (environmentMutationActive.value) {
    environmentError.value =
      environmentOperation.value?.error ||
      'Environment update in progress. Running cells is disabled until it finishes.'
    return
  }
  if (!wsInstance) {
    console.warn('[notebook] No WebSocket instance, cannot rerun all cells')
    return
  }
  if (!wsInstance.connected()) {
    try {
      await wsInstance.waitForConnection(5000)
    } catch {
      console.warn('[notebook] WebSocket not connected, cannot rerun all cells')
      return
    }
  }
  // Otherwise rerun-all sends the stale debounced copy of a just-edited cell.
  flushDirtyCells()
  wsInstance.executeNotebookRerunAll()
}

/** A cell's stored checkpoints by run, newest first; none before a session is open. */
async function listCellCheckpoints(cellId: CellId): Promise<CheckpointRunInfo[]> {
  const sid = sessionId()
  return sid ? useStrata().listCellCheckpoints(sid, cellId) : []
}

function cancelCellWebSocket(cellId: CellId) {
  if (wsInstance && wsInstance.connected()) {
    wsInstance.cancelCell(cellId)
  }
}

async function fetchDependencies() {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  try {
    const data = await strata.listDependencies(sid)
    syncEnvironmentPayloadFromBackend(data)
    dependencyError.value = null
  } catch (err) {
    console.error('Failed to fetch dependencies:', err)
    dependencyError.value = err instanceof Error ? err.message : 'Failed to fetch dependencies'
  }
}

async function fetchEnvironment() {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  environmentLoading.value = true
  try {
    const data = await strata.getEnvironmentStatus(sid)
    syncEnvironmentPayloadFromBackend(data)
    environmentError.value = null
    environmentWarnings.value = []
  } catch (err) {
    console.error('Failed to fetch environment:', err)
    environmentError.value = err instanceof Error ? err.message : 'Failed to load environment'
  } finally {
    environmentLoading.value = false
  }
}

async function fetchWorkers(forceRefresh = false, retriesLeft = WORKER_FETCH_RETRIES) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  workerHealthLoading.value = true
  try {
    const data = await strata.listWorkers(sid, forceRefresh)
    if (data.workers && Array.isArray(data.workers)) {
      syncWorkerCatalogFromBackend(data.workers)
    }
    if ('definitions_editable' in data) {
      syncWorkerDefinitionsEditableFromBackend(data.definitions_editable)
    }
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    if (data.definitions_editable === false) {
      await fetchServerWorkerRegistry(forceRefresh)
    } else {
      clearServerWorkerRegistryState()
    }
  } catch (err) {
    console.error('Failed to fetch workers:', err)
    if (retriesLeft > 0) {
      // Nothing else re-requests this; without a retry one transient failure
      // leaves the mode unknown until a reload.
      workerHealthLoading.value = false
      await new Promise((resolve) => setTimeout(resolve, WORKER_FETCH_RETRY_MS))
      return fetchWorkers(forceRefresh, retriesLeft - 1)
    }
  } finally {
    workerHealthLoading.value = false
  }
}

async function ensureWorkersLoaded(forceRefresh = false) {
  if (!forceRefresh && (workerCatalogLoaded.value || workerHealthLoading.value)) {
    return
  }
  await fetchWorkers(forceRefresh)
}

async function fetchServerWorkerRegistry(forceRefresh = false) {
  const strata = useStrata()
  serverWorkerRegistryLoading.value = true
  try {
    const data = await strata.listAdminNotebookWorkers(forceRefresh)
    syncServerManagedWorkersFromBackend(data.configured_workers)
    serverWorkerRegistryAvailable.value = true
    serverWorkerRegistryError.value = null
  } catch (err) {
    serverManagedWorkers.value = []
    serverWorkerRegistryAvailable.value = false
    serverWorkerRegistryError.value = null
    console.debug('Admin notebook worker registry unavailable:', err)
  } finally {
    serverWorkerRegistryLoading.value = false
  }
}

function setServerWorkerActionLoading(workerName: string, loading: boolean) {
  if (loading) {
    serverWorkerActionLoading.value = {
      ...serverWorkerActionLoading.value,
      [workerName]: true,
    }
    return
  }

  const nextLoading = { ...serverWorkerActionLoading.value }
  delete nextLoading[workerName]
  serverWorkerActionLoading.value = nextLoading
}

function isServerWorkerActionLoading(workerName: string): boolean {
  return serverWorkerActionLoading.value[workerName] === true
}

async function updatePythonVersionAction(
  newVersion: string,
): Promise<{ accepted: boolean; error?: string }> {
  const sid = sessionId()
  if (!sid) return { accepted: false, error: 'No active session' }
  const strata = useStrata()
  try {
    const data = await strata.updateNotebookPythonVersion(sid, newVersion)
    // Progress arrives over the environment-job WS frames.
    return { accepted: data.accepted }
  } catch (err: any) {
    return { accepted: false, error: err?.message || 'Failed to update Python version' }
  }
}

async function addDependencyAction(typed: string) {
  const sid = sessionId()
  if (!sid) return
  let packages: string[]
  try {
    packages = packageNames(typed)
  } catch (err: any) {
    dependencyError.value = err.message
    return
  }
  dependencyLoading.value = true
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentImportPreview.value = null
  const pkg = packages.join(' ')
  beginEnvironmentOperation('add', `uv add ${pkg}`, pkg)
  const strata = useStrata()
  try {
    const data = await strata.addDependency(sid, packages)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
  } catch (err: any) {
    dependencyLoading.value = false
    dependencyError.value = err.message || 'Failed to add dependency'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'add',
      'failed',
      extractOperationLogPayload(err?.payload),
      `uv add ${pkg}`,
    )
  }
}

async function initRenvAction() {
  const sid = sessionId()
  if (!sid) return
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentImportPreview.value = null
  const command = "Rscript -e 'renv::init(bare = TRUE)'"
  beginEnvironmentOperation('r_init' as any, command, null)
  const strata = useStrata()
  try {
    const data = await strata.initRenv(sid)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
    // No eager package fetch: the job is still running.
    // ``handleEnvironmentJobMessage`` refetches when it finishes.
  } catch (err: any) {
    dependencyError.value = err.message || 'Failed to initialise renv'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'r_init' as any,
      'failed',
      extractOperationLogPayload(err?.payload),
      command,
    )
  }
}

async function addRPackageAction(pkg: string) {
  const sid = sessionId()
  if (!sid) return
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentImportPreview.value = null
  const command = `Rscript -e 'renv::install("${pkg}"); renv::snapshot(type = "all", prompt = FALSE)'`
  beginEnvironmentOperation('r_add' as any, command, pkg)
  const strata = useStrata()
  try {
    const data = await strata.addRPackage(sid, pkg)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
    // The package list refreshes on ``environment_job_finished``.
  } catch (err: any) {
    dependencyError.value = err.message || `Failed to install R package ${pkg}`
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'r_add' as any,
      'failed',
      extractOperationLogPayload(err?.payload),
      command,
    )
  }
}

async function removeDependencyAction(pkg: string) {
  const sid = sessionId()
  if (!sid) return
  dependencyLoading.value = true
  dependencyError.value = null
  environmentError.value = null
  environmentWarnings.value = []
  environmentImportPreview.value = null
  beginEnvironmentOperation('remove', `uv remove ${pkg}`, pkg)
  const strata = useStrata()
  try {
    const data = await strata.removeDependency(sid, pkg)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
  } catch (err: any) {
    dependencyLoading.value = false
    dependencyError.value = err.message || 'Failed to remove dependency'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'remove',
      'failed',
      extractOperationLogPayload(err?.payload),
      `uv remove ${pkg}`,
    )
  }
}

async function syncEnvironmentAction() {
  const sid = sessionId()
  if (!sid) return
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  environmentImportPreview.value = null
  beginEnvironmentOperation('sync', 'uv sync')
  const strata = useStrata()
  try {
    const data = await strata.syncEnvironment(sid)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
  } catch (err: any) {
    environmentError.value = err.message || 'Failed to sync environment'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'sync',
      'failed',
      extractOperationLogPayload(err?.payload),
      'uv sync',
    )
  }
}

async function exportRequirementsAction(): Promise<string> {
  const sid = sessionId()
  if (!sid) return ''
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  const strata = useStrata()
  try {
    return await strata.exportRequirements(sid)
  } catch (err: any) {
    environmentError.value = err.message || 'Failed to export requirements.txt'
    return ''
  } finally {
    environmentLoading.value = false
  }
}

async function previewRequirementsImportAction(requirements: string) {
  const sid = sessionId()
  if (!sid) return
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  const strata = useStrata()
  try {
    const data = await strata.previewRequirementsImport(sid, requirements)
    syncEnvironmentPayloadFromBackend(data)
    environmentWarnings.value = Array.isArray(data.warnings)
      ? data.warnings.filter((warning: unknown): warning is string => typeof warning === 'string')
      : []
    environmentImportPreview.value = {
      kind: 'requirements',
      previewDependencies: Array.isArray(data.preview_dependencies)
        ? data.preview_dependencies.map((dep: any) => parseDependencyInfo(dep))
        : [],
      normalizedRequirements: Array.isArray(data.normalized_requirements)
        ? data.normalized_requirements.filter(
            (entry: unknown): entry is string => typeof entry === 'string',
          )
        : [],
      importedCount: Number(data.imported_count ?? 0),
      warnings: environmentWarnings.value,
      additions: Array.isArray(data.additions)
        ? data.additions.map((dep: any) => parseDependencyInfo(dep))
        : [],
      removals: Array.isArray(data.removals)
        ? data.removals.map((dep: any) => parseDependencyInfo(dep))
        : [],
      unchanged: Array.isArray(data.unchanged)
        ? data.unchanged.map((dep: any) => parseDependencyInfo(dep))
        : [],
    }
  } catch (err: any) {
    environmentImportPreview.value = null
    environmentError.value = err.message || 'Failed to preview requirements.txt import'
  } finally {
    environmentLoading.value = false
  }
}

async function importRequirementsAction(requirements: string) {
  const sid = sessionId()
  if (!sid) return
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  beginEnvironmentOperation('import', 'uv sync')
  const strata = useStrata()
  try {
    const data = await strata.importRequirements(sid, requirements)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
  } catch (err: any) {
    environmentError.value = err.message || 'Failed to import requirements.txt'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'import',
      'failed',
      extractOperationLogPayload(err?.payload),
      'uv sync',
    )
  }
}

async function importEnvironmentYamlAction(environmentYaml: string) {
  const sid = sessionId()
  if (!sid) return
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  beginEnvironmentOperation('import', 'uv sync')
  const strata = useStrata()
  try {
    const data = await strata.importEnvironmentYaml(sid, environmentYaml)
    syncEnvironmentPayloadFromBackend(data)
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
  } catch (err: any) {
    environmentError.value = err.message || 'Failed to import environment.yaml'
    syncEnvironmentPayloadFromBackend(err?.payload)
    finishEnvironmentOperation(
      'import',
      'failed',
      extractOperationLogPayload(err?.payload),
      'uv sync',
    )
  }
}

async function previewEnvironmentYamlImportAction(environmentYaml: string) {
  const sid = sessionId()
  if (!sid) return
  environmentLoading.value = true
  environmentError.value = null
  environmentWarnings.value = []
  const strata = useStrata()
  try {
    const data = await strata.previewEnvironmentYamlImport(sid, environmentYaml)
    syncEnvironmentPayloadFromBackend(data)
    environmentWarnings.value = Array.isArray(data.warnings)
      ? data.warnings.filter((warning: unknown): warning is string => typeof warning === 'string')
      : []
    environmentImportPreview.value = {
      kind: 'environment_yaml',
      previewDependencies: Array.isArray(data.preview_dependencies)
        ? data.preview_dependencies.map((dep: any) => parseDependencyInfo(dep))
        : [],
      normalizedRequirements: Array.isArray(data.normalized_requirements)
        ? data.normalized_requirements.filter(
            (entry: unknown): entry is string => typeof entry === 'string',
          )
        : [],
      importedCount: Number(data.imported_count ?? 0),
      warnings: environmentWarnings.value,
      additions: Array.isArray(data.additions)
        ? data.additions.map((dep: any) => parseDependencyInfo(dep))
        : [],
      removals: Array.isArray(data.removals)
        ? data.removals.map((dep: any) => parseDependencyInfo(dep))
        : [],
      unchanged: Array.isArray(data.unchanged)
        ? data.unchanged.map((dep: any) => parseDependencyInfo(dep))
        : [],
    }
  } catch (err: any) {
    environmentImportPreview.value = null
    environmentError.value = err.message || 'Failed to preview environment.yaml import'
  } finally {
    environmentLoading.value = false
  }
}

function clearEnvironmentImportPreview() {
  environmentImportPreview.value = null
}

async function updateNotebookMountsAction(mounts: MountSpec[]) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.updateNotebookMounts(sid, mounts)
  if (data.mounts) {
    syncNotebookMountsFromBackend(data.mounts)
  }
  if (data.cells && Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
}

async function updateNotebookConnectionsAction(connections: ConnectionSpec[]) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.updateNotebookConnections(sid, connections)
  notebook.connections = Array.isArray(data.connections) ? data.connections : []
}

async function updateNotebookCatalogsAction(catalogs: Record<string, Record<string, unknown>>) {
  const sid = sessionId()
  // Thrown, not returned: the panel keeps the edits and says so.
  if (!sid) throw new Error('Not connected to a notebook session')
  const strata = useStrata()
  const data = await strata.updateNotebookCatalogs(sid, catalogs)
  notebook.catalogs = parseCatalogs(data.catalogs)
  // A catalog moved under a cell's connection can change what the cell reads.
  if (Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
}

async function updateNotebookAiAction(settings: AiSettingsRequest) {
  const sid = sessionId()
  // Thrown, not returned: the panel keeps the edits and says so.
  if (!sid) throw new Error('Not connected to a notebook session')
  const strata = useStrata()
  const data = await strata.updateNotebookAi(sid, settings)
  notebook.ai = parseAiSettings(data.ai)
  // A prompt cell keyed on the old provider or model is stale now.
  if (Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
}

async function getConnectionSchemaAction(name: string) {
  const sid = sessionId()
  if (!sid) {
    throw new Error("Notebook session isn't open yet")
  }
  const strata = useStrata()
  return strata.getConnectionSchema(sid, name)
}

async function updateNotebookWorkerAction(worker: string | null) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  notebookWorkerError.value = null
  try {
    const data = await strata.updateNotebookWorker(sid, worker)
    if ('worker' in data) {
      syncNotebookWorkerFromBackend(data.worker)
    }
    if (data.cells && Array.isArray(data.cells)) {
      syncCellsFromBackend(data.cells)
    }
    if (data.workers && Array.isArray(data.workers)) {
      syncWorkerCatalogFromBackend(data.workers)
      syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    } else {
      fetchWorkers()
    }
    if ('definitions_editable' in data) {
      syncWorkerDefinitionsEditableFromBackend(data.definitions_editable)
    }
  } catch (err: any) {
    notebookWorkerError.value = err.message || 'Failed to update notebook worker'
  }
}

async function updateNotebookWorkersAction(workers: EditableWorkerSpec[]) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  workerRegistryError.value = null
  const payload = workers
    .map((worker) => ({
      name: worker.name.trim(),
      backend: worker.backend,
      runtime_id: worker.runtimeId || null,
      config: worker.config || {},
    }))
    .filter((worker) => worker.name)
  try {
    const data = await strata.updateWorkers(sid, payload)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncNotebookWorkersFromBackend(data.configured_workers)
    }
    if (data.workers && Array.isArray(data.workers)) {
      syncWorkerCatalogFromBackend(data.workers)
      syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    }
    if ('definitions_editable' in data) {
      syncWorkerDefinitionsEditableFromBackend(data.definitions_editable)
    }
  } catch (err: any) {
    workerRegistryError.value = err.message || 'Failed to update worker registry'
  }
}

async function updateServerWorkerRegistryAction(workers: EditableWorkerSpec[]) {
  const strata = useStrata()
  serverWorkerRegistryError.value = null
  const payload = workers
    .map((worker) => ({
      name: worker.name.trim(),
      backend: worker.backend,
      runtime_id: worker.runtimeId || null,
      config: worker.config || {},
      enabled: worker.enabled !== false,
    }))
    .filter((worker) => worker.name)
  try {
    const data = await strata.updateAdminNotebookWorkers(payload)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncServerManagedWorkersFromBackend(data.configured_workers)
    }
    serverWorkerRegistryAvailable.value = true
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    await fetchWorkers(true)
  } catch (err: any) {
    serverWorkerRegistryError.value = err.message || 'Failed to update server worker registry'
  }
}

function serializeEditableWorker(worker: EditableWorkerSpec) {
  return {
    name: worker.name.trim(),
    backend: worker.backend,
    runtime_id: worker.runtimeId || null,
    config: worker.config || {},
    enabled: worker.enabled !== false,
  }
}

async function saveServerWorkerAction(worker: EditableWorkerSpec, originalName: string | null) {
  const strata = useStrata()
  const payload = serializeEditableWorker(worker)
  if (!payload.name) {
    serverWorkerRegistryError.value = 'Worker name is required'
    return
  }

  serverWorkerRegistryError.value = null
  serverWorkerRegistryLoading.value = true
  try {
    const data = originalName
      ? await strata.replaceAdminNotebookWorker(originalName, payload)
      : await strata.createAdminNotebookWorker(payload)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncServerManagedWorkersFromBackend(data.configured_workers)
    }
    serverWorkerRegistryAvailable.value = true
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    await fetchWorkers(true)
  } catch (err: any) {
    serverWorkerRegistryError.value =
      err.message ||
      (originalName
        ? `Failed to update worker "${originalName}"`
        : `Failed to create worker "${payload.name}"`)
  } finally {
    serverWorkerRegistryLoading.value = false
  }
}

async function deleteServerWorkerAction(workerName: string) {
  const strata = useStrata()
  serverWorkerRegistryError.value = null
  serverWorkerRegistryLoading.value = true
  try {
    const data = await strata.deleteAdminNotebookWorker(workerName)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncServerManagedWorkersFromBackend(data.configured_workers)
    }
    serverWorkerRegistryAvailable.value = true
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    await fetchWorkers(true)
  } catch (err: any) {
    serverWorkerRegistryError.value = err.message || `Failed to delete worker "${workerName}"`
  } finally {
    serverWorkerRegistryLoading.value = false
  }
}

async function updateServerWorkerEnabledAction(workerName: string, enabled: boolean) {
  const strata = useStrata()
  serverWorkerRegistryError.value = null
  setServerWorkerActionLoading(workerName, true)
  try {
    const data = await strata.patchAdminNotebookWorker(workerName, enabled)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncServerManagedWorkersFromBackend(data.configured_workers)
    }
    serverWorkerRegistryAvailable.value = true
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    await fetchWorkers(true)
  } catch (err: any) {
    serverWorkerRegistryError.value = err.message || `Failed to update worker "${workerName}"`
  } finally {
    setServerWorkerActionLoading(workerName, false)
  }
}

async function refreshServerWorkerAction(workerName: string) {
  const strata = useStrata()
  serverWorkerRegistryError.value = null
  setServerWorkerActionLoading(workerName, true)
  try {
    const data = await strata.refreshAdminNotebookWorker(workerName)
    if (data.configured_workers && Array.isArray(data.configured_workers)) {
      syncServerManagedWorkersFromBackend(data.configured_workers)
    }
    serverWorkerRegistryAvailable.value = true
    syncWorkerHealthCheckedAtFromBackend(data.health_checked_at)
    await fetchWorkers(true)
  } catch (err: any) {
    serverWorkerRegistryError.value = err.message || `Failed to refresh worker "${workerName}"`
  } finally {
    setServerWorkerActionLoading(workerName, false)
  }
}

async function updateNotebookTimeoutAction(timeout: number | null) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.updateNotebookTimeout(sid, timeout)
  if ('timeout' in data) {
    syncNotebookTimeoutFromBackend(data.timeout)
  }
  if (data.cells && Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
}

async function updateNotebookEnvAction(env: Record<string, string>) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.updateNotebookEnv(sid, env)
  if ('env' in data) {
    syncNotebookEnvFromBackend(data.env)
  }
  applyEnvSources(data)
  if (data.cells && Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
}

async function refreshSecretManagerAction() {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.refreshNotebookSecretManager(sid)
  if ('env' in data) {
    syncNotebookEnvFromBackend(data.env)
  }
  applyEnvSources(data)
  if (data.cells && Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
  return data
}

async function updateNotebookSecretManagerConfigAction(
  config: Record<string, string | null | undefined>,
) {
  const sid = sessionId()
  if (!sid) return
  const strata = useStrata()
  const data = await strata.updateNotebookSecretManagerConfig(sid, config)
  if ('env' in data) {
    syncNotebookEnvFromBackend(data.env)
  }
  applyEnvSources(data)
  if (data.cells && Array.isArray(data.cells)) {
    syncCellsFromBackend(data.cells)
  }
  return data
}

function updateSourceWebSocket(cellId: CellId, source: string): boolean {
  return wsInstance ? wsInstance.updateCellSource(cellId, source) : false
}

/** Overwrite a cell someone else changed moments ago with this tab's source. */
function takeOverCell(cellId: CellId) {
  const cell = cellMap.value.get(cellId)
  if (!cell || !wsInstance || !wsInstance.connected()) return
  if (!wsInstance.updateCellSource(cellId, cell.source, true)) return
  dirtyCells.settled(cellId)
  delete cellLocks.value[cellId]
}

/** Drop this tab's edit of a cell someone else changed, for the server's text. */
function useTheirCell(cellId: CellId) {
  if (!wsInstance || !wsInstance.connected()) return
  dirtyCells.settled(cellId)
  delete cellLocks.value[cellId]
  wsInstance.requestSync()
}

function holdForChoice(cellId: CellId, by: string) {
  dirtyCells.holdForChoice(cellId)
  cellLocks.value[cellId] = by
}

/** Whether a run must wait: the server would run the other person's text, not the one shown. */
function runWaitsForChoice(cellId: CellId): boolean {
  if (!cellLocks.value[cellId]) return false
  pushToast('Someone else changed this cell. Choose whose version to keep, then run it.', 'info')
  return true
}

function focusCellPresence(cellId: CellId | null) {
  if (wsInstance && wsInstance.connected()) {
    wsInstance.focusCell(cellId)
  }
}

function othersOnCell(cellId: CellId): string[] {
  return othersOnCellIn(presence.value, cellId, presenceYou.value)
}

function requestImpactPreview(cellId: CellId) {
  if (wsInstance && wsInstance.connected()) {
    wsInstance.send('impact_preview_request', { cell_id: cellId })
  }
}

function clearImpactPreview() {
  currentImpactPreview.value = null
}

function requestProfilingSummary() {
  if (wsInstance && wsInstance.connected()) {
    wsInstance.send('profiling_request', {})
  }
}

// The server sends the summary only on request: refresh it after runs, once per
// burst of outputs, and only once the panel has asked for it.
let profilingRefreshTimer: ReturnType<typeof setTimeout> | null = null
function scheduleProfilingRefresh() {
  if (profilingSummary.value === null) return
  if (profilingRefreshTimer) clearTimeout(profilingRefreshTimer)
  profilingRefreshTimer = setTimeout(() => {
    profilingRefreshTimer = null
    requestProfilingSummary()
  }, 500)
}

function openInspect(cellId: CellId) {
  if (!wsInstance || !wsInstance.connected()) return
  // Toggling closed is CellEditor's job.
  if (inspectOpenOrder.value.includes(cellId)) return
  if (inspectPendingOpens.value.has(cellId)) return
  if (inspectActiveCount() >= maxInspectPanels.value) {
    // At the cap: confirmInspectSwap() does the swap once the user agrees.
    // Prefer evicting a visible panel over a pending open.
    const evictCellId = inspectOpenOrder.value[0] ?? Array.from(inspectPendingOpens.value)[0]
    if (!evictCellId) return
    pendingInspectRequest.value = { newCellId: cellId, evictCellId }
    return
  }
  inspectPendingOpens.value = new Set([...inspectPendingOpens.value, cellId])
  wsInstance.inspectOpen(cellId)
}

function confirmInspectSwap() {
  const req = pendingInspectRequest.value
  if (!req || !wsInstance || !wsInstance.connected()) {
    pendingInspectRequest.value = null
    return
  }
  wsInstance.inspectClose(req.evictCellId)
  inspectPendingOpens.value = new Set([...inspectPendingOpens.value, req.newCellId])
  wsInstance.inspectOpen(req.newCellId)
  pendingInspectRequest.value = null
}

function confirmReads() {
  const prompt = pendingReadConfirm.value
  pendingReadConfirm.value = null
  if (prompt && wsInstance && wsInstance.connected()) {
    for (const cell of prompt.cells) showRunStarted(cell.cell_id as CellId)
    wsInstance.confirmReads(prompt.prompt_id)
  }
}

function cancelReads() {
  pendingReadConfirm.value = null
}

function cancelInspectSwap() {
  pendingInspectRequest.value = null
}

function evalInspect(cellId: CellId, expr: string) {
  if (wsInstance && wsInstance.connected() && inspectOpenOrder.value.includes(cellId)) {
    wsInstance.inspectEval(cellId, expr)
  }
}

function closeInspect(cellId: CellId) {
  if (wsInstance && wsInstance.connected() && inspectOpenOrder.value.includes(cellId)) {
    wsInstance.inspectClose(cellId)
  }
}

// --- Public API ------------------------------------------------------------

export function useNotebook() {
  return {
    notebook,
    orderedCells,
    dagEdges,
    cellMap,
    connected,
    connectError,
    socketError,
    retryConnection,
    sessionClosed,
    sessionGone,
    notebookPath,
    hasUnsentEdits: () => dirtyCells.pending,
    // Lifecycle
    boot,
    openNotebook,
    // Registry / dashboard
    registryArtifactsByCell,
    registryNames,
    registryLocalReaders,
    registryPending,
    registryAudit,
    registryLoading,
    registryError,
    toasts,
    pushToast,
    dismissToast,
    refreshRegistryAction,
    fetchRegistryAuditAction,
    setAliasAction,
    promoteToTeamAction,
    teamStoreConfigured,
    workersPanelShown,
    readOnly,
    approvePendingAction,
    rejectPendingAction,
    fetchLineageAction,
    lineageOpen,
    lineageTitle,
    lineageRows,
    lineageLoading,
    lineageError,
    openLineageAction,
    closeLineage,
    openBySessionId,
    updateNotebookNameAction,
    deleteNotebookAction,
    // Cell operations (always backend-backed)
    addCell,
    removeCell,
    updateSource,
    flushDirtyCells,
    flushCellSource,
    takeOverCell,
    useTheirCell,
    personName: (identity: string) => nameOf(peopleNames.value, identity),
    focusCellPresence,
    othersOnCell,
    cellLocks,
    setCellStatus,
    setCellOutput,
    moveCell,
    duplicateCell,
    // WebSocket
    cleanupWebSocket,
    executeCellWebSocket,
    listCellCheckpoints,
    executeNotebookRunAllWebSocket,
    executeCascadeWebSocket,
    executeForceWebSocket,
    executeRerunWebSocket,
    executeNotebookRerunAllWebSocket,
    cancelCellWebSocket,
    updateSourceWebSocket,
    setVariantActive,
    updateWidgetValues,
    setViewerMode,
    setFramed,
    selectVariantDisplay,
    variantDisplayCellId,
    addVariant,
    // Impact preview, profiling
    currentImpactPreview,
    profilingSummary,
    requestImpactPreview,
    clearImpactPreview,
    requestProfilingSummary,
    // Inspect REPL
    inspectCellId,
    inspectReady,
    inspectHistory,
    inspectOpenOrder,
    isInspecting,
    inspectReadyFor,
    inspectHistoryFor,
    maxInspectPanels,
    setMaxInspectPanels,
    pendingInspectRequest,
    confirmInspectSwap,
    pendingReadConfirm,
    confirmReads,
    cancelReads,
    cancelInspectSwap,
    openInspect,
    evalInspect,
    closeInspect,
    // Cell unit tests
    isTesting,
    toggleTests,
    closeTests,
    updateTestSource,
    runCellTests,
    // Environment / Dependencies
    dependencies,
    dependencyLoading,
    dependencyError,
    resolvedDependencies,
    environmentLoading,
    environmentError,
    environmentWarnings,
    environmentLastAction,
    environmentOperation,
    environmentJobHistory,
    environmentMutationActive,
    environmentImportPreview,
    availableWorkers,
    workerDefinitionsEditable,
    workerModeKnown,
    serviceMode,
    registryEnabled,
    workerHealthLoading,
    workerHealthCheckedAt,
    notebookWorkerError,
    workerRegistryError,
    serverManagedWorkers,
    serverWorkerRegistryAvailable,
    serverWorkerRegistryLoading,
    isServerWorkerActionLoading,
    serverWorkerRegistryError,
    fetchWorkers,
    ensureWorkersLoaded,
    fetchServerWorkerRegistry,
    fetchDependencies,
    fetchEnvironment,
    fetchRPackagesAction,
    addDependencyAction,
    initRenvAction,
    addRPackageAction,
    updatePythonVersionAction,
    removeDependencyAction,
    syncEnvironmentAction,
    exportRequirementsAction,
    previewRequirementsImportAction,
    importRequirementsAction,
    previewEnvironmentYamlImportAction,
    importEnvironmentYamlAction,
    clearEnvironmentImportPreview,
    updateNotebookWorkersAction,
    updateServerWorkerRegistryAction,
    saveServerWorkerAction,
    deleteServerWorkerAction,
    updateServerWorkerEnabledAction,
    refreshServerWorkerAction,
    updateNotebookWorkerAction,
    updateNotebookTimeoutAction,
    updateNotebookEnvAction,
    refreshSecretManagerAction,
    updateNotebookSecretManagerConfigAction,
    updateNotebookMountsAction,
    updateNotebookConnectionsAction,
    updateNotebookCatalogsAction,
    updateNotebookAiAction,
    getConnectionSchemaAction,
  }
}
