import type { MountProgress } from '../utils/mountProgress'
import type { InputWeight, TypedWsFrame, WsServerPayloadMap } from './ws-payloads.generated'

export type CellId = string

export type CellLanguage = 'python' | 'prompt' | 'markdown' | 'sql' | 'r' | 'widget'
export type MountMode = 'ro' | 'rw'
export type WorkerBackend = 'local' | 'executor'
export type WorkerHealth = 'healthy' | 'unknown' | 'unavailable' | 'warming'
export type WorkerTransport = 'local' | 'embedded' | 'direct' | 'signed' | 'executor'

export interface MountSpec {
  name: string
  uri: string
  mode: MountMode
  pin?: string | null
  options?: Record<string, unknown>
  credential?: string | null
  doi?: string | null
}

/** SQL connection driver. Open-ended: the UI falls back to a generic
 * key/value editor for drivers it has no form for. */
export type ConnectionDriver = string

/** Auth values as stored: ``${VAR}`` indirection or empty (literal
 * values are scrubbed to "" before they reach disk). */
export type ConnectionAuth = Record<string, string>

export interface ConnectionSpec {
  name: string
  driver: ConnectionDriver
  /** SQLite: filesystem path. Resolved against the notebook dir
   * when relative. */
  path?: string | null
  /** Postgres / Flight SQL: connection URI. */
  uri?: string | null
  /** Postgres: search_path / role / etc. Driver-defined keys. */
  options?: Record<string, unknown> | null
  /** Auth credentials (``user``, ``password``, etc). Values are
   * ``${VAR}`` indirections; literals are blanked at write time. */
  auth?: ConnectionAuth | null
  /** Postgres: SET ROLE applied at connection open. */
  role?: string | null
  /** Postgres: search_path applied at connection open. */
  search_path?: string | null
  /** Driver-specific extras the server preserves. */
  [key: string]: unknown
}

export interface WorkerSpec {
  name: string
  backend: WorkerBackend
  runtimeId?: string | null
  config: Record<string, unknown>
}

export interface EditableWorkerSpec extends WorkerSpec {
  enabled?: boolean
}

export interface ManagedWorkerSpec extends WorkerSpec {
  enabled: boolean
}

export interface WorkerHealthHistoryEntry {
  checkedAt: number
  health: WorkerHealth
  error?: string | null
  durationMs?: number | null
}

export interface WorkerCatalogEntry extends WorkerSpec {
  health: WorkerHealth
  source?: 'builtin' | 'notebook' | 'server' | 'referenced'
  allowed?: boolean
  enabled?: boolean
  transport?: WorkerTransport
  healthUrl?: string | null
  healthCheckedAt?: number | null
  lastError?: string | null
  healthHistory?: WorkerHealthHistoryEntry[]
  probeCount?: number
  healthyProbeCount?: number
  unavailableProbeCount?: number
  unknownProbeCount?: number
  consecutiveFailures?: number
  lastHealthyAt?: number | null
  lastUnavailableAt?: number | null
  lastUnknownAt?: number | null
  lastStatusChangeAt?: number | null
  lastProbeDurationMs?: number | null
}

export interface CellAnnotations {
  /** Human-readable cell name from @name annotation, displayed in DAG */
  name?: string | null
  worker?: string | null
  timeout?: number | null
  env: Record<string, string>
  mounts: MountSpec[]
  /** Loop cell annotations, present only when the cell declares ``# @loop``. */
  loop?: LoopAnnotationInfo | null
  /** Variant grouping, present only when the cell declares ``# @variant``. */
  variant?: VariantAnnotationInfo | null
  /** ``@app hide``: left out of the app view. */
  appHidden?: boolean
}

export interface VariantAnnotationInfo {
  group: string
  name: string
}

/** A single variant in a group, surfaced for tab rendering. */
export interface VariantMember {
  cellId: CellId
  name: string
  isActive: boolean
}

/** Resolved variant group state from the backend. */
export interface VariantGroup {
  group: string
  activeName: string
  activeCellId: CellId
  // 'switch' (one active member) or 'sweep' (all members run; downstream gets a
  // {variant: value} dict). In sweep mode tab clicks are display-only.
  mode: string
  members: VariantMember[]
}

export interface LoopAnnotationInfo {
  maxIter: number
  carry: string
  untilExpr?: string | null
  startFromCell?: string | null
  startFromIter?: number | null
}

export type CellStatus =
  | 'idle' // no result, or no way to tell whether it still holds
  | 'queued' // waiting for upstream deps in cascade
  | 'running' // executing
  | 'ready' // has cached artifact (provenance matches)
  | 'stale' // upstream changed, provenance mismatch (coarse; see StalenessReason)
  | 'error' // execution failed

/** Fine-grained reason why a cell is stale. Multiple reasons can apply;
 *  the server returns all of them, the UI shows the most actionable one. */
export type StalenessReason =
  | 'self' // cell source was edited since last run
  | 'upstream' // cell source unchanged, but an upstream input is stale or re-ran
  | 'env' // environment (uv.lock runtime deps) changed since last run
  | 'external' // a mount, table, fetch or dataset, a connection or a model changed since last run
  | 'forced' // ran with stale inputs ("Run this only"): result exists but suspect
  | 'checking' // a local mount's files are being hashed: not known to have changed
  | 'code' // a scratchpad cell: a file its last run read changed

/** State of a single input variable for a cell */
export type InputState = 'ready' | 'stale' | 'missing' | 'error'

export interface CellInput {
  variable: string
  /** Which cell defines this variable */
  sourceCellId: CellId
  /** Current state of the artifact for this input */
  state: InputState
}

/** Content type for artifact serialization (three-tier system) */
export type ArtifactContentType =
  | 'arrow/ipc' // Tier 1: DataFrames, Tables, arrays (zero-copy fast path)
  | 'json/object' // Tier 2: Dicts, lists, JSON-safe scalars (safe, portable)
  | 'msgpack/object' // Tier 2: Dicts with bytes/datetime (safe, portable)
  | 'pickle/object' // Tier 3: Models, custom objects (unsafe; see security model)
  | 'image/png' // Display-only (plots, charts)
  | 'text/markdown' // Display-only rich text
  | 'text/html' // Display-only page, run in a sandboxed frame

export interface CellOutput {
  /** Content type determines how to render */
  contentType: ArtifactContentType
  /** Arrow IPC bytes decoded to row/column data for display (when contentType = arrow/ipc) */
  columns?: string[]
  rows?: Record<string, unknown>[]
  rowCount?: number
  /** Scalar/dict output (when contentType = json/scalar) */
  scalar?: unknown
  /** Inline data URL for image-like display outputs */
  inlineDataUrl?: string | null
  /** Raw markdown source for markdown display outputs */
  markdownText?: string | null
  /** Optional image dimensions for image-like display outputs */
  width?: number | null
  height?: number | null
  /** Strata artifact reference */
  artifactUri?: string
  /** Whether this came from cache */
  /** When the run behind this output stored it, in epoch seconds. */
  computedAt?: number
  /** The `@per_variant` variant whose run showed this. */
  variant?: string
  /** The `@each` item whose run showed this. */
  item?: string
  cacheHit?: boolean
  /** Cache load time in ms (for displaying "⚡ cached · 5ms") */
  cacheLoadMs?: number
  // What this hit saved; 0 or absent when no earlier run priced it.
  cacheSavedMs?: number
  /** Error message if failed */
  error?: string
  /** The failure from the cell's first frame on; ends with the error line. */
  traceback?: string
  /** The same with the harness frames that led to the cell, for a bug report. */
  tracebackFull?: string
}

/** One control declared by a widget cell (from the backend `widget` block). */
export interface WidgetDescriptor {
  name: string
  kind: 'slider' | 'number' | 'dropdown' | 'text' | 'checkbox'
  params: Record<string, unknown>
  default: unknown
}

/** A widget cell's controls + their current values. */
export interface WidgetSpec {
  descriptors: WidgetDescriptor[]
  values: Record<string, unknown>
}

export interface Cell {
  id: CellId
  source: string
  language: CellLanguage
  /** Widget cell control panel (only present when language === 'widget') */
  widget?: WidgetSpec
  /** Display order in the notebook */
  order: number
  /**
   * Who added the cell and who last edited it: an authenticated principal,
   * `local` for the browser, or an external agent's own name. Absent for
   * cells written before authorship was recorded.
   */
  createdBy?: string | null
  updatedBy?: string | null
  status: CellStatus
  /** Why the cell is stale (only present when status === 'stale') */
  stalenessReasons?: StalenessReason[]
  // Ready, but files its result read without declaring them changed since.
  changedReads?: string[]
  /** Legacy last visible output compatibility shim */
  output?: CellOutput
  /** Ordered visible outputs rendered for this cell */
  displayOutputs?: CellOutput[]
  /** Each stored variable's artifact: `{var_name: strata://artifact/<id>@v=<n>}` */
  artifactUris?: Record<string, string>
  /** Structured input status: each input with its artifact state */
  inputs: CellInput[]
  /** Cells this cell depends on (reads variables from) */
  upstreamIds: CellId[]
  /** Cells that depend on this cell */
  downstreamIds: CellId[]
  /** Variable names this cell defines */
  defines: string[]
  /** Variable names this cell references (imports from DAG) */
  references: string[]
  /** Whether this is a leaf node (no downstream consumers of its outputs) */
  isLeaf: boolean
  /** Strata provenance hash; if same as stored, result is cached */
  provenanceHash?: string
  /** Last execution timestamp */
  lastRunAt?: number
  /** How the latest result came to be, for the app view's provenance line. */
  lastGot?: { cacheHit: boolean; ms: number }
  /** Execution duration in ms */
  durationMs?: number
  /** Whether this cell is frozen (skip invalidation, pinned artifact) */
  frozen?: boolean
  /** Artifact size in bytes */
  artifactSizeBytes?: number
  /** Which executor ran this cell (only present if remote) */
  executorName?: string
  /** Name of the remote worker used for the last remote execution */
  remoteWorkerName?: string
  /** Transport used for the last remote execution */
  remoteTransport?: WorkerTransport | null
  /** Build id for the last signed remote execution */
  remoteBuildId?: string | null
  /** Last observed build state for signed remote execution */
  remoteBuildState?: string | null
  /** A queued remote job's place in line, when its dispatcher reports one */
  remoteQueuePosition?: number | null
  /** A dispatcher's sentence about a queued remote job, shown on the badge */
  remoteQueueDetail?: string | null
  /** Structured remote execution error code, when available */
  remoteErrorCode?: string | null
  /** Effective persisted worker after notebook default + cell override */
  worker: string | null
  /** Persisted cell-level worker override from notebook.toml */
  workerOverride: string | null
  /** Effective persisted timeout after notebook default + cell override */
  timeout: number | null
  /** Persisted cell-level timeout override from notebook.toml */
  timeoutOverride: number | null
  /** Effective persisted env after notebook default + cell override */
  env: Record<string, string>
  /** Persisted cell-level env overrides from notebook.toml */
  envOverrides: Record<string, string>
  /** Effective mounts after notebook defaults + cell overrides */
  mounts: MountSpec[]
  /** Persisted cell-level overrides from notebook.toml */
  mountOverrides: MountSpec[]
  /** Source-level annotations parsed by the backend */
  annotations?: CellAnnotations
  /** Causality chain explaining why this cell is stale */
  causality?: CausalityChain
  /** Package to install, when execution failed on a recognisable
   * missing-package error. */
  suggestInstall?: string
  /** Always set with ``suggestInstall``. Only ``"python"`` shows the install
   * button (``uv add``); R has no install action yet. */
  suggestInstallLanguage?: 'python' | 'r'
  /** The package a finished install added for this cell's offer, until it runs again. */
  installedPackage?: string
  /** Shadow warnings from the DAG builder */
  shadowWarnings?: string[]
  /** Annotation validation diagnostics (set on open/reload, never during typing) */
  annotationDiagnostics?: AnnotationDiagnostic[]
  /** What the last run read without declaring it, and the inputs it mutated (set by a run) */
  runDiagnostics?: AnnotationDiagnostic[]
  /** What the inputs weighed when the cell last started, from ``cell_inputs`` */
  inputWeights?: InputWeight[]
  /** The machine those inputs are read on */
  inputsMachine?: string
  /** Live loop-cell progress, hydrated from WS ``cell_iteration_progress`` messages */
  loopProgress?: LoopProgress
  /** Local mounts being hashed, by mount name, from ``cell_mount_progress`` */
  mountProgress?: Record<string, MountProgress>
  /** Live @per_variant fan-out progress from ``cell_variant_progress``;
   * reset when the cell starts running. */
  variantProgress?: VariantProgress[]
  /** Streamed partial output (prompt cells) from ``cell_output_delta``.
   * Cleared by the final ``cell_output`` / ``cell_error``; never persisted. */
  streamBuffer?: string
  /** Attempt number for the in-flight stream (>1 after schema-validation
   * retries; the buffer resets between attempts). */
  streamAttempt?: number
  /** When the run in progress began, by this browser's clock, for a run it did not see
   * start; absent for one it did. */
  runningSinceMs?: number
  /** Captured stdout from the last execution (persisted so it survives reopens) */
  consoleStdout?: string
  /** Captured stderr from the last execution (persisted so it survives reopens) */
  consoleStderr?: string
  /** Module cell: only defs/classes plus optional literal constants. */
  isModuleCell?: boolean
  /** A module cell's exported symbols, shown in the module pill's tooltip. */
  moduleExports?: Array<{ name: string; kind: string }>
  /** Variant group ID parsed from ``# @variant <group> <name>``. Null for
   * cells that aren't members of a group. */
  variantGroup?: string | null
  /** Variant name within ``variantGroup``. */
  variantName?: string | null
  /** False for inactive variants (shadowed in the DAG). True otherwise. */
  variantActive?: boolean
  /** pytest source for this cell's unit tests (committed ``cells/{id}.test.py``).
   * Edited locally and flushed to the backend on run; Python cells only. */
  testSource?: string
  /** Last cell-test result, hydrated from ``cell_test_results`` or on open. */
  testResult?: CellTestResult
  /** Live test-run lifecycle, hydrated from ``cell_test_status``. */
  testStatus?: CellTestStatus
}

/** Lifecycle of a cell-test run (mirrors CellStatus for the spinner). */
export type CellTestStatus = 'running' | 'ready' | 'error'

/** Outcome of a single pytest test case. */
export interface CellTestCase {
  name: string
  nodeid: string
  outcome: 'passed' | 'failed' | 'error' | 'skipped'
  /** Failure/error detail: the rewritten-assert diff for failures. */
  message: string
}

/** Result of running a cell's unit tests. */
export interface CellTestResult {
  passed: number
  failed: number
  errored: number
  skipped: number
  tests: CellTestCase[]
  /** True when the cell source / test source / inputs changed since this run. */
  stale: boolean
  /** True when pytest is not importable in the notebook venv. */
  pytestUnavailable: boolean
  /** Run timestamp (epoch milliseconds). */
  ranAt: number
}

/** A warning or info about a source annotation. */
export interface AnnotationDiagnostic {
  severity: 'error' | 'warn' | 'info'
  code: string
  message: string
  line?: number | null
}

/** Live progress state for a loop cell, hydrated as iterations complete. */
export interface LoopProgress {
  /** 0-based index of the most recently completed iteration */
  iteration: number
  /** Safety bound from ``# @loop max_iter=N`` */
  maxIter: number
  /** Artifact URI of the most recently stored iteration */
  artifactUri?: string
  /** Content type of the stored carry artifact */
  contentType?: string
  /** True when ``@loop_until`` fired on this iteration: the loop is done */
  untilReached: boolean
  /** Duration of the most recent iteration in ms */
  iterDurationMs?: number
}

/** One completed variant of a ``# @per_variant`` fan-out cell, hydrated from
 * WS ``cell_variant_progress`` frames. */
export interface VariantProgress {
  /** Variant name (the upstream sweep group's member name) */
  variant: string
  /** 0-based position in the fan-out run */
  index: number
  /** Total variants in the fan-out */
  total: number
  /** Whether this variant's instance succeeded */
  success: boolean
  /** Instance duration in ms */
  durationMs?: number
  /** Error message when the instance failed */
  error?: string
}

/** Causality chain: explains why a cell is stale */
export interface CausalityChain {
  reason: 'self' | 'upstream' | 'external' | 'env' | 'checking' | 'unknown'
  details: CausalityDetail[]
  /** There may be more than the details say: not everything could be compared */
  incomplete?: boolean
}

export interface CausalityDetail {
  type:
    | 'source_changed'
    | 'input_changed'
    | 'env_changed'
    | 'external_changed'
    | 'identity_changed'
    | 'unavailable'
    | 'checking'
  /** For source/input changes: which cell changed */
  cellId?: CellId
  /** Human-readable name of the changed cell */
  cellName?: string
  /** For external_changed, unavailable and checking: a mount, table, fetch or dataset */
  inputKind?: string
  inputName?: string
  /** For env_changed: which package changed */
  package?: string
}

/** Run impact preview: what will happen if a cell is executed */
export interface ImpactPreview {
  targetCellId: CellId
  /** Upstream cells that need to run first */
  upstream: CascadeStep[]
  /** Downstream cells that will become stale */
  downstream: DownstreamImpact[]
  estimatedMs: number
}

export interface DownstreamImpact {
  cellId: CellId
  cellName: string
  currentStatus: CellStatus
  /** Status after target cell runs */
  newStatus: 'stale:upstream'
}

/** Published output: a cell's artifact exposed as a stable endpoint */
export interface PublishedOutput {
  name: string
  cellId: CellId
  mode: 'static' | 'api'
  /** Schema derived from artifact metadata */
  schema?: { columns: string[] }
  lastUpdatedAt?: number
  artifactUri?: string
}

/** Artifact lineage node: one level in the provenance chain */
export interface LineageNode {
  artifactUri: string
  artifactVersion: number
  /** Transform that produced this artifact */
  transform?: {
    executor: string
    sourceHash?: string
    cellId?: string
  }
  /** Input artifacts (recurse for full chain) */
  inputs: LineageNode[]
  /** Environment hash at time of production */
  envHash?: string
}

/** Package dependency info */
export interface DependencyInfo {
  name: string
  version: string
  specifier: string
}

export interface NotebookEnvironment {
  pythonVersion: string
  requestedPythonVersion: string
  runtimePythonVersion: string
  lockfileHash: string
  packageCount: number
  declaredPackageCount: number
  resolvedPackageCount: number
  syncState: 'unknown' | 'pending' | 'ready' | 'fallback' | 'failed'
  syncError: string | null
  syncNotice: string | null
  lastSyncedAt: number | null
  lastSyncDurationMs: number | null
  hasLockfile: boolean
  venvPython: string | null
  interpreterSource: 'unknown' | 'venv' | 'path'
}

// R counterpart of NotebookEnvironment, populated whenever a ``renv.lock``
// exists (even after a failed restore). ``hasLockfile`` reflects disk now;
// ``lockHash`` / ``rVersion`` / ``lastSyncedAt`` reflect the last successful
// sync; ``syncError`` the latest attempt.
export interface RNotebookEnvironment {
  hasLockfile: boolean
  /** sha256(renv.lock) on disk now; differs from ``lockHash`` after an edit. */
  currentLockHash: string
  /** Lockfile hash at the last *successful* renv::restore(). */
  lockHash: string
  /** R version at the last *successful* renv::restore(). */
  rVersion: string
  /** R version of ``Rscript`` on PATH (probed once per session); shown
   * when ``rVersion`` is empty. */
  systemRVersion: string
  /** Epoch-ms timestamp of the last *successful* renv::restore(),
   * or 0 if never. */
  lastSyncedAt: number
  /** Overall R-environment state.
   *  - ``absent``:   no renv.lock on disk
   *  - ``never``:    lockfile present but never successfully synced
   *  - ``ok``:       last sync matched the current lockfile + no error
   *  - ``outdated``: lockfile edited since the last good sync
   *  - ``failed``:   the latest sync attempt errored */
  syncState: 'absent' | 'never' | 'ok' | 'outdated' | 'failed'
  /** Error message from the most recent failed attempt, or null. */
  syncError: string | null
  /** Installed renv packages, sorted by name. Fetched lazily from
   * ``GET /v1/notebooks/{id}/r-packages``; env-state payloads omit them to
   * avoid an Rscript spawn. ``packagesStatus`` tells a failed probe from an
   * empty library. */
  packages: RPackageInfo[]
  /** Outcome of the most recent ``installed.packages()`` probe.
   *
   * - ``unknown``: the panel hasn't fetched yet.
   * - ``absent``: no renv.lock; nothing to probe.
   * - ``ok``: listing succeeded.
   * - ``rscript_missing``: Rscript not on PATH.
   * - ``renv_not_active``: renv hasn't activated (pre-init).
   * - ``failed``: subprocess error; ``packagesError``
   *   has the message.
   */
  packagesStatus: 'unknown' | 'absent' | 'ok' | 'rscript_missing' | 'renv_not_active' | 'failed'
  /** Short error message when ``packagesStatus === 'failed'``. */
  packagesError: string | null
}

// R counterpart of ``DependencyInfo``. CRAN versions, not PEP 440: render as-is.
export interface RPackageInfo {
  name: string
  version: string
}

export interface NotebookRuntimeConfig {
  deploymentMode: 'personal' | 'service'
  defaultParentPath: string
  availablePythonVersions: string[]
  defaultPythonVersion: string
  pythonSelectionFixed: boolean
  /** True only when the registry routes are reachable; gates the dashboard. */
  registryEnabled: boolean
  /** A team store is configured, so a cell's output can be promoted to it. */
  teamStoreConfigured: boolean
}

// R actions share the Python env-job UI; only the ``command`` text differs.
export type EnvironmentJobAction = 'add' | 'remove' | 'sync' | 'import' | 'r_init' | 'r_add'

export interface EnvironmentActionSummary {
  action: EnvironmentJobAction
  packageName: string | null
  lockfileChanged: boolean
  staleCellCount: number
  timestamp: number
}

export interface EnvironmentOperation {
  id: string
  action: EnvironmentJobAction
  status: 'running' | 'completed' | 'failed'
  packageName: string | null
  phase: string | null
  command: string
  durationMs: number | null
  stdout: string
  stderr: string
  stdoutTruncated: boolean
  stderrTruncated: boolean
  startedAt: number
  finishedAt: number | null
  lockfileChanged: boolean
  staleCellCount: number
  staleCellIds: string[]
  error: string | null
}

export interface EnvironmentImportPreview {
  kind: 'requirements' | 'environment_yaml'
  previewDependencies: DependencyInfo[]
  normalizedRequirements: string[]
  importedCount: number
  warnings: string[]
  additions: DependencyInfo[]
  removals: DependencyInfo[]
  unchanged: DependencyInfo[]
}

/** The `[ai]` settings prompt cells use. A key written there is never sent, only whether
 * there is one. */
export interface AiSettings {
  baseUrl: string | null
  model: string | null
  timeoutSeconds: number | null
  apiKeySet: boolean
}

export interface Notebook {
  id: string
  name: string
  worker: string | null
  timeout: number | null
  env: Record<string, string>
  /** Per-key provenance for env. 'manual' = set via Runtime panel,
   * provider name (e.g. 'infisical') = fetched from a secret manager. */
  envSources: Record<string, string>
  /** Last secret-manager fetch error, if any. null when fetch succeeded
   * or no manager is configured. */
  envFetchError: string | null
  /** ISO-8601 timestamp of the last secret-manager fetch. */
  envFetchedAt: string | null
  /** Non-sensitive routing for the configured secret manager. Empty
   * object means no manager is configured. */
  secretManagerConfig: Record<string, string>
  workers: WorkerSpec[]
  mounts: MountSpec[]
  /** SQL connection definitions, keyed by name. Empty when the
   * notebook has no [connections.<name>] blocks. */
  connections: ConnectionSpec[]
  /** `[catalogs.<name>]` blocks: PyIceberg properties of the catalogs its DuckDB
   * connections attach on a personal server. */
  catalogs: Record<string, Record<string, unknown>>
  ai: AiSettings
  cells: Cell[]
  /** Resolved variant groups; one entry per group declared by ``# @variant``. */
  variantGroups: VariantGroup[]
  /** Environment info */
  environment: NotebookEnvironment
  /** Zero / empty fields when there is no ``renv.lock``. */
  rEnvironment: RNotebookEnvironment
  /** Published outputs exposed as stable endpoints */
  publishedOutputs?: PublishedOutput[]
  /** Global metadata */
  createdAt: number
  updatedAt: number
}

/** Maps to Strata's POST /v1/materialize request */
export interface MaterializeRequest {
  inputs: string[]
  transform: {
    executor: string
    params: Record<string, unknown>
  }
  env_hash: string
  mode?: 'artifact' | 'stream'
}

/** Maps to Strata's materialize response */
export interface MaterializeResponse {
  artifact_id: string
  version: number
  uri: string
  cache_hit: boolean
  provenance_hash: string
  state: string
  content_type?: ArtifactContentType
  schema?: { columns: string[] }
  row_count?: number
  stream_id?: string
}

/** DAG edge for visualization */
export interface DagEdge {
  /** Cell ID that defines the variable (snake_case matches backend) */
  from_cell_id: CellId
  /** Cell ID that references the variable */
  to_cell_id: CellId
  variable: string
}

/** Cascade plan: what needs to run before a target cell */
export interface CascadePlan {
  /** Target cell the user wants to run */
  targetCellId: CellId
  /** Cells that need to execute, in topological order */
  steps: CascadeStep[]
  /** Total estimated duration */
  estimatedMs: number
}

export interface CascadeStep {
  cellId: CellId
  cellName: string
  /** Whether this step can be skipped (already cached) */
  skip: boolean
  /** Why it needs to run */
  reason: 'stale' | 'missing' | 'target'
  /** Estimated duration */
  estimatedMs: number
}

/** Profiling summary for the entire notebook */
export interface ProfilingSummary {
  totalExecutionMs: number
  cacheHits: number
  cacheMisses: number
  cacheSavingsMs: number
  /** The subset of cacheSavingsMs that came from a teammate's machine. */
  teamCacheSavingsMs: number
  teamCacheHits: number
  /** Who published the results this notebook was served. */
  teamContributors: string[]
  /** The promotions that put those results in the team store, when any did. */
  teamPromotions: string[]
  totalArtifactBytes: number
  cellProfiles: CellProfile[]
}

export interface CellProfile {
  cellId: CellId
  cellName: string
  status: CellStatus
  durationMs: number | null
  cacheHit: boolean
  artifactUri?: string
  executionCount: number
}

/** WebSocket message types: client → server */
export type WsClientMessageType =
  | 'cell_execute' // Run a cell (with cascade option)
  | 'cell_execute_cascade' // User confirmed cascade: execute the plan
  | 'cell_execute_force' // "Run this only": execute with stale inputs
  | 'cell_execute_rerun' // Force re-execute target cell, refresh upstreams from cache
  | 'cell_cancel' // Cancel a running cell
  | 'cell_source_update' // Cell source changed (debounced)
  | 'cell_focus' // The cell this client is on, or null
  | 'read_confirm' // Run after a read_confirm_prompt
  | 'cell_run_tests' // Persist + run a cell's unit tests (Python only)
  | 'notebook_run_all' // Run all cells (or just stale ones)
  | 'notebook_rerun_all' // Force re-execute every cell (cache off)
  | 'notebook_sync' // Reconnection: request full state
  | 'inspect_open' // Open inspect REPL for a cell
  | 'inspect_eval' // Evaluate expression in inspect REPL
  | 'inspect_close' // Close inspect REPL
  | 'impact_preview_request' // Request impact preview for a cell
  | 'profiling_request' // Request profiling summary
  | 'dependency_add' // Add a package dependency
  | 'dependency_remove' // Remove a package dependency
  | 'variant_set_active' // Switch the active variant in a group
  | 'variant_add' // Add a new sibling variant to a group (clones active)
  | 'widget_update' // Set widget control value(s) (debounced on slider drag)

/** WebSocket message types: server → client */
export type WsServerMessageType =
  | 'cell_status' // Cell status changed (includes causality chain)
  | 'cell_output' // Cell produced output (artifact data for display)
  | 'cell_output_delta' // Streamed partial output while running (prompt cells)
  | 'cell_console' // Incremental console output (stdout/stderr)
  | 'cell_error' // Cell execution failed
  | 'cell_inputs' // What a run's mounts, tables and fetches weigh
  | 'cell_iteration_progress' // Loop cell completed one iteration
  | 'cell_mount_progress' // How much of a local mount has been hashed
  | 'cell_variant_progress' // @per_variant fan-out completed one variant
  | 'cell_test_status' // Cell unit-test run lifecycle (running/ready/error)
  | 'cell_test_results' // Cell unit-test per-test outcomes + totals
  | 'dag_update' // Authoritative DAG from backend AST analysis
  | 'cascade_prompt' // "This cell needs N upstream cells to run first"
  | 'read_confirm_prompt' // A run would read more than the host allows unasked
  | 'cascade_progress' // During cascade, reports which cell is running
  | 'impact_preview' // Run impact preview (upstream + downstream effects)
  | 'profiling_summary' // Notebook profiling summary
  | 'presence' // Who is on the session and which cell each is on
  | 'session_closed' // The server closed this session; offer to reopen
  | 'inspect_result' // Result of an inspect REPL evaluation
  | 'notebook_state' // Full state sync (reconnection)
  | 'environment_job_started' // Background env job accepted and started
  | 'environment_job_progress' // Background env job emitted logs or phase changes
  | 'environment_job_finished' // Background env job completed or failed
  | 'error' // Protocol-level error (auth, not found, etc.)
  | 'agent_note' // An MCP agent's action or note (the terminal viewer shows these)

export type WsMessageType = WsClientMessageType | WsServerMessageType

export interface WsMessage {
  type: WsMessageType
  cellId?: CellId
  /** Monotonic sequence number for ordering */
  seq: number
  /** Server timestamp (ISO 8601) */
  ts: string
  payload: unknown
}

/**
 * A frame whose payload shape is generated from the backend models.
 *
 * `WsMessage.payload` is `unknown` because most frames still build their dict
 * by hand at the emit site. For the frames listed in `WsServerPayloadMap` the
 * shape is known, so narrow to this and the payload comes with it:
 *
 * ```ts
 * if (isTypedFrame(msg, 'error')) {
 *   // msg.payload.code narrows to the union of known codes (or null/absent),
 *   // so a mistyped branch is a compile error rather than dead code.
 * }
 * ```
 */
export interface TypedWsMessage<T extends TypedWsFrame> extends WsMessage {
  type: T
  payload: WsServerPayloadMap[T]
}

export function isTypedFrame<T extends TypedWsFrame>(
  message: WsMessage,
  frame: T,
): message is TypedWsMessage<T> {
  return message.type === frame
}
