<script setup lang="ts">
import {
  ArrowDown,
  ArrowRightToLine,
  ArrowUp,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  FlaskConical,
  GitBranch,
  Hourglass,
  Info,
  Pencil,
  Play,
  Plus,
  RotateCw,
  Search,
  Send,
  Settings,
  Square,
  StepForward,
  TriangleAlert,
  X,
  Zap,
} from '@lucide/vue'
import { computed, defineAsyncComponent, onUnmounted, ref, watch, type Component } from 'vue'
import { useCodemirror } from '../composables/useCodemirror'
import { useNotebook } from '../stores/notebook'
import { cellReads } from '../utils/cellReads'
import { editCell, registerCellFocus } from '../utils/cellFocus'
import { gutterSlots, splitGutter } from '../utils/gutterActions'
import OverflowMenu from './OverflowMenu.vue'
import CellArtifactStrip from './CellArtifactStrip.vue'
import DataTable from './DataTable.vue'
import HtmlOutput from './HtmlOutput.vue'
import WidgetCell from './WidgetCell.vue'
import type { Cell, CellLanguage, CellOutput, StalenessReason } from '../types/notebook'
import { lastLines, overwritten } from '../utils/consoleChunk'
import {
  remoteDispatchBadge,
  resolveEffectiveWorkerEntry,
  summarizeRemoteExecutionState,
  summarizeRemoteExecutionIssue,
  workerTransportLabel,
  workerWarningForEntry,
  showsWorkerBadge,
} from '../utils/notebookWorkers'
import { inputWeightBadge } from '../utils/inputWeights'
import { mountProgressLabel } from '../utils/mountProgress'
import { authorBadgeLabel, authorTitle } from '../utils/cellAuthorship'
import { cacheBadgeLabel, cacheBadgeTitle, durationLabel } from '../utils/cacheBadge'
import { cellDotTitle } from '../utils/cellRunBadge'
import { normalizePackageName } from '../utils/installSuggestion'
import { CELL_STATES, cellState } from '../utils/cellState'
import { renderMarkdownToHtml } from '../utils/markdown'
import { isStructuredStream, parsePartialJson } from '../utils/partialJson'

const InspectPanel = defineAsyncComponent(() => import('./InspectPanel.vue'))
const TestsPanel = defineAsyncComponent(() => import('./TestsPanel.vue'))
const CheckpointsPanel = defineAsyncComponent(() => import('./CheckpointsPanel.vue'))

// First or last on screen: the arrows there move the cursor, not to another cell.
const props = defineProps<{ cell: Cell; isFirst?: boolean; isLast?: boolean }>()
const emit = defineEmits<{
  run: [cellId: string]
  rerun: [cellId: string]
  runOnly: [cellId: string]
  delete: [cellId: string]
  addBelow: [cellId: string]
  addAbove: [cellId: string]
  runAdvance: [cellId: string]
  runInsert: [cellId: string]
  go: [cellId: string, step: -1 | 1, mode: 'edit' | 'select']
  duplicate: [cellId: string]
  moveUp: [cellId: string]
  moveDown: [cellId: string]
}>()

const {
  notebook,
  cellMap,
  dagEdges,
  connected,
  environmentMutationActive,
  environmentOperation,
  updateSource,
  flushCellSource,
  takeOverCell,
  useTheirCell,
  personName,
  focusCellPresence,
  othersOnCell,
  cellLocks,
  openInspect,
  isInspecting: storeIsInspecting,
  closeInspect,
  isTesting: storeIsTesting,
  toggleTests,
  availableWorkers,
  addDependencyAction,
  addRPackageAction,
  setVariantActive,
  selectVariantDisplay,
  variantDisplayCellId,
  addVariant,
  cancelCellWebSocket,
  readOnly,
} = useNotebook()

const reads = computed(() => cellReads(props.cell.id, props.cell.references, dagEdges.value))

const variantGroup = computed(() => {
  if (!props.cell.variantGroup) return null
  return notebook.variantGroups.find((g) => g.group === props.cell.variantGroup) ?? null
})

// In sweep mode every member runs, so the "active" tab is the locally selected
// display cell rather than the backend's active pointer.
const isSweepVariant = computed(() => variantGroup.value?.mode === 'sweep')
const variantSelectedCellId = computed(() =>
  variantGroup.value
    ? isSweepVariant.value
      ? variantDisplayCellId(variantGroup.value)
      : variantGroup.value.activeCellId
    : '',
)

function onVariantTabClick(member: { cellId: string; name: string }): void {
  if (!variantGroup.value) return
  // Choosing the active variant is an edit; choosing which one a sweep shows is not.
  if (readOnly.value && !isSweepVariant.value) return
  if (isSweepVariant.value) {
    selectVariantDisplay(variantGroup.value.group, member.cellId)
  } else {
    setVariantActive(variantGroup.value.group, member.name)
  }
}

// Sweep-group rollup: per-member status counts and a run-all over every variant.
const variantMemberCells = computed(() =>
  (variantGroup.value?.members ?? [])
    .map((m) => notebook.cells.find((c) => c.id === m.cellId))
    .filter((c): c is (typeof notebook.cells)[number] => Boolean(c)),
)
const variantGroupReadyCount = computed(
  () => variantMemberCells.value.filter((c) => c.status === 'ready').length,
)
function runVariantGroup(): void {
  for (const m of variantGroup.value?.members ?? []) emit('run', m.cellId)
}

const isInspecting = computed(() => storeIsInspecting(props.cell.id))

function toggleInspect() {
  if (isInspecting.value) {
    closeInspect(props.cell.id)
    return
  }
  openInspect(props.cell.id)
}

// Cell unit tests (Python only).
const notebookId = computed(() => (notebook as { sessionId?: string }).sessionId)

/** The 20-row preview arrives as column-keyed dicts; the data grid renders
 * positional rows to match the paging endpoint. Convert once per output. */
function previewArraysFor(output: CellOutput): unknown[][] {
  const cols = output.columns ?? []
  return (output.rows ?? []).map((row) => cols.map((col) => (row as Record<string, unknown>)[col]))
}

const isPythonCell = computed(() => props.cell.language === 'python')
// Widget cells show controls instead of the editor; this reveals the source.
const widgetShowSource = ref(false)
const isTesting = computed(() => storeIsTesting(props.cell.id))
const showCheckpoints = ref(false)

interface TestBadge {
  text: string
  cls: 'pass' | 'fail' | 'error' | 'stale' | 'running'
  title: string
}

const testBadge = computed<TestBadge | null>(() => {
  const cell = props.cell
  if (cell.testStatus === 'running') {
    return { text: '…', cls: 'running', title: 'Running tests…' }
  }
  const r = cell.testResult
  if (!r) return null
  if (r.pytestUnavailable) {
    return { text: '!', cls: 'error', title: 'pytest is not installed in this notebook' }
  }
  const total = r.passed + r.failed + r.errored
  const suffix = r.stale ? ' · stale' : ''
  const cls: TestBadge['cls'] = r.stale
    ? 'stale'
    : r.errored > 0
      ? 'error'
      : r.failed > 0
        ? 'fail'
        : 'pass'
  return {
    text: `${r.passed}/${total}${suffix}`,
    cls,
    title: r.stale
      ? 'Tests are stale: the cell or its tests changed since the last run'
      : `${r.passed} passed, ${r.failed} failed, ${r.errored} errored`,
  }
})

interface GutterAction {
  key: string
  label: string
  title: string
  icon: Component
  run: () => void
  fill?: boolean
  active?: boolean
  disabled?: boolean
  cls?: string
  testid?: string
}

function foldAction(): GutterAction {
  return {
    key: 'fold',
    label: folded.value ? 'Expand cell' : 'Collapse cell',
    title: folded.value ? 'Expand cell' : 'Collapse cell',
    icon: folded.value ? ChevronRight : ChevronDown,
    active: folded.value,
    run: () => (folded.value = !folded.value),
  }
}

// In order of use: what a short cell has no room for goes in its "more" menu.
const gutterActions = computed<GutterAction[]>(() => {
  const id = props.cell.id
  const blocked = !connected.value || environmentMutationActive.value
  const running = props.cell.status === 'running'
  const actions: GutterAction[] = []
  if (readOnly.value) return [foldAction()]
  if (props.cell.language !== 'markdown' && !running) {
    actions.push(
      {
        key: 'run',
        label: 'Run',
        title: 'Run (Shift+Enter)',
        icon: Play,
        fill: true,
        disabled: blocked,
        run: () => emit('run', id),
      },
      {
        key: 'rerun',
        label: 'Rerun',
        title: 'Rerun: force re-execute, bypass cache (Cmd+Shift+Enter)',
        icon: RotateCw,
        testid: 'cell-rerun-button',
        disabled: blocked,
        run: () => emit('rerun', id),
      },
    )
    if (props.cell.upstreamIds.some((up) => cellMap.value.get(up)?.status !== 'ready')) {
      actions.push({
        key: 'run-only',
        label: 'Run this only',
        title: 'Run this only: read what the cells above last stored, and do not run them again',
        icon: StepForward,
        testid: 'cell-run-only-button',
        disabled: blocked,
        run: () => emit('runOnly', id),
      })
    }
  } else if (props.cell.language !== 'markdown') {
    actions.push({
      key: 'cancel',
      label: 'Cancel running cell',
      title: 'Cancel running cell',
      icon: Square,
      fill: true,
      cls: 'cancel-btn',
      testid: 'cancel-cell-button',
      run: cancelThisCell,
    })
  }
  actions.push(
    { key: 'up', label: 'Move up', title: 'Move up', icon: ArrowUp, run: () => emit('moveUp', id) },
    {
      key: 'down',
      label: 'Move down',
      title: 'Move down',
      icon: ArrowDown,
      run: () => emit('moveDown', id),
    },
    {
      key: 'add',
      label: 'Add cell below',
      title: 'Add cell below',
      icon: Plus,
      run: () => emit('addBelow', id),
    },
    {
      key: 'delete',
      label: 'Delete cell',
      title: running ? 'Cancel the cell before deleting it' : 'Delete cell',
      icon: X,
      disabled: running,
      run: () => emit('delete', id),
    },
    {
      key: 'duplicate',
      label: 'Duplicate cell',
      title: 'Duplicate cell',
      icon: Copy,
      run: () => emit('duplicate', id),
    },
    foldAction(),
    {
      key: 'inspect',
      label: 'Inspect inputs',
      title: 'Inspect inputs',
      icon: Search,
      active: isInspecting.value,
      run: toggleInspect,
    },
  )
  if (isPythonCell.value) {
    actions.push(
      {
        key: 'tests',
        label: 'Unit tests',
        title: testBadge.value?.title ?? 'Unit tests',
        icon: FlaskConical,
        cls: 'tests-toggle',
        active: isTesting.value,
        run: () => toggleTests(id),
      },
      {
        key: 'checkpoints',
        label: 'Checkpoints',
        title: 'Checkpoints: branch a run from one',
        icon: GitBranch,
        testid: 'cell-checkpoints-button',
        active: showCheckpoints.value,
        run: () => (showCheckpoints.value = !showCheckpoints.value),
      },
    )
  }
  return actions
})

// The gutter is as tall as its cell.
const gutterEl = ref<HTMLElement | null>(null)
const gutterHeight = ref(Infinity)
const gutterObserver = new ResizeObserver(([entry]) => {
  if (entry) gutterHeight.value = (entry.target as HTMLElement).offsetHeight
})
watch(gutterEl, (el, old) => {
  if (old) gutterObserver.unobserve(old)
  if (el) gutterObserver.observe(el)
})
onUnmounted(() => gutterObserver.disconnect())
const gutter = computed(() => splitGutter(gutterActions.value, gutterSlots(gutterHeight.value)))

const editorEl = ref<HTMLElement | null>(null)
const showCausality = ref(false)
const folded = ref(false)
const installRequestedPackage = ref<string | null>(null)

// Markdown cells start in preview (click to edit), except empty new ones.
const isMarkdownPreviewing = ref(
  props.cell.language === 'markdown' && Boolean(props.cell.source.trim()),
)

const renderedMarkdownSource = computed(() => {
  if (props.cell.language !== 'markdown' || !props.cell.source.trim()) {
    return ''
  }
  return renderMarkdownToHtml(props.cell.source)
})

function enterMarkdownEdit() {
  if (props.cell.language !== 'markdown' || readOnly.value) return
  isMarkdownPreviewing.value = false
  // Next tick, or the click races CodeMirror's mount/show transition.
  setTimeout(() => view.value?.focus(), 0)
}

function exitMarkdownEditOnBlur() {
  // Flush first, or the debounced edits are lost on blur.
  flushCellSource(props.cell.id)
  if (props.cell.language === 'markdown' && props.cell.source.trim()) {
    isMarkdownPreviewing.value = true
  }
}

const { view, setDoc } = useCodemirror(editorEl, {
  readOnly: () => readOnly.value,
  initialDoc: props.cell.source,
  language: props.cell.language,
  onUpdate: (doc) => updateSource(props.cell.id, doc),
  onRun: () => emit('runAdvance', props.cell.id),
  onRerun: () => emit('rerun', props.cell.id),
  onRunInsert: () => emit('runInsert', props.cell.id),
  onEdge: (step) => {
    if (step < 0 ? props.isFirst : props.isLast) return false
    emit('go', props.cell.id, step, 'edit')
    return true
  },
  onLeave: () => selectSelf(),
})

// The cell root takes focus out of the editor (Esc): there, keys act on cells.
const cellEl = ref<HTMLElement | null>(null)
// By Esc or the arrows, not a click on an output: only then do keys act on cells.
const selected = ref(false)
function selectSelf() {
  selected.value = true
  cellEl.value?.focus()
}
const editorShown = computed(
  () =>
    !folded.value &&
    (props.cell.language !== 'widget' || widgetShowSource.value) &&
    props.cell.language !== 'markdown',
)
onUnmounted(
  registerCellFocus(props.cell.id, {
    edit: (at) => {
      const reveal = props.cell.language === 'markdown' && !folded.value
      if (!reveal && !editorShown.value) return false
      const place = () => {
        const v = view.value
        if (!v) return
        v.dispatch({ selection: { anchor: at === 'start' ? 0 : v.state.doc.length } })
        v.focus()
        cellEl.value?.scrollIntoView({ block: 'nearest' })
      }
      // At once when it shows, or a key typed next lands in the cell left. A markdown
      // editor shows, and a cell just added mounts, on the next tick.
      if (view.value && !(reveal && isMarkdownPreviewing.value)) place()
      else {
        isMarkdownPreviewing.value = false
        setTimeout(place, 0)
      }
      return true
    },
    select: () => {
      selectSelf()
      cellEl.value?.scrollIntoView({ block: 'nearest' })
    },
  }),
)

function onCellKeydown(e: KeyboardEvent) {
  // Only on the selected cell itself: not in its editor, inputs or buttons, nor
  // behind a dialog.
  if (!selected.value || e.target !== cellEl.value || e.ctrlKey || e.metaKey || e.altKey) return
  if (document.querySelector('[aria-modal="true"]')) return
  const id = props.cell.id
  const act: Record<string, () => void> = {
    Enter: () => (e.shiftKey ? emit('runAdvance', id) : editCell(id, 'end')),
    a: () => emit('addAbove', id),
    b: () => emit('addBelow', id),
    ArrowUp: () => emit('go', id, -1, 'select'),
    k: () => emit('go', id, -1, 'select'),
    ArrowDown: () => emit('go', id, 1, 'select'),
    j: () => emit('go', id, 1, 'select'),
  }
  const run = act[e.key.length === 1 ? e.key.toLowerCase() : e.key]
  if (!run) return
  e.preventDefault()
  run()
}

watch(
  () => props.cell.source,
  (source) => {
    if (view.value && view.value.state.doc.toString() !== source) {
      setDoc(source)
    }
  },
)

watch(
  () => props.cell.status,
  (status) => {
    if (status === 'running') {
      installRequestedPackage.value = null
    }
  },
)

const state = computed(() => cellState(props.cell))

// Live badge for a remote cell in flight. An async worker reports "starting"
// while its machine is provisioned, before the cell's timeout begins, and a
// dispatcher may say where a queued job stands.
const dispatchBadge = computed(() =>
  remoteDispatchBadge({
    status: props.cell.status,
    remoteWorkerName: props.cell.remoteWorkerName,
    remoteBuildState: props.cell.remoteBuildState,
    remoteQueuePosition: props.cell.remoteQueuePosition,
    remoteQueueDetail: props.cell.remoteQueueDetail,
  }),
)

// What the cell's inputs weigh, and while it runs, what moves onto its machine (Amber item 89).
const inputsBadge = computed(() =>
  inputWeightBadge({
    status: props.cell.status,
    machine: props.cell.inputsMachine,
    inputs: props.cell.inputWeights,
  }),
)

const stateInfo = computed(() => CELL_STATES[state.value])

// Status-dot tooltip text, e.g. "stale · upstream changed".
const STALENESS_REASON_LABELS: Record<StalenessReason, string> = {
  self: 'source changed',
  upstream: 'upstream changed',
  env: 'environment changed',
  external: 'input changed',
  forced: 'forced re-run',
  checking: 'checking files',
  code: 'a file it read changed',
}

const statusTitle = computed(() => {
  const reasons = props.cell.stalenessReasons
  if (state.value === 'stale' && reasons?.length) {
    const detail = reasons.map((r) => STALENESS_REASON_LABELS[r] ?? r).join(', ')
    return `stale · ${detail}`
  }
  return stateInfo.value.label
})

const durationText = computed(() => durationLabel(props.cell.durationMs, props.cell.output))

const canExplainStaleness = computed(() =>
  Boolean(props.cell.causality && (props.cell.status === 'idle' || props.cell.status === 'stale')),
)

const executionMethodLabel = computed(() => {
  if (!props.cell.executorName) return ''
  switch (props.cell.executorName) {
    case 'cached':
      return 'cached'
    case 'warm':
      return 'warm'
    case 'cold':
      return 'cold'
    case 'not_run':
      return ''
    default:
      return props.cell.executorName
  }
})

const statusDotTitle = computed(() =>
  cellDotTitle(statusTitle.value, {
    isLeaf: Boolean(props.cell.isLeaf),
    executionMethod: executionMethodLabel.value,
    hasRunBadge: state.value === 'cached' || state.value === 'stale',
  }),
)

const isStale = computed(() => props.cell.status === 'stale')

// --- Streamed prompt output ----------------------------------------------
// Free text renders raw. JSON streams pretty-print the structurally complete
// prefix, falling back to a char ticker + raw tail while it is unparseable.

const streamIsStructured = computed(() => isStructuredStream(props.cell.streamBuffer ?? ''))

const streamPartialPretty = computed(() => {
  if (!streamIsStructured.value) return ''
  const parsed = parsePartialJson(props.cell.streamBuffer ?? '')
  return parsed === undefined ? '' : JSON.stringify(parsed, null, 2)
})

const streamCharLabel = computed(() => {
  const n = (props.cell.streamBuffer ?? '').length
  return n >= 1000 ? `${(n / 1000).toFixed(1)}k chars` : `${n} chars`
})

const streamTail = computed(() => {
  const buf = props.cell.streamBuffer ?? ''
  return buf.length > 120 ? `…${buf.slice(-120)}` : buf
})

const loopProgressDone = computed(() => {
  const progress = props.cell.loopProgress
  if (!progress) return false
  if (progress.untilReached) return true
  return progress.iteration >= progress.maxIter - 1
})

const loopProgressLabel = computed(() => {
  const progress = props.cell.loopProgress
  if (!progress) return ''
  // iteration is 0-based.
  const completed = progress.iteration + 1
  return `iter ${completed}/${progress.maxIter}`
})

const loopProgressTitle = computed(() => {
  const progress = props.cell.loopProgress
  if (!progress) return ''
  const completed = progress.iteration + 1
  const status = progress.untilReached
    ? 'loop_until fired; loop complete'
    : completed >= progress.maxIter
      ? 'reached max_iter; loop complete'
      : props.cell.status === 'running'
        ? 'loop running'
        : 'loop paused'
  const duration =
    typeof progress.iterDurationMs === 'number'
      ? ` · last iter ${Math.round(progress.iterDurationMs)}ms`
      : ''
  return `${status} (iter ${completed}/${progress.maxIter})${duration}`
})

// Elapsed time for running cells: plain cells have no progress signal, so
// without it a 20-minute run looks like one that just started.
const runStartedAtMs = ref<number | null>(null)
const nowMs = ref(Date.now())
let tickHandle: number | null = null

function startTicker() {
  if (tickHandle !== null) return
  nowMs.value = Date.now()
  tickHandle = window.setInterval(() => {
    nowMs.value = Date.now()
  }, 1000)
}

function stopTicker() {
  if (tickHandle !== null) {
    clearInterval(tickHandle)
    tickHandle = null
  }
}

onUnmounted(stopTicker)

watch(
  () => props.cell.status,
  (status, prev) => {
    if (status === 'running' && prev !== 'running') {
      runStartedAtMs.value = props.cell.runningSinceMs ?? Date.now()
      startTicker()
    } else if (status !== 'running') {
      runStartedAtMs.value = null
      stopTicker()
    }
  },
  { immediate: true },
)

function _formatElapsed(ms: number): string {
  const secs = Math.max(0, Math.floor(ms / 1000))
  if (secs < 60) return `${secs}s`
  const mins = Math.floor(secs / 60)
  const remSecs = secs % 60
  if (mins < 60) return `${mins}m ${remSecs}s`
  const hrs = Math.floor(mins / 60)
  const remMins = mins % 60
  return `${hrs}h ${remMins}m`
}

const runningElapsedLabel = computed(() => {
  if (props.cell.status !== 'running' || runStartedAtMs.value === null) return ''
  return _formatElapsed(nowMs.value - runStartedAtMs.value)
})

const runningElapsedTitle = computed(() => {
  if (!runningElapsedLabel.value) return ''
  return `Cell has been running for ${runningElapsedLabel.value}. Click the stop button in the gutter to cancel.`
})

function cancelThisCell() {
  cancelCellWebSocket(props.cell.id)
}

const INCOMPLETE_EXPLANATION = "Strata can't tell what changed since the last run"

// Ready, but a file its result read without declaring it changed since. Not stale: the key
// did not move, so a plain run would serve the same result.
const changedReadsTitle = computed(() => {
  const paths = props.cell.changedReads ?? []
  if (!paths.length || props.cell.status !== 'ready') return ''
  const them = paths.length === 1 ? 'it' : 'them'
  return [
    `Changed after this result read ${them}, undeclared:`,
    ...paths.map((path) => `  ${path}`),
    `Rerunning the cell reads ${them} again; a mount over ${them} keys ${them}.`,
  ].join('\n')
})

/** Causality summary for tooltip */
const causalityTooltip = computed(() => {
  const c = props.cell.causality
  if (!c) return ''
  const reasons = c.details.map((d) => {
    switch (d.type) {
      case 'source_changed':
        return `source of "${d.cellName || d.cellId}" changed`
      case 'input_changed':
        return `upstream "${d.cellName || d.cellId}" changed`
      case 'env_changed':
        return `environment changed (${d.package || 'uv.lock'})`
      case 'external_changed':
        return `${d.inputKind} "${d.inputName}" changed`
      case 'identity_changed':
        return 'its connection or model changed'
      case 'unavailable':
        return `"${d.inputName || d.cellName || d.cellId}" can't be read`
      case 'checking':
        return `checking ${d.inputKind} "${d.inputName}": its files aren't hashed yet`
      default:
        return d.type
    }
  })
  if (c.incomplete) reasons.push('there may be more')
  return reasons.join('; ') || INCOMPLETE_EXPLANATION
})

function toggleCausality() {
  if (!canExplainStaleness.value) {
    showCausality.value = false
    return
  }
  showCausality.value = !showCausality.value
}

watch(canExplainStaleness, (canExplain) => {
  if (!canExplain) {
    showCausality.value = false
  }
})

const mountSummary = computed(() =>
  props.cell.mounts.map((mount) => `${mount.name}:${mount.mode}`).join(', '),
)

const effectiveWorkerLabel = computed(
  () => props.cell.annotations?.worker || props.cell.worker || 'local',
)

const createdByName = computed(() => props.cell.createdBy && personName(props.cell.createdBy))
const updatedByName = computed(() => props.cell.updatedBy && personName(props.cell.updatedBy))
const authorBadge = computed(() => authorBadgeLabel(createdByName.value, updatedByName.value))
// Who else on the session is on this cell, and who holds it if this tab's last
// edit was refused.
const othersHere = computed(() => othersOnCell(props.cell.id))

const LANGUAGE_LABELS: Record<CellLanguage, string> = {
  python: 'Python',
  sql: 'SQL',
  r: 'R',
  prompt: 'Prompt',
  widget: 'Widget',
  markdown: 'Markdown',
}
// A rendered markdown cell. "Markdown" over a paragraph tells its reader nothing, so its header
// shows only for what isn't plain from the text: a name, who wrote it, who is on it, a problem.
const isProse = computed(
  () => props.cell.language === 'markdown' && isMarkdownPreviewing.value && !folded.value,
)
const showsHeader = computed(
  () =>
    !isProse.value ||
    Boolean(props.cell.annotations?.name || authorBadge.value || diagnosticsLabel.value) ||
    othersHere.value.length > 0,
)
const lockedBy = computed(() => cellLocks.value[props.cell.id] ?? null)
const authorTooltip = computed(() => authorTitle(createdByName.value, updatedByName.value))
const effectiveWorkerEntry = computed(() =>
  resolveEffectiveWorkerEntry(availableWorkers.value, effectiveWorkerLabel.value),
)
const effectiveWorkerHealthLabel = computed(() => {
  const entry = effectiveWorkerEntry.value
  if (!entry || entry.backend === 'local') return null
  return entry.health
})
const effectiveWorkerTransportLabel = computed(() => {
  const entry = effectiveWorkerEntry.value
  if (!entry || entry.backend === 'local') return null
  return workerTransportLabel(entry)
})
const lastRemoteWorkerLabel = computed(() => props.cell.remoteWorkerName || null)
const lastRemoteTransportLabel = computed(() => props.cell.remoteTransport || null)
const lastRemoteBuildId = computed(() => props.cell.remoteBuildId || null)
const lastRemoteBuildState = computed(() => props.cell.remoteBuildState || null)
const lastRemoteErrorCode = computed(() => props.cell.remoteErrorCode || null)
const workerWarning = computed(() => {
  return workerWarningForEntry(effectiveWorkerEntry.value, effectiveWorkerLabel.value)
})
const remoteExecutionIssueSummary = computed(() => {
  return summarizeRemoteExecutionIssue(
    props.cell.output?.error || '',
    effectiveWorkerEntry.value,
    effectiveWorkerLabel.value,
    lastRemoteErrorCode.value,
    lastRemoteBuildState.value,
  )
})
const remoteExecutionSummary = computed(() =>
  summarizeRemoteExecutionState({
    executionMethod: props.cell.executorName,
    remoteWorkerName: lastRemoteWorkerLabel.value,
    remoteTransport: lastRemoteTransportLabel.value,
    remoteBuildState: lastRemoteBuildState.value,
    remoteErrorCode: lastRemoteErrorCode.value,
    hasError: Boolean(props.cell.output?.error),
  }),
)
const showRemoteExecutionSummary = computed(() =>
  Boolean(
    remoteExecutionSummary.value &&
    (lastRemoteWorkerLabel.value ||
      lastRemoteTransportLabel.value ||
      lastRemoteBuildId.value ||
      lastRemoteBuildState.value ||
      lastRemoteErrorCode.value ||
      props.cell.executorName === 'executor' ||
      props.cell.output?.cacheHit),
  ),
)
const effectiveTimeoutLabel = computed(() => {
  const timeout = props.cell.annotations?.timeout ?? props.cell.timeout
  return timeout == null ? null : `${timeout}s`
})
const effectiveEnvCount = computed(
  () =>
    Object.keys({
      ...props.cell.env,
      ...(props.cell.annotations?.env || {}),
    }).length,
)

const hasAnnotationOverrides = computed(() => {
  const annotations = props.cell.annotations
  return Boolean(
    annotations &&
    (annotations.mounts.length ||
      annotations.worker ||
      annotations.timeout != null ||
      Object.keys(annotations.env).length),
  )
})

const annotationSummaryChips = computed(() => {
  const annotations = props.cell.annotations
  if (!annotations) return []

  const chips: string[] = []
  if (annotations.worker) chips.push(`@worker ${annotations.worker}`)
  if (annotations.timeout != null) chips.push(`@timeout ${annotations.timeout}s`)
  const envCount = Object.keys(annotations.env).length
  if (envCount) chips.push(`@env ${envCount}`)
  if (annotations.mounts.length) chips.push(`@mount ${annotations.mounts.length}`)
  return chips
})

const visibleAnnotationSummaryChips = computed(() => annotationSummaryChips.value.slice(0, 2))
const hiddenAnnotationSummaryCount = computed(() =>
  Math.max(0, annotationSummaryChips.value.length - visibleAnnotationSummaryChips.value.length),
)
const annotationSummaryTitle = computed(() => {
  if (!annotationSummaryChips.value.length) {
    return 'Source annotations override saved config'
  }
  return `Source annotations: ${annotationSummaryChips.value.join(' · ')}`
})

const annotationDiagnostics = computed(() => props.cell.annotationDiagnostics ?? [])
const annotationDiagnosticsTitle = computed(() =>
  annotationDiagnostics.value.map((d) => `${d.code}: ${d.message}`).join('\n'),
)
// The last run's findings share the pill: what it read undeclared, what it mutated.
const runDiagnostics = computed(() => props.cell.runDiagnostics ?? [])
// An info finding (a subprocess the audit cannot see into) is a note, not a warning.
const runWarnings = computed(() => runDiagnostics.value.filter((d) => d.severity !== 'info'))
const runNotesOnly = computed(
  () => !annotationDiagnostics.value.length && !runWarnings.value.length,
)
const diagnosticsLabel = computed(() => {
  const ofSource = annotationDiagnostics.value.length
  const warnings = runWarnings.value.length
  const notes = runDiagnostics.value.length - warnings
  const n = ofSource + warnings + notes
  const plural = (count: number, noun: string) => (count === 1 ? `1 ${noun}` : `${count} ${noun}s`)
  if (!n) return ''
  if (!warnings && !notes) return plural(n, 'annotation issue')
  if (!ofSource) {
    return [warnings && plural(warnings, 'run warning'), notes && plural(notes, 'run note')]
      .filter(Boolean)
      .join(', ')
  }
  return `${n} issues`
})
const diagnosticsTitle = computed(() =>
  [...annotationDiagnostics.value, ...runDiagnostics.value]
    .map((d) => `${d.code}: ${d.message}`)
    .join('\n'),
)

// Module-cell tooltip: the symbols downstream cells can reference.
const moduleExportsTitle = computed(() => {
  const exports = props.cell.moduleExports
  if (!exports?.length) {
    return 'Module cell: downstream cells can reference its definitions.'
  }
  const lines = exports.map((e) => `  ${e.kind} ${e.name}`).join('\n')
  return `Module cell. Downstream cells can reference:\n${lines}`
})

const installTargetPackage = computed(
  () => installRequestedPackage.value || props.cell.suggestInstall || null,
)

// Both ``add`` (``uv add``) and ``r_add`` (``renv::install``).
function isInstallAction(action: string | null | undefined): boolean {
  return action === 'add' || action === 'r_add'
}

const installInProgress = computed(() => {
  return (
    environmentMutationActive.value &&
    isInstallAction(environmentOperation.value?.action) &&
    normalizePackageName(environmentOperation.value?.packageName) ===
      normalizePackageName(installTargetPackage.value)
  )
})

async function installSuggestedPackage() {
  const pkg = props.cell.suggestInstall
  if (!pkg || installInProgress.value) return
  installRequestedPackage.value = pkg
  // Python -> ``uv add``, R -> ``renv::install`` + snapshot.
  if (props.cell.suggestInstallLanguage === 'r') {
    await addRPackageAction(pkg)
  } else {
    await addDependencyAction(pkg)
  }
}

const outputExpanded = ref(false)
const COMPACT_LINE_LIMIT = 10

function isLongText(text: string | null | undefined): boolean {
  if (!text) return false
  return text.split('\n').length > COMPACT_LINE_LIMIT || text.length > 800
}

function compactText(text: string): string {
  const lines = text.split('\n')
  if (lines.length <= COMPACT_LINE_LIMIT && text.length <= 800) return text
  return lines.slice(0, COMPACT_LINE_LIMIT).join('\n')
}

/** A running cell's console folds to the end of each stream, which is what moves. */
function compactConsole(cell: Cell): string {
  if (cell.status !== 'running') return compactText(cellConsoleText(cell))
  return [cell.consoleStdout, cell.consoleStderr]
    .filter((text) => text)
    .map((text) => lastLines(overwritten(text!), COMPACT_LINE_LIMIT))
    .join('\n')
}

function overflowSummary(text: string): string {
  const totalLines = text.split('\n').length
  const hidden = totalLines - COMPACT_LINE_LIMIT
  return hidden > 0 ? `${hidden} more lines` : 'more'
}

/** Lightweight JSON syntax highlighting via regex → colored spans. */
function highlightJson(text: string): string {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/("(?:\\.|[^"\\])*")\s*:/g, '<span class="json-key">$1</span>:')
    .replace(/:\s*("(?:\\.|[^"\\])*")/g, ': <span class="json-string">$1</span>')
    .replace(/:\s*(-?\d+\.?\d*(?:[eE][+-]?\d+)?)/g, ': <span class="json-number">$1</span>')
    .replace(/:\s*(true|false|null)\b/g, ': <span class="json-bool">$1</span>')
}

function isJsonLike(text: string): boolean {
  const trimmed = text.trimStart()
  return trimmed.startsWith('{') || trimmed.startsWith('[')
}

/** Console text for a cell: stdout, then stderr. */
function cellConsoleText(cell: Cell): string {
  const stdout = overwritten(cell.consoleStdout ?? '')
  const stderr = overwritten(cell.consoleStderr ?? '')
  if (stdout && stderr) return `${stdout}\n${stderr}`
  return stdout || stderr
}

/** Format scalar output for display */
function formatScalar(scalar: unknown): string {
  if (scalar === null || scalar === undefined) return 'None'
  if (typeof scalar === 'object') {
    return JSON.stringify(scalar, null, 2)
  }
  return String(scalar)
}

const visibleOutputs = computed(() => {
  if (props.cell.displayOutputs?.length) {
    return props.cell.displayOutputs
  }
  return props.cell.output ? [props.cell.output] : []
})

function renderedMarkdownOutput(output: CellOutput): string {
  if (output.contentType !== 'text/markdown' || !output.markdownText) {
    return ''
  }
  return renderMarkdownToHtml(output.markdownText)
}

function outputKey(output: CellOutput, index: number): string {
  return `${index}:${output.artifactUri || output.contentType}`
}
</script>

<template>
  <div
    class="cell"
    :class="[
      `state-${state}`,
      {
        'cell-prose': isProse,
        selected,
      },
    ]"
    data-testid="notebook-cell"
    :data-cell-id="cell.id"
    ref="cellEl"
    tabindex="-1"
    @keydown="onCellKeydown"
    @blur="selected = false"
  >
    <!-- Left gutter -->
    <div ref="gutterEl" class="cell-gutter">
      <span
        v-if="cell.language !== 'markdown'"
        class="status-dot"
        role="img"
        :aria-label="stateInfo.label"
        :title="statusDotTitle"
        ><component :is="stateInfo.icon" :fill="state === 'ready' ? 'currentColor' : 'none'"
      /></span>
      <div class="cell-actions">
        <button
          v-for="action in gutter.shown"
          :key="action.key"
          :class="[action.cls, { active: action.active }]"
          :title="action.title"
          :aria-label="action.label"
          :data-testid="action.testid"
          :disabled="action.disabled"
          @click="action.run"
        >
          <component :is="action.icon" :fill="action.fill ? 'currentColor' : 'none'" />
        </button>
        <OverflowMenu
          v-if="gutter.more.length"
          variant="gutter"
          testid="cell-more-actions"
          :active="gutter.more.some((action) => action.active)"
        >
          <button
            v-for="action in gutter.more"
            :key="action.key"
            class="overflow-item"
            :class="{ 'overflow-item-active': action.active }"
            role="menuitem"
            :title="action.title"
            :data-testid="action.testid"
            :disabled="action.disabled"
            @click="action.run"
          >
            <component :is="action.icon" :fill="action.fill ? 'currentColor' : 'none'" />
            {{ action.label }}
          </button>
        </OverflowMenu>
      </div>
    </div>

    <!-- Editor + output -->
    <div class="cell-body">
      <!-- Variant tab strip -->
      <div v-if="variantGroup" class="variant-tabs" data-testid="variant-tabs">
        <button
          v-for="member in variantGroup.members"
          :key="member.cellId"
          class="variant-tab"
          :class="{ active: member.cellId === variantSelectedCellId }"
          :title="
            isSweepVariant
              ? `Show ${member.name} (all variants run in sweep mode)`
              : member.cellId === variantSelectedCellId
                ? `Active variant: ${member.name}`
                : `Switch to ${member.name}`
          "
          :data-variant-name="member.name"
          :disabled="readOnly && !isSweepVariant"
          @click="onVariantTabClick(member)"
        >
          {{ member.name }}
        </button>
        <button
          v-if="!readOnly"
          class="variant-tab variant-tab-add"
          title="Add a new variant (clones the active one)"
          data-testid="variant-tab-add"
          @click="addVariant(variantGroup.group)"
        >
          +
        </button>
        <span class="variant-group-label" :title="`Variant group: ${variantGroup.group}`">
          {{ variantGroup.group }}
        </span>
        <template v-if="isSweepVariant">
          <span
            class="variant-sweep-badge"
            data-testid="variant-sweep-badge"
            title="Sweep mode: every variant runs; downstream cells receive a {variant: value} dict"
          >
            sweep
          </span>
          <span
            class="variant-group-rollup"
            data-testid="variant-group-rollup"
            :title="`${variantGroupReadyCount} of ${variantGroup.members.length} variants ready`"
          >
            {{ variantGroupReadyCount }}/{{ variantGroup.members.length }} ready
          </span>
          <button
            v-if="!readOnly"
            class="variant-tab variant-run-all"
            data-testid="variant-run-all"
            title="Run all variants in this group"
            :disabled="!connected || environmentMutationActive"
            @click="runVariantGroup"
          >
            <Play fill="currentColor" /> all
          </button>
        </template>
      </div>
      <div v-if="showsHeader" class="cell-meta">
        <!-- One row for a typical cell: identity (name, defines, reads), then runtime. -->
        <div class="cell-meta-row">
          <div class="cell-meta-main">
            <span v-if="cell.annotations?.name" class="cell-name">
              {{ cell.annotations.name }}
            </span>
            <span class="cell-lang">{{ LANGUAGE_LABELS[cell.language] }}</span>
            <span v-if="cell.defines.length" class="cell-vars">
              defines <code>{{ cell.defines.join(', ') }}</code>
            </span>
            <span
              v-if="cell.shadowWarnings && cell.shadowWarnings.length"
              class="shadow-badge"
              :title="cell.shadowWarnings.join('\n')"
            >
              shadows
            </span>
            <span v-if="reads.length" class="cell-vars">
              reads <code>{{ reads.join(', ') }}</code>
            </span>
            <!-- Runtime: worker, mounts, timeout, env, annotations, cache. -->
            <div class="cell-meta-runtime">
              <span
                v-if="showsWorkerBadge(cell, notebook.worker)"
                class="worker-badge"
                :title="`Worker: ${effectiveWorkerLabel}`"
              >
                worker: {{ effectiveWorkerLabel }}
              </span>
              <span v-if="authorBadge" class="author-badge" :title="authorTooltip">
                {{ authorBadge }}
              </span>
              <span
                v-for="who in othersHere"
                :key="who"
                class="presence-badge"
                data-testid="presence-badge"
                :title="`${personName(who)} is on this cell`"
              >
                {{ personName(who) }}
              </span>
              <span
                v-if="dispatchBadge"
                class="state-badge dispatch-badge"
                :title="dispatchBadge.title"
              >
                <Send /> {{ dispatchBadge.label }}
              </span>
              <span v-if="inputsBadge" class="inputs-badge" :title="inputsBadge.title">
                {{ inputsBadge.label }}
              </span>
              <span
                v-if="effectiveWorkerTransportLabel"
                class="worker-transport-badge"
                :title="`Remote worker transport: ${effectiveWorkerTransportLabel}`"
              >
                {{ effectiveWorkerTransportLabel }}
              </span>
              <span
                v-if="effectiveWorkerHealthLabel"
                class="worker-health-badge"
                :class="{ warning: workerWarning }"
                :title="workerWarning || `Worker health: ${effectiveWorkerHealthLabel}`"
              >
                {{ workerWarning ? 'attention' : effectiveWorkerHealthLabel }}
              </span>
              <span v-if="cell.mounts.length" class="mount-badge" :title="mountSummary">
                mounts: {{ cell.mounts.length }}
              </span>
              <span
                v-if="effectiveTimeoutLabel"
                class="timeout-badge"
                :title="`Timeout: ${effectiveTimeoutLabel}`"
              >
                timeout: {{ effectiveTimeoutLabel }}
              </span>
              <span
                v-if="effectiveEnvCount"
                class="env-badge"
                :title="`${effectiveEnvCount} env vars`"
              >
                env: {{ effectiveEnvCount }}
              </span>
              <span
                v-if="hasAnnotationOverrides"
                class="annotation-badge"
                :title="annotationSummaryTitle"
              >
                source overrides
              </span>
              <span
                v-for="chip in visibleAnnotationSummaryChips"
                :key="chip"
                class="annotation-summary-chip"
                :title="annotationSummaryTitle"
              >
                {{ chip }}
              </span>
              <span
                v-if="hiddenAnnotationSummaryCount"
                class="annotation-summary-chip"
                :title="annotationSummaryTitle"
              >
                +{{ hiddenAnnotationSummaryCount }}
              </span>
              <span
                v-if="diagnosticsLabel"
                class="annotation-diagnostic-badge"
                :class="{
                  'run-only': !annotationDiagnostics.length && runWarnings.length,
                  'run-notes': runNotesOnly,
                }"
                :title="diagnosticsTitle"
              >
                <Info v-if="runNotesOnly" /><TriangleAlert v-else /> {{ diagnosticsLabel }}
              </span>
              <span v-if="cell.isModuleCell" class="module-cell-badge" :title="moduleExportsTitle">
                module
              </span>
              <span
                v-if="loopProgressLabel"
                class="loop-progress-badge"
                :class="{
                  running: cell.status === 'running',
                  done: loopProgressDone,
                }"
                :title="loopProgressTitle"
              >
                <span
                  v-if="cell.status === 'running' && !loopProgressDone"
                  class="loop-spinner"
                  aria-hidden="true"
                ></span>
                <RotateCw /> {{ loopProgressLabel }}
              </span>
              <span
                v-for="(progress, mount) in cell.mountProgress"
                :key="`hash-${mount}`"
                class="loop-progress-badge running"
                :title="`Hashing the files of mount ${mount} to key the cell`"
              >
                <span class="loop-spinner" aria-hidden="true"></span>
                {{ mountProgressLabel(String(mount), progress) }}
              </span>
              <span
                v-for="v in cell.variantProgress"
                :key="v.variant"
                class="variant-progress-chip"
                :class="{ failed: !v.success }"
                :title="
                  v.error
                    ? `${v.variant} failed: ${v.error}`
                    : `variant ${v.variant} (${v.index + 1}/${v.total})` +
                      (typeof v.durationMs === 'number' ? ` · ${Math.round(v.durationMs)}ms` : '')
                "
                data-testid="variant-progress-chip"
              >
                <Check v-if="v.success" /><X v-else /> {{ v.variant }}
              </span>
              <span
                v-if="cell.status === 'running' && !loopProgressLabel"
                class="state-badge running-badge"
                data-testid="running-elapsed"
                :title="runningElapsedTitle"
              >
                <span class="running-spinner" aria-hidden="true"></span>
                running · {{ runningElapsedLabel }}
              </span>
              <span
                v-if="state === 'cached'"
                class="state-badge"
                :title="cacheBadgeTitle(cell.output?.cacheLoadMs)"
              >
                <Zap /> {{ cacheBadgeLabel(cell.output?.cacheSavedMs, cell.output?.cacheLoadMs) }}
              </span>
              <span
                v-else-if="['queued', 'stale', 'error', 'blocked'].includes(state)"
                class="state-badge"
                :title="state === 'blocked' ? annotationDiagnosticsTitle : statusTitle"
              >
                <component :is="stateInfo.icon" /> {{ stateInfo.label }}
              </span>
              <button
                v-if="testBadge && !readOnly"
                class="tests-badge"
                :class="`tests-badge--${testBadge.cls}`"
                :title="testBadge.title"
                @click="toggleTests(cell.id)"
              >
                tests {{ testBadge.text }}
              </button>
            </div>
          </div>
          <div class="cell-meta-actions">
            <span v-if="durationText" class="duration">{{ durationText }}</span>
            <span v-if="changedReadsTitle" class="changed-reads-badge" :title="changedReadsTitle">
              may be out of date
            </span>
            <button
              v-if="canExplainStaleness"
              class="causality-btn"
              :title="causalityTooltip"
              @click="toggleCausality"
            >
              Why stale?
            </button>
          </div>
        </div>
      </div>

      <div
        v-if="!folded && showRemoteExecutionSummary && remoteExecutionSummary"
        class="remote-execution-summary"
        :class="`tone-${remoteExecutionSummary.tone}`"
      >
        <span class="remote-execution-label">{{ remoteExecutionSummary.label }}</span>
        <span class="remote-execution-detail">{{ remoteExecutionSummary.detail }}</span>
        <span v-if="lastRemoteWorkerLabel" class="remote-execution-pill">
          {{ lastRemoteWorkerLabel }}
        </span>
        <span v-if="lastRemoteTransportLabel" class="remote-execution-pill">
          {{ lastRemoteTransportLabel }}
        </span>
        <span v-if="lastRemoteBuildId" class="remote-execution-pill">
          build {{ lastRemoteBuildId }}
        </span>
        <span v-if="lastRemoteBuildState" class="remote-execution-pill">
          {{ lastRemoteBuildState }}
        </span>
        <span v-if="lastRemoteErrorCode" class="remote-execution-pill">
          {{ lastRemoteErrorCode }}
        </span>
        <span v-if="effectiveWorkerHealthLabel" class="remote-execution-pill">
          {{ effectiveWorkerHealthLabel }}
        </span>
      </div>

      <!-- Causality chain detail (expanded) -->
      <div v-if="showCausality && canExplainStaleness && cell.causality" class="causality-panel">
        <div class="causality-header">
          <template v-if="cell.causality.details.length">
            Stale because: <span class="causality-reason">{{ cell.causality.reason }}</span>
          </template>
          <template v-else>{{ INCOMPLETE_EXPLANATION }}</template>
        </div>
        <ul class="causality-details">
          <li v-for="(detail, i) in cell.causality.details" :key="i" class="causality-detail">
            <span v-if="detail.type === 'source_changed'" class="detail-icon"><Pencil /></span>
            <span v-else-if="detail.type === 'input_changed'" class="detail-icon"><ArrowUp /></span>
            <span v-else-if="detail.type === 'external_changed'" class="detail-icon"
              ><ArrowRightToLine
            /></span>
            <span v-else-if="detail.type === 'unavailable'" class="detail-icon"
              ><TriangleAlert
            /></span>
            <span v-else-if="detail.type === 'checking'" class="detail-icon"><Hourglass /></span>
            <span v-else class="detail-icon"><Settings /></span>
            <span v-if="detail.type === 'source_changed'">
              Source of <code>{{ detail.cellName || detail.cellId }}</code> changed
            </span>
            <span v-else-if="detail.type === 'input_changed'">
              Upstream <code>{{ detail.cellName || detail.cellId }}</code> changed
            </span>
            <span v-else-if="detail.type === 'external_changed'">
              {{ detail.inputKind }} <code>{{ detail.inputName }}</code> changed
            </span>
            <span v-else-if="detail.type === 'identity_changed'">
              Its connection or model changed
            </span>
            <span v-else-if="detail.type === 'unavailable'">
              <code>{{ detail.inputName || detail.cellName || detail.cellId }}</code> can't be read
            </span>
            <span v-else-if="detail.type === 'checking'">
              Checking {{ detail.inputKind }} <code>{{ detail.inputName }}</code>: its files aren't
              hashed yet
            </span>
            <span v-else>
              Environment changed
              <span v-if="detail.package">({{ detail.package }})</span>
            </span>
          </li>
        </ul>
        <p
          v-if="cell.causality.incomplete && cell.causality.details.length"
          class="causality-detail"
        >
          There may be more: the last run's record doesn't cover everything.
        </p>
      </div>

      <!-- Folded summary -->
      <div v-if="folded" class="cell-folded-summary" @click="folded = false">
        <span class="folded-source">{{ cell.source.split('\n')[0] || '(empty)' }}</span>
        <span v-if="cell.source.split('\n').length > 1" class="folded-lines">
          {{ cell.source.split('\n').length }} lines
        </span>
      </div>

      <!-- Rendered preview for markdown cells. Click anywhere to edit. -->
      <div
        v-if="!folded && cell.language === 'markdown' && isMarkdownPreviewing"
        class="markdown-preview"
        :class="{ empty: !renderedMarkdownSource }"
        :title="readOnly ? undefined : 'Click to edit'"
        @click="enterMarkdownEdit"
        v-html="renderedMarkdownSource || '<p class=\'placeholder\'>(empty markdown cell)</p>'"
      ></div>

      <div v-if="!folded && cell.language === 'widget' && !readOnly" class="widget-source-toggle">
        <button type="button" @click="widgetShowSource = !widgetShowSource">
          <template v-if="widgetShowSource"><Check /> Done editing controls</template>
          <template v-else><Pencil /> Edit controls</template>
        </button>
      </div>
      <WidgetCell
        v-if="!folded && cell.language === 'widget' && !widgetShowSource"
        :cell="cell"
        :locked="readOnly"
      />

      <div v-if="lockedBy" class="cell-lock-banner" data-testid="cell-lock-banner">
        <span>{{ personName(lockedBy) }} changed this cell too; your edit is not saved yet.</span>
        <button type="button" @click="takeOverCell(cell.id)">Take over</button>
        <button type="button" @click="useTheirCell(cell.id)">Use theirs</button>
      </div>
      <div
        v-show="
          !folded &&
          (cell.language !== 'widget' || widgetShowSource) &&
          !(cell.language === 'markdown' && isMarkdownPreviewing)
        "
        ref="editorEl"
        class="editor-container"
        @focusin="focusCellPresence(cell.id)"
        @focusout="
          cell.language === 'markdown' ? exitMarkdownEditOnBlur() : flushCellSource(cell.id)
        "
      />

      <!-- Streamed partial output (prompt cells). Plain text, not markdown,
           to avoid reflow churn; replaced by the final cell_output. -->
      <div
        v-if="!folded && cell.status === 'running' && cell.streamBuffer"
        class="cell-stream"
        data-testid="cell-stream"
      >
        <span v-if="(cell.streamAttempt ?? 1) > 1" class="stream-retry-badge">
          <RotateCw /> attempt {{ cell.streamAttempt }}: previous response failed schema validation
        </span>
        <template v-if="streamIsStructured">
          <span class="stream-ticker" data-testid="stream-ticker">
            streaming · {{ streamCharLabel }}
          </span>
          <pre v-if="streamPartialPretty">{{ streamPartialPretty }}</pre>
          <pre v-else class="stream-tail">{{ streamTail }}</pre>
        </template>
        <pre v-else>{{ cell.streamBuffer }}</pre>
      </div>

      <div
        v-if="!folded && isStale && (cell.output || cellConsoleText(cell))"
        class="previous-run-note"
      >
        Output from the last run
      </div>

      <!-- Console output (stdout/stderr) -->
      <div
        v-if="!folded && cellConsoleText(cell)"
        class="cell-console"
        :class="{ 'previous-run': isStale }"
      >
        <pre>{{
          outputExpanded || !isLongText(cellConsoleText(cell))
            ? cellConsoleText(cell)
            : compactConsole(cell)
        }}</pre>
        <button
          v-if="isLongText(cellConsoleText(cell))"
          class="output-toggle"
          @click="outputExpanded = !outputExpanded"
        >
          {{
            outputExpanded ? 'Show less' : `Show more (${overflowSummary(cellConsoleText(cell))})`
          }}
        </button>
      </div>

      <!-- Output -->
      <div v-if="!folded && cell.output" class="cell-output" :class="{ 'previous-run': isStale }">
        <div v-if="cell.output.error" class="output-error">
          <div v-if="remoteExecutionIssueSummary" class="remote-error-summary">
            <span class="remote-error-label">Remote</span>
            <span>{{ remoteExecutionIssueSummary }}</span>
            <span v-if="lastRemoteWorkerLabel" class="remote-error-pill">
              {{ lastRemoteWorkerLabel }}
            </span>
            <span v-if="lastRemoteTransportLabel" class="remote-error-pill">
              {{ lastRemoteTransportLabel }}
            </span>
            <span v-if="lastRemoteBuildId" class="remote-error-pill">
              {{ lastRemoteBuildId }}
            </span>
            <span v-if="lastRemoteBuildState" class="remote-error-pill">
              {{ lastRemoteBuildState }}
            </span>
            <span v-if="lastRemoteErrorCode" class="remote-error-pill">
              {{ lastRemoteErrorCode }}
            </span>
            <span v-if="effectiveWorkerHealthLabel" class="remote-error-pill">
              {{ effectiveWorkerHealthLabel }}
            </span>
          </div>
          <pre class="output-error-detail">{{ cell.output.traceback || cell.output.error }}</pre>
          <details
            v-if="cell.output.tracebackFull && cell.output.tracebackFull !== cell.output.traceback"
            class="output-error-full"
          >
            <summary>Full traceback</summary>
            <pre class="output-error-detail">{{ cell.output.tracebackFull }}</pre>
          </details>
          <!-- A cell has no terminal for pdb: inspect its inputs instead (#1873). -->
          <button
            v-if="!isInspecting && !readOnly"
            class="output-error-inspect"
            data-testid="error-inspect-inputs"
            title="Evaluate expressions against this cell's inputs"
            @click="openInspect(cell.id)"
          >
            Inspect inputs
          </button>
          <!-- R install needs a lockfile: without one, ``renv::install``
               writes into the system library, so show a read-only hint. -->
          <div
            v-if="cell.suggestInstall && cell.suggestInstallLanguage === 'python' && !readOnly"
            class="suggest-install"
          >
            <span
              >Missing package <code>{{ cell.suggestInstall }}</code></span
            >
            <button
              class="btn-install"
              :disabled="installInProgress || environmentMutationActive"
              @click="installSuggestedPackage"
            >
              {{
                installInProgress
                  ? `Installing ${installTargetPackage}`
                  : `Install ${cell.suggestInstall}`
              }}
            </button>
          </div>
          <div
            v-else-if="
              cell.suggestInstall &&
              cell.suggestInstallLanguage === 'r' &&
              !readOnly &&
              notebook.rEnvironment.hasLockfile
            "
            class="suggest-install"
          >
            <span
              >Missing R package <code>{{ cell.suggestInstall }}</code></span
            >
            <button
              class="btn-install"
              :disabled="installInProgress || environmentMutationActive"
              @click="installSuggestedPackage"
            >
              {{
                installInProgress
                  ? `Installing ${installTargetPackage}`
                  : `Install ${cell.suggestInstall}`
              }}
            </button>
          </div>
          <div
            v-else-if="cell.suggestInstall && cell.suggestInstallLanguage === 'r' && !readOnly"
            class="suggest-install suggest-install-readonly"
          >
            <span
              >Missing R package <code>{{ cell.suggestInstall }}</code>. Open the Environment panel
              and click <strong>Initialize renv</strong> to set up package management, then
              re-run.</span
            >
          </div>
        </div>
        <template v-else>
          <div
            v-for="(output, index) in visibleOutputs"
            :key="outputKey(output, index)"
            class="output-block"
          >
            <!-- A @per_variant cell shows each variant's displays in turn, an @each
                 cell each item's. -->
            <div
              v-if="output.variant && output.variant !== visibleOutputs[index - 1]?.variant"
              class="output-variant"
            >
              variant <code>{{ output.variant }}</code>
            </div>
            <div
              v-else-if="output.item && output.item !== visibleOutputs[index - 1]?.item"
              class="output-variant"
            >
              item <code>{{ output.item }}</code>
            </div>
            <DataTable
              v-if="output.rows?.length && output.columns?.length"
              :notebook-id="notebookId"
              :cell-id="cell.id"
              :artifact-uri="output.artifactUri || ''"
              :columns="output.columns"
              :preview-rows="previewArraysFor(output)"
              :total="output.rowCount ?? output.rows.length"
            />
            <div
              v-else-if="output.contentType === 'image/png' && output.inlineDataUrl"
              class="output-image"
            >
              <img
                :src="output.inlineDataUrl"
                alt="Cell output"
                :width="output.width || undefined"
                :height="output.height || undefined"
              />
            </div>
            <div
              v-else-if="output.contentType === 'text/markdown' && output.markdownText"
              class="output-markdown"
              :class="{ collapsed: !outputExpanded && isLongText(output.markdownText) }"
              v-html="renderedMarkdownOutput(output)"
            ></div>
            <button
              v-if="
                output.contentType === 'text/markdown' &&
                output.markdownText &&
                isLongText(output.markdownText)
              "
              class="output-toggle"
              @click="outputExpanded = !outputExpanded"
            >
              {{ outputExpanded ? 'Show less' : 'Show more' }}
            </button>
            <HtmlOutput
              v-else-if="output.contentType === 'text/html' && output.artifactUri && notebookId"
              :notebook-id="notebookId"
              :cell-id="cell.id"
              :artifact-uri="output.artifactUri"
            />
            <div v-else-if="output.scalar !== undefined" class="output-scalar">
              <pre
                v-if="isJsonLike(formatScalar(output.scalar))"
                v-html="
                  highlightJson(
                    outputExpanded || !isLongText(formatScalar(output.scalar))
                      ? formatScalar(output.scalar)
                      : compactText(formatScalar(output.scalar)),
                  )
                "
              ></pre>
              <pre v-else>{{
                outputExpanded || !isLongText(formatScalar(output.scalar))
                  ? formatScalar(output.scalar)
                  : compactText(formatScalar(output.scalar))
              }}</pre>
              <button
                v-if="isLongText(formatScalar(output.scalar))"
                class="output-toggle"
                @click="outputExpanded = !outputExpanded"
              >
                {{
                  outputExpanded
                    ? 'Show less'
                    : `Show more (${overflowSummary(formatScalar(output.scalar))})`
                }}
              </button>
            </div>
          </div>
        </template>
      </div>

      <!-- Registry: artifacts this cell published -->
      <CellArtifactStrip :cell-id="cell.id" />

      <div v-if="cell.installedPackage" class="install-complete-hint">
        Installed <code>{{ cell.installedPackage }}</code>. Re-run the cell to continue.
      </div>

      <!-- Inspect REPL panel -->
      <InspectPanel v-if="isInspecting" :cell-id="cell.id" />

      <!-- Unit-tests panel -->
      <TestsPanel v-if="isTesting" :cell-id="cell.id" />

      <!-- Checkpoints panel -->
      <CheckpointsPanel
        v-if="showCheckpoints"
        :cell-id="cell.id"
        @close="showCheckpoints = false"
      />
    </div>
  </div>
</template>

<style scoped>
.cell {
  position: relative;
  display: flex;
  border: 1px solid var(--border);
  border-radius: var(--radius-panel);
  margin-bottom: 12px;
  background: var(--bg-elevated);
  transition: border-color 0.2s;
}

/* Selected, out of its editor: keys act on cells. A click only focuses it. */
.cell:focus {
  outline: none;
}
.cell.selected:focus {
  outline: 2px solid var(--accent-primary);
  outline-offset: 1px;
}
.cell:hover {
  border-color: var(--border-strong);
  /* Its actions can reach over the cells below. */
  z-index: 1;
}
/* A border in color means the cell is working or needs you. A current one keeps the plain border,
so those stand out in a page of cells. */
.cell.state-running,
.cell.state-dispatching,
.cell.state-stale,
.cell.state-error,
.cell.state-blocked {
  border-color: var(--state);
}

.cell-gutter {
  position: relative;
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 8px 4px;
  gap: 8px;
  min-width: 36px;
}
.status-dot {
  font-size: 12px;
  color: var(--state);
}
.state-running .status-dot,
.state-dispatching .status-dot {
  animation: pulse 1s infinite;
}

@keyframes pulse {
  50% {
    opacity: 0.4;
  }
}

/* Over the gutter, not in it: the whole column would hold a short cell open at its height. */
.cell-actions {
  position: absolute;
  top: 22px;
  left: 0;
  right: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 2px;
  max-height: 0;
  overflow: hidden;
  opacity: 0;
  background: var(--bg-elevated);
  border-radius: 0 0 6px 6px;
  transition: opacity 0.15s;
}
.cell:hover .cell-actions,
.cell-actions:has(:focus-visible),
.cell-actions:has(.is-open) {
  max-height: none;
  overflow: visible;
  opacity: 1;
}
.cell-actions button {
  background: none;
  border: none;
  color: var(--text-muted);
  cursor: pointer;
  font-size: 14px;
  padding: 2px 4px;
  border-radius: 4px;
}
/* The height gutterActions.ts counts on. */
.cell-actions > button {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 20px;
}
.cell-actions > button:hover {
  background: var(--bg-input);
  color: var(--text-primary);
}
.cell-actions button.active {
  color: var(--accent-primary);
  background: var(--tint-primary);
}

.cell-folded-summary {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 10px;
  cursor: pointer;
  color: var(--text-muted);
  font-size: 12px;
  font-family: var(--font-mono);
  background: var(--bg-base);
  border-radius: 4px;
}

.cell-folded-summary:hover {
  background: var(--bg-elevated);
  color: var(--text-secondary);
}

.folded-source {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  flex: 1;
  min-width: 0;
}

.folded-lines {
  flex-shrink: 0;
  font-size: 11px;
  color: var(--border-strong);
}

/* Prose reads as the page the cells sit on; pointing at it, or editing it, shows the cell. */
.cell-prose {
  background: transparent;
  border-color: transparent;
}
.cell-prose .cell-actions {
  background: var(--bg-base);
}

.markdown-preview {
  padding: 8px 16px 8px 12px;
  max-width: 72ch;
  cursor: text;
  color: var(--text-primary);
  font-size: 15px;
  line-height: 1.6;
  min-height: 32px;
}

.markdown-preview.empty {
  color: var(--text-muted);
  font-style: italic;
}

.markdown-preview .placeholder {
  margin: 0;
}

.markdown-preview :deep(h1),
.markdown-preview :deep(h2),
.markdown-preview :deep(h3),
.markdown-preview :deep(h4),
.markdown-preview :deep(h5),
.markdown-preview :deep(h6) {
  margin: 0.8em 0 0.3em;
  font-weight: 600;
  line-height: 1.3;
}
.markdown-preview :deep(> :first-child) {
  margin-top: 0;
}

.markdown-preview :deep(h1) {
  font-size: 26px;
  letter-spacing: -0.02em;
}
.markdown-preview :deep(h2) {
  font-size: 20px;
  letter-spacing: -0.01em;
}
.markdown-preview :deep(h3) {
  font-size: 16px;
}
.markdown-preview :deep(p),
.markdown-preview :deep(ul),
.markdown-preview :deep(ol),
.markdown-preview :deep(blockquote),
.markdown-preview :deep(pre),
.markdown-preview :deep(table) {
  margin: 0.4em 0;
}

/* The global ``* { padding: 0 }`` reset removes list indents, collapsing
 * every nesting level into one column; restore them. */
.markdown-preview :deep(ul),
.markdown-preview :deep(ol) {
  padding-inline-start: 1.6em;
  list-style-position: outside;
}

.markdown-preview :deep(li) {
  margin: 0.15em 0;
}

.markdown-preview :deep(code) {
  background: var(--bg-input);
  padding: 1px 4px;
  border-radius: 4px;
  font-size: 0.9em;
  font-family: var(--font-mono);
}

.markdown-preview :deep(pre) {
  background: var(--bg-input);
  padding: 8px 12px;
  border-radius: 4px;
  overflow-x: auto;
}

.markdown-preview :deep(pre code) {
  background: none;
  padding: 0;
}

.markdown-preview :deep(blockquote) {
  border-left: 3px solid var(--border-strong);
  padding-left: 12px;
  color: var(--text-secondary);
}

.markdown-preview :deep(table) {
  border-collapse: collapse;
}

.markdown-preview :deep(th),
.markdown-preview :deep(td) {
  border: 1px solid var(--border-subtle);
  padding: 4px 8px;
}

.markdown-preview :deep(a) {
  color: var(--text-link);
  text-decoration: underline;
}

.shadow-badge {
  font-size: 11px;
  padding: 1px 6px;
  background: var(--tint-warning);
  color: var(--text-primary);
  border-radius: 4px;
  cursor: help;
}

.cell-body {
  flex: 1;
  min-width: 0;
}

.variant-tabs {
  display: flex;
  align-items: center;
  gap: 4px;
  padding: 4px 12px 0;
  border-bottom: 1px solid var(--border-subtle);
}
.variant-tab {
  padding: 3px 10px;
  font-size: 11px;
  font-family: var(--font-mono);
  border: 1px solid var(--border-subtle);
  border-bottom: none;
  border-radius: 4px 4px 0 0;
  background: transparent;
  color: var(--text-muted);
  cursor: pointer;
}
.variant-tab:hover {
  color: var(--text-primary);
  background: var(--bg-hover);
}
.variant-tab.active {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border-color: var(--accent-primary, var(--border-strong));
  font-weight: 600;
}
.variant-tab-add {
  padding: 3px 8px;
  font-size: 13px;
  line-height: 1;
  font-weight: 600;
  color: var(--text-muted);
}
.variant-tab-add:hover {
  color: var(--accent-primary);
}
.variant-group-label {
  margin-left: auto;
  font-size: 11px;
  color: var(--text-muted);
}

.variant-sweep-badge {
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 8px;
  background: var(--tint-primary);
  color: var(--accent-primary);
}

.variant-group-rollup {
  font-size: 11px;
  color: var(--text-muted);
}

.variant-run-all {
  font-size: 11px;
  padding: 1px 6px;
}

.cell-meta {
  display: flex;
  flex-direction: column;
  padding: 7px 12px 5px;
  font-size: 12px;
  color: var(--text-muted);
  min-width: 0;
  gap: 2px;
}
.cell-meta-row {
  display: flex;
  align-items: center;
  gap: 12px;
  min-width: 0;
}
.cell-meta-main {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}
.cell-meta-runtime {
  display: contents;
}
.cell-meta-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-left: auto;
  flex-shrink: 0;
}
.cell-name {
  color: var(--text-primary);
  font-size: 14px;
  font-weight: 600;
}
.cell-vars code {
  margin-left: 2px;
  color: var(--text-secondary);
}
.loop-progress-badge {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  background: var(--tint-primary);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
}
.loop-progress-badge.running {
  background: var(--tint-warning);
  color: var(--text-primary);
  border: 1px solid var(--tint-warning);
}
.loop-progress-badge.done {
  background: var(--tint-success);
  color: var(--text-primary);
}
.variant-progress-chip {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  background: var(--tint-success);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
}
.variant-progress-chip.failed {
  background: var(--tint-danger);
  color: var(--text-primary);
}
.loop-spinner {
  display: inline-block;
  width: 8px;
  height: 8px;
  border-radius: 50%;
  border: 1.5px solid currentColor;
  border-right-color: transparent;
  animation: loop-spin 0.9s linear infinite;
}
@keyframes loop-spin {
  to {
    transform: rotate(360deg);
  }
}

/* Matches the loop-progress badge so running states look the same. */
.running-spinner {
  color: var(--state);
  display: inline-block;
  width: 8px;
  height: 8px;
  border-radius: 50%;
  border: 1.5px solid currentColor;
  border-right-color: transparent;
  animation: loop-spin 0.9s linear infinite;
}

/* Warning palette to match the running badge. */
.cell-actions .cancel-btn {
  color: var(--accent-warning);
}
.cell-actions .cancel-btn:hover {
  color: var(--text-primary);
  background: var(--tint-warning);
}

.mount-badge {
  background: var(--tint-teal);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.worker-badge {
  background: var(--tint-mauve);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.presence-badge {
  background: var(--tint-mauve);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  max-width: 24ch;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.cell-lock-banner {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 4px 8px;
  font-size: 12px;
  background: var(--tint-warning);
  color: var(--text-primary);
}
.cell-lock-banner span {
  flex: 1;
}

.author-badge {
  background: var(--tint-teal);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  max-width: 24ch;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.dispatch-badge {
  animation: dispatch-pulse 1.2s ease-in-out infinite;
}
.inputs-badge {
  background: var(--tint-info);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
@keyframes dispatch-pulse {
  0%,
  100% {
    opacity: 1;
  }
  50% {
    opacity: 0.55;
  }
}
.worker-transport-badge {
  background: var(--tint-info);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.worker-health-badge {
  background: var(--tint-primary);
  color: var(--accent-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.worker-health-badge.warning {
  background: var(--tint-warning);
  color: var(--text-primary);
}
.timeout-badge {
  background: var(--tint-warning);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.env-badge {
  background: var(--tint-peach);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.duration {
  white-space: nowrap;
}
.remote-execution-summary {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  padding: 8px 12px;
  border-bottom: 1px solid var(--border-subtle);
  background: var(--bg-base);
}
.remote-execution-summary.tone-info {
  background: var(--bg-base);
}
.remote-execution-summary.tone-success {
  background: var(--tint-success);
}
.remote-execution-summary.tone-warning {
  background: var(--tint-warning);
}
.remote-execution-summary.tone-error {
  background: var(--tint-danger);
}
.remote-execution-label {
  font-size: 11px;
  font-weight: 700;
  color: var(--text-secondary);
}
.remote-execution-detail {
  font-size: 12px;
  color: var(--text-primary);
}
.remote-execution-pill {
  padding: 2px 8px;
  border-radius: 999px;
  background: var(--bg-input);
  color: var(--accent-primary);
  font-size: 11px;
  font-weight: 600;
}
.remote-execution-summary.tone-success .remote-execution-pill {
  color: var(--accent-success);
}
.remote-execution-summary.tone-warning .remote-execution-pill {
  color: var(--accent-warning);
}
.remote-execution-summary.tone-error .remote-execution-pill {
  color: var(--accent-danger);
}
.annotation-badge {
  background: var(--tint-warning);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
}
.annotation-summary-chip {
  background: var(--tint-peach);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
}
.annotation-diagnostic-badge {
  background: var(--tint-danger);
  color: var(--text-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
  cursor: help;
}

/* A run's findings warn; they never block a run. */
.annotation-diagnostic-badge.run-only {
  background: var(--tint-warning);
  color: var(--text-primary);
}
.annotation-diagnostic-badge.run-notes {
  background: var(--tint-info);
  color: var(--text-primary);
}

/* Module-cell marker */
.module-cell-badge {
  background: var(--tint-primary);
  color: var(--accent-primary);
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
  cursor: help;
  letter-spacing: 0.02em;
}

/* Causality inspector */
.causality-btn {
  background: var(--tint-warning);
  color: var(--text-primary);
  border: 1px solid var(--tint-warning);
  padding: 1px 8px;
  border-radius: 4px;
  font-size: 11px;
  cursor: pointer;
  font-weight: 600;
}
.causality-btn:hover {
  background: var(--tint-warning);
  border-color: var(--tint-warning);
}
.changed-reads-badge {
  background: var(--tint-warning);
  color: var(--text-primary);
  padding: 1px 8px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
  cursor: help;
}

@media (max-width: 900px) {
  .cell-meta-row {
    flex-direction: column;
    align-items: stretch;
  }

  .cell-meta-actions {
    margin-left: 0;
    justify-content: flex-end;
    flex-wrap: wrap;
  }
}

.causality-panel {
  background: var(--bg-surface);
  border-bottom: 1px solid var(--border-subtle);
  padding: 8px 12px;
  font-size: 12px;
}
.causality-header {
  color: var(--accent-warning);
  font-weight: 600;
  margin-bottom: 4px;
}
.causality-reason {
  background: var(--tint-warning);
  padding: 1px 6px;
  border-radius: 4px;
}
.causality-details {
  list-style: none;
  padding: 0;
  margin: 0;
}
.causality-detail {
  color: var(--text-secondary);
  padding: 2px 0;
  display: flex;
  align-items: center;
  gap: 6px;
}
.causality-detail code {
  color: var(--accent-primary);
}
.detail-icon {
  color: var(--accent-warning);
  font-size: 11px;
  width: 16px;
  text-align: center;
}
/* Live streamed partial output (prompt cells) */
.cell-stream {
  border-top: 1px solid var(--border-subtle);
  padding: 6px 12px;
  font-size: 12px;
  background: var(--bg-base);
}
.cell-stream pre {
  margin: 0;
  font-family: var(--font-mono);
  color: var(--text-secondary);
  white-space: pre-wrap;
}
.stream-retry-badge {
  display: inline-block;
  margin-bottom: 4px;
  font-size: 11px;
  color: var(--text-muted);
}
.stream-ticker {
  display: inline-block;
  margin-bottom: 4px;
  font-size: 11px;
  font-family: var(--font-mono);
  color: var(--text-muted);
}
.stream-tail {
  opacity: 0.7;
}

/* Console output */
.cell-console {
  border-top: 1px solid var(--border-subtle);
  padding: 6px 12px;
  font-size: 12px;
  background: var(--bg-base);
}
.cell-console pre {
  margin: 0;
  font-family: var(--font-mono);
  color: var(--text-secondary);
  white-space: pre-wrap;
}

.editor-container {
  /* No min-height: it left dead space below 1-line cells, and the gutter
     padding already keeps empty cells clickable. */
}
.widget-source-toggle {
  display: flex;
  justify-content: flex-end;
  padding: 4px 8px 0;
}
.widget-source-toggle button {
  background: none;
  border: none;
  color: var(--text-muted);
  font-size: 12px;
  cursor: pointer;
  padding: 2px 4px;
}
.widget-source-toggle button:hover {
  color: var(--accent-primary);
}

.cell-output {
  border-top: 1px solid var(--border-subtle);
  padding: 10px 12px 12px;
  font-size: 13px;
}
.previous-run {
  opacity: 0.55;
}
.previous-run-note {
  border-top: 1px solid var(--border-subtle);
  padding: 4px 12px;
  font-size: 12px;
  color: var(--text-muted);
}
.output-block + .output-block {
  margin-top: 12px;
}
.output-variant {
  margin-bottom: 4px;
  font-size: 12px;
  color: var(--text-secondary);
}
.output-error {
  color: var(--accent-danger);
}
.output-error-detail {
  margin: 0;
  font-family: var(--font-mono);
  white-space: pre-wrap;
}
.output-error-full {
  margin-top: 8px;
}
.output-error-inspect {
  margin-top: 8px;
  background: none;
  border: 1px solid var(--border-strong);
  color: var(--text-primary);
  padding: 3px 10px;
  border-radius: 4px;
  font-size: 12px;
  cursor: pointer;
}
.output-error-inspect:hover {
  border-color: var(--accent-primary);
}
.output-error-full summary {
  cursor: pointer;
  font-size: 12px;
}
.output-error-full .output-error-detail {
  margin-top: 4px;
}
.remote-error-summary {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 8px;
  color: var(--accent-warning);
  font-family: var(--font-ui);
  font-size: 13px;
}
.remote-error-label,
.remote-error-pill {
  padding: 2px 8px;
  border-radius: 999px;
  background: var(--bg-input);
  color: var(--accent-warning);
  font-size: 11px;
  font-weight: 700;
}
.suggest-install {
  margin-top: 8px;
  padding: 8px 10px;
  background: var(--tint-primary);
  border: 1px solid var(--tint-primary-strong);
  border-radius: 6px;
  display: flex;
  align-items: center;
  gap: 12px;
  font-family: var(--font-ui);
  font-size: 13px;
  color: var(--text-primary);
}
.suggest-install code {
  color: var(--accent-primary);
  font-weight: 600;
}

/* R read-only hint: muted so it reads as advisory, not actionable. */
.suggest-install-readonly {
  background: var(--bg-input);
  border-color: var(--border-subtle);
}
.btn-install {
  background: var(--accent-primary);
  color: var(--bg-elevated);
  border: none;
  padding: 4px 12px;
  border-radius: 4px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  white-space: nowrap;
  flex-shrink: 0;
}
.btn-install:hover {
  background: var(--accent-primary-hover);
}
.btn-install:disabled {
  background: var(--text-muted);
  color: var(--text-primary);
  cursor: wait;
}
.install-complete-hint {
  margin-top: 8px;
  padding: 8px 10px;
  background: var(--tint-success);
  border: 1px solid var(--tint-success);
  border-radius: 6px;
  color: var(--text-primary);
  font-family: var(--font-ui);
  font-size: 13px;
}
.install-complete-hint code {
  color: var(--text-primary);
}
.output-image {
  overflow-x: auto;
}
.output-image img {
  display: block;
  max-width: 100%;
  height: auto;
  border-radius: var(--radius-control);
}
.output-markdown {
  max-width: 72ch;
  font-size: 15px;
  color: var(--text-primary);
  font-family: var(--font-ui);
  line-height: 1.6;
}
.output-markdown :deep(h1),
.output-markdown :deep(h2),
.output-markdown :deep(h3),
.output-markdown :deep(h4),
.output-markdown :deep(h5),
.output-markdown :deep(h6) {
  margin: 0 0 8px;
  color: var(--text-primary);
}
.output-markdown :deep(p),
.output-markdown :deep(blockquote),
.output-markdown :deep(pre),
.output-markdown :deep(table),
.output-markdown :deep(ul),
.output-markdown :deep(ol) {
  margin: 0 0 10px;
}

/* Same list-indent fix as .markdown-preview. */
.output-markdown :deep(ul),
.output-markdown :deep(ol) {
  padding-inline-start: 1.6em;
  list-style-position: outside;
}

.output-markdown :deep(li) {
  margin: 0.15em 0;
}
.output-markdown :deep(code) {
  font-family: var(--font-mono);
  font-size: 12px;
  background: var(--bg-base);
  padding: 1px 4px;
  border-radius: 4px;
}
.output-markdown :deep(pre) {
  overflow-x: auto;
  padding: 10px 12px;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: var(--bg-base);
}
.output-markdown :deep(pre code) {
  padding: 0;
  background: transparent;
}
.output-markdown :deep(blockquote) {
  padding-left: 12px;
  border-left: 3px solid var(--border-strong);
  color: var(--text-secondary);
}
.output-markdown :deep(a) {
  color: var(--text-link);
}
.output-markdown :deep(table) {
  width: 100%;
  border-collapse: collapse;
}
.output-markdown :deep(th),
.output-markdown :deep(td) {
  padding: 6px 10px;
  border: 1px solid var(--border);
  text-align: left;
}
.output-markdown :deep(th) {
  font-weight: 600;
}

.output-scalar pre {
  margin: 0;
  font-family: var(--font-mono);
  font-size: 13px;
  color: var(--text-primary);
  white-space: pre-wrap;
  word-break: break-all;
}
.output-scalar :deep(.json-key) {
  color: var(--syntax-definition);
}
.output-scalar :deep(.json-string) {
  color: var(--syntax-string);
}
.output-scalar :deep(.json-number) {
  color: var(--syntax-number);
}
.output-scalar :deep(.json-bool) {
  color: var(--syntax-keyword);
}
.output-markdown.collapsed {
  max-height: 200px;
  overflow: hidden;
  mask-image: linear-gradient(to bottom, black 70%, transparent 100%);
  -webkit-mask-image: linear-gradient(to bottom, black 70%, transparent 100%);
}
.output-toggle {
  display: block;
  margin-top: 4px;
  padding: 2px 8px;
  background: none;
  border: 1px solid var(--border);
  border-radius: 4px;
  color: var(--text-muted);
  font-size: 11px;
  cursor: pointer;
}
.output-toggle:hover {
  border-color: var(--accent-primary);
  color: var(--accent-primary);
}

/* Tests toolbar button + health badge */
.tests-toggle {
  position: relative;
}
.tests-badge {
  padding: 1px 6px;
  border: none;
  border-radius: 4px;
  font: inherit;
  font-size: 11px;
  cursor: pointer;
}
.tests-badge--pass {
  background: var(--tint-success, rgba(60, 180, 90, 0.18));
  color: var(--text-primary);
}
.tests-badge--fail {
  background: var(--tint-danger, rgba(220, 70, 70, 0.18));
  color: var(--text-primary);
}
.tests-badge--error {
  background: var(--tint-warning, rgba(220, 160, 50, 0.2));
  color: var(--text-primary);
}
.tests-badge--stale {
  background: var(--bg-elevated);
  box-shadow: inset 0 0 0 1px var(--border);
  color: var(--text-muted);
}
.tests-badge--running {
  background: var(--bg-elevated);
  box-shadow: inset 0 0 0 1px var(--border);
  color: var(--accent-primary);
}
</style>
